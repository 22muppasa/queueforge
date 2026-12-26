import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { transaction, type DatabasePool } from './db.js';
import { QueueStore } from './store.js';
import { fingerprint } from './util.js';
import type { JsonObject, JobStatus } from './domain.js';

const name = z.string().regex(/^[a-z][a-z0-9_-]{0,31}$/);
const step = z.object({
  name,
  needs: z.array(name).max(32).default([]),
  approval: z.boolean().default(false),
  task: z.discriminatedUnion('type', [
    z.object({ type: z.literal('markdown_stats'), text: z.string().max(32000) }).strict(),
    z.object({ type: z.literal('workflow_report') }).strict(),
    z.object({ type: z.literal('noop') }).strict(),
    z.object({ type: z.literal('flaky'), fail_until_attempt: z.number().int().min(0).max(3) }).strict(),
  ]),
}).strict();
const graph = z.object({
  version: z.literal(1), concurrency: z.number().int().min(1).max(8).default(2),
  steps: z.array(step).min(1).max(32),
}).strict();

type Graph = z.infer<typeof graph>;
type State = 'active' | 'paused' | 'succeeded' | 'cancelled' | 'failed';
type Run = { id: string; graph: Graph; state: State; revision: number };
type JobRow = { name: string; id: string; status: JobStatus; result: JsonObject | null; attempts: number };
type Command = { kind: 'tick' | 'pause' | 'resume' | 'cancel' } |
  { kind: 'approve'; name: string; revision: number; digest: string };

export function validateGraph(raw: unknown): Graph {
  const plan = graph.parse(raw);
  const byName = new Map(plan.steps.map(s => [s.name, s]));
  if (byName.size !== plan.steps.length) throw new Error('Duplicate step');
  const done = new Set<string>();
  while (done.size < byName.size) {
    const next = plan.steps.find(s => !done.has(s.name) && s.needs.every(dep => done.has(dep)));
    if (!next) throw new Error('Cycle or unknown dependency');
    if (new Set(next.needs).size !== next.needs.length) throw new Error('Repeated dependency');
    if (next.task.type === 'workflow_report' && (!next.needs.length ||
        next.needs.some(dep => byName.get(dep)?.task.type !== 'markdown_stats'))) {
      throw new Error('Reports require markdown_stats inputs');
    }
    done.add(next.name);
  }
  return plan;
}

const finished = (s: State) => ['succeeded', 'failed', 'cancelled'].includes(s);
const pending = (j: JobRow) => ['queued', 'running', 'retry_wait'].includes(j.status);

function readySteps(run: Run, jobs: JobRow[]) {
  const known = new Map(jobs.map(j => [j.name, j]));
  return run.graph.steps.filter(s => !known.has(s.name) &&
    s.needs.every(dep => known.get(dep)?.status === 'succeeded')).map(s => {
      const { type, ...args } = s.task;
      const payload: JsonObject = type === 'workflow_report'
        ? { inputs: s.needs.map(dep => ({ name: dep, ...known.get(dep)!.result })) }
        : args;
      const digest = fingerprint({ run: run.id, step: s.name, type, payload, version: run.graph.version });
      return { name: s.name, approval: s.approval, type, payload, digest };
    });
}

export class Workflows {
  constructor(private readonly pool: DatabasePool) {}

  // Supply a stable run ID to make retries of a lost start response safe.
  async start(raw: unknown, id = randomUUID() as string) {
    const plan = validateGraph(raw);
    await this.pool.query(
      "INSERT INTO workflow_runs(id,graph,state) VALUES ($1,$2,'active') ON CONFLICT DO NOTHING",
      [id, plan]);
    const saved = await this.pool.query<Run>('SELECT * FROM workflow_runs WHERE id=$1', [id]);
    if (fingerprint(saved.rows[0]!.graph) !== fingerprint(plan)) throw new Error('Run ID already used');
    return this.advance(id);
  }

  async history(id: string) {
    return (await this.pool.query(
      'SELECT revision,occurred_at,event,snapshot FROM workflow_events WHERE run_id=$1 ORDER BY revision',
      [id])).rows;
  }

  async advance(id: string, action: Command = { kind: 'tick' }) {
    return transaction(this.pool, async client => {
      const run = (await client.query<Run>('SELECT * FROM workflow_runs WHERE id=$1 FOR UPDATE', [id])).rows[0];
      if (!run) throw new Error('Unknown run');
      const last = (await client.query('SELECT snapshot FROM workflow_events WHERE run_id=$1 AND revision=$2',
        [id, run.revision])).rows[0]?.snapshot;
      if (finished(run.state)) {
        if (action.kind !== 'tick') throw new Error('Run already finished');
        return { id, revision: run.revision, ...last };
      }
      const read = async () => (await client.query<JobRow>(
        `SELECT s.name,j.id,j.status,j.result,j.attempts_started AS attempts
         FROM workflow_steps s JOIN jobs j ON j.id=s.job_id
         WHERE s.run_id=$1 ORDER BY s.name FOR UPDATE OF j`, [id])).rows;
      const jobs = await read();
      const store = new QueueStore(this.pool);
      if (action.kind === 'cancel') run.state = 'cancelled';
      else if (jobs.some(j => j.status === 'dead_lettered' || j.status === 'cancelled')) run.state = 'failed';
      else if (jobs.length === run.graph.steps.length && jobs.every(j => j.status === 'succeeded')) run.state = 'succeeded';
      else if (action.kind === 'pause') run.state = 'paused';
      else if (action.kind === 'resume') run.state = 'active';

      if (finished(run.state)) {
        for (const job of jobs.filter(pending)) await store.cancelInTransaction(client, job.id);
      }
      let slots = run.graph.concurrency - jobs.filter(pending).length;
      let approved = false;
      if (run.state === 'active') {
        for (const next of readySteps(run, jobs)) {
          if (!slots) break;
          if (next.approval) {
            if (action.kind !== 'approve' || action.name !== next.name) continue;
            if (action.revision !== run.revision || action.digest !== next.digest ||
                !last?.waiting.some((w: {digest: string}) => w.digest === next.digest)) {
              throw new Error('Stale or mismatched approval');
            }
            approved = true;
          }
          const jobId = randomUUID();
          await store.insertJob(client, jobId, {
            clientId: 'workflow:' + run.id, queue: 'default', type: next.type, payload: next.payload,
            priority: 0, availableAt: new Date(), maxAttempts: 3, timeoutMs: 30000,
            backoffBaseMs: 100, backoffCapMs: 2000,
          });
          await client.query('INSERT INTO workflow_steps(run_id,name,job_id) VALUES ($1,$2,$3)',
            [id, next.name, jobId]);
          slots--;
        }
      }
      if (action.kind === 'approve' && !approved) throw new Error('Step unavailable for approval');
      const updated = await read();
      const waiting = run.state === 'active' && slots > 0
        ? readySteps(run, updated).filter(s => s.approval) : [];
      const snapshot = { state: run.state, jobs: updated, waiting };
      if (fingerprint(last ?? null) !== fingerprint(snapshot)) {
        run.revision++;
        await client.query('UPDATE workflow_runs SET revision=$2,state=$3 WHERE id=$1',
          [id, run.revision, run.state]);
        await client.query('INSERT INTO workflow_events(run_id,revision,event,snapshot) VALUES ($1,$2,$3,$4)',
          [id, run.revision, action.kind === 'approve' ? 'approve:' + action.name : action.kind, snapshot]);
      }
      return { id, revision: run.revision, ...snapshot };
    });
  }
}
