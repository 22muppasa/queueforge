import { Workflows } from './workflow.js';
import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import { createPool, migrate, type DatabasePool } from './db.js';
import type { SubmitJob } from './domain.js';
import { IdempotencyConflictError, QueueStore } from './store.js';

const connectionString = process.env.TEST_DATABASE_URL;
const integration = connectionString ? describe : describe.skip;

integration('QueueStore with PostgreSQL', () => {
  let pool: DatabasePool;
  let store: QueueStore;

  const input = (overrides: Partial<SubmitJob> = {}): SubmitJob => ({
    clientId: 'integration', queue: 'default', type: 'noop', payload: {}, priority: 0,
    availableAt: new Date(), maxAttempts: 3, timeoutMs: 10_000,
    backoffBaseMs: 1, backoffCapMs: 10,
    ...overrides,
  });

  beforeAll(async () => {
    pool = createPool(connectionString!, 30);
    await migrate(pool);
    store = new QueueStore(pool);
  });

  beforeEach(async () => {
    await pool.query('TRUNCATE workflow_events, workflow_steps, workflow_runs, job_redrives, demo_attempt_visits, demo_effects, dead_letters, job_events, job_attempts, idempotency_records, jobs, workers CASCADE');
  });

  afterAll(async () => pool?.end());

  it('deduplicates concurrent identical submissions and rejects key reuse with different intent', async () => {
    const submissions = await Promise.all(Array.from({ length: 20 }, () => store.submit(input({ idempotencyKey: 'same-key' }))));
    expect(new Set(submissions.map((item) => item.job.id)).size).toBe(1);
    expect(submissions.filter((item) => !item.replayed)).toHaveLength(1);
    await expect(store.submit(input({ idempotencyKey: 'same-key', payload: { changed: true } }))).rejects.toBeInstanceOf(IdempotencyConflictError);
  });

  it('lets concurrent consumers claim each ready job at most once per generation', async () => {
    await Promise.all(Array.from({ length: 100 }, (_, index) => store.submit(input({ payload: { index } }))));
    const workerIds = Array.from({ length: 10 }, () => randomUUID());
    const batches = await Promise.all(workerIds.map((workerId) => store.claim(workerId, ['default'], 20, 10_000)));
    const claimed = batches.flat();
    expect(claimed).toHaveLength(100);
    expect(new Set(claimed.map((job) => job.id)).size).toBe(100);
    const openAttempts = await pool.query('SELECT count(*)::int AS count FROM job_attempts WHERE outcome IS NULL');
    expect(openAttempts.rows[0].count).toBe(100);
  });

  it('fences stale workers after lease expiry and permits the replacement to settle', async () => {
    const submitted = await store.submit(input());
    const workerA = randomUUID();
    const workerB = randomUUID();
    const first = (await store.claim(workerA, ['default'], 1, 5_000))[0]!;
    await pool.query(`UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 millisecond' WHERE id = $1`, [submitted.job.id]);
    expect(await store.reapExpired()).toBe(1);
    await pool.query(`UPDATE jobs SET available_at = clock_timestamp() WHERE id = $1`, [submitted.job.id]);
    const second = (await store.claim(workerB, ['default'], 1, 5_000))[0]!;
    expect(second.lease_generation).not.toBe(first.lease_generation);
    expect(await store.succeed(first, { stale: true })).toBe(false);
    expect(await store.succeed(second, { winner: true })).toBe(true);
    const job = await store.getJob(submitted.job.id);
    expect(job?.status).toBe('succeeded');
    expect(job?.result).toEqual({ winner: true });
  });

  it('moves a poison job to the DLQ after bounded attempts', async () => {
    const submitted = await store.submit(input({ maxAttempts: 2 }));
    for (let attempt = 1; attempt <= 2; attempt += 1) {
      await pool.query(`UPDATE jobs SET available_at = clock_timestamp() WHERE id = $1`, [submitted.job.id]);
      const job = (await store.claim(randomUUID(), ['default'], 1, 5_000))[0]!;
      expect(await store.fail(job, 'retryable_failure', 'PlannedFailure', 'expected')).toBe(true);
    }
    expect((await store.getJob(submitted.job.id))?.status).toBe('dead_lettered');
    expect(await store.listDeadLetters()).toHaveLength(1);
    const attempts = await store.listAttempts(submitted.job.id);
    expect(attempts).toHaveLength(2);
    expect(attempts[1].outcome).toBe('retryable_failure');
  });

  it('cancels ready jobs immediately and running jobs cooperatively', async () => {
    const ready = await store.submit(input());
    expect((await store.cancel(ready.job.id)).outcome).toBe('cancelled');
    const running = await store.submit(input());
    const claimed = (await store.claim(randomUUID(), ['default'], 1, 5_000))[0]!;
    expect((await store.cancel(running.job.id)).outcome).toBe('requested');
    expect((await store.heartbeat(claimed, 5_000)).cancelRequested).toBe(true);
    expect(await store.cancelOwned(claimed)).toBe(true);
    expect((await store.getJob(running.job.id))?.status).toBe('cancelled');
  });

  const step = (name: string, ...needs: string[]) => ({ name, needs, task: { type: 'noop' } });
  const plan = { version: 1, concurrency: 1, steps: [
    step('a'), step('b'), { ...step('c', 'a', 'b'), approval: true },
  ] };
  async function settle(success = true) {
    const [job] = await store.claim(randomUUID(), ['default'], 1, 5000);
    if (success) await store.succeed(job!, { ok: true });
    else await store.fail(job!, 'permanent_failure', 'Test', 'expected');
  }

  it('serializes concurrent starts, bounds parallelism and rejects changed intent', async () => {
    const flows = new Workflows(pool);
    const id = randomUUID();
    await Promise.all(Array.from({ length: 8 }, () => flows.start(plan, id)));
    expect((await flows.history(id))).toHaveLength(1);
    expect((await flows.advance(id)).jobs).toHaveLength(1);
    await expect(flows.start({ ...plan, concurrency: 2 }, id)).rejects.toThrow('already used');
    await settle();
    await Promise.all(Array.from({ length: 8 }, () => new Workflows(pool).advance(id)));
    expect((await pool.query('SELECT id FROM jobs')).rows).toHaveLength(2);
  });

  it('survives coordinator replacement and binds approval to input and revision', async () => {
    const { id } = await new Workflows(pool).start(plan);
    await settle();
    const flows = new Workflows(pool);
    expect((await flows.advance(id)).waiting).toHaveLength(0);
    await settle();
    const waiting = await flows.advance(id);
    const approve = { kind: 'approve' as const, name: 'c', revision: waiting.revision, digest: waiting.waiting[0].digest };
    await expect(flows.advance(id, { ...approve, digest: 'wrong' })).rejects.toThrow('mismatched');
    await flows.advance(id, { kind: 'pause' });
    await expect(flows.advance(id, approve)).rejects.toThrow('unavailable');
    const resumed = await flows.advance(id, { kind: 'resume' });
    await expect(flows.advance(id, approve)).rejects.toThrow('Stale');
    const results = await Promise.allSettled([1, 2].map(() =>
      flows.advance(id, { ...approve, revision: resumed.revision })));
    expect(results.filter(r => r.status === 'fulfilled')).toHaveLength(1);
    await settle();
    expect((await flows.advance(id)).state).toBe('succeeded');
    const events = await flows.history(id);
    expect(events.filter(e => e.event === 'approve:c')).toHaveLength(1);
    expect(events.at(-1).snapshot.jobs).toHaveLength(3);
  });

  it('fails closed and cancels queued siblings on a dead letter', async () => {
    const flows = new Workflows(pool);
    const { id } = await flows.start({ ...plan, concurrency: 2 });
    await settle(false);
    const run = await flows.advance(id);
    expect(run.state).toBe('failed');
    expect(run.jobs.map((j: { status: string }) => j.status).sort()).toEqual(['cancelled', 'dead_lettered']);
  });

  it('stops dispatch on pause and propagates cancellation to a running child', async () => {
    const flows = new Workflows(pool);
    const { id } = await flows.start(plan);
    await flows.advance(id, { kind: 'pause' });
    await settle();
    expect((await flows.advance(id)).jobs).toHaveLength(1);
    await flows.advance(id, { kind: 'resume' });
    const [job] = await store.claim(randomUUID(), ['default'], 1, 5000);
    expect((await flows.advance(id, { kind: 'cancel' })).state).toBe('cancelled');
    expect((await store.heartbeat(job!, 5000)).cancelRequested).toBe(true);
    expect(await store.succeed(job!, {})).toBe(false);
    await store.cancelOwned(job!);
    expect((await flows.advance(id)).jobs).toHaveLength(2);
  });
});
