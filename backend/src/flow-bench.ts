import { loadConfig } from './config.js';
import { createPool, migrate } from './db.js';
import { Workflows } from './workflow.js';
import { sleep } from './util.js';

const count = Number(process.argv[2] ?? 100);
if (!Number.isInteger(count) || count < 1 || count > 1000) throw new Error('Use 1–1000 runs');
const pool = createPool(loadConfig().databaseUrl, 12);
const flow = new Workflows(pool);
const plan = { version: 1, steps: [
  { name: 'left', task: { type: 'markdown_stats', text: '# Heading\nFirst document' } },
  { name: 'right', task: { type: 'markdown_stats', text: 'Second document' } },
  { name: 'join', needs: ['left', 'right'], task: { type: 'workflow_report' } },
] };
try {
  await migrate(pool);
  const times: number[] = [];
  let next = 0;
  async function lane() {
    while (next++ < count) {
      const start = performance.now();
      let run = await flow.start(plan);
      while (run.state === 'active') {
        if (performance.now() - start > 30000) throw new Error('Timeout. Check the worker');
        await sleep(25);
        run = await flow.advance(run.id);
      }
      const report = run.jobs.find((job: { name: string }) => job.name === 'join')?.result;
      if (run.state !== 'succeeded' || run.jobs.length !== 3 ||
          report?.total_words !== 6 || report?.without_headings?.join() !== 'right') {
        throw new Error('Unexpected report for ' + run.id);
      }
      times.push(performance.now() - start);
    }
  }
  const start = performance.now();
  await Promise.all(Array.from({ length: 8 }, lane));
  const elapsed = performance.now() - start;
  times.sort((a, b) => a - b);
  const percentile = (p: number) => times[Math.ceil(count * p) - 1];
  console.log(JSON.stringify({ runs: times.length, jobs: times.length * 3, elapsed_ms: elapsed,
    runs_per_second: count * 1000 / elapsed, p50_ms: percentile(.5), p95_ms: percentile(.95) }));
} finally {
  await pool.end();
}
