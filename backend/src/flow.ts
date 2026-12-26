import { readFile } from 'node:fs/promises';
import { loadConfig } from './config.js';
import { createPool, migrate } from './db.js';
import { Workflows } from './workflow.js';
import { sleep } from './util.js';

const [cmd, id, ...args] = process.argv.slice(2);
const pool = createPool(loadConfig().databaseUrl, 4);
const flows = new Workflows(pool);
const print = (result: unknown) => console.log(JSON.stringify(result));

try {
  await migrate(pool);
  if (cmd === 'demo') {
    const steps = await Promise.all(['../README.md', '../SECURITY.md'].map(async (file, i) => ({
      name: i === 0 ? 'readme' : 'security',
      task: { type: 'markdown_stats', text: await readFile(file, 'utf8') },
    })));
    print(await flows.start({ version: 1, steps: [...steps, {
      name: 'report', needs: ['readme', 'security'], approval: true, task: { type: 'workflow_report' },
    }] }, id));
  } else if (cmd === 'start' && id) {
    print(await flows.start(JSON.parse(await readFile(id, 'utf8')), args[0]));
  } else if (cmd === 'history' && id) {
    for (const event of await flows.history(id)) print(event);
  } else if (cmd === 'watch' && id) {
    let seen = 0;
    for (;;) {
      const result = await flows.advance(id);
      if (seen !== result.revision) print(result);
      seen = result.revision;
      if (result.state !== 'active' || result.waiting.length) break;
      await sleep(200);
    }
  } else if (cmd === 'approve' && id && args.length === 3) {
    print(await flows.advance(id, { kind: 'approve', name: args[0]!, revision: Number(args[1]), digest: args[2]! }));
  } else if (id && (cmd === 'pause' || cmd === 'resume' || cmd === 'cancel' || cmd === 'tick')) {
    print(await flows.advance(id, { kind: cmd }));
  } else {
    throw new Error('Use demo [uuid], start file [uuid], watch|tick|history|pause|resume|cancel uuid, or approve uuid step revision digest');
  }
} finally {
  await pool.end();
}
