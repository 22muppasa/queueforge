import { expect, it } from 'vitest';
import { validateGraph } from './workflow.js';

const node = (name: string, ...needs: string[]) => ({ name, needs, task: { type: 'noop' } });
it.each([
  [node('a'), node('a')],
  [node('a', 'b'), node('b', 'a')],
  [node('a', 'missing')],
  [node('a'), node('b', 'a', 'a')],
  [{ name: 'tool', task: { type: 'shell' } }],
  [{ name: 'report', task: { type: 'workflow_report' } }],
])('rejects invalid graphs %j', (...steps) => {
  expect(() => validateGraph({ version: 1, steps })).toThrow();
});
it('accepts dependencies in arbitrary order', () => {
  expect(validateGraph({ version: 1, steps: [node('b', 'a'), node('a')] }).steps).toHaveLength(2);
});
