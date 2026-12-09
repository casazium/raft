// A node:test reporter for scripts/mutate.ts: one JSON line per top-level test, with how it ended
// (pass, fail, or skip for a skipped or todo test), so the runner reads results by exact test name
// rather than by parsing human output.
import type { TestEvent } from 'node:test/reporters';

export default async function* report(source: AsyncIterable<TestEvent>): AsyncGenerator<string> {
  for await (const e of source) {
    if (e.type !== 'test:pass' && e.type !== 'test:fail') continue;
    if (e.data.nesting !== 0) continue;
    const skipped = e.data.skip !== undefined || e.data.todo !== undefined;
    const status = skipped ? 'skip' : e.type === 'test:pass' ? 'pass' : 'fail';
    yield `${JSON.stringify({ name: e.data.name, status })}\n`;
  }
}
