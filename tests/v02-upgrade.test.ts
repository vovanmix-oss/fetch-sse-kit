
import test from 'node:test';
import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { fetchEventSource as fesCheck } from '../src/index.js';

test('fetchEventSource awaits async onerror and retries by default when undefined is returned', async () => {
  let calls = 0;
  const received: string[] = [];
  await fesCheck('http://localhost/sse', {
    defaultRetryIntervalMs: 5,
    fetch: async () => {
      calls++;
      if (calls === 1) {
        throw new Error('transient network failure');
      }
      const body = new ReadableStream({
        start(c) {
          c.enqueue(new TextEncoder().encode('data: recovered\n\n'));
          c.close();
        },
      });
      return new Response(body, { status: 200, headers: { 'content-type': 'text/event-stream' } });
    },
    onmessage: (ev) => received.push(ev.data),
    onerror: async () => {
      await new Promise((r) => setTimeout(r, 2));
      return undefined;
    },
  });
  assert.equal(calls, 2);
  assert.deepEqual(received, ['recovered']);
});

test('CommonJS require("./dist/index.cjs") loads cleanly', () => {
  const req = createRequire(import.meta.url);
  const cjs = req('../../dist/index.cjs');
  assert.equal(typeof cjs.streamSse, 'function');
  assert.equal(typeof cjs.fetchEventSource, 'function');
});
