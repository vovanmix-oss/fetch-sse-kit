import assert from 'node:assert/strict';
import { createRequire } from 'node:module';
import { test } from 'vitest';
import { SseParser, fetchEventSource } from '../src/index.js';

test('SseParser preserves CRLF state across empty intermediate chunks and discards unterminated EOF frames per WHATWG spec', () => {
  const events: Array<{ event: string; data: string }> = [];
  const p = new SseParser({ onEvent: (e) => events.push({ event: e.event, data: e.data }) });
  p.feed('data: hello\r');
  p.feed(new Uint8Array(0));
  p.feed('\n\r');
  p.feed(new Uint8Array(0));
  p.feed('\n');
  assert.deepEqual(events, [{ event: 'message', data: 'hello' }]);

  p.feed('data: partial-truncated');
  p.flush();
  assert.equal(events.length, 1);
});

test('fetchEventSource awaits async onerror and retries by default when undefined is returned', async () => {
  let calls = 0;
  const received: string[] = [];
  await fetchEventSource('http://localhost/sse', {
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
  const cjs = req('../dist/index.cjs');
  assert.equal(typeof cjs.streamSse, 'function');
  assert.equal(typeof cjs.fetchEventSource, 'function');
  assert.equal(typeof cjs.SseParser, 'function');
});
