import assert from 'node:assert/strict';
import test from 'node:test';
import { EventStreamContentType, SseHttpError, fetchEventSource, streamSse, type SseMessage } from '../src/index.js';

function makeByteStream(chunks: string[]): ReadableStream<Uint8Array> {
  const enc = new TextEncoder();
  let idx = 0;
  return new ReadableStream<Uint8Array>({
    pull(controller) {
      if (idx < chunks.length) {
        controller.enqueue(enc.encode(chunks[idx++]!));
      } else {
        controller.close();
      }
    },
  });
}

test('streamSse handles POST jsonBody, multi-chunk UTF-8/CRLF splits, Mcp-Session-Id, and Last-Event-ID reconnect', async () => {
  const calls: { headers: Record<string, string>; body: string }[] = [];
  let callNum = 0;

  const mockFetch: typeof globalThis.fetch = async (_url, init) => {
    callNum++;
    const h = new Headers(init?.headers);
    const hdrObj: Record<string, string> = {};
    h.forEach((v, k) => {
      hdrObj[k] = v;
    });
    calls.push({ headers: hdrObj, body: String(init?.body ?? '') });

    if (callNum === 1) {
      // Simulate transient 503 on first try
      return new Response(JSON.stringify({ error: 'overloaded' }), {
        status: 503,
        headers: { 'content-type': 'application/json', 'retry-after': '0.01' },
      });
    }
    if (callNum === 2) {
      // Split BOM, CRLF, multi-line data, id, and network drop mid-stream
      const enc = new TextEncoder();
      let step = 0;
      const body = new ReadableStream<Uint8Array>({
        pull(ctrl) {
          step++;
          if (step === 1) ctrl.enqueue(enc.encode('\uFEFF: heartbeat\r\nid: evt-1\r\nevent: delta\r\ndata: line1\r'));
          else if (step === 2) ctrl.enqueue(enc.encode('\ndata: line2\r\n\r\n'));
          else ctrl.error(new Error('socket reset'));
        },
      });
      return new Response(body, {
        status: 200,
        headers: { 'content-type': `${EventStreamContentType}; charset=utf-8`, 'mcp-session-id': 'mcp-sess-42' },
      });
    }
    // Call 3: Reconnects automatically with Last-Event-ID: evt-1 and Mcp-Session-Id: mcp-sess-42!
    return new Response(makeByteStream(['id: evt-2\ndata: final\n\n']), {
      status: 200,
      headers: { 'content-type': EventStreamContentType },
    });
  };

  let capturedSession = '';
  const events: SseMessage[] = [];
  for await (const ev of streamSse('https://api.example.com/mcp', {
    fetch: mockFetch,
    jsonBody: { jsonrpc: '2.0', method: 'tools/call', id: 1 },
    initialRetryMs: 10,
    jitterRatio: 0,
    maxRetries: 3,
    onSessionId: (s) => {
      capturedSession = s;
    },
  })) {
    events.push(ev);
  }

  assert.equal(capturedSession, 'mcp-sess-42');
  assert.equal(events.length, 2);
  assert.deepEqual(events[0], { event: 'delta', data: 'line1\nline2', id: 'evt-1' });
  assert.deepEqual(events[1], { event: 'message', data: 'final', id: 'evt-2' });
  assert.equal(calls[2]?.headers['last-event-id'], 'evt-1');
  assert.equal(calls[2]?.headers['mcp-session-id'], 'mcp-sess-42');
});

test('AbortController cancels underlying ReadableStream reader immediately without hanging (#24/#84) and drop-in fetchEventSource works', async () => {
  let readerCancelled = false;
  const ac = new AbortController();

  const hangingFetch: typeof globalThis.fetch = async () => {
    const enc = new TextEncoder();
    const stream = new ReadableStream<Uint8Array>({
      start(ctrl) {
        ctrl.enqueue(enc.encode('data: first\n\n'));
      },
      cancel() {
        readerCancelled = true;
      },
    });
    return new Response(stream, { status: 200, headers: { 'content-type': EventStreamContentType } });
  };

  const received: string[] = [];
  await fetchEventSource('https://api.example.com/sse', {
    fetch: hangingFetch,
    signal: ac.signal,
    openWhenHidden: true, // Safe in Node without `document` (#20)
    onmessage(ev) {
      received.push(ev.data);
      ac.abort();
    },
  });

  assert.deepEqual(received, ['first']);
  assert.equal(readerCancelled, true);

  // Verify non-retryable 401 surfaces structured JSON body in SseHttpError
  await assert.rejects(
    async () => {
      for await (const _ of streamSse('https://api.example.com/auth', {
        fetch: async () =>
          new Response(JSON.stringify({ code: 'invalid_token' }), {
            status: 401,
            statusText: 'Unauthorized',
            headers: { 'content-type': 'application/json' },
          }),
      })) {
        // unreachable
      }
    },
    (err: unknown) => err instanceof SseHttpError && err.status === 401 && (err.body as { code: string }).code === 'invalid_token',
  );
});

import { SseParser } from '../src/index.js';

test('SseParser preserves CRLF state across empty intermediate chunks and discards unterminated EOF frames per WHATWG spec', () => {
  const events: Array<{ event: string; data: string }> = [];
  const p = new SseParser({ onEvent: (e) => events.push({ event: e.event, data: e.data }) });
  p.feed('data: hello\r');
  p.feed(new Uint8Array(0)); // empty TCP packet between \r and \n
  p.feed('\n\r');
  p.feed(new Uint8Array(0));
  p.feed('\n');
  assert.deepEqual(events, [{ event: 'message', data: 'hello' }]);

  // Unterminated frame without blank line at EOF must be discarded on flush()
  p.feed('data: partial-truncated');
  p.flush();
  assert.equal(events.length, 1);
});
