import assert from 'node:assert/strict';
import http from 'node:http';
import { performance } from 'node:perf_hooks';
import {
  EventStreamContentType,
  SseHttpError,
  SseParser,
  computeBackoff,
  fetchEventSource,
  streamSse,
} from '../dist/index.js';
import { runCli } from '../dist/cli.js';

const enc = new TextEncoder();
let passed = 0;

function check(name, fn) {
  return Promise.resolve()
    .then(fn)
    .then(() => {
      passed += 1;
    })
    .catch((err) => {
      console.error(`FAIL [${name}]:`, err);
      process.exit(1);
    });
}

function parseAll(chunks) {
  const events = [];
  const comments = [];
  const retries = [];
  const p = new SseParser({
    onEvent: (e) => events.push(e),
    onComment: (c) => comments.push(c),
    onRetry: (r) => retries.push(r),
  });
  for (const c of chunks) p.feed(c);
  p.flush();
  return { events, comments, retries, lastId: p.getLastEventId() };
}

const t0 = performance.now();

await check('01-openai-chat-completions-done', () => {
  const { events } = parseAll([
    'data: {"id":"chatcmpl-1","choices":[{"delta":{"content":"Hel"}}]}\n\n',
    'data: {"id":"chatcmpl-1","choices":[{"delta":{"content":"lo"}}]}\n\n',
    'data: [DONE]\n\n',
  ]);
  assert.equal(events.length, 3);
  assert.equal(events[2].data, '[DONE]');
});

await check('02-anthropic-messages-named-events', () => {
  const { events } = parseAll([
    'event: message_start\ndata: {"type":"message_start"}\n\n',
    'event: content_block_delta\ndata: {"delta":{"text":"Hi"}}\n\n',
    'event: ping\ndata: {"type":"ping"}\n\n',
    'event: message_stop\ndata: {"type":"message_stop"}\n\n',
  ]);
  assert.deepEqual(
    events.map((e) => e.event),
    ['message_start', 'content_block_delta', 'ping', 'message_stop'],
  );
});

await check('03-gemini-crlf-streaming', () => {
  const { events } = parseAll(['data: {"candidates":[{"content":{"parts":[{"text":"A"}]}}]}\r\n\r\n']);
  assert.equal(events.length, 1);
});

await check('04-standalone-cr-legacy-proxy-split-chunks', () => {
  const { events } = parseAll(['event: tick\rdata: 1', '\r\r', 'data: 2\r', '\r']);
  assert.equal(events.length, 2);
  assert.equal(events[0].event, 'tick');
  assert.equal(events[1].event, 'message');
});

await check('05-1byte-split-4byte-rocket-emoji', () => {
  const raw = enc.encode('id: 🚀-1\ndata: Hello 🌍👨‍👩‍👧‍👦!\n\n');
  const slices = Array.from(raw, (_, i) => raw.subarray(i, i + 1));
  const { events } = parseAll(slices);
  assert.deepEqual(events, [{ event: 'message', data: 'Hello 🌍👨‍👩‍👧‍👦!', id: '🚀-1' }]);
});

await check('06-split-utf8-bom-across-3-packets', () => {
  const raw = enc.encode('\uFEFFdata: after-bom\n\n');
  const { events } = parseAll([raw.subarray(0, 1), raw.subarray(1, 2), raw.subarray(2)]);
  assert.deepEqual(events, [{ event: 'message', data: 'after-bom', id: '' }]);
});

await check('07-double-bom-strips-only-first-per-whatwg', () => {
  const { events } = parseAll([enc.encode('\uFEFF\uFEFFdata: ignored\n\ndata: kept\n\n')]);
  assert.deepEqual(events, [{ event: 'message', data: 'kept', id: '' }]);
});

await check('08-multiline-data-concatenation', () => {
  const { events } = parseAll(['data: line-1\ndata:line-2\ndata:  line-3\ndata\n\n']);
  assert.equal(events[0].data, 'line-1\nline-2\n line-3\n');
});

await check('09-null-byte-in-id-ignored-per-whatwg', () => {
  const { events } = parseAll(['id: good-1\ndata: a\n\nid: bad\0id\ndata: b\n\n']);
  assert.equal(events[0].id, 'good-1');
  assert.equal(events[1].id, 'good-1');
});

await check('10-empty-id-resets-last-event-id', () => {
  const { events } = parseAll(['id: 55\ndata: a\n\nid:\ndata: b\n\nid\ndata: c\n\n']);
  assert.equal(events[0].id, '55');
  assert.equal(events[1].id, '');
  assert.equal(events[2].id, '');
});

await check('11-comments-and-keepalive-colons', () => {
  const { comments, events } = parseAll([': keepalive\n:  spaced\n:\ndata: ok\n\n']);
  assert.deepEqual(comments, ['keepalive', ' spaced', '']);
  assert.equal(events.length, 1);
});

await check('12-retry-valid-and-invalid-values', () => {
  const { retries, events } = parseAll([
    'retry: 1500\ndata: a\n\n',
    'retry: -10\nretry: 1.5\nretry: 1e3\nretry: abc\ndata: b\n\n',
    'retry: 0\n\n',
  ]);
  assert.deepEqual(retries, [1500, 0]);
  assert.equal(events[0].retry, 1500);
  assert.equal(events[1].retry, undefined);
});

await check('13-unknown-fields-ignored', () => {
  const { events } = parseAll(['foo: bar\nEvent: wrong-case\ndata: payload\n\n']);
  assert.deepEqual(events, [{ event: 'message', data: 'payload', id: '' }]);
});

await check('14-event-only-without-data-does-not-dispatch-or-leak-event-type', () => {
  const { events } = parseAll(['event: custom\n\ndata: next\n\n']);
  assert.deepEqual(events, [{ event: 'message', data: 'next', id: '' }]);
});

await check('15-unterminated-eof-frame-discarded-without-id-corruption', () => {
  const { events, lastId } = parseAll(['id: stable-1\ndata: full\n\nid: trunc-99\ndata: half']);
  assert.equal(events.length, 1);
  assert.equal(lastId, 'stable-1');
});

await check('16-crlf-split-across-zero-length-chunks', () => {
  const { events } = parseAll(['data: x\r', new Uint8Array(0), '\n\r', '', '\n']);
  assert.equal(events.length, 1);
});

await check('17-512kb-single-event-o-n-throughput', () => {
  const chunks = ['data: '];
  const block = enc.encode('x'.repeat(1024));
  for (let i = 0; i < 512; i++) chunks.push(block);
  chunks.push('\n\n');
  const { events } = parseAll(chunks);
  assert.equal(events[0].data.length, 512 * 1024);
});

await check('18-mcp-jsonrpc-batch-notification-sse', () => {
  const { events } = parseAll([
    'event: message\nid: mcp-1\ndata: {"jsonrpc":"2.0","method":"notifications/progress","params":{"progress":50}}\n\n',
  ]);
  assert.equal(JSON.parse(events[0].data).params.progress, 50);
});

await check('19-invalid-utf8-continuation-bytes-recover-via-ufffd', () => {
  const { events } = parseAll([Uint8Array.from([0x64, 0x61, 0x74, 0x61, 0x3a, 0x20, 0xff, 0x0a, 0x0a])]);
  assert.equal(events[0].data, '\uFFFD');
});

await check('20-compute-backoff-extreme-bounds', () => {
  assert.equal(computeBackoff(100, undefined, { initialRetryMs: 500, maxRetryMs: 5000, jitterRatio: 0 }), 5000);
  assert.equal(computeBackoff(Number.NaN, -50, { maxRetryMs: -10, jitterRatio: 5 }), 0);
});

const server = http.createServer((req, res) => {
  const u = new URL(req.url, 'http://127.0.0.1');
  switch (u.pathname) {
    case '/mcp-202':
      res.writeHead(202).end();
      break;
    case '/mcp-204':
      res.writeHead(204).end();
      break;
    case '/mcp-json':
      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8', 'Mcp-Session-Id': 's-json' });
      res.end(JSON.stringify({ jsonrpc: '2.0', id: 7, result: { ok: true } }));
      break;
    case '/spoof-ct':
      res.writeHead(200, { 'Content-Type': 'text/html; magic=text/event-stream' });
      res.end('<html>not sse</html>');
      break;
    case '/problem-json':
      res.writeHead(400, { 'Content-Type': 'application/problem+json' });
      res.end(JSON.stringify({ title: 'Bad Request', detail: 'invalid model' }));
      break;
    case '/cli-ok':
      res.writeHead(200, { 'Content-Type': 'text/event-stream' });
      res.end('id: c1\nevent: update\ndata: {"v":1}\n\nid: c2\nevent: update\ndata: {"v":2}\n\n');
      break;
    default:
      res.writeHead(404).end('not found');
  }
});

await new Promise((r) => server.listen(0, '127.0.0.1', r));
const base = `http://127.0.0.1:${server.address().port}`;

try {
  await check('21-live-mcp-202-accepted', async () => {
    const out = [];
    for await (const e of streamSse(`${base}/mcp-202`, { jsonBody: { jsonrpc: '2.0', method: 'initialized' } })) {
      out.push(e);
    }
    assert.equal(out.length, 0);
  });

  await check('22-live-mcp-204-no-content', async () => {
    const out = [];
    for await (const e of streamSse(`${base}/mcp-204`, { method: 'DELETE' })) out.push(e);
    assert.equal(out.length, 0);
  });

  await check('23-live-mcp-dual-mode-allow-json', async () => {
    let sid = '';
    const out = [];
    for await (const e of streamSse(`${base}/mcp-json`, {
      jsonBody: { jsonrpc: '2.0', id: 7, method: 'ping' },
      allowJsonResponse: true,
      onSessionId: (s) => {
        sid = s;
      },
    })) {
      out.push(e);
    }
    assert.equal(sid, 's-json');
    assert.equal(out[0].event, 'json');
    assert.equal(JSON.parse(out[0].data).result.ok, true);
  });

  await check('24-live-spoofed-content-type-rejected', async () => {
    await assert.rejects(
      async () => {
        for await (const _ of streamSse(`${base}/spoof-ct`)) {
          // none
        }
      },
      (e) => e instanceof SseHttpError && e.status === 200,
    );
  });

  await check('25-live-rfc9457-problem-json-error-parsed', async () => {
    await assert.rejects(
      async () => {
        for await (const _ of streamSse(`${base}/problem-json`)) {
          // none
        }
      },
      (e) => e instanceof SseHttpError && e.status === 400 && e.body.title === 'Bad Request',
    );
  });

  await check('26-dynamic-async-bearer-token-refresh-on-reconnect', async () => {
    let tokenSeq = 0;
    const authSeen = [];
    const out = [];
    for await (const e of streamSse('https://mock.local/sse', {
      headers: async () => ({ Authorization: `Bearer tok-${++tokenSeq}` }),
      reconnectOnClose: true,
      maxRetries: 1,
      initialRetryMs: 1,
      jitterRatio: 0,
      fetch: async (_u, init) => {
        authSeen.push(new Headers(init?.headers).get('authorization'));
        const payload = tokenSeq === 1 ? 'id: 1\ndata: a\n\n' : 'id: 2\ndata: b\n\n';
        return new Response(payload, { status: 200, headers: { 'content-type': EventStreamContentType } });
      },
    })) {
      out.push(e.data);
      if (out.length === 2) break;
    }
    assert.deepEqual(authSeen, ['Bearer tok-1', 'Bearer tok-2']);
  });

  await check('27-retry-after-integer-seconds-429', async () => {
    let tries = 0;
    const out = [];
    for await (const e of streamSse('https://mock.local/sse', {
      reconnectOnClose: false,
      maxRetries: 1,
      fetch: async () => {
        tries += 1;
        if (tries === 1) return new Response('', { status: 429, headers: { 'retry-after': '0' } });
        return new Response('data: ok\n\n', { status: 200, headers: { 'content-type': EventStreamContentType } });
      },
    })) {
      out.push(e.data);
    }
    assert.deepEqual(out, ['ok']);
  });

  await check('28-retry-after-past-http-date-immediate', async () => {
    let tries = 0;
    const out = [];
    for await (const e of streamSse('https://mock.local/sse', {
      reconnectOnClose: false,
      maxRetries: 1,
      fetch: async () => {
        tries += 1;
        if (tries === 1) {
          return new Response('', { status: 503, headers: { 'retry-after': 'Wed, 21 Oct 2015 07:28:00 GMT' } });
        }
        return new Response('data: ok\n\n', { status: 200, headers: { 'content-type': EventStreamContentType } });
      },
    })) {
      out.push(e.data);
    }
    assert.deepEqual(out, ['ok']);
  });

  await check('29-retry-after-malformed-hex-falls-back-to-jittered-backoff', async () => {
    let tries = 0;
    const out = [];
    for await (const e of streamSse('https://mock.local/sse', {
      reconnectOnClose: false,
      maxRetries: 1,
      initialRetryMs: 1,
      jitterRatio: 0,
      fetch: async () => {
        tries += 1;
        if (tries === 1) return new Response('', { status: 502, headers: { 'retry-after': '0x10' } });
        return new Response('data: ok\n\n', { status: 200, headers: { 'content-type': EventStreamContentType } });
      },
    })) {
      out.push(e.data);
    }
    assert.deepEqual(out, ['ok']);
  });

  await check('30-pre-aborted-signal-rejects-immediately', async () => {
    const ac = new AbortController();
    ac.abort(new Error('already-cancelled'));
    await assert.rejects(async () => {
      for await (const _ of streamSse(`${base}/cli-ok`, { signal: ac.signal })) {
        // none
      }
    }, /already-cancelled/);
  });

  await check('31-break-out-of-generator-cancels-reader-without-leak', async () => {
    let cancelled = false;
    for await (const ev of streamSse('https://mock.local/sse', {
      fetch: async () =>
        new Response(
          new ReadableStream({
            start(c) {
              c.enqueue(enc.encode('data: 1\n\ndata: 2\n\n'));
            },
            cancel() {
              cancelled = true;
            },
          }),
          { status: 200, headers: { 'content-type': EventStreamContentType } },
        ),
    })) {
      assert.equal(ev.data, '1');
      break;
    }
    assert.equal(cancelled, true);
  });

  await check('32-fetchEventSource-onerror-null-stops-cleanly', async () => {
    let calls = 0;
    await fetchEventSource('https://mock.local/sse', {
      fetch: async () => {
        calls += 1;
        return new Response('boom', { status: 500 });
      },
      onerror: () => null,
    });
    assert.equal(calls, 1);
  });

  await check('33-fetchEventSource-onerror-negative-stops-cleanly', async () => {
    let calls = 0;
    await fetchEventSource('https://mock.local/sse', {
      fetch: async () => {
        calls += 1;
        return new Response('boom', { status: 500 });
      },
      onerror: () => -1,
    });
    assert.equal(calls, 1);
  });

  await check('34-fetchEventSource-onerror-rethrow-rejects', async () => {
    await assert.rejects(
      () =>
        fetchEventSource('https://mock.local/sse', {
          fetch: async () => new Response('unauthorized', { status: 401 }),
          onerror: (err) => {
            throw err;
          },
        }),
      (e) => e instanceof SseHttpError && e.status === 401,
    );
  });

  await check('35-oversized-error-body-capped-at-64kb', async () => {
    await assert.rejects(
      async () => {
        for await (const _ of streamSse('https://mock.local/huge', {
          maxRetries: 0,
          fetch: async () =>
            new Response('E'.repeat(200_000), { status: 500, headers: { 'content-type': 'text/plain' } }),
        })) {
          // none
        }
      },
      (e) => e instanceof SseHttpError && typeof e.body === 'string' && e.body.length === 65_536,
    );
  });

  await check('36-server-retry-frame-honored-on-reconnect', async () => {
    let calls = 0;
    const out = [];
    for await (const e of streamSse('https://mock.local/sse', {
      reconnectOnClose: true,
      maxRetries: 1,
      initialRetryMs: 5000,
      jitterRatio: 0,
      fetch: async () => {
        calls += 1;
        if (calls === 1) {
          return new Response('retry: 2\ndata: first\n\n', {
            status: 200,
            headers: { 'content-type': EventStreamContentType },
          });
        }
        return new Response('data: second\n\n', { status: 200, headers: { 'content-type': EventStreamContentType } });
      },
    })) {
      out.push(e.data);
      if (out.length === 2) break;
    }
    assert.deepEqual(out, ['first', 'second']);
  });

  await check('37-cli-live-json-envelope-exit-0', async () => {
    let out = '';
    const code = await runCli([`${base}/cli-ok`, '--json'], {
      stdout: (s) => {
        out += s;
      },
      stderr: () => {},
    });
    assert.equal(code, 0);
    const parsed = JSON.parse(out);
    assert.equal(parsed.count, 2);
    assert.equal(parsed.lastEventId, 'c2');
  });

  await check('38-cli-live-404-json-error-exit-1', async () => {
    let out = '';
    const code = await runCli([`${base}/missing`, '--max-retries', '0', '--json'], {
      stdout: (s) => {
        out += s;
      },
      stderr: () => {},
    });
    assert.equal(code, 1);
    const parsed = JSON.parse(out);
    assert.equal(parsed.ok, false);
    assert.equal(parsed.status, 404);
  });
} finally {
  server.close();
}

const ms = (performance.now() - t0).toFixed(1);
console.log(`fetch-sse-kit verify:wild OK — ${passed}/38 wild SSE, MCP Streamable-HTTP & CLI scenarios passed in ${ms} ms`);
