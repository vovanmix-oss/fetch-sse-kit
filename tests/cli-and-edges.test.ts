import assert from 'node:assert/strict';
import http from 'node:http';
import { performance } from 'node:perf_hooks';
import { describe, it } from 'vitest';
import { EventStreamContentType, SseHttpError, SseParser, fetchEventSource, streamSse } from '../src/index.js';
import { isDirectExecution, runCli } from '../src/cli.js';

describe('PR Review B regression suite & CLI contract', () => {
  it('terminates reconnectOnClose cleanly after maxRetries when server returns 200 and closes with 0 events', async () => {
    let hits = 0;
    const emptyFetch: typeof globalThis.fetch = async () => {
      hits += 1;
      const body = new ReadableStream<Uint8Array>({
        start(c) {
          c.close();
        },
      });
      return new Response(body, { status: 200, headers: { 'content-type': EventStreamContentType } });
    };

    const events = [];
    for await (const ev of streamSse('https://example.com/sse', {
      fetch: emptyFetch,
      reconnectOnClose: true,
      maxRetries: 3,
      initialRetryMs: 1,
      jitterRatio: 0,
    })) {
      events.push(ev);
    }
    assert.equal(events.length, 0);
    assert.equal(hits, 4);
  });

  it('terminates mid-stream errors after maxRetries when server returns 200 and immediately errors', async () => {
    let hits = 0;
    const errFetch: typeof globalThis.fetch = async () => {
      hits += 1;
      const body = new ReadableStream<Uint8Array>({
        pull(c) {
          c.error(new Error('immediate socket reset'));
        },
      });
      return new Response(body, { status: 200, headers: { 'content-type': EventStreamContentType } });
    };

    await assert.rejects(
      async () => {
        for await (const _ of streamSse('https://example.com/sse', {
          fetch: errFetch,
          maxRetries: 2,
          initialRetryMs: 1,
          jitterRatio: 0,
        })) {
          // none
        }
      },
      /immediate socket reset/,
    );
    assert.equal(hits, 3);
  });

  it('processes 1 MB chunked single-line payload in linear O(N) time without quadratic blowup', () => {
    const chunk = new TextEncoder().encode('a'.repeat(512));
    const runN = (n: number): number => {
      const events: string[] = [];
      const parser = new SseParser({ onEvent: (e) => events.push(e.data) });
      const t0 = performance.now();
      parser.feed('data: ');
      for (let i = 0; i < n; i++) parser.feed(chunk);
      parser.feed('\n\n');
      const dt = performance.now() - t0;
      assert.equal(events[0]?.length, n * 512);
      return dt;
    };
    runN(50);
    const t400 = Math.max(1, runN(400));
    const t1600 = runN(1600);
    assert.ok(
      t1600 < 1500 && t1600 / t400 < 9,
      `Expected linear scaling: t400=${t400.toFixed(1)}ms, t1600=${t1600.toFixed(1)}ms`,
    );
  });

  it('strips only a single leading UTF-8 BOM on Uint8Array inputs (matching WHATWG & eventsource-parser)', () => {
    const events: unknown[] = [];
    const parser = new SseParser({ onEvent: (e) => events.push(e) });
    parser.feed(new TextEncoder().encode('\uFEFF\uFEFFdata: should-be-ignored\n\ndata: valid\n\n'));
    parser.flush();
    assert.deepEqual(events, [{ event: 'message', data: 'valid', id: '' }]);
  });

  it('discards truncated unterminated id/retry lines at EOF without corrupting lastEventId', () => {
    const parser = new SseParser({ initialLastEventId: 'good-10', onEvent: () => {} });
    parser.feed('id: 999-trunc');
    parser.flush();
    assert.equal(parser.getLastEventId(), 'good-10');
  });

  it('clears caller-supplied last-event-id header after server sends empty id: reset', async () => {
    const seenLastIds: Array<string | null> = [];
    let call = 0;
    const mockFetch: typeof globalThis.fetch = async (_u, init) => {
      call += 1;
      const h = new Headers(init?.headers);
      seenLastIds.push(h.get('last-event-id'));
      const enc = new TextEncoder();
      if (call === 1) {
        return new Response(
          new ReadableStream({
            start(c) {
              c.enqueue(enc.encode('id:\n\n'));
              c.close();
            },
          }),
          { status: 200, headers: { 'content-type': EventStreamContentType } },
        );
      }
      return new Response(
        new ReadableStream({
          start(c) {
            c.enqueue(enc.encode('data: done\n\n'));
            c.close();
          },
        }),
        { status: 200, headers: { 'content-type': EventStreamContentType } },
      );
    };

    const got: string[] = [];
    for await (const ev of streamSse('https://example.com/sse', {
      fetch: mockFetch,
      headers: () => ({ 'last-event-id': 'stale-init' }),
      reconnectOnClose: true,
      initialRetryMs: 1,
      jitterRatio: 0,
      maxRetries: 2,
    })) {
      got.push(ev.data);
      break;
    }
    assert.deepEqual(got, ['done']);
    assert.deepEqual(seenLastIds, ['stale-init', null]);
  });

  it('preserves id:-only priming frames and rotated Mcp-Session-Id across fetchEventSource retries', async () => {
    const seen: Array<{ lastId: string | null; sid: string | null }> = [];
    let call = 0;
    const got: string[] = [];

    await fetchEventSource('https://example.com/mcp', {
      defaultRetryIntervalMs: 2,
      fetch: async (_u, init) => {
        call += 1;
        const h = new Headers(init?.headers);
        seen.push({ lastId: h.get('last-event-id'), sid: h.get('mcp-session-id') });
        const enc = new TextEncoder();
        if (call === 1) {
          let step = 0;
          const body = new ReadableStream<Uint8Array>({
            pull(c) {
              step += 1;
              if (step === 1) c.enqueue(enc.encode('id: prime-99\r\n\r\n'));
              else c.error(new Error('dropped after prime'));
            },
          });
          return new Response(body, {
            status: 200,
            headers: { 'content-type': EventStreamContentType, 'mcp-session-id': 'rot-1' },
          });
        }
        return new Response(
          new ReadableStream({
            start(c) {
              c.enqueue(enc.encode('id: 100\ndata: ok\n\n'));
              c.close();
            },
          }),
          { status: 200, headers: { 'content-type': EventStreamContentType } },
        );
      },
      onmessage: (ev) => got.push(ev.data),
      onerror: () => 2,
    });

    assert.deepEqual(got, ['ok']);
    assert.deepEqual(seen, [
      { lastId: null, sid: null },
      { lastId: 'prime-99', sid: 'rot-1' },
    ]);
  });

  it('cancels response.body when onResponse throws, on retryable 429, and clamps huge Retry-After to maxRetryMs', async () => {
    let cancelledOnResponseThrow = false;
    await assert.rejects(async () => {
      for await (const _ of streamSse('https://example.com/sse', {
        fetch: async () =>
          new Response(
            new ReadableStream({
              cancel() {
                cancelledOnResponseThrow = true;
              },
            }),
            { status: 200, headers: { 'content-type': EventStreamContentType } },
          ),
        onResponse: () => {
          throw new Error('custom auth gate failed');
        },
      })) {
        // unreachable
      }
    }, /custom auth gate failed/);
    assert.equal(cancelledOnResponseThrow, true);

    let retryBodyReads = 0;
    let retryBodyCancelled = false;
    let call = 0;
    const t0 = performance.now();
    const out: string[] = [];
    for await (const ev of streamSse('https://example.com/sse', {
      reconnectOnClose: false,
      maxRetries: 2,
      maxRetryMs: 15,
      fetch: async () => {
        call += 1;
        if (call === 1) {
          return new Response(
            new ReadableStream({
              pull(c) {
                retryBodyReads += 1;
                c.enqueue(new TextEncoder().encode('x'.repeat(4096)));
              },
              cancel() {
                retryBodyCancelled = true;
              },
            }),
            {
              status: 429,
              headers: { 'content-type': 'text/plain', 'retry-after': '9999999' },
            },
          );
        }
        if (call === 2) {
          const futureDate = new Date(Date.now() + 5000).toUTCString();
          return new Response('busy', {
            status: 503,
            headers: { 'retry-after': futureDate },
          });
        }
        return new Response(
          new ReadableStream({
            start(c) {
              c.enqueue(new TextEncoder().encode('data: recovered\n\n'));
              c.close();
            },
          }),
          { status: 200, headers: { 'content-type': EventStreamContentType } },
        );
      },
    })) {
      out.push(ev.data);
    }
    assert.deepEqual(out, ['recovered']);
    assert.equal(retryBodyCancelled, true);
    assert.ok(retryBodyReads <= 1);
    assert.ok(performance.now() - t0 < 1000);
  });

  it('rejects spoofed Content-Type parameters, overrides stale Mcp-Session-Id, supports allowJsonResponse, and fails fast on GET+jsonBody', async () => {
    await assert.rejects(
      async () => {
        for await (const _ of streamSse('https://example.com/spoof', {
          fetch: async () =>
            new Response('data: spoofed\n\n', {
              status: 200,
              headers: { 'content-type': 'text/plain; note=text/event-stream' },
            }),
        })) {
          // unreachable
        }
      },
      (err: unknown) => err instanceof SseHttpError && err.status === 200,
    );

    await assert.rejects(async () => {
      for await (const _ of streamSse('https://example.com/bad', {
        method: 'GET',
        jsonBody: { bad: true },
      })) {
        // unreachable
      }
    }, TypeError);

    const seenSids: Array<string | null> = [];
    let n = 0;
    const jsonOut = [];
    for await (const ev of streamSse('https://example.com/mcp', {
      allowJsonResponse: true,
      headers: () => ({ 'mcp-session-id': 'stale-header-sid' }),
      reconnectOnClose: true,
      maxRetries: 1,
      initialRetryMs: 1,
      jitterRatio: 0,
      fetch: async (_u, init) => {
        n += 1;
        seenSids.push(new Headers(init?.headers).get('mcp-session-id'));
        if (n === 1) {
          return new Response(
            new ReadableStream({
              start(c) {
                c.close();
              },
            }),
            { status: 200, headers: { 'content-type': EventStreamContentType, 'mcp-session-id': 'fresh-sid' } },
          );
        }
        return new Response(JSON.stringify({ jsonrpc: '2.0', id: 1, result: { tools: [] } }), {
          status: 200,
          headers: { 'content-type': 'application/json; charset=utf-8' },
        });
      },
    })) {
      jsonOut.push(ev);
    }
    assert.equal(jsonOut.length, 1);
    assert.equal(jsonOut[0]?.event, 'json');
    assert.deepEqual(seenSids, ['stale-header-sid', 'fresh-sid']);
  });

  it('exercises CLI --json, plain output, default process stdio, --max-events, --timeout-ms, HTTP errors (exit 1), and usage errors (exit 2)', async () => {
    // Exercise defaultIo stdout & stderr callbacks cleanly
    const origOut = process.stdout.write.bind(process.stdout);
    const origErr = process.stderr.write.bind(process.stderr);
    let defOut = '';
    let defErr = '';
    process.stdout.write = ((chunk: string | Uint8Array) => {
      defOut += String(chunk);
      return true;
    }) as typeof process.stdout.write;
    process.stderr.write = ((chunk: string | Uint8Array) => {
      defErr += String(chunk);
      return true;
    }) as typeof process.stderr.write;
    try {
      assert.equal(await runCli(['--help']), 0);
      assert.equal(await runCli(['--bad-flag']), 2);
    } finally {
      process.stdout.write = origOut;
      process.stderr.write = origErr;
    }
    assert.match(defOut, /Usage:/);
    assert.match(defErr, /unknown option/);

    const server = http.createServer((req, res) => {
      if (req.url === '/err') {
        res.writeHead(403, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'forbidden' }));
        return;
      }
      if (req.url === '/slow') {
        res.writeHead(200, { 'Content-Type': 'text/event-stream' });
        return;
      }
      if (req.url === '/json') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end('{"ok":1}');
        return;
      }
      res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Mcp-Session-Id': 'cli-sess-1' });
      res.write('id: 1\nevent: token\ndata: alpha\n\nid: 2\nevent: token\ndata: beta\n\n');
      res.end();
    });

    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const port = (server.address() as { port: number }).port;
    const base = `http://127.0.0.1:${port}`;

    const runCapture = async (args: string[]) => {
      let out = '';
      let err = '';
      const code = await runCli(args, {
        stdout: (s) => {
          out += s;
        },
        stderr: (s) => {
          err += s;
        },
      });
      return { code, out, err };
    };

    try {
      const helpJson = await runCapture(['--help', '--json']);
      assert.equal(helpJson.code, 0);
      assert.equal(JSON.parse(helpJson.out).ok, true);

      const jsonRes = await runCapture([
        `${base}/sse`,
        '--method',
        'POST',
        '--header',
        'X-Test: 1',
        '--json-body',
        '{"ping":true}',
        '--last-event-id',
        '0',
        '--mcp-session-id',
        'init',
        '--max-events',
        '1',
        '--max-retries',
        '1',
        '--json',
      ]);
      assert.equal(jsonRes.code, 0);
      const parsed = JSON.parse(jsonRes.out);
      assert.equal(parsed.ok, true);
      assert.equal(parsed.count, 1);
      assert.equal(parsed.mcpSessionId, 'cli-sess-1');
      assert.equal(parsed.events[0].data, 'alpha');

      const plainRes = await runCapture([`${base}/sse`, '--max-events', '2']);
      assert.equal(plainRes.code, 0);
      assert.match(plainRes.out, /\[token\] \(id=1\) alpha/);

      const allowJsonRes = await runCapture([`${base}/json`, '--allow-json', '--json']);
      assert.equal(allowJsonRes.code, 0);
      assert.equal(JSON.parse(allowJsonRes.out).events[0].event, 'json');

      const httpErrRes = await runCapture([`${base}/err`, '--max-retries', '0', '--json']);
      assert.equal(httpErrRes.code, 1);
      assert.equal(JSON.parse(httpErrRes.out).status, 403);

      const timeoutRes = await runCapture([`${base}/slow`, '--timeout-ms', '25', '--max-retries', '0']);
      assert.equal(timeoutRes.code, 1);
      assert.match(timeoutRes.err, /fetch-sse-kit error:/);

      for (const badArgs of [
        ['--unknown', '--json'],
        ['not-a-url', '--json'],
        ['ftp://example.com/sse', '--json'],
        [`${base}/sse`, '--method'],
        [`${base}/sse`, '--header', 'InvalidHeaderNoColon'],
        [`${base}/sse`, '--json-body', '{bad'],
        [`${base}/sse`, '--max-events', '0'],
        [`${base}/sse`, '--max-retries', '-1'],
        [`${base}/sse`, '--timeout-ms', '0'],
        [`${base}/sse`, '--method', 'GET', '--json-body', '{}', '--json'],
        [`${base}/sse`, 'extra-arg'],
        ['--json'],
      ]) {
        const res = await runCapture(badArgs);
        assert.equal(res.code, 2, `Expected exit 2 for ${JSON.stringify(badArgs)}`);
        if (badArgs.includes('--json')) {
          const j = JSON.parse(res.out);
          assert.equal(j.ok, false);
          assert.equal(j.exitCode, 2);
        }
      }

      assert.equal(isDirectExecution(import.meta.url, undefined), false);
      assert.equal(isDirectExecution(import.meta.url, '/nonexistent/cli.js'), false);
    } finally {
      server.close();
    }
  });
});
