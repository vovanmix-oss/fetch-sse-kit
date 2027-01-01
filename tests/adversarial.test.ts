import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import { streamSse, fetchEventSource } from '../src/index.js';

function startServer(handler: http.RequestListener): Promise<{ server: http.Server; url: string }> {
  return new Promise((resolve) => {
    const server = http.createServer(handler);
    server.listen(0, '127.0.0.1', () => {
      const addr = server.address();
      if (!addr || typeof addr === 'string') throw new Error('unexpected address');
      resolve({ server, url: `http://127.0.0.1:${addr.port}` });
    });
  });
}

test('resumes MCP id-only priming frame and deduplicates lowercase last-event-id header over live HTTP', async () => {
  const seenHeaders: Array<string | undefined> = [];
  let hits = 0;
  const { server, url } = await startServer((req, res) => {
    hits += 1;
    seenHeaders.push(req.headers['last-event-id'] as string | undefined);
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Mcp-Session-Id': 'sess-live-1' });
    if (hits === 1) {
      // MCP priming event: id only, no data line, then drop connection
      res.write('id: prime-42\r\n\r\n');
      res.end();
      return;
    }
    res.write('id: evt-43\r\ndata: {"ok":true,"emoji":"🚀"}\r\n\r\n');
    res.end();
  });

  try {
    const events: Array<{ id: string; data: string }> = [];
    for await (const ev of streamSse(url, {
      method: 'GET',
      headers: { 'last-event-id': 'stale-0' },
      reconnectOnClose: true,
      initialRetryMs: 5,
      jitterRatio: 0,
      maxRetries: 2,
    })) {
      events.push({ id: ev.id, data: ev.data });
      if (events.length === 1) break;
    }
    assert.equal(seenHeaders[0], 'stale-0');
    assert.equal(seenHeaders[1], 'prime-42');
    assert.deepEqual(events, [{ id: 'evt-43', data: '{"ok":true,"emoji":"🚀"}' }]);
  } finally {
    server.close();
  }
});

test('handles 202 Accepted and 204 No Content cleanly for MCP Streamable-HTTP notifications', async () => {
  const { server, url } = await startServer((req, res) => {
    res.writeHead(req.url === '/204' ? 204 : 202);
    res.end();
  });
  try {
    const out202: unknown[] = [];
    for await (const ev of streamSse(`${url}/202`, { method: 'POST', jsonBody: { jsonrpc: '2.0', method: 'notifications/initialized' } })) {
      out202.push(ev);
    }
    const out204: unknown[] = [];
    for await (const ev of streamSse(`${url}/204`, { method: 'POST', jsonBody: { ok: true } })) {
      out204.push(ev);
    }
    assert.deepEqual(out202, []);
    assert.deepEqual(out204, []);
  } finally {
    server.close();
  }
});

test('fetchEventSource resolves cleanly when AbortSignal fires during retry backoff sleep', async () => {
  const ac = new AbortController();
  const { server, url } = await startServer((_req, res) => {
    res.writeHead(503, { 'Content-Type': 'text/plain' });
    res.end('unavailable');
  });
  try {
    const p = fetchEventSource(url, {
      signal: ac.signal,
      onerror: () => {
        setTimeout(() => ac.abort(), 15);
        return 60_000; // would hang 60s if abort didn't cancel sleep cleanly
      },
    });
    const t0 = Date.now();
    await p; // must resolve cleanly, NOT reject with AbortError
    assert.ok(Date.now() - t0 < 2000);
  } finally {
    server.close();
  }
});
