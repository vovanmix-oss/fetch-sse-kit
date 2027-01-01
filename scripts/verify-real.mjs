import assert from 'node:assert/strict';
import http from 'node:http';
import { performance } from 'node:perf_hooks';
import { streamSse } from '../dist/index.js';

const TOTAL = 500;
const DROP_AT = 250;
let requests = 0;

const server = http.createServer((req, res) => {
  requests += 1;
  const lastId = Number(req.headers['last-event-id'] ?? 0);
  res.writeHead(200, {
    'Content-Type': 'text/event-stream; charset=utf-8',
    'Mcp-Session-Id': 'mcp-real-session-01',
    'Cache-Control': 'no-cache',
  });

  if (requests === 1) {
    // Emit priming id + first 250 events across split UTF-8/CRLF chunks, then close
    res.write('id: 0\r\n\r\n');
    for (let i = 1; i <= DROP_AT; i++) {
      res.write(`id: ${i}\r\nevent: token\r\ndata: {"n":${i},"ch":"🚀"}\r\n\r\n`);
    }
    res.end();
    return;
  }

  for (let i = lastId + 1; i <= TOTAL; i++) {
    res.write(`id: ${i}\r\nevent: token\r\ndata: {"n":${i},"ch":"🚀"}\r\n\r\n`);
  }
  res.end();
});

await new Promise((r) => server.listen(0, '127.0.0.1', r));
const addr = server.address();
const url = `http://127.0.0.1:${addr.port}/sse`;

try {
  const t0 = performance.now();
  const received = [];
  let sessionId = '';
  for await (const ev of streamSse(url, {
    method: 'GET',
    reconnectOnClose: true,
    initialRetryMs: 5,
    jitterRatio: 0,
    maxRetries: 3,
    onSessionId: (id) => { sessionId = id; },
  })) {
    received.push(JSON.parse(ev.data).n);
    if (received.length === TOTAL) break;
  }
  const ms = performance.now() - t0;
  assert.equal(requests, 2);
  assert.equal(sessionId, 'mcp-real-session-01');
  assert.equal(received.length, TOTAL);
  assert.equal(received[0], 1);
  assert.equal(received[TOTAL - 1], TOTAL);
  for (let i = 0; i < TOTAL; i++) assert.equal(received[i], i + 1);
  console.log(`fetch-sse-kit verify:real OK — ${TOTAL} live HTTP SSE events resumed seamlessly across TCP drop (${requests} reqs) in ${ms.toFixed(2)} ms`);
} finally {
  server.close();
}
