# fetch-sse-kit

Zero-dependency universal (`Node >= 18`, Bun, Deno, Cloudflare Workers, Browser) **`POST`/`GET` `fetch` Server-Sent Events (SSE) and MCP Streamable-HTTP client** — engineered as a modern replacement for unmaintained `@microsoft/fetch-event-source`.

## Key Improvements Over `@microsoft/fetch-event-source`

- **Universal Runtime Safety (Fixes [`#20`](https://github.com/Azure/fetch-event-source/issues/20) & [`#36`](https://github.com/Azure/fetch-event-source/issues/36))**: Zero `document`/`window` globals required; works identically in Node.js, Workers, and browsers.
- **Instant Leak-Free `AbortController` Teardown (Fixes [`#24`](https://github.com/Azure/fetch-event-source/issues/24) & [`#84`](https://github.com/Azure/fetch-event-source/issues/84))**: Always cancels underlying `ReadableStreamDefaultReader` handles inside `finally` blocks and aborts retry sleep timers immediately on signal abort.
- **Two Ergonomic APIs**:
  1. **`streamSse(url, options)`**: Native `for await (const msg of streamSse(...))` async generator with automatic JSON `jsonBody` serialization, dynamic async header refresh on reconnect, `Last-Event-ID` + `retry:` frame honoring, `Mcp-Session-Id` header persistence, and structured `SseHttpError` parsing on 4xx/5xx responses.
  2. **`fetchEventSource(url, options)`**: Drop-in callback compatibility (`onopen`, `onmessage`, `onclose`, `onerror`, `EventStreamContentType`) for 1-line migration from `@microsoft/fetch-event-source`.

## Quick Start

```ts
import { streamSse, fetchEventSource } from 'fetch-sse-kit';

for await (const ev of streamSse('https://api.example.com/v1/responses', {
  method: 'POST',
  headers: () => ({ Authorization: `Bearer ${process.env.API_KEY}` }),
  jsonBody: { model: 'claude', stream: true },
})) {
  if (ev.data === '[DONE]') break;
  console.log(ev.event, JSON.parse(ev.data));
}
```

## Real-World Verification

Run `npm run verify:real` to stream 500 chunked UTF-8/CRLF SSE events from a live loopback `node:http` server, simulate a mid-stream TCP drop after event 250, and verify lossless `Last-Event-ID` + `Mcp-Session-Id` resumption.

## License

MIT
