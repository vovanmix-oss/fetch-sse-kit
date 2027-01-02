# fetch-sse-kit

Zero-dependency universal (`Node.js >= 18.18.0`, Bun, Deno, Cloudflare Workers, Browser) **`POST`/`GET` `fetch` Server-Sent Events (SSE) and MCP Streamable-HTTP client** — engineered as an actively maintained modern replacement for `@microsoft/fetch-event-source` (unreleased on npm since `v2.0.1` in April 2021).

## Key Improvements Over `@microsoft/fetch-event-source`

- **Universal Runtime Safety (Fixes [`#20`](https://github.com/Azure/fetch-event-source/issues/20) & [`#36`](https://github.com/Azure/fetch-event-source/issues/36))**: Zero `document`/`window` globals required; `openWhenHidden` is accepted as a cross-runtime no-op so identical code runs in Node.js, Workers, and browsers.
- **Instant Leak-Free `AbortController` Teardown (Fixes [`#24`](https://github.com/Azure/fetch-event-source/issues/24) & [`#84`](https://github.com/Azure/fetch-event-source/issues/84))**: Always cancels underlying `ReadableStreamDefaultReader` handles inside `finally` blocks, cancels error/rejected response streams, and aborts retry sleep timers immediately on signal abort.
- **Strict WHATWG SSE & MCP Streamable-HTTP Compliance**:
  - Linear $O(N)$ incremental `SseParser` with single leading UTF-8 BOM stripping across split multi-byte UTF-8 and `\r\n` / `\n` / `\r` chunk boundaries.
  - Preserves MCP `id:`-only priming frames and honors empty `id:` header clearing across reconnects in both `streamSse` and `fetchEventSource`.
  - Handles MCP `202 Accepted` / `204 No Content` notifications, `allowJsonResponse` single-payload JSON responses, `Mcp-Session-Id` rotation, and RFC 9110 `Retry-After` (seconds & HTTP-date, clamped safely to `maxRetryMs`).
- **Three Ergonomic Surfaces**:
  1. **`streamSse(url, options)`**: Native `for await (const msg of streamSse(...))` async generator with automatic `jsonBody` serialization, dynamic async header refresh on reconnect, bounded `maxRetries` exponential jittered backoff, and structured `SseHttpError` parsing on 4xx/5xx responses.
  2. **`fetchEventSource(url, init)`**: Drop-in callback adapter (`onopen`, `onmessage`, `onclose`, `onerror`, `EventStreamContentType`) compatible with `@microsoft/fetch-event-source`.
  3. **`SseParser` & `npx fetch-sse-kit` CLI**: Standalone WHATWG SSE frame parser class (`new SseParser(...)`) plus an agent-ready CLI with `--json` output and deterministic exit codes (`0` success, `1` HTTP/stream error, `2` usage/argument error).

## Quick Start

```ts
import { streamSse, fetchEventSource, SseParser } from 'fetch-sse-kit';

for await (const ev of streamSse('https://api.example.com/v1/responses', {
  method: 'POST',
  headers: () => ({ Authorization: `Bearer ${process.env.API_KEY}` }),
  jsonBody: { model: 'claude-sonnet-4-6', stream: true },
  allowJsonResponse: true,
})) {
  if (ev.data === '[DONE]') break;
  console.log(ev.event, JSON.parse(ev.data));
}
```

### CLI Usage

```bash
npx fetch-sse-kit https://api.example.com/mcp \
  --method POST \
  --header "Authorization: Bearer $TOKEN" \
  --json-body '{"jsonrpc":"2.0","id":1,"method":"tools/list"}' \
  --max-events 10 \
  --json
```

## Real-World & Wild-Corpus Verification

- `npm run verify:real`: Streams 500 chunked UTF-8/CRLF SSE events from a live loopback `node:http` server, simulates a mid-stream TCP drop after event 250, and verifies lossless `Last-Event-ID` + `Mcp-Session-Id` resumption.
- `npm run verify:wild`: Runs 38 wild-world SSE & MCP Streamable-HTTP scenarios (OpenAI/Anthropic deltas, MCP priming & `202`/`204`/`application/json` dual mode, 1-byte emoji/BOM splits, `id:` clearing, `Retry-After` capping, `200` empty-stream reconnect bounds, and 1 MB linear-time chunk throughput).

## License

MIT
