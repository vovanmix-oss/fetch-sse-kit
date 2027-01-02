#!/usr/bin/env node
import { realpathSync } from 'node:fs';
import { resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { SseHttpError, streamSse } from './client.js';
import type { SseMessage } from './parser.js';

const HELP = `fetch-sse-kit — Universal WHATWG fetch SSE & MCP Streamable-HTTP CLI

Usage:
  fetch-sse-kit <URL> [options]

Options:
  --method <GET|POST>       HTTP method (default: GET, or POST when --json-body is passed)
  --header <Key: Value>     Add HTTP request header (repeatable)
  --json-body <JSON>        Send JSON request body with Content-Type: application/json
  --last-event-id <ID>      Initial Last-Event-ID header
  --mcp-session-id <ID>     Initial Mcp-Session-Id header
  --max-events <N>          Stop cleanly after N events
  --max-retries <N>         Maximum retry attempts (default: 2)
  --timeout-ms <MS>         Abort stream after MS milliseconds
  --allow-json              Accept application/json single-message MCP responses
  --json                    Emit deterministic JSON envelope on stdout
  -h, --help                Show usage help

Exit codes:
  0  Stream completed cleanly (or --max-events reached)
  1  HTTP 4xx/5xx error, stream failure, or timeout
  2  CLI usage, invalid URL, or invalid flag/JSON argument
`;

export interface CliIo {
  stdout: (chunk: string) => void;
  stderr: (chunk: string) => void;
  fetchImpl?: typeof globalThis.fetch;
}

const defaultIo: CliIo = {
  stdout: (s) => {
    process.stdout.write(s);
  },
  stderr: (s) => {
    process.stderr.write(s);
  },
};

function emitError(io: CliIo, asJson: boolean, code: 1 | 2, message: string, status?: number): number {
  if (asJson) {
    io.stdout(
      JSON.stringify({
        ok: false,
        error: message,
        exitCode: code,
        ...(status !== undefined ? { status } : {}),
      }) + '\n',
    );
  } else {
    io.stderr(`fetch-sse-kit error: ${message}\n`);
  }
  return code;
}

export async function runCli(argv: readonly string[], io: CliIo = defaultIo): Promise<number> {
  const asJson = argv.includes('--json');
  if (argv.length === 0 || argv.includes('-h') || argv.includes('--help')) {
    if (asJson && (argv.includes('-h') || argv.includes('--help'))) {
      io.stdout(JSON.stringify({ ok: true, usage: HELP.trim() }) + '\n');
      return 0;
    }
    io.stdout(HELP);
    return 0;
  }

  let urlStr: string | undefined;
  let method: string | undefined;
  const headers: Record<string, string> = {};
  let jsonBody: unknown;
  let hasJsonBody = false;
  let initialLastEventId: string | undefined;
  let mcpSessionId: string | undefined;
  let maxEvents: number | undefined;
  let maxRetries = 2;
  let timeoutMs: number | undefined;
  let allowJsonResponse = false;

  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i]!;
    if (arg === '--json') {
      continue;
    } else if (arg === '--allow-json') {
      allowJsonResponse = true;
    } else if (arg === '--method') {
      const val = argv[++i];
      if (!val || val.startsWith('-')) return emitError(io, asJson, 2, '--method requires an HTTP method');
      method = val.toUpperCase();
    } else if (arg === '--header') {
      const val = argv[++i];
      if (!val) return emitError(io, asJson, 2, '--header requires "Key: Value"');
      const idx = val.indexOf(':');
      if (idx <= 0) return emitError(io, asJson, 2, `invalid --header '${val}' (expected "Key: Value")`);
      headers[val.slice(0, idx).trim()] = val.slice(idx + 1).trim();
    } else if (arg === '--json-body') {
      const val = argv[++i];
      if (val === undefined) return emitError(io, asJson, 2, '--json-body requires a JSON string');
      try {
        jsonBody = JSON.parse(val);
        hasJsonBody = true;
      } catch {
        return emitError(io, asJson, 2, 'invalid JSON passed to --json-body');
      }
    } else if (arg === '--last-event-id') {
      const val = argv[++i];
      if (val === undefined) return emitError(io, asJson, 2, '--last-event-id requires a value');
      initialLastEventId = val;
    } else if (arg === '--mcp-session-id') {
      const val = argv[++i];
      if (val === undefined) return emitError(io, asJson, 2, '--mcp-session-id requires a value');
      mcpSessionId = val;
    } else if (arg === '--max-events') {
      const val = argv[++i];
      const n = val !== undefined ? Number(val) : NaN;
      if (!Number.isInteger(n) || n < 1) return emitError(io, asJson, 2, '--max-events requires a positive integer');
      maxEvents = n;
    } else if (arg === '--max-retries') {
      const val = argv[++i];
      const n = val !== undefined ? Number(val) : NaN;
      if (!Number.isInteger(n) || n < 0) return emitError(io, asJson, 2, '--max-retries requires a non-negative integer');
      maxRetries = n;
    } else if (arg === '--timeout-ms') {
      const val = argv[++i];
      const n = val !== undefined ? Number(val) : NaN;
      if (!Number.isInteger(n) || n < 1) return emitError(io, asJson, 2, '--timeout-ms requires a positive integer');
      timeoutMs = n;
    } else if (arg.startsWith('-')) {
      return emitError(io, asJson, 2, `unknown option '${arg}'`);
    } else if (!urlStr) {
      urlStr = arg;
    } else {
      return emitError(io, asJson, 2, `unexpected positional argument '${arg}'`);
    }
  }

  if (!urlStr) {
    return emitError(io, asJson, 2, 'missing <URL> argument');
  }
  let parsedUrl: URL;
  try {
    parsedUrl = new URL(urlStr);
    if (parsedUrl.protocol !== 'http:' && parsedUrl.protocol !== 'https:') {
      return emitError(io, asJson, 2, `unsupported URL protocol '${parsedUrl.protocol}'`);
    }
  } catch {
    return emitError(io, asJson, 2, `invalid URL '${urlStr}'`);
  }

  if ((method === 'GET' || method === 'HEAD') && hasJsonBody) {
    return emitError(io, asJson, 2, `cannot combine --method ${method} with --json-body`);
  }

  const ac = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  if (timeoutMs !== undefined) {
    timer = setTimeout(() => ac.abort(new Error(`Timed out after ${timeoutMs}ms`)), timeoutMs);
  }

  const events: SseMessage[] = [];
  let latestId = initialLastEventId ?? '';
  let activeSessionId = mcpSessionId ?? '';

  try {
    for await (const msg of streamSse(parsedUrl, {
      ...(method ? { method } : {}),
      headers,
      ...(hasJsonBody ? { jsonBody } : {}),
      ...(initialLastEventId !== undefined ? { initialLastEventId } : {}),
      ...(mcpSessionId !== undefined ? { mcpSessionId } : {}),
      onLastEventId: (id) => {
        latestId = id;
      },
      onSessionId: (sid) => {
        activeSessionId = sid;
      },
      reconnectOnClose: false,
      maxRetries,
      allowJsonResponse,
      signal: ac.signal,
      ...(io.fetchImpl ? { fetch: io.fetchImpl } : {}),
    })) {
      latestId = msg.id;
      if (asJson) {
        events.push(msg);
      } else {
        io.stdout(`[${msg.event}]${msg.id ? ` (id=${msg.id})` : ''} ${msg.data}\n`);
      }
      if (maxEvents !== undefined && (asJson ? events.length : 1) >= maxEvents) {
        if (!asJson) {
          events.push(msg);
        }
        if (events.length >= maxEvents) break;
      } else if (!asJson) {
        events.push(msg);
        if (maxEvents !== undefined && events.length >= maxEvents) break;
      }
    }
    if (asJson) {
      io.stdout(
        JSON.stringify(
          {
            ok: true,
            count: events.length,
            lastEventId: latestId,
            mcpSessionId: activeSessionId || null,
            events,
          },
          null,
          2,
        ) + '\n',
      );
    }
    return 0;
  } catch (err) {
    if (err instanceof SseHttpError) {
      return emitError(io, asJson, 1, err.message, err.status);
    }
    const msg = err instanceof Error ? err.message : String(err);
    return emitError(io, asJson, 1, msg);
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}

export function isDirectExecution(metaUrl: string, argv1: string | undefined): boolean {
  if (!argv1) return false;
  try {
    return realpathSync(fileURLToPath(metaUrl)) === realpathSync(resolve(argv1));
  } catch {
    return metaUrl === pathToFileURL(resolve(argv1)).href;
  }
}

/* v8 ignore next 5 */
if (isDirectExecution(import.meta.url, process.argv[1])) {
  runCli(process.argv.slice(2)).then((code) => {
    process.exitCode = code;
  });
}
