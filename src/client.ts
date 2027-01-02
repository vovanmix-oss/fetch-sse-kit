import { EventStreamContentType, SseParser, type SseMessage } from './parser.js';

const MAX_TIMER_MS = 2_147_483_647;
const DEFAULT_MAX_RETRY_MS = 15_000;
const DEFAULT_MAX_RETRY_AFTER_MS = 60_000;
const MAX_ERROR_BODY_CHARS = 65_536;

export class SseHttpError extends Error {
  readonly status: number;
  readonly statusText: string;
  readonly contentType: string;
  readonly body: unknown;

  constructor(status: number, statusText: string, contentType: string, body: unknown) {
    super(`SSE HTTP ${status} (${statusText})`);
    this.name = 'SseHttpError';
    this.status = status;
    this.statusText = statusText;
    this.contentType = contentType;
    this.body = body;
  }
}

export type DynamicHeaders =
  | Record<string, string>
  | (() => Record<string, string> | Promise<Record<string, string>>);

export interface StreamSseOptions {
  method?: string;
  headers?: DynamicHeaders;
  body?: BodyInit | null;
  /** Convenience object automatically JSON.stringified with `Content-Type: application/json`. */
  jsonBody?: unknown;
  signal?: AbortSignal;
  fetch?: typeof globalThis.fetch;
  initialLastEventId?: string;
  /** Invoked whenever an `id:` field (including `id:`-only priming frames or empty `id:` resets) is received. */
  onLastEventId?: (id: string) => void;
  /** Initial MCP session identifier (`Mcp-Session-Id`), echoed automatically on reconnects. */
  mcpSessionId?: string;
  onSessionId?: (sessionId: string) => void;
  onResponse?: (response: Response) => void | Promise<void>;
  onComment?: (comment: string) => void;
  /** Reconnect automatically if the server closes the stream cleanly before abort (default: `false` for POST, `true` for GET). */
  reconnectOnClose?: boolean;
  maxRetries?: number;
  initialRetryMs?: number;
  maxRetryMs?: number;
  jitterRatio?: number;
  retryOnStatus?: readonly number[];
  /** Allow single non-streaming `application/json` response (MCP Streamable-HTTP dual-mode support). */
  allowJsonResponse?: boolean;
}

const DEFAULT_RETRY_STATUSES = [408, 429, 500, 502, 503, 504];

function extractMediaType(contentTypeHeader: string | null): string {
  if (!contentTypeHeader) return '';
  return contentTypeHeader.split(';', 1)[0]!.trim().toLowerCase();
}

function isJsonMediaType(mediaType: string): boolean {
  return mediaType === 'application/json' || mediaType.endsWith('+json');
}

function stripHeaderCaseInsensitive(headers: Record<string, string>, lowerName: string): void {
  for (const key of Object.keys(headers)) {
    if (key.toLowerCase() === lowerName) {
      delete headers[key];
    }
  }
}

function parseRetryAfterMs(rawHeader: string | null, maxCapMs: number): number | undefined {
  const raw = (rawHeader ?? '').trim();
  if (!raw) return undefined;
  let parsedMs: number | undefined;
  if (/^\d+(?:\.\d+)?$/.test(raw)) {
    const sec = Number(raw);
    if (Number.isFinite(sec) && sec >= 0) {
      parsedMs = Math.round(sec * 1000);
    }
  } else {
    const dateMs = Date.parse(raw);
    if (!Number.isNaN(dateMs)) {
      parsedMs = Math.max(0, dateMs - Date.now());
    }
  }
  if (parsedMs === undefined) return undefined;
  return Math.min(parsedMs, maxCapMs, MAX_TIMER_MS);
}

async function readWithAbort(
  reader: ReadableStreamDefaultReader<Uint8Array>,
  signal?: AbortSignal,
): Promise<ReadableStreamReadResult<Uint8Array>> {
  if (!signal) {
    return reader.read();
  }
  if (signal.aborted) {
    throw signal.reason ?? new DOMException('Aborted', 'AbortError');
  }
  return new Promise<ReadableStreamReadResult<Uint8Array>>((resolve, reject) => {
    const onAbort = (): void => {
      reject(signal.reason ?? new DOMException('Aborted', 'AbortError'));
    };
    signal.addEventListener('abort', onAbort, { once: true });
    reader.read().then(
      (res) => {
        signal.removeEventListener('abort', onAbort);
        resolve(res);
      },
      (err) => {
        signal.removeEventListener('abort', onAbort);
        reject(err);
      },
    );
  });
}

function abortableSleep(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) {
    return Promise.reject(signal.reason ?? new DOMException('Aborted', 'AbortError'));
  }
  const safeMs = Number.isFinite(ms) ? Math.min(Math.max(0, Math.round(ms)), MAX_TIMER_MS) : 0;
  return new Promise<void>((resolve, reject) => {
    const onAbort = (): void => {
      clearTimeout(timer);
      reject(signal?.reason ?? new DOMException('Aborted', 'AbortError'));
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, safeMs);
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

async function resolveHeaders(h?: DynamicHeaders): Promise<Record<string, string>> {
  if (!h) return {};
  if (typeof h === 'function') return { ...(await h()) };
  return { ...h };
}

async function readErrorBody(res: Response, signal?: AbortSignal): Promise<unknown> {
  const mediaType = extractMediaType(res.headers.get('content-type'));
  let text = '';
  if (res.body) {
    const reader = res.body.getReader();
    const decoder = new TextDecoder('utf-8');
    try {
      while (text.length < MAX_ERROR_BODY_CHARS) {
        const { done, value } = await readWithAbort(reader, signal);
        if (done) {
          text += decoder.decode();
          break;
        }
        if (value) {
          text += decoder.decode(value, { stream: true });
        }
      }
      if (text.length > MAX_ERROR_BODY_CHARS) {
        text = text.slice(0, MAX_ERROR_BODY_CHARS);
      }
    } catch (err) {
      if (signal?.aborted) throw err;
    } finally {
      await reader.cancel().catch(() => {});
    }
  } else {
    text = await res.text().catch(() => '');
    if (text.length > MAX_ERROR_BODY_CHARS) {
      text = text.slice(0, MAX_ERROR_BODY_CHARS);
    }
  }
  if (isJsonMediaType(mediaType) && text) {
    try {
      return JSON.parse(text);
    } catch {
      return text;
    }
  }
  return text;
}

/**
 * Streams Server-Sent Events (or MCP Streamable-HTTP responses) via `fetch` as a clean
 * `AsyncGenerator<SseMessage>` with automatic `Last-Event-ID`, `Mcp-Session-Id`,
 * exponential jittered backoff, and leak-free reader cancellation on `break` or `AbortController.abort()`.
 */
export async function* streamSse(
  url: string | URL,
  options: StreamSseOptions = {},
): AsyncGenerator<SseMessage, void, void> {
  const fetchFn = options.fetch ?? globalThis.fetch;
  const method = (
    options.method ?? (options.jsonBody !== undefined || options.body !== undefined ? 'POST' : 'GET')
  ).toUpperCase();
  if (
    (method === 'GET' || method === 'HEAD') &&
    (options.jsonBody !== undefined || (options.body !== undefined && options.body !== null))
  ) {
    throw new TypeError(`Cannot attach a request body to HTTP ${method} request`);
  }

  const reconnectOnClose = options.reconnectOnClose ?? method === 'GET';
  const maxRetries =
    options.maxRetries !== undefined && Number.isFinite(options.maxRetries)
      ? Math.max(0, Math.trunc(options.maxRetries))
      : 3;
  let serverRetryMs: number | undefined;
  let lastEventId = options.initialLastEventId ?? '';
  let hasSeenId = options.initialLastEventId !== undefined;
  let sessionId = options.mcpSessionId ?? '';
  let serverSetSession = false;
  const retryStatuses = new Set(options.retryOnStatus ?? DEFAULT_RETRY_STATUSES);

  let attempt = 0;

  while (true) {
    if (options.signal?.aborted) {
      throw options.signal.reason ?? new DOMException('Aborted', 'AbortError');
    }

    const hdrs = await resolveHeaders(options.headers);
    if (!Object.keys(hdrs).some((k) => k.toLowerCase() === 'accept')) {
      hdrs.Accept = options.allowJsonResponse
        ? `${EventStreamContentType}, application/json`
        : EventStreamContentType;
    }
    let bodyPayload: BodyInit | null | undefined = options.body;
    if (options.jsonBody !== undefined) {
      bodyPayload = JSON.stringify(options.jsonBody);
      if (!Object.keys(hdrs).some((k) => k.toLowerCase() === 'content-type')) {
        hdrs['Content-Type'] = 'application/json';
      }
    }
    if (hasSeenId) {
      stripHeaderCaseInsensitive(hdrs, 'last-event-id');
      if (lastEventId.length > 0) {
        hdrs['Last-Event-ID'] = lastEventId;
      }
    }
    if (sessionId) {
      if (serverSetSession || !Object.keys(hdrs).some((k) => k.toLowerCase() === 'mcp-session-id')) {
        stripHeaderCaseInsensitive(hdrs, 'mcp-session-id');
        hdrs['Mcp-Session-Id'] = sessionId;
      }
    }

    let response: Response;
    try {
      response = await fetchFn(url, {
        method,
        headers: hdrs,
        ...(bodyPayload !== undefined ? { body: bodyPayload } : {}),
        ...(options.signal ? { signal: options.signal } : {}),
      });
    } catch (err) {
      if (options.signal?.aborted || attempt >= maxRetries) {
        throw err;
      }
      const delay = computeBackoff(attempt++, serverRetryMs, options);
      await abortableSleep(delay, options.signal);
      continue;
    }

    const respSession = response.headers.get('mcp-session-id');
    if (respSession) {
      serverSetSession = true;
      if (respSession !== sessionId) {
        sessionId = respSession;
        options.onSessionId?.(respSession);
      }
    }

    if (options.onResponse) {
      try {
        await options.onResponse(response);
      } catch (onRespErr) {
        await response.body?.cancel().catch(() => {});
        throw onRespErr;
      }
    }

    if (!response.ok) {
      if (retryStatuses.has(response.status) && attempt < maxRetries && !options.signal?.aborted) {
        await response.body?.cancel().catch(() => {});
        const maxRetryAfterCap =
          options.maxRetryMs !== undefined && Number.isFinite(options.maxRetryMs)
            ? Math.max(0, options.maxRetryMs)
            : DEFAULT_MAX_RETRY_AFTER_MS;
        const retryAfterMs = parseRetryAfterMs(response.headers.get('retry-after'), maxRetryAfterCap);
        const delay =
          retryAfterMs !== undefined ? (attempt++, retryAfterMs) : computeBackoff(attempt++, serverRetryMs, options);
        await abortableSleep(delay, options.signal);
        continue;
      }
      const errBody = await readErrorBody(response, options.signal);
      throw new SseHttpError(
        response.status,
        response.statusText,
        response.headers.get('content-type') ?? '',
        errBody,
      );
    }

    if (response.status === 202 || response.status === 204) {
      await response.body?.cancel().catch(() => {});
      return;
    }
    const rawContentType = response.headers.get('content-type') ?? '';
    const mediaType = extractMediaType(rawContentType);
    if (options.allowJsonResponse && isJsonMediaType(mediaType)) {
      const text = await response.text();
      yield { event: 'json', data: text, id: lastEventId };
      return;
    }
    if (mediaType !== EventStreamContentType) {
      const errBody = await readErrorBody(response, options.signal);
      throw new SseHttpError(
        response.status,
        `Expected content-type '${EventStreamContentType}', got '${rawContentType.toLowerCase()}'`,
        rawContentType,
        errBody,
      );
    }

    if (!response.body) {
      return;
    }

    const queue: SseMessage[] = [];
    const parser = new SseParser({
      ...(hasSeenId ? { initialLastEventId: lastEventId } : {}),
      onId: (id) => {
        lastEventId = id;
        hasSeenId = true;
        options.onLastEventId?.(id);
      },
      onEvent: (msg) => {
        lastEventId = msg.id;
        queue.push(msg);
      },
      onRetry: (ms) => {
        serverRetryMs = ms;
      },
      onComment: options.onComment,
    });

    const reader = response.body.getReader();
    let streamErrored: unknown = null;
    try {
      while (true) {
        if (options.signal?.aborted) {
          throw options.signal.reason ?? new DOMException('Aborted', 'AbortError');
        }
        const { done, value } = await readWithAbort(reader, options.signal);
        if (done) {
          parser.flush();
          lastEventId = parser.getLastEventId();
          for (let i = 0; i < queue.length; i += 1) {
            attempt = 0;
            yield queue[i]!;
            if (options.signal?.aborted) {
              throw options.signal.reason ?? new DOMException('Aborted', 'AbortError');
            }
          }
          queue.length = 0;
          break;
        }
        if (value) {
          parser.feed(value);
          lastEventId = parser.getLastEventId();
          for (let i = 0; i < queue.length; i += 1) {
            attempt = 0;
            yield queue[i]!;
            if (options.signal?.aborted) {
              throw options.signal.reason ?? new DOMException('Aborted', 'AbortError');
            }
          }
          queue.length = 0;
        }
      }
    } catch (readErr) {
      streamErrored = readErr;
    } finally {
      await reader.cancel().catch(() => {});
    }

    if (options.signal?.aborted) {
      throw options.signal.reason ?? new DOMException('Aborted', 'AbortError');
    }

    if (streamErrored !== null) {
      if (attempt >= maxRetries) {
        throw streamErrored;
      }
      const delay = computeBackoff(attempt++, serverRetryMs, options);
      await abortableSleep(delay, options.signal);
      continue;
    }

    if (!reconnectOnClose || attempt >= maxRetries) {
      return;
    }
    const delay = computeBackoff(attempt++, serverRetryMs, options);
    await abortableSleep(delay, options.signal);
  }
}

export function computeBackoff(
  attempt: number,
  serverRetryMs: number | undefined,
  options: StreamSseOptions,
): number {
  const rawBase = serverRetryMs ?? options.initialRetryMs ?? 500;
  const base = Number.isFinite(rawBase) ? Math.max(0, rawBase) : 500;
  const rawMax = options.maxRetryMs ?? DEFAULT_MAX_RETRY_MS;
  const max = Number.isFinite(rawMax) ? Math.min(Math.max(0, rawMax), MAX_TIMER_MS) : DEFAULT_MAX_RETRY_MS;
  const safeAttempt = Number.isFinite(attempt) ? Math.min(Math.max(0, Math.trunc(attempt)), 30) : 0;
  const raw = Math.min(max, base * 2 ** safeAttempt);
  const rawJitter = options.jitterRatio ?? 0.2;
  const jitter = Number.isFinite(rawJitter) ? Math.min(Math.max(0, rawJitter), 1) : 0.2;
  if (jitter <= 0) return Math.round(raw);
  const factor = 1 - jitter / 2 + Math.random() * jitter;
  return Math.min(MAX_TIMER_MS, Math.max(0, Math.round(raw * factor)));
}

/**
 * Drop-in migration signature compatible with `@microsoft/fetch-event-source`.
 */
export interface FetchEventSourceInit {
  method?: string;
  headers?: Record<string, string>;
  body?: BodyInit | null;
  signal?: AbortSignal;
  fetch?: typeof globalThis.fetch;
  /** Accepted as a universal cross-runtime no-op so Node.js / Workers code never touches `document`. */
  openWhenHidden?: boolean;
  onopen?: (response: Response) => Promise<void> | void;
  onmessage?: (ev: SseMessage) => void;
  onclose?: () => void;
  onerror?: (err: unknown) => Promise<number | null | undefined | void> | number | null | undefined | void;
  /** Default retry interval in ms when `onerror` returns `undefined` (matches `@microsoft/fetch-event-source` 1000ms default). */
  defaultRetryIntervalMs?: number;
}

export async function fetchEventSource(
  input: string | URL,
  init: FetchEventSourceInit = {},
): Promise<void> {
  void init.openWhenHidden;
  let lastEventId = '';
  let hasSeenId = false;
  let sessionId = '';

  while (true) {
    try {
      const gen = streamSse(input, {
        method: init.method,
        headers: init.headers,
        body: init.body,
        signal: init.signal,
        fetch: init.fetch,
        ...(hasSeenId ? { initialLastEventId: lastEventId } : {}),
        ...(sessionId ? { mcpSessionId: sessionId } : {}),
        onLastEventId: (id) => {
          lastEventId = id;
          hasSeenId = true;
        },
        onSessionId: (sid) => {
          sessionId = sid;
        },
        reconnectOnClose: false,
        maxRetries: 0,
        onResponse: async (res) => {
          if (init.onopen) {
            await init.onopen(res);
          } else if (!res.ok) {
            const body = await readErrorBody(res, init.signal);
            throw new SseHttpError(res.status, res.statusText, res.headers.get('content-type') ?? '', body);
          }
        },
      });

      for await (const msg of gen) {
        lastEventId = msg.id;
        init.onmessage?.(msg);
      }
      init.onclose?.();
      return;
    } catch (err) {
      if (init.signal?.aborted) {
        return;
      }
      if (!init.onerror) {
        throw err;
      }
      const retryDelay = await init.onerror(err);
      if (retryDelay === null || (typeof retryDelay === 'number' && retryDelay < 0)) {
        return;
      }
      const waitMs =
        typeof retryDelay === 'number' && Number.isFinite(retryDelay)
          ? retryDelay
          : (init.defaultRetryIntervalMs ?? 1000);
      try {
        await abortableSleep(waitMs, init.signal);
      } catch (sleepErr) {
        if (init.signal?.aborted) {
          return;
        }
        throw sleepErr;
      }
      continue;
    }
  }
}
