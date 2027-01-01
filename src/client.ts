import { EventStreamContentType, SseParser, type SseMessage } from './parser.js';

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
  return new Promise<void>((resolve, reject) => {
    const onAbort = (): void => {
      clearTimeout(timer);
      reject(signal?.reason ?? new DOMException('Aborted', 'AbortError'));
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

async function resolveHeaders(h?: DynamicHeaders): Promise<Record<string, string>> {
  if (!h) return {};
  if (typeof h === 'function') return { ...(await h()) };
  return { ...h };
}

async function readErrorBody(res: Response): Promise<unknown> {
  const ct = res.headers.get('content-type') ?? '';
  const text = await res.text().catch(() => '');
  if (ct.includes('application/json') && text) {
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
export async function* streamSse(url: string | URL, options: StreamSseOptions = {}): AsyncGenerator<SseMessage, void, void> {
  const fetchFn = options.fetch ?? globalThis.fetch;
  const method = (options.method ?? (options.jsonBody !== undefined || options.body !== undefined ? 'POST' : 'GET')).toUpperCase();
  const reconnectOnClose = options.reconnectOnClose ?? method === 'GET';
  const maxRetries = options.maxRetries ?? 3;
  let serverRetryMs: number | undefined;
  let lastEventId = options.initialLastEventId ?? '';
  let sessionId = options.mcpSessionId ?? '';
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
    if (lastEventId) {
      for (const k of Object.keys(hdrs)) {
        if (k.toLowerCase() === 'last-event-id') delete hdrs[k];
      }
      hdrs['Last-Event-ID'] = lastEventId;
    }
    if (sessionId && !Object.keys(hdrs).some((k) => k.toLowerCase() === 'mcp-session-id')) {
      hdrs['Mcp-Session-Id'] = sessionId;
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
    if (respSession && respSession !== sessionId) {
      sessionId = respSession;
      options.onSessionId?.(respSession);
    }

    await options.onResponse?.(response);

    if (!response.ok) {
      const errBody = await readErrorBody(response);
      if (retryStatuses.has(response.status) && attempt < maxRetries && !options.signal?.aborted) {
        const rawRa = (response.headers.get('retry-after') ?? '').trim();
        let retryAfterMs: number | undefined;
        if (rawRa) {
          const sec = Number(rawRa);
          if (Number.isFinite(sec) && sec >= 0) {
            retryAfterMs = Math.round(sec * 1000);
          } else {
            const dateMs = Date.parse(rawRa);
            if (!Number.isNaN(dateMs)) {
              retryAfterMs = Math.max(0, dateMs - Date.now());
            }
          }
        }
        const delay = retryAfterMs !== undefined
          ? (attempt++, retryAfterMs)
          : computeBackoff(attempt++, serverRetryMs, options);
        await abortableSleep(delay, options.signal);
        continue;
      }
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
    const contentType = (response.headers.get('content-type') ?? '').toLowerCase();
    if (options.allowJsonResponse && contentType.includes('application/json')) {
      const text = await response.text();
      yield { event: 'json', data: text, id: lastEventId };
      return;
    }
    if (!contentType.includes(EventStreamContentType)) {
      const errBody = await readErrorBody(response);
      throw new SseHttpError(
        response.status,
        `Expected content-type '${EventStreamContentType}', got '${contentType}'`,
        contentType,
        errBody,
      );
    }

    if (!response.body) {
      return;
    }

    // Connection succeeded -> reset consecutive error attempt counter
    attempt = 0;

    const queue: SseMessage[] = [];
    const parser = new SseParser({
      initialLastEventId: lastEventId,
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

    if (!reconnectOnClose) {
      return;
    }
    if (attempt >= maxRetries) {
      return;
    }
    const delay = computeBackoff(attempt++, serverRetryMs, options);
    await abortableSleep(delay, options.signal);
  }
}

function computeBackoff(
  attempt: number,
  serverRetryMs: number | undefined,
  options: StreamSseOptions,
): number {
  const base = serverRetryMs ?? options.initialRetryMs ?? 500;
  const max = options.maxRetryMs ?? 15_000;
  const raw = Math.min(max, base * 2 ** attempt);
  const jitter = options.jitterRatio ?? 0.2;
  if (jitter <= 0) return raw;
  const factor = 1 - jitter / 2 + Math.random() * jitter;
  return Math.round(raw * factor);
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
  // Note: `openWhenHidden` is accepted cleanly without touching `document` in Node/Workers!
  void init.openWhenHidden;
  let lastEventId = '';

  while (true) {
    try {
      const gen = streamSse(input, {
        method: init.method,
        headers: init.headers,
        body: init.body,
        signal: init.signal,
        fetch: init.fetch,
        initialLastEventId: lastEventId,
        reconnectOnClose: false,
        maxRetries: 0,
        onResponse: async (res) => {
          if (init.onopen) {
            await init.onopen(res);
          } else if (!res.ok) {
            const body = await readErrorBody(res);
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
      // Match @microsoft/fetch-event-source contract:
      // - rethrow -> abort and reject
      // - return number >= 0 -> retry after number ms
      // - return undefined -> retry after defaultRetryIntervalMs (1000ms)
      // - return null or negative -> stop cleanly without throwing
      const retryDelay = await init.onerror(err);
      if (retryDelay === null || (typeof retryDelay === 'number' && retryDelay < 0)) {
        return;
      }
      const waitMs = typeof retryDelay === 'number' ? retryDelay : (init.defaultRetryIntervalMs ?? 1000);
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
