export const EventStreamContentType = 'text/event-stream';

export interface SseMessage {
  /** Defaults to `'message'` when `event:` field was omitted in the frame. */
  event: string;
  /** Concatenated `data:` lines joined by `\n`. */
  data: string;
  /** Persistent last-seen `id:` per WHATWG SSE specification. */
  id: string;
  /** Optional server-suggested reconnection delay (`retry:` field in ms). */
  retry?: number;
}

/**
 * Spec-compliant WHATWG Server-Sent Events streaming parser handling `\r\n`, `\n`,
 * and standalone `\r` line endings across arbitrary multi-byte UTF-8 chunk boundaries.
 */
export class SseParser {
  private readonly decoder = new TextDecoder('utf-8');
  private buffer = '';
  private trailingCr = false;
  private firstChunk = true;

  private eventType = '';
  private dataLines: string[] = [];
  private lastEventId = '';
  private retryMs: number | undefined = undefined;

  private readonly onEvent: (msg: SseMessage) => void;
  private readonly onRetry?: (retryMs: number) => void;
  private readonly onComment?: (comment: string) => void;

  constructor(callbacks: {
    onEvent: (msg: SseMessage) => void;
    onRetry?: (retryMs: number) => void;
    onComment?: (comment: string) => void;
    initialLastEventId?: string;
  }) {
    this.onEvent = callbacks.onEvent;
    this.onRetry = callbacks.onRetry;
    this.onComment = callbacks.onComment;
    if (callbacks.initialLastEventId) {
      this.lastEventId = callbacks.initialLastEventId;
    }
  }

  getLastEventId(): string {
    return this.lastEventId;
  }

  feed(chunk: Uint8Array | string): void {
    let text = typeof chunk === 'string' ? chunk : this.decoder.decode(chunk, { stream: true });
    if (this.firstChunk && text.length > 0) {
      this.firstChunk = false;
      if (text.charCodeAt(0) === 0xfeff) {
        text = text.slice(1);
      }
    }
    if (text.length === 0) {
      return;
    }
    if (this.trailingCr) {
      this.trailingCr = false;
      if (text.startsWith('\n')) {
        text = text.slice(1);
      }
    }
    if (text.endsWith('\r')) {
      this.trailingCr = true;
      text = text.slice(0, -1) + '\n';
    }
    this.buffer += text;

    let start = 0;
    for (let i = 0; i < this.buffer.length; i++) {
      const code = this.buffer.charCodeAt(i);
      if (code === 10 || code === 13) {
        const line = this.buffer.slice(start, i);
        if (code === 13 && this.buffer.charCodeAt(i + 1) === 10) {
          i++;
        }
        start = i + 1;
        this.processLine(line);
      }
    }
    this.buffer = start > 0 ? this.buffer.slice(start) : this.buffer;
  }

  flush(): void {
    this.trailingCr = false;
    const tail = this.decoder.decode();
    if (tail) this.feed(tail);
    if (this.buffer.length > 0) {
      const rem = this.buffer;
      this.buffer = '';
      this.processLine(rem);
    }
    // Per WHATWG SSE spec: an unterminated event at EOF without a trailing blank line is discarded
    this.resetFrame();
  }

  resetFrame(): void {
    this.eventType = '';
    this.dataLines = [];
    this.retryMs = undefined;
  }

  private processLine(line: string): void {
    if (line.length === 0) {
      this.dispatchFrame();
      return;
    }
    if (line.charCodeAt(0) === 58 /* ':' */) {
      this.onComment?.(line.slice(1).replace(/^ /, ''));
      return;
    }

    const colonIdx = line.indexOf(':');
    let field = line;
    let value = '';
    if (colonIdx !== -1) {
      field = line.slice(0, colonIdx);
      value = line.slice(colonIdx + 1);
      if (value.charCodeAt(0) === 32 /* ' ' */) {
        value = value.slice(1);
      }
    }

    switch (field) {
      case 'event':
        this.eventType = value;
        break;
      case 'data':
        this.dataLines.push(value);
        break;
      case 'id':
        // WHATWG spec: ignore `id` field if value contains U+0000 NULL
        if (!value.includes('\0')) {
          this.lastEventId = value;
        }
        break;
      case 'retry':
        if (/^\d+$/.test(value)) {
          const ms = Number(value);
          if (Number.isSafeInteger(ms) && ms >= 0) {
            this.retryMs = ms;
            this.onRetry?.(ms);
          }
        }
        break;
      default:
        break;
    }
  }

  private dispatchFrame(): void {
    if (this.dataLines.length === 0) {
      this.eventType = '';
      this.retryMs = undefined;
      return;
    }
    const msg: SseMessage = {
      event: this.eventType || 'message',
      data: this.dataLines.join('\n'),
      id: this.lastEventId,
      ...(this.retryMs !== undefined ? { retry: this.retryMs } : {}),
    };
    this.eventType = '';
    this.dataLines = [];
    this.retryMs = undefined;
    this.onEvent(msg);
  }
}
