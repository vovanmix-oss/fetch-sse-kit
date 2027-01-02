export const EventStreamContentType = 'text/event-stream';

export interface SseMessage {
  /** Defaults to `'message'` when `event:` field was omitted or empty in the frame. */
  event: string;
  /** Concatenated `data:` lines joined by `\n`. */
  data: string;
  /** Persistent last-seen `id:` per WHATWG SSE specification. */
  id: string;
  /** Optional server-suggested reconnection delay (`retry:` field in ms). */
  retry?: number;
}

export interface SseParserCallbacks {
  onEvent: (msg: SseMessage) => void;
  onRetry?: (retryMs: number) => void;
  onComment?: (comment: string) => void;
  onId?: (id: string) => void;
  initialLastEventId?: string;
}

/**
 * Spec-compliant WHATWG Server-Sent Events streaming parser handling `\r\n`, `\n`,
 * and standalone `\r` line endings across arbitrary multi-byte UTF-8 chunk boundaries
 * in true linear O(N) time without V8 ConsString flattening overhead.
 */
export class SseParser {
  private readonly decoder = new TextDecoder('utf-8', { ignoreBOM: true });
  private pendingChunks: string[] = [];
  private trailingCr = false;
  private firstChunk = true;

  private eventType = '';
  private dataLines: string[] = [];
  private pendingId: string | undefined = undefined;
  private lastEventId = '';
  private seenId = false;
  private retryMs: number | undefined = undefined;

  private readonly onEvent: (msg: SseMessage) => void;
  private readonly onRetry?: (retryMs: number) => void;
  private readonly onComment?: (comment: string) => void;
  private readonly onId?: (id: string) => void;

  constructor(callbacks: SseParserCallbacks) {
    this.onEvent = callbacks.onEvent;
    this.onRetry = callbacks.onRetry;
    this.onComment = callbacks.onComment;
    this.onId = callbacks.onId;
    if (callbacks.initialLastEventId !== undefined) {
      this.lastEventId = callbacks.initialLastEventId;
      if (callbacks.initialLastEventId.length > 0) {
        this.seenId = true;
      }
    }
  }

  getLastEventId(): string {
    return this.lastEventId;
  }

  hasSeenId(): boolean {
    return this.seenId;
  }

  feed(chunk: Uint8Array | string): void {
    let text = typeof chunk === 'string' ? chunk : this.decoder.decode(chunk, { stream: true });
    if (text.length === 0) {
      return;
    }
    if (this.firstChunk) {
      this.firstChunk = false;
      if (text.charCodeAt(0) === 0xfeff) {
        text = text.slice(1);
        if (text.length === 0) {
          return;
        }
      }
    }
    if (this.trailingCr) {
      this.trailingCr = false;
      if (text.charCodeAt(0) === 10 /* '\n' */) {
        text = text.slice(1);
        if (text.length === 0) {
          return;
        }
      }
    }
    if (text.charCodeAt(text.length - 1) === 13 /* '\r' */) {
      this.trailingCr = true;
    }

    let start = 0;
    for (let i = 0; i < text.length; i++) {
      const code = text.charCodeAt(i);
      if (code === 10 || code === 13) {
        const piece = text.slice(start, i);
        let line: string;
        if (this.pendingChunks.length > 0) {
          this.pendingChunks.push(piece);
          line = this.pendingChunks.join('');
          this.pendingChunks.length = 0;
        } else {
          line = piece;
        }
        if (code === 13 && text.charCodeAt(i + 1) === 10) {
          i++;
        }
        start = i + 1;
        this.processLine(line);
      }
    }
    if (start === 0) {
      this.pendingChunks.push(text);
    } else if (start < text.length) {
      this.pendingChunks.push(text.slice(start));
    }
  }

  flush(): void {
    this.trailingCr = false;
    const tail = this.decoder.decode();
    if (tail.length > 0) {
      this.feed(tail);
    }
    // Per WHATWG HTML § 9.2.6: any unterminated line or event at EOF without a final blank line is discarded
    this.pendingChunks.length = 0;
    this.resetFrame();
  }

  resetFrame(): void {
    this.eventType = '';
    this.dataLines = [];
    this.pendingId = undefined;
    this.retryMs = undefined;
  }

  private processLine(line: string): void {
    if (line.length === 0) {
      this.dispatchFrame();
      return;
    }
    if (line.charCodeAt(0) === 58 /* ':' */) {
      const comment = line.charCodeAt(1) === 32 ? line.slice(2) : line.slice(1);
      this.onComment?.(comment);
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
        // WHATWG spec: buffer `id` for commit on frame dispatch unless value contains U+0000 NULL
        if (!value.includes('\0')) {
          this.pendingId = value;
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
    // WHATWG HTML § 9.2.6 Step 1: commit last event ID buffer on blank-line dispatch (including id-only priming frames)
    if (this.pendingId !== undefined) {
      this.lastEventId = this.pendingId;
      this.pendingId = undefined;
      this.seenId = true;
      this.onId?.(this.lastEventId);
    }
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
