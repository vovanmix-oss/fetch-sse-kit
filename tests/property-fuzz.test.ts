import assert from 'node:assert/strict';
import { createParser } from 'eventsource-parser';
import fc from 'fast-check';
import { describe, it } from 'vitest';
import { SseParser, computeBackoff } from '../src/index.js';

describe('fast-check differential fuzzing vs eventsource-parser & WHATWG SSE invariants', () => {
  const lineSepArb = fc.constantFrom('\n', '\r\n', '\r');
  const safeTextArb = fc
    .string({ unit: 'grapheme-composite', maxLength: 24 })
    .map((s) => s.replace(/[\r\n]/g, ' '));

  const lineArb = fc.oneof(
    safeTextArb.map((v) => `data: ${v}`),
    safeTextArb.map((v) => `data:${v}`),
    fc.constant('data'),
    safeTextArb.map((v) => `event: ${v}`),
    fc.constant('event'),
    safeTextArb.map((v) => `id: ${v}`),
    fc.constant('id:'),
    fc.constant('id: bad\0null'),
    fc.integer({ min: 0, max: 60_000 }).map((n) => `retry: ${n}`),
    fc.constantFrom('retry: -5', 'retry: 1.5', 'retry: abc'),
    safeTextArb.map((v) => `: ${v}`),
    safeTextArb.map((v) => `:${v}`),
    fc.constant(':'),
    safeTextArb.filter((v) => !v.includes(':') && v.length > 0 && !['data', 'event', 'id', 'retry'].includes(v)),
    fc.constant(''),
  );

  it('matches eventsource-parser across 160 random byte-split UTF-8 & mixed CR/LF/CRLF streams', () => {
    const enc = new TextEncoder();

    // Exact regression test for the Node 24 split-double-BOM counterexample shrunk by fast-check on CI:
    {
      const splitDoubleBom = enc.encode('\uFEFF\uFEFFretry: 0\nevent: \n\n');
      const retries: number[] = [];
      const p = new SseParser({ onEvent: () => {}, onRetry: (r) => retries.push(r) });
      p.feed(splitDoubleBom.subarray(0, 1));
      p.feed(splitDoubleBom.subarray(1, 6));
      p.feed(splitDoubleBom.subarray(6));
      p.flush();
      assert.deepEqual(retries, []);
    }

    fc.assert(
      fc.property(
        fc.constantFrom('', '\uFEFF', '\uFEFF\uFEFF'),
        fc.array(fc.tuple(lineArb, lineSepArb), { minLength: 1, maxLength: 25 }),
        fc.array(fc.integer({ min: 0, max: 11 }), { minLength: 1, maxLength: 40 }),
        (bomPrefix, pairs, chunkSizes) => {
          // Use ignoreBOM: true + single JS BOM strip for the reference feed too, avoiding Node 24's
          // C++ TextDecoder(ignoreBOM:false) double-BOM strip when chunk 1 splits [0xEF] from [0xBB,0xBF,0xEF,0xBB,0xBF]
          const dec = new TextDecoder('utf-8', { ignoreBOM: true });
          let refFirstChunk = true;
          const feedRef = (refParser: ReturnType<typeof createParser>, s: string): void => {
            if (s.length === 0) return;
            let chunk = s;
            if (refFirstChunk) {
              refFirstChunk = false;
              if (chunk.charCodeAt(0) === 0xfeff) {
                chunk = chunk.slice(1);
                if (chunk.length === 0) return;
              }
            }
            refParser.feed(chunk);
          };

          const fullStream = bomPrefix + pairs.map(([l, sep]) => l + sep).join('') + '\n';
          const bytes = enc.encode(fullStream);

          const ourEvents: Array<{ event: string; data: string }> = [];
          const ourComments: string[] = [];
          const ourRetries: number[] = [];

          const refEvents: Array<{ event: string; data: string }> = [];
          const refComments: string[] = [];
          const refRetries: number[] = [];

          const ours = new SseParser({
            onEvent: (e) => ourEvents.push({ event: e.event, data: e.data }),
            onComment: (c) => ourComments.push(c),
            onRetry: (r) => ourRetries.push(r),
          });
          const ref = createParser({
            onEvent: (e) => refEvents.push({ event: e.event || 'message', data: e.data }),
            onComment: (c) => refComments.push(c),
            onRetry: (r) => refRetries.push(r),
          });

          let offset = 0;
          let step = 0;
          while (offset < bytes.length) {
            const size = chunkSizes[step % chunkSizes.length]!;
            step += 1;
            const slice = bytes.subarray(offset, offset + size);
            offset += size;
            ours.feed(slice);
            feedRef(ref, dec.decode(slice, { stream: true }));
            if (size === 0 && offset < bytes.length) {
              const one = bytes.subarray(offset, offset + 1);
              offset += 1;
              ours.feed(one);
              feedRef(ref, dec.decode(one, { stream: true }));
            }
          }
          feedRef(ref, dec.decode());
          ours.flush();

          assert.deepEqual(ourEvents, refEvents);
          assert.deepEqual(
            ourComments.filter((c) => c.length > 0),
            refComments.filter((c) => c.length > 0),
          );
          assert.deepEqual(ourRetries, refRetries);
        },
      ),
      { numRuns: 160 },
    );
  });

  it('produces identical results for string vs arbitrary Uint8Array splits including multi-byte emoji, consecutive CRs, & BOMs', () => {
    const enc = new TextEncoder();
    fc.assert(
      fc.property(
        fc.constantFrom('', '\uFEFF', '\uFEFF\uFEFF'),
        fc.array(fc.tuple(lineArb, lineSepArb), { minLength: 1, maxLength: 20 }),
        fc.integer({ min: 1, max: 7 }),
        (bom, pairs, splitStride) => {
          const full = bom + pairs.map(([l, sep]) => l + sep).join('') + '\r\n';
          const strEvents: unknown[] = [];
          const byteEvents: unknown[] = [];

          const pStr = new SseParser({ onEvent: (e) => strEvents.push(e) });
          pStr.feed(full);
          pStr.flush();

          const pBytes = new SseParser({ onEvent: (e) => byteEvents.push(e) });
          const raw = enc.encode(full);
          for (let i = 0; i < raw.length; i += splitStride) {
            pBytes.feed(raw.subarray(i, i + splitStride));
          }
          pBytes.flush();

          assert.deepEqual(byteEvents, strEvents);
          assert.equal(pBytes.getLastEventId(), pStr.getLastEventId());
          assert.equal(pBytes.hasSeenId(), pStr.hasSeenId());
        },
      ),
      { numRuns: 160 },
    );
  });

  it('ignores unsafe integer overflow retry values > Number.MAX_SAFE_INTEGER', () => {
    const retries: number[] = [];
    const p = new SseParser({ onEvent: () => {}, onRetry: (r) => retries.push(r) });
    p.feed('retry: 9007199254740993\n\nretry: 2500\n\n');
    p.flush();
    assert.deepEqual(retries, [2500]);
  });

  it('enforces safe non-negative 32-bit timer bounds in computeBackoff across extreme fuzzed inputs', () => {
    fc.assert(
      fc.property(
        fc.double({ noDefaultInfinity: false, noNaN: false }),
        fc.option(fc.double({ noDefaultInfinity: false, noNaN: false }), { nil: undefined }),
        fc.double({ noDefaultInfinity: false, noNaN: false }),
        fc.double({ noDefaultInfinity: false, noNaN: false }),
        fc.double({ noDefaultInfinity: false, noNaN: false }),
        (attempt, serverRetryMs, initialRetryMs, maxRetryMs, jitterRatio) => {
          const delay = computeBackoff(attempt, serverRetryMs, {
            initialRetryMs,
            maxRetryMs,
            jitterRatio,
          });
          assert.ok(Number.isInteger(delay), `Expected integer delay, got ${delay}`);
          assert.ok(delay >= 0 && delay <= 2_147_483_647, `Delay out of 32-bit range: ${delay}`);
        },
      ),
      { numRuns: 150 },
    );
  });
});
