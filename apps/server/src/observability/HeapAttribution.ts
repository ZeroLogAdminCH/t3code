import * as NodeV8 from "node:v8";

import * as Effect from "effect/Effect";
import type * as Scope from "effect/Scope";
import * as Tracer from "effect/Tracer";

const MB = 1024 * 1024;
// Smaller growth is noise from concurrent fibers; an attribute on every span would bloat exports.
const SPAN_GROWTH_ATTRIBUTE_BYTES = 8 * MB;
const SPIKE_GROWTH_BYTES = 128 * MB;
const SPIKE_WINDOW_SAMPLES = 10;
const SPIKE_COOLDOWN_SAMPLES = 60;
const RECENT_SPANS = 32;
const REPORTED_SPANS = 8;

const readHeapUsedUncached = () => NodeV8.getHeapStatistics().used_heap_size;

// Cache NodeV8.getHeapStatistics() briefly on the hot span path (~10 calls/s max vs 40k/s)
// while keeping injected test probes uncached and deterministic.
const HEAP_CACHE_TTL_MS = 100;
let cachedHeapUsed = 0;
let cachedHeapAtMs = Number.NEGATIVE_INFINITY;
const readHeapUsedCached = () => {
  const now = performance.now();
  if (now - cachedHeapAtMs >= HEAP_CACHE_TTL_MS) {
    cachedHeapUsed = readHeapUsedUncached();
    cachedHeapAtMs = now;
  }
  return cachedHeapUsed;
};

interface Growth {
  readonly name: string;
  readonly growthBytes: number;
}

class HeapTrackedSpan implements Tracer.Span {
  readonly _tag = "Span" as const;
  private readonly inner: Tracer.Span;
  private readonly onEnd: (span: Tracer.Span) => void;

  constructor(inner: Tracer.Span, onEnd: (span: Tracer.Span) => void) {
    this.inner = inner;
    this.onEnd = onEnd;
  }

  get name() {
    return this.inner.name;
  }
  get spanId() {
    return this.inner.spanId;
  }
  get traceId() {
    return this.inner.traceId;
  }
  get parent() {
    return this.inner.parent;
  }
  get annotations() {
    return this.inner.annotations;
  }
  get attributes() {
    return this.inner.attributes;
  }
  get status() {
    return this.inner.status;
  }
  get links() {
    return this.inner.links;
  }
  get sampled() {
    return this.inner.sampled;
  }
  get kind() {
    return this.inner.kind;
  }

  end(endTime: bigint, exit: Parameters<Tracer.Span["end"]>[1]): void {
    this.onEnd(this.inner);
    this.inner.end(endTime, exit);
  }

  attribute(key: string, value: unknown): void {
    this.inner.attribute(key, value);
  }

  event(name: string, startTime: bigint, attributes?: Record<string, unknown>): void {
    this.inner.event(name, startTime, attributes);
  }

  addLinks(links: ReadonlyArray<Tracer.SpanLink>): void {
    this.inner.addLinks(links);
  }
}

/**
 * Heap growth is approximate: it includes other fibers' allocations and GC, so it names
 * suspects, not culprits. A spike lists what was open or just grew.
 */
export const make = (tracer: Tracer.Tracer, heapUsed?: () => number) =>
  Effect.sync(() => {
    const readForSpan = heapUsed ?? readHeapUsedCached;
    const readForSample = heapUsed ?? readHeapUsedUncached;
    const open = new Map<
      Tracer.Span,
      { readonly name: string; readonly startHeap: number; readonly startTick: number }
    >();
    const recent: Array<Growth & { readonly endTick: number }> = [];
    const samples: Array<number> = [];
    let cooldown = 0;
    let tick = 0;

    const finishSpan = (span: Tracer.Span) => {
      const tracked = open.get(span);
      if (tracked === undefined) return;
      open.delete(span);
      // Spans open since before the spike window (e.g. long-lived subscriptions) would claim unrelated growth.
      if (tick - tracked.startTick > SPIKE_WINDOW_SAMPLES) return;
      const growthBytes = readForSpan() - tracked.startHeap;
      if (growthBytes >= SPAN_GROWTH_ATTRIBUTE_BYTES) {
        span.attribute("memory.heap_growth_bytes", growthBytes);
        recent.push({ name: tracked.name, growthBytes, endTick: tick });
        if (recent.length > RECENT_SPANS) recent.shift();
      }
    };

    const SKIP_HEAP_SPAN_NAMES = new Set([
      "sqlite",
      "sql.transaction",
      "VcsProjectConfig.resolveKind",
      "VcsDriverRegistry.detect",
      "VcsDriverRegistry.resolve",
      "orchestrationV2.EventSink.write",
      "EventStoreV2.append",
      "ProjectionStore.getThread",
      "ProjectionStore.getThreadRecords",
      "ProjectionStore.getRun",
      "ProjectionStore.readCanonicalProjection",
      "ws.orchestrationV2.projectShellItems",
    ]);

    const wrapped = Tracer.make({
      ...(tracer.context === undefined ? {} : { context: tracer.context }),
      span(options) {
        const span = tracer.span(options);
        // Skip per-span heap bookkeeping for ultra-hot SQLite, projection, and VCS cache micro-spans in production.
        if (heapUsed === undefined && SKIP_HEAP_SPAN_NAMES.has(options.name)) {
          return span;
        }
        const startHeap = readForSpan();
        open.set(span, { name: options.name, startHeap, startTick: tick });
        return new HeapTrackedSpan(span, finishSpan);
      },
    });

    // Untraced: it runs every second and only emits a span when the heap spikes.
    const sample = Effect.fnUntraced(function* () {
      const heap = readForSample();
      if (heapUsed === undefined) {
        cachedHeapUsed = heap;
        cachedHeapAtMs = performance.now();
      }
      tick++;
      samples.push(heap);
      if (samples.length > SPIKE_WINDOW_SAMPLES) samples.shift();
      if (cooldown > 0) {
        cooldown--;
        return;
      }
      const growthBytes = heap - Math.min(...samples);
      if (growthBytes < SPIKE_GROWTH_BYTES) return;
      cooldown = SPIKE_COOLDOWN_SAMPLES;
      const suspects = [
        // Spans open since before the window, such as subscriptions, would claim all of its growth.
        ...[...open.values()]
          .filter(({ startTick }) => tick - startTick <= samples.length)
          .map(({ name, startHeap }) => ({ name, growthBytes: heap - startHeap })),
        ...recent.filter(({ endTick }) => tick - endTick <= samples.length),
      ]
        .filter((suspect) => suspect.growthBytes >= SPAN_GROWTH_ATTRIBUTE_BYTES)
        .toSorted((left, right) => right.growthBytes - left.growthBytes)
        .slice(0, REPORTED_SPANS)
        .map(({ name, growthBytes }) => `${name} +${Math.round(growthBytes / MB)} MB`);
      recent.length = 0;
      // A span, not a log: this fiber starts before the server logger is provided.
      yield* Effect.void.pipe(
        Effect.withSpan("server.heap.spike", {
          root: true,
          level: "Warn",
          attributes: {
            heapUsedMb: Math.round(heap / MB),
            growthMb: Math.round(growthBytes / MB),
            suspects,
          },
        }),
      );
    });

    const run: Effect.Effect<void, never, Scope.Scope> = sample().pipe(
      Effect.andThen(Effect.sleep("1 second")),
      Effect.forever,
      Effect.withTracer(wrapped),
      Effect.forkScoped,
      Effect.asVoid,
    );

    return { tracer: wrapped, run };
  });
