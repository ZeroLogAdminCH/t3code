import type {
  ResourceAttributionEntry,
  ResourceAttributionSnapshot,
} from "@t3tools/contracts/resourceTelemetry";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

export interface ResourceAttributionRecord {
  readonly component: string;
  readonly operation: string;
  readonly logicalReadBytes?: number;
  readonly logicalWriteBytes?: number;
  readonly count?: number;
  readonly durationMs?: number;
}

export class ResourceAttribution extends Context.Service<
  ResourceAttribution,
  {
    readonly record: (input: ResourceAttributionRecord) => Effect.Effect<void>;
    readonly snapshot: Effect.Effect<ResourceAttributionSnapshot>;
  }
>()("t3/resourceTelemetry/ResourceAttribution") {}

function key(input: Pick<ResourceAttributionRecord, "component" | "operation">): string {
  return `${input.component}\u0000${input.operation}`;
}

function nonNegativeInteger(value: number | undefined, fallback: number): number {
  if (value === undefined) return fallback;
  if (!Number.isFinite(value)) return 0;
  return Math.max(0, Math.round(value));
}

interface MutableResourceAttributionEntry {
  readonly component: string;
  readonly operation: string;
  logicalReadBytes: number;
  logicalWriteBytes: number;
  count: number;
  durationMs: number;
}

const make = Effect.sync(() => {
  const entries = new Map<string, MutableResourceAttributionEntry>();

  const record: ResourceAttribution["Service"]["record"] = (input) =>
    Effect.sync(() => {
      const entryKey = key(input);
      const existing = entries.get(entryKey);
      const readBytes = nonNegativeInteger(input.logicalReadBytes, 0);
      const writeBytes = nonNegativeInteger(input.logicalWriteBytes, 0);
      const count = nonNegativeInteger(input.count, 1);
      const durationMs = nonNegativeInteger(input.durationMs, 0);
      if (existing === undefined) {
        entries.set(entryKey, {
          component: input.component,
          operation: input.operation,
          logicalReadBytes: readBytes,
          logicalWriteBytes: writeBytes,
          count,
          durationMs,
        });
      } else {
        existing.logicalReadBytes += readBytes;
        existing.logicalWriteBytes += writeBytes;
        existing.count += count;
        existing.durationMs += durationMs;
      }
    });

  return ResourceAttribution.of({
    record,
    snapshot: Effect.gen(function* () {
      const readAt = yield* DateTime.now;
      const list: Array<ResourceAttributionEntry> = [];
      for (const entry of entries.values()) {
        list.push({
          component: entry.component,
          operation: entry.operation,
          logicalReadBytes: entry.logicalReadBytes,
          logicalWriteBytes: entry.logicalWriteBytes,
          count: entry.count,
          durationMs: entry.durationMs,
        });
      }
      return {
        readAt,
        entries: list.toSorted((left, right) => right.logicalWriteBytes - left.logicalWriteBytes),
      };
    }),
  });
});

export const layer = Layer.effect(ResourceAttribution, make);
