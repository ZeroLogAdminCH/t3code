import { OrchestrationV2ThreadShellJson } from "@t3tools/contracts/orchestrationV2";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as SchemaIssue from "effect/SchemaIssue";

import { yieldToHostTimer } from "./hostYield.ts";
import { StoredOrchestrationShellSnapshot } from "./orchestrationCache.ts";

const ROWS_PER_CHUNK = 32;

const encodeJsonString = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));

const toJsonSchemaError = (cause: unknown) =>
  new Schema.SchemaError(
    new SchemaIssue.InvalidValue({
      message: cause instanceof Error ? cause.message : String(cause),
    }),
  );

const encodeThreadChunk = Schema.encodeEffect(Schema.Array(OrchestrationV2ThreadShellJson));
const EncodedRows = Schema.Array(Schema.Unknown);
const encodeEnvelopeObject = Schema.encodeEffect(
  StoredOrchestrationShellSnapshot.mapFields((fields) => ({
    ...fields,
    snapshot: fields.snapshot.mapFields((snapshotFields) => ({
      ...snapshotFields,
      threads: EncodedRows,
      archivedThreads: EncodedRows,
    })),
  })),
);

function serializeEnvelopeWithPreEncodedThreads(
  envelope: Record<string, unknown>,
  threadsJson: ReadonlyArray<string>,
  archivedThreadsJson: ReadonlyArray<string>,
): string {
  const parts: Array<string> = [];
  for (const [key, value] of Object.entries(envelope)) {
    if (value === undefined) continue;
    if (key === "snapshot" && typeof value === "object" && value !== null) {
      const snapParts: Array<string> = [];
      for (const [snapKey, snapVal] of Object.entries(value as Record<string, unknown>)) {
        if (snapVal === undefined) continue;
        if (snapKey === "threads") {
          snapParts.push(`"threads":[${threadsJson.join(",")}]`);
        } else if (snapKey === "archivedThreads") {
          snapParts.push(`"archivedThreads":[${archivedThreadsJson.join(",")}]`);
        } else {
          snapParts.push(`${JSON.stringify(snapKey)}:${JSON.stringify(snapVal)}`);
        }
      }
      parts.push(`"snapshot":{${snapParts.join(",")}}`);
    } else {
      parts.push(`${JSON.stringify(key)}:${JSON.stringify(value)}`);
    }
  }
  return `{${parts.join(",")}}`;
}

/**
 * Caches each immutable row's canonical JSON string by reference so warm snapshots only encode
 * and stringify new or replaced rows. `yieldToHost` defaults to a zero-delay timer.
 */
export function makeStoredShellSnapshotEncoder(
  options: {
    readonly rowsPerChunk?: number;
    readonly yieldToHost?: Effect.Effect<void>;
  } = {},
) {
  const yieldToHost = options.yieldToHost ?? yieldToHostTimer;
  const rowsPerChunk = options.rowsPerChunk ?? ROWS_PER_CHUNK;
  const encodedRowsJson = new WeakMap<OrchestrationV2ThreadShellJson, string>();

  return Effect.fnUntraced(function* (stored: typeof StoredOrchestrationShellSnapshot.Type) {
    let hasWorked = false;
    const yieldBetweenChunks = Effect.suspend(() => {
      if (hasWorked) return yieldToHost;
      hasWorked = true;
      return Effect.void;
    });
    const encodeMisses =
      /* Cache encoding runs for shell update batches; avoid tracing each batch. */
      Effect.fnUntraced(function* (misses: ReadonlyArray<OrchestrationV2ThreadShellJson>) {
        yield* yieldBetweenChunks;
        const chunk = yield* encodeThreadChunk(misses);
        for (let index = 0; index < chunk.length; index += 1) {
          const json = yield* encodeJsonString(chunk[index]);
          encodedRowsJson.set(misses[index]!, json);
        }
      });
    const encodeRows =
      /* Cache encoding runs for shell update batches; avoid tracing each batch. */
      Effect.fnUntraced(function* (rows: ReadonlyArray<OrchestrationV2ThreadShellJson>) {
        let misses: Array<OrchestrationV2ThreadShellJson> = [];
        for (const row of rows) {
          if (encodedRowsJson.has(row)) continue;
          misses.push(row);
          if (misses.length >= rowsPerChunk) {
            yield* encodeMisses(misses);
            misses = [];
          }
        }
        if (misses.length > 0) yield* encodeMisses(misses);
        return rows.map((row) => encodedRowsJson.get(row)!);
      });

    const { snapshot } = stored;
    const threadsJson = yield* encodeRows(snapshot.threads);
    const archivedThreadsJson = yield* encodeRows(snapshot.archivedThreads);
    if (hasWorked) yield* yieldToHost;
    const encodedEnvelope = (yield* encodeEnvelopeObject({
      ...stored,
      snapshot: { ...snapshot, threads: [], archivedThreads: [] },
    })) as Record<string, unknown>;
    return yield* Effect.try({
      try: () =>
        serializeEnvelopeWithPreEncodedThreads(encodedEnvelope, threadsJson, archivedThreadsJson),
      catch: toJsonSchemaError,
    });
  });
}
