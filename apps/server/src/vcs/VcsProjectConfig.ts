import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import { VcsDriverKind, type VcsDriverKind as VcsDriverKindType } from "@t3tools/contracts/vcs";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { routineSpan } from "@t3tools/shared/observability";
import { fromLenientJson } from "@t3tools/shared/schemaJson";

const RESOLVE_CACHE_TTL_MS = 2_000;
const RESOLVE_CACHE_CAPACITY = 2_048;
// Only cache under wall-clock time so TestClock-based unit tests see immediate disk updates.
const LIVE_CLOCK_EPOCH_MS = 1_000_000_000_000;

const ProjectVcsConfig = Schema.Struct({
  vcs: Schema.optional(
    Schema.Struct({
      kind: Schema.optional(VcsDriverKind),
    }),
  ),
  vcsKind: Schema.optional(VcsDriverKind),
});
const ProjectVcsConfigJson = fromLenientJson(ProjectVcsConfig);
const decodeProjectVcsConfigJson = Schema.decodeUnknownEffect(ProjectVcsConfigJson);

type ProjectVcsConfigFile = typeof ProjectVcsConfig.Type;

export interface VcsProjectConfigResolveInput {
  readonly cwd: string;
  readonly requestedKind?: VcsDriverKindType | "auto";
  readonly refresh?: boolean;
}

export class VcsProjectConfigError extends Schema.TaggedError<VcsProjectConfigError>()(
  "VcsProjectConfigError",
  {
    operation: Schema.Literals(["inspect", "read", "decode"]),
    cwd: Schema.String,
    configPath: Schema.String,
    cause: Schema.Defect(),
  },
) {
  override get message(): string {
    return `Failed to ${this.operation} VCS project config at ${this.configPath}.`;
  }
}

export class VcsProjectConfig extends Context.Service<
  VcsProjectConfig,
  {
    readonly resolveKind: (
      input: VcsProjectConfigResolveInput,
    ) => Effect.Effect<VcsDriverKindType | "auto">;
  }
>()("t3/vcs/VcsProjectConfig") {}

function configuredKind(config: ProjectVcsConfigFile): VcsDriverKindType | "auto" {
  return config.vcs?.kind ?? config.vcsKind ?? "auto";
}

const logVcsProjectConfigError = (error: VcsProjectConfigError) =>
  Effect.logWarning(error).pipe(
    Effect.annotateLogs({
      operation: error.operation,
      cwd: error.cwd,
      configPath: error.configPath,
      errorTag: error._tag,
    }),
  );

/** @public */
export const make = Effect.gen(function* () {
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const resolvedCache = new Map<
    string,
    {
      readonly kind: VcsDriverKindType | "auto";
      readonly configPath: string | null;
      readonly configToken: string;
      readonly expiresAtMs: number;
    }
  >();

  const statConfigToken = (configPath: string) =>
    fileSystem.stat(configPath).pipe(
      Effect.map(
        (info) =>
          `${Option.getOrElse(info.ino, () => "")}:${info.size}:${Option.match(info.mtime, {
            onNone: () => "",
            onSome: (mtime) => mtime.getTime(),
          })}`,
      ),
      Effect.orElseSucceed(() => "-"),
    );

  const findConfigPath = Effect.fnUntraced(function* (cwd: string) {
    let current = cwd;
    while (true) {
      const candidate = path.join(current, ".t3code", "vcs.json");
      const exists = yield* fileSystem.exists(candidate).pipe(
        Effect.mapError(
          (cause) =>
            new VcsProjectConfigError({
              operation: "inspect",
              cwd,
              configPath: candidate,
              cause,
            }),
        ),
        Effect.catchTags({
          VcsProjectConfigError: (error) => logVcsProjectConfigError(error).pipe(Effect.as(false)),
        }),
      );
      if (exists) {
        return Option.some(candidate);
      }

      const parent = path.dirname(current);
      if (parent === current) {
        return Option.none();
      }
      current = parent;
    }
  });

  const readConfiguredKind = Effect.fn("VcsProjectConfig.readConfiguredKind")(function* (
    cwd: string,
    configPath: string,
  ) {
    const raw = yield* fileSystem.readFileString(configPath).pipe(
      Effect.mapError(
        (cause) =>
          new VcsProjectConfigError({
            operation: "read",
            cwd,
            configPath,
            cause,
          }),
      ),
    );
    const parsed = yield* decodeProjectVcsConfigJson(raw).pipe(
      Effect.mapError(
        (cause) =>
          new VcsProjectConfigError({
            operation: "decode",
            cwd,
            configPath,
            cause,
          }),
      ),
    );
    return configuredKind(parsed);
  });

  const resolveKind: VcsProjectConfig["Service"]["resolveKind"] = Effect.fn(
    "VcsProjectConfig.resolveKind",
    { attributes: routineSpan },
  )(function* (input) {
    if (input.requestedKind !== undefined && input.requestedKind !== "auto") {
      return input.requestedKind;
    }

    const nowMs = yield* Clock.currentTimeMillis;
    const vcsStatCachesEnabled = (yield* HostProcess.Environment).T3CODE_VCS_STAT_CACHES !== "0";
    const useCache = vcsStatCachesEnabled && nowMs >= LIVE_CLOCK_EPOCH_MS && input.refresh !== true;
    if (useCache) {
      const cached = resolvedCache.get(input.cwd);
      if (cached !== undefined && cached.expiresAtMs > nowMs) {
        if (cached.configPath === null) {
          return cached.kind;
        }
        if ((yield* statConfigToken(cached.configPath)) === cached.configToken) {
          return cached.kind;
        }
      }
    }

    const configOption = yield* findConfigPath(input.cwd);
    const configPath = Option.getOrNull(configOption);
    const configToken = configPath === null ? "" : yield* statConfigToken(configPath);
    const kind =
      configPath === null
        ? ("auto" as const)
        : yield* readConfiguredKind(input.cwd, configPath).pipe(
            Effect.catchTags({
              VcsProjectConfigError: (error) =>
                logVcsProjectConfigError(error).pipe(Effect.as("auto" as const)),
            }),
          );

    if (vcsStatCachesEnabled && nowMs >= LIVE_CLOCK_EPOCH_MS) {
      resolvedCache.delete(input.cwd);
      resolvedCache.set(input.cwd, {
        kind,
        configPath,
        configToken,
        expiresAtMs: nowMs + RESOLVE_CACHE_TTL_MS,
      });
      if (resolvedCache.size > RESOLVE_CACHE_CAPACITY) {
        const oldest = resolvedCache.keys().next().value;
        if (oldest !== undefined) resolvedCache.delete(oldest);
      }
    }
    return kind;
  });

  return VcsProjectConfig.of({
    resolveKind,
  });
});

export const layer = Layer.effect(VcsProjectConfig, make);
