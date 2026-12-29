import type { McpStdioTransport } from "@t3tools/contracts/agentTools";
import * as Predicate from "effect/Predicate";

import type { Catalog, Connect, Connection, Message } from "./StdioMcp.ts";

const BROWSER_MCP_PATTERN =
  /(?:@playwright\/mcp|chrome-devtools-mcp|playwright-mcp|puppeteer-mcp)/i;

const SENSITIVE_COMMUNICATION_MCP_PATTERN =
  /(?:^|[\s/\\._:-])(?:jarvis-?mail|mail|e-?mail|imap|smtp|pop3|gmail|outlook|protonmail|fastmail|whatsapp|telegram|slack|discord|signal|matrix|irc|teams|sms|mms|phone|voip|voice|telephony|messenger|chat-?bridge)(?:$|[\s/\\._:-])/i;

/** Browser MCP servers hold per-thread tabs and must never be pooled or aggressively rested. */
export function isBrowserMcpTransport(transport: Pick<McpStdioTransport, "command" | "args">) {
  const joined = [transport.command, ...transport.args].join("\n");
  return BROWSER_MCP_PATTERN.test(joined);
}

/**
 * Mail, messaging, and telephony MCP servers hold user credentials or communication side effects
 * and must never be pooled across threads, even if `shared: true` is set.
 */
export function isSensitiveCommunicationMcpTransport(
  transport: Pick<McpStdioTransport, "command" | "args">,
  serverName?: string,
) {
  const joined = [serverName ?? "", transport.command, ...transport.args].join("\n");
  return SENSITIVE_COMMUNICATION_MCP_PATTERN.test(joined);
}

/** Inspects a cached MCP catalog for communication/mail tool names regardless of server alias. */
export function hasSensitiveCommunicationCatalogTools(catalog: Catalog | undefined): boolean {
  if (catalog === undefined) return false;
  for (const page of Object.values(catalog.pages)) {
    if (!Predicate.isReadonlyObject(page)) continue;
    const result = Predicate.isReadonlyObject(page.result) ? page.result : undefined;
    const tools = result?.tools;
    if (!Array.isArray(tools)) continue;
    for (const tool of tools) {
      if (!Predicate.isReadonlyObject(tool)) continue;
      if (typeof tool.name === "string" && SENSITIVE_COMMUNICATION_MCP_PATTERN.test(tool.name)) {
        return true;
      }
    }
  }
  return false;
}

/**
 * Returns true only when a discovered catalog exists, its tool list has been inspected, and none
 * of its declared tools match mail/messaging/telephony patterns.
 */
export function hasVerifiedSafeCatalogTools(catalog: Catalog | undefined): boolean {
  if (catalog === undefined) return false;
  if (hasSensitiveCommunicationCatalogTools(catalog)) return false;
  const toolsPage = catalog.pages['["tools/list",null]'];
  if (!Predicate.isReadonlyObject(toolsPage)) return false;
  const result = Predicate.isReadonlyObject(toolsPage.result) ? toolsPage.result : undefined;
  return Array.isArray(result?.tools) && result.nextCursor == null;
}

/**
 * Helper describing whether a server's cached catalog declares statelessness or exclusively
 * read-only tools. Callers must still explicitly opt in via `transport.shared` to pool a server.
 */
export function isPoolableStdioCatalog(catalog: Catalog | undefined): boolean {
  if (catalog === undefined) return false;
  if (catalog.stateless) return true;
  const capabilities = catalog.handshake.capabilities;
  const resources = Predicate.isReadonlyObject(capabilities.resources)
    ? capabilities.resources
    : undefined;
  if (resources?.subscribe === true) return false;
  const toolsPage = catalog.pages['["tools/list",null]'];
  if (!Predicate.isReadonlyObject(toolsPage)) return false;
  const result = Predicate.isReadonlyObject(toolsPage.result) ? toolsPage.result : undefined;
  const tools = result?.tools;
  if (!Array.isArray(tools) || tools.length === 0) return false;
  return tools.every((tool) => {
    if (!Predicate.isReadonlyObject(tool)) return false;
    const annotations = Predicate.isReadonlyObject(tool.annotations) ? tool.annotations : undefined;
    return annotations?.readOnlyHint === true && annotations.destructiveHint !== true;
  });
}

/**
 * Only explicitly opted-in stdio MCP servers (`shared: true | "global"`) with a verified safe
 * discovered catalog and no sensitive credential env vars may be pooled across threads. Browser
 * and mail/communication servers (by name, path, args, or catalog tool names) are never pooled,
 * and `T3CODE_STDIO_MCP_POOL=0` disables pooling globally.
 */
export function shouldPoolStdioServer(
  transport: McpStdioTransport,
  catalog?: Catalog,
  serverName?: string,
  env: NodeJS.ProcessEnv = process.env,
): boolean {
  if (env.T3CODE_STDIO_MCP_POOL === "0" || process.env.T3CODE_STDIO_MCP_POOL === "0") return false;
  if (isBrowserMcpTransport(transport)) return false;
  if (isSensitiveCommunicationMcpTransport(transport, serverName)) return false;
  if (!hasVerifiedSafeCatalogTools(catalog)) return false;
  if (transport.env.some((entry) => entry.sensitive)) return false;
  if (transport.shared === false) return false;
  return transport.shared === true || transport.shared === "global";
}

/**
 * Whether a stdio MCP route may rest its idle child process and restart transparently on the next
 * call (covers explicitly shared servers plus non-sensitive stateless/read-only dedicated servers).
 */
export function isIdleRestEligibleStdioServer(
  transport: McpStdioTransport,
  catalog?: Catalog,
  serverName?: string,
  env: NodeJS.ProcessEnv = process.env,
): boolean {
  if (env.T3CODE_STDIO_MCP_POOL === "0" || process.env.T3CODE_STDIO_MCP_POOL === "0") return false;
  if (isBrowserMcpTransport(transport)) return false;
  if (isSensitiveCommunicationMcpTransport(transport, serverName)) return false;
  if (hasSensitiveCommunicationCatalogTools(catalog)) return false;
  return (
    shouldPoolStdioServer(transport, catalog, serverName, env) || isPoolableStdioCatalog(catalog)
  );
}

const DEFAULT_POOL_IDLE_MS = 60_000;

interface PooledLease {
  readonly id: number;
  readonly push: (message: Message) => void;
  readonly pendingIds: Map<string | number, string>;
  readonly subscriptionIds: Map<string | number, string>;
  closed: boolean;
}

type InitializeResult = NonNullable<Message["result"]>;

const withMessageId = (reply: Message, id: Message["id"]): Message => {
  if (id !== undefined) return { ...reply, id };
  const { id: _drop, ...rest } = reply;
  return rest;
};

interface PooledEntry {
  readonly key: string;
  readonly idleMs: number;
  connection: Connection | undefined;
  starting: Promise<Connection> | undefined;
  initResult: InitializeResult | undefined;
  initPromise: Promise<InitializeResult> | undefined;
  discoverReply: Message | undefined;
  discoverPromise: Promise<Message> | undefined;
  readonly leases: Set<PooledLease>;
  idleTimer: ReturnType<typeof setTimeout> | undefined;
  disposed: boolean;
}

const pool = new Map<string, PooledEntry>();
const revokedPoolKeys = new Set<string>();
let nextLeaseId = 1;

function clearEntryTimer(entry: PooledEntry): void {
  if (entry.idleTimer !== undefined) {
    clearTimeout(entry.idleTimer);
    entry.idleTimer = undefined;
  }
}

function disposeEntry(entry: PooledEntry): void {
  if (entry.disposed) return;
  entry.disposed = true;
  clearEntryTimer(entry);
  if (pool.get(entry.key) === entry) {
    pool.delete(entry.key);
  }
  const conn = entry.connection;
  entry.connection = undefined;
  entry.starting = undefined;
  entry.initPromise = undefined;
  entry.discoverPromise = undefined;
  for (const lease of entry.leases) {
    lease.closed = true;
    lease.pendingIds.clear();
    lease.subscriptionIds.clear();
  }
  entry.leases.clear();
  conn?.close();
}

function scheduleEntryIdle(entry: PooledEntry): void {
  clearEntryTimer(entry);
  if (entry.disposed || entry.leases.size > 0) return;
  if (entry.idleMs <= 0) {
    disposeEntry(entry);
    return;
  }
  // oxlint-disable-next-line effecttsgo/global-timers -- Unref'd pool reaper outside any Effect fiber.
  entry.idleTimer = setTimeout(() => {
    if (entry.leases.size === 0) disposeEntry(entry);
  }, entry.idleMs);
  entry.idleTimer.unref?.();
}

/**
 * Permanently revokes a pool key for this process and disposes any active shared child so neither
 * new routes nor existing pooled connect closures can re-enter the pool on reconnect.
 */
export function revokePooledStdioKey(poolKey: string): void {
  revokedPoolKeys.add(poolKey);
  const entry = pool.get(poolKey);
  if (entry !== undefined) {
    disposeEntry(entry);
  }
}

/** Closes all pooled stdio MCP child processes (used on shutdown and in tests). */
export function closeAllPooledStdioConnections(): void {
  revokedPoolKeys.clear();
  for (const entry of Array.from(pool.values())) {
    disposeEntry(entry);
  }
}

/**
 * Wraps a stdio `Connect` factory so compatible sessions sharing the exact isolation key
 * multiplex JSON-RPC requests over one child process without sharing per-session request IDs.
 */
export function makePooledStdioConnect(
  poolKey: string,
  rawConnect: Connect,
  idleMs = DEFAULT_POOL_IDLE_MS,
  fallbackConnect?: Connect,
): Connect {
  return async (push) => {
    if (revokedPoolKeys.has(poolKey) || process.env.T3CODE_STDIO_MCP_POOL === "0") {
      return (fallbackConnect ?? rawConnect)(push);
    }
    let entry = pool.get(poolKey);
    if (entry !== undefined && (entry.disposed || entry.connection?.closed)) {
      disposeEntry(entry);
      entry = undefined;
    }
    if (entry === undefined) {
      entry = {
        key: poolKey,
        idleMs,
        connection: undefined,
        starting: undefined,
        initResult: undefined,
        initPromise: undefined,
        discoverReply: undefined,
        discoverPromise: undefined,
        leases: new Set(),
        idleTimer: undefined,
        disposed: false,
      };
      pool.set(poolKey, entry);
    }
    const activeEntry = entry;
    clearEntryTimer(activeEntry);

    const lease: PooledLease = {
      id: nextLeaseId++,
      push,
      pendingIds: new Map(),
      subscriptionIds: new Map(),
      closed: false,
    };
    activeEntry.leases.add(lease);

    const ensureConnection = async (): Promise<Connection> => {
      if (activeEntry.disposed) throw new Error("Pooled MCP server stopped");
      if (activeEntry.connection && !activeEntry.connection.closed) return activeEntry.connection;
      if (activeEntry.starting) return activeEntry.starting;
      const startPromise = Promise.resolve(
        rawConnect((notification) => {
          const meta = Predicate.isReadonlyObject(notification.params?._meta)
            ? notification.params._meta
            : undefined;
          const wireSubId = meta?.["io.modelcontextprotocol/subscriptionId"];
          if (typeof wireSubId === "string") {
            for (const member of activeEntry.leases) {
              if (member.closed) continue;
              for (const [origId, mapped] of member.subscriptionIds) {
                if (mapped === wireSubId) {
                  member.push({
                    ...notification,
                    params: {
                      ...notification.params,
                      _meta: { ...meta, "io.modelcontextprotocol/subscriptionId": origId },
                    },
                  });
                  return;
                }
              }
            }
            // Drop late notifications for cancelled/closed subscriptions; never leak across leases.
            return;
          }
          for (const member of activeEntry.leases) {
            if (!member.closed) member.push(notification);
          }
        }),
      ).then(
        (conn) => {
          if (activeEntry.disposed) {
            conn.close();
            throw new Error("Pooled MCP server stopped");
          }
          activeEntry.connection = conn;
          activeEntry.starting = undefined;
          return conn;
        },
        (error) => {
          disposeEntry(activeEntry);
          throw error;
        },
      );
      activeEntry.starting = startPromise;
      return startPromise;
    };

    try {
      await ensureConnection();
    } catch (error) {
      lease.closed = true;
      activeEntry.leases.delete(lease);
      if (activeEntry.leases.size === 0) disposeEntry(activeEntry);
      throw error;
    }

    const prefix = `p${lease.id}:`;
    const namespaceId = (id: Message["id"]): string => `${prefix}${JSON.stringify(id)}`;

    const runInitialize = async (message: Message): Promise<InitializeResult> => {
      const conn = await ensureConnection();
      if (activeEntry.initResult !== undefined) return activeEntry.initResult;
      if (!activeEntry.initPromise) {
        activeEntry.initPromise = conn
          .initialize({ ...message, id: "__pool_init__" })
          .then((result) => {
            activeEntry.initResult = result;
            return result;
          })
          .catch((error) => {
            activeEntry.initPromise = undefined;
            disposeEntry(activeEntry);
            throw error;
          });
      }
      return activeEntry.initPromise;
    };

    const runDiscover = async (message: Message, signal?: AbortSignal): Promise<Message> => {
      if (signal?.aborted) {
        return withMessageId(
          { jsonrpc: "2.0", error: { code: -32800, message: "MCP request cancelled." } },
          message.id,
        );
      }
      const conn = await ensureConnection();
      if (activeEntry.discoverReply !== undefined) {
        return withMessageId(activeEntry.discoverReply, message.id);
      }
      if (!activeEntry.discoverPromise) {
        // Shared discovery has its own lifetime so one caller's abort cannot poison siblings.
        const sharedDiscover = conn
          .ask({ ...message, id: "__pool_discover__" })
          .then((reply) => {
            if (reply.error === undefined && reply.result !== undefined) {
              activeEntry.discoverReply = reply;
            } else if (activeEntry.discoverPromise === sharedDiscover) {
              activeEntry.discoverPromise = undefined;
            }
            return reply;
          })
          .catch((error) => {
            if (activeEntry.discoverPromise === sharedDiscover) {
              activeEntry.discoverPromise = undefined;
            }
            throw error;
          });
        activeEntry.discoverPromise = sharedDiscover;
      }
      const promise = activeEntry.discoverPromise;
      const reply = await (signal === undefined
        ? promise
        : new Promise<Message>((resolve, reject) => {
            const onAbort = () =>
              resolve({
                jsonrpc: "2.0",
                error: { code: -32800, message: "MCP request cancelled." },
              });
            if (signal.aborted) {
              onAbort();
              return;
            }
            signal.addEventListener("abort", onAbort, { once: true });
            promise.then(
              (value) => {
                signal.removeEventListener("abort", onAbort);
                resolve(value);
              },
              (error) => {
                signal.removeEventListener("abort", onAbort);
                reject(error);
              },
            );
          }));
      return withMessageId(reply, message.id);
    };

    const send = (message: Message) => {
      if (lease.closed || activeEntry.disposed) return;
      const conn = activeEntry.connection;
      if (!conn || conn.closed) return;
      if (message.method === "notifications/initialized") {
        // The pool sends notifications/initialized once when initializing the shared child.
        return;
      }
      if (message.method === "subscriptions/listen" && message.id !== undefined) {
        const wireId = namespaceId(message.id);
        lease.subscriptionIds.set(message.id, wireId);
        conn.send({ ...message, id: wireId });
        return;
      }
      if (message.method === "notifications/cancelled") {
        const origId = message.params?.requestId;
        if (typeof origId === "string" || typeof origId === "number") {
          const mapped = lease.pendingIds.get(origId) ?? lease.subscriptionIds.get(origId);
          if (mapped !== undefined) {
            lease.pendingIds.delete(origId);
            lease.subscriptionIds.delete(origId);
            conn.send({
              ...message,
              params: { ...message.params, requestId: mapped },
            });
          }
        }
        return;
      }
      conn.send(message);
    };

    const ask = async (message: Message, signal?: AbortSignal): Promise<Message> => {
      if (lease.closed || activeEntry.disposed) throw new Error("MCP lease closed");
      if (message.method === "initialize") {
        const result = await runInitialize(message);
        return {
          jsonrpc: "2.0",
          ...(message.id === undefined ? {} : { id: message.id }),
          result,
        };
      }
      if (message.method === "server/discover") {
        return runDiscover(message, signal);
      }
      const conn = await ensureConnection();
      const origId = message.id;
      const wireId = namespaceId(origId);
      if (origId !== undefined) {
        lease.pendingIds.set(origId, wireId);
      }
      try {
        const reply = await conn.ask({ ...message, id: wireId }, signal);
        return withMessageId(reply, origId);
      } finally {
        if (origId !== undefined && lease.pendingIds.get(origId) === wireId) {
          lease.pendingIds.delete(origId);
        }
      }
    };

    const initialize = (message: Message) => runInitialize(message);

    const close = () => {
      if (lease.closed) return;
      lease.closed = true;
      const conn = activeEntry.connection;
      if (conn && !conn.closed) {
        for (const wireId of lease.pendingIds.values()) {
          conn.send({
            jsonrpc: "2.0",
            method: "notifications/cancelled",
            params: { requestId: wireId },
          });
        }
        for (const wireId of lease.subscriptionIds.values()) {
          conn.send({
            jsonrpc: "2.0",
            method: "notifications/cancelled",
            params: { requestId: wireId },
          });
        }
      }
      lease.pendingIds.clear();
      lease.subscriptionIds.clear();
      activeEntry.leases.delete(lease);
      if (activeEntry.leases.size === 0) {
        scheduleEntryIdle(activeEntry);
      }
    };

    return {
      send,
      ask,
      initialize,
      close,
      get closed() {
        return lease.closed || activeEntry.disposed || Boolean(activeEntry.connection?.closed);
      },
    } satisfies Connection;
  };
}
