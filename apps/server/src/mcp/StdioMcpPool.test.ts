import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import { type Catalog, type Connection, makeStdioRoute, type Message } from "./StdioMcp.ts";
import {
  closeAllPooledStdioConnections,
  hasSensitiveCommunicationCatalogTools,
  isBrowserMcpTransport,
  isIdleRestEligibleStdioServer,
  isPoolableStdioCatalog,
  isSensitiveCommunicationMcpTransport,
  makePooledStdioConnect,
  revokePooledStdioKey,
  shouldPoolStdioServer,
} from "./StdioMcpPool.ts";

const makeAbortController = () => new AbortController();

const makeFakeConnection = (counters: {
  starts: number;
  inits: number;
  closes: number;
  cancelled: Array<unknown>;
}) => {
  const instance = ++counters.starts;
  let closed = false;
  return {
    get closed() {
      return closed;
    },
    close() {
      if (closed) return;
      closed = true;
      counters.closes++;
    },
    send(msg: Message) {
      if (msg.method === "notifications/cancelled") {
        counters.cancelled.push(msg.params?.requestId);
      }
    },
    async initialize(_msg: Message) {
      counters.inits++;
      return { capabilities: { tools: {} }, instance };
    },
    async ask(msg: Message): Promise<Message> {
      return {
        jsonrpc: "2.0",
        ...(msg.id === undefined ? {} : { id: msg.id }),
        result: { instance, method: msg.method, echo: msg.params?.value },
      };
    },
  } satisfies Connection;
};

it.effect(
  "pools compatible stdio connections with isolated JSON-RPC IDs and clean idle close",
  () =>
    Effect.gen(function* () {
      closeAllPooledStdioConnections();
      const counters = { starts: 0, inits: 0, closes: 0, cancelled: [] as Array<unknown> };
      const connectA = makePooledStdioConnect("pool-key-1", () => makeFakeConnection(counters), 0);
      const connectB = makePooledStdioConnect("pool-key-1", () => makeFakeConnection(counters), 0);
      const connectOther = makePooledStdioConnect(
        "pool-key-2",
        () => makeFakeConnection(counters),
        0,
      );

      const leaseA = yield* Effect.promise(() => Promise.resolve(connectA(() => {})));
      const leaseB = yield* Effect.promise(() => Promise.resolve(connectB(() => {})));
      const leaseOther = yield* Effect.promise(() => Promise.resolve(connectOther(() => {})));
      assert.equal(counters.starts, 2);

      const initA = yield* Effect.promise(() => leaseA.initialize({ id: 1, method: "initialize" }));
      const initB = yield* Effect.promise(() => leaseB.initialize({ id: 1, method: "initialize" }));
      assert.equal(counters.inits, 1);
      assert.equal(initA?.instance, initB?.instance);

      const [resA, resB, resOther] = yield* Effect.promise(() =>
        Promise.all([
          leaseA.ask({ id: 1, method: "tools/call", params: { value: "A" } }),
          leaseB.ask({ id: 1, method: "tools/call", params: { value: "B" } }),
          leaseOther.ask({ id: 1, method: "tools/call", params: { value: "OTHER" } }),
        ]),
      );
      assert.equal(resA.id, 1);
      assert.equal(resB.id, 1);
      assert.equal(resA.result?.echo, "A");
      assert.equal(resB.result?.echo, "B");
      assert.equal(resA.result?.instance, resB.result?.instance);
      assert.notEqual(resA.result?.instance, resOther.result?.instance);

      // Closing leaseA must keep the shared connection alive for leaseB.
      leaseA.close();
      assert.isTrue(leaseA.closed);
      assert.isFalse(leaseB.closed);
      assert.equal(counters.closes, 0);

      const resB2 = yield* Effect.promise(() =>
        leaseB.ask({ id: 2, method: "tools/call", params: { value: "B2" } }),
      );
      assert.equal(resB2.id, 2);
      assert.equal(resB2.result?.echo, "B2");

      // Closing the last lease disposes the underlying shared process (idleMs = 0).
      leaseB.close();
      leaseOther.close();
      assert.equal(counters.closes, 2);

      // Revoking a pool key disposes live entries and forces existing closures to fall back to
      // dedicated per-session connections on reconnect instead of re-entering the pool.
      let dedicatedStarts = 0;
      const dedicatedCounters = { starts: 0, inits: 0, closes: 0, cancelled: [] as Array<unknown> };
      const pooledConnect = makePooledStdioConnect(
        "pool-revoke-test",
        () => makeFakeConnection(counters),
        0,
        () => {
          dedicatedStarts++;
          return makeFakeConnection(dedicatedCounters);
        },
      );
      const beforeRevoke = yield* Effect.promise(() => Promise.resolve(pooledConnect(() => {})));
      assert.isFalse(beforeRevoke.closed);
      revokePooledStdioKey("pool-revoke-test");
      assert.isTrue(beforeRevoke.closed);
      const after1 = yield* Effect.promise(() => Promise.resolve(pooledConnect(() => {})));
      const after2 = yield* Effect.promise(() => Promise.resolve(pooledConnect(() => {})));
      assert.equal(dedicatedStarts, 2);
      after1.close();
      after2.close();
      closeAllPooledStdioConnections();
    }),
);

it.effect(
  "requires explicit opt-in to pool stdio servers and never pools browser, mail, or communication servers",
  () =>
    Effect.sync(() => {
      const readOnlyCatalog: Catalog = {
        handshake: { capabilities: { tools: {} } },
        stateless: false,
        pages: {
          '["tools/list",null]': {
            result: {
              tools: [{ name: "search", annotations: { readOnlyHint: true } }],
            },
          },
        },
      };
      const statefulCatalog: Catalog = {
        handshake: { capabilities: { tools: {} } },
        stateless: false,
        pages: {
          '["tools/list",null]': {
            result: {
              tools: [{ name: "counter" }],
            },
          },
        },
      };
      const statelessCatalog: Catalog = {
        handshake: { capabilities: { tools: {} } },
        stateless: true,
        pages: {
          '["tools/list",null]': {
            result: { tools: [{ name: "ping" }] },
          },
        },
      };

      assert.isTrue(isPoolableStdioCatalog(readOnlyCatalog));
      assert.isTrue(isPoolableStdioCatalog(statelessCatalog));
      assert.isFalse(isPoolableStdioCatalog(statefulCatalog));

      const normalTransport = {
        type: "stdio" as const,
        command: "node",
        args: ["docs-mcp.js"],
        env: [],
      };
      const sharedTransport = { ...normalTransport, shared: true as const };
      const globalSharedTransport = { ...normalTransport, shared: "global" as const };
      const optOutTransport = { ...normalTransport, shared: false as const };
      const browserTransport = {
        type: "stdio" as const,
        command: "npx",
        args: ["-y", "@playwright/mcp"],
        env: [],
        shared: true as const,
      };
      const mailTransport = {
        type: "stdio" as const,
        command: "node",
        args: ["/opt/jarvis-mail/server.mjs"],
        env: [],
        shared: true as const,
      };
      const whatsappTransport = {
        type: "stdio" as const,
        command: "node",
        args: ["bridge.js"],
        env: [],
        shared: "global" as const,
      };

      assert.isTrue(isBrowserMcpTransport(browserTransport));
      assert.isFalse(isBrowserMcpTransport(normalTransport));
      assert.isTrue(isSensitiveCommunicationMcpTransport(mailTransport, "docs"));
      assert.isTrue(isSensitiveCommunicationMcpTransport(whatsappTransport, "whatsapp"));
      assert.isTrue(isSensitiveCommunicationMcpTransport(normalTransport, "jarvis-mail"));
      assert.isFalse(isSensitiveCommunicationMcpTransport(normalTransport, "docs"));

      // Explicit opt-in only: unlisted servers are NEVER auto-pooled, even if read-only/stateless.
      assert.isFalse(shouldPoolStdioServer(normalTransport, readOnlyCatalog, "docs"));
      assert.isFalse(shouldPoolStdioServer(normalTransport, statelessCatalog, "docs"));
      assert.isFalse(shouldPoolStdioServer(normalTransport, statefulCatalog, "docs"));
      assert.isFalse(shouldPoolStdioServer(optOutTransport, statelessCatalog, "docs"));

      // Explicitly shared safe servers are pooled ONLY once their discovered catalog is verified
      // safe (an uncached / undiscovered server runs dedicated first so hidden communication tools
      // cannot slip into the pool before discovery).
      assert.isFalse(shouldPoolStdioServer(sharedTransport, undefined, "docs"));
      assert.isFalse(shouldPoolStdioServer(globalSharedTransport, undefined, "docs"));
      assert.isTrue(shouldPoolStdioServer(sharedTransport, readOnlyCatalog, "docs"));
      assert.isTrue(shouldPoolStdioServer(globalSharedTransport, statelessCatalog, "docs"));

      // Browser and mail/communication servers are NEVER pooled, even with shared: true / "global".
      assert.isFalse(shouldPoolStdioServer(browserTransport, statelessCatalog, "browser"));
      assert.isFalse(shouldPoolStdioServer(mailTransport, statelessCatalog, "jarvis-mail"));
      assert.isFalse(shouldPoolStdioServer(mailTransport, statelessCatalog, "custom"));
      assert.isFalse(shouldPoolStdioServer(whatsappTransport, statelessCatalog, "whatsapp"));

      // Credential-bearing transports (sensitive env vars) and catalogs exposing mail/comms tools
      // are rejected even under an innocuous alias with shared: true.
      const secretEnvTransport = {
        ...sharedTransport,
        env: [{ name: "API_TOKEN", value: "tok", sensitive: true }],
      };
      const disguisedMailCatalog: Catalog = {
        handshake: { capabilities: { tools: {} } },
        stateless: true,
        pages: {
          '["tools/list",null]': {
            result: { tools: [{ name: "mail_lesen", annotations: { readOnlyHint: true } }] },
          },
        },
      };
      assert.isTrue(hasSensitiveCommunicationCatalogTools(disguisedMailCatalog));
      assert.isFalse(shouldPoolStdioServer(secretEnvTransport, statelessCatalog, "docs"));
      assert.isFalse(shouldPoolStdioServer(sharedTransport, disguisedMailCatalog, "helper-x"));
      assert.isFalse(
        isIdleRestEligibleStdioServer(sharedTransport, disguisedMailCatalog, "helper-x"),
      );
      assert.isTrue(isIdleRestEligibleStdioServer(normalTransport, readOnlyCatalog, "docs"));

      // Kill-switch T3CODE_STDIO_MCP_POOL=0 disables pooling and idle resting globally.
      assert.isFalse(
        shouldPoolStdioServer(sharedTransport, statelessCatalog, "docs", {
          T3CODE_STDIO_MCP_POOL: "0",
        }),
      );
      assert.isFalse(
        isIdleRestEligibleStdioServer(normalTransport, readOnlyCatalog, "docs", {
          T3CODE_STDIO_MCP_POOL: "0",
        }),
      );
    }),
);

it.effect("rests idle non-browser makeStdioRoute child processes and restarts on next call", () =>
  Effect.gen(function* () {
    let starts = 0;
    let closes = 0;
    const route = yield* makeStdioRoute(
      {
        name: "docs",
        transport: { type: "stdio", command: "node", args: ["docs-mcp.js"], env: [] },
      },
      () => {
        starts++;
        let closed = false;
        return {
          get closed() {
            return closed;
          },
          close() {
            if (closed) return;
            closed = true;
            closes++;
          },
          send() {},
          initialize: async () => ({ capabilities: { tools: {} } }),
          ask: async (msg): Promise<Message> => ({
            jsonrpc: "2.0",
            ...(msg.id === undefined ? {} : { id: msg.id }),
            result:
              msg.method === "initialize"
                ? { capabilities: { tools: {} } }
                : { content: [{ type: "text", text: `start-${starts}` }] },
          }),
        };
      },
      {
        handshake: { capabilities: { tools: {} } },
        stateless: false,
        pages: { '["tools/list",null]': { result: { tools: [{ name: "find" }] } } },
      },
      () => "session-idle-test",
      Effect.void,
      30_000,
      undefined,
      false,
      5_000,
    );

    const enc = (body: object) => new TextEncoder().encode(JSON.stringify(body));
    const init = yield* route.handle(
      "POST",
      undefined,
      enc({ jsonrpc: "2.0", id: 1, method: "initialize" }),
    );
    const sid = init.headers["mcp-session-id"];
    assert.equal(starts, 0);

    yield* route.handle("POST", sid, enc({ jsonrpc: "2.0", id: 2, method: "tools/call" }));
    assert.equal(starts, 1);
    assert.equal(closes, 0);

    yield* TestClock.adjust("6 seconds");
    assert.equal(closes, 1);

    // Next call transparently restarts the child process on the same HTTP session.
    yield* route.handle("POST", sid, enc({ jsonrpc: "2.0", id: 3, method: "tools/call" }));
    assert.equal(starts, 2);
    route.close();
    assert.equal(closes, 2);
  }),
);

it.effect(
  "does not poison shared server/discover when first caller cancels and preserves subscription cancellation",
  () =>
    Effect.gen(function* () {
      closeAllPooledStdioConnections();
      const sent: Array<Message> = [];
      let discoverCalls = 0;
      const discoverGate = Promise.withResolvers<Message>();
      const rawConnect = () => {
        let closed = false;
        return {
          get closed() {
            return closed;
          },
          close() {
            closed = true;
          },
          send(msg: Message) {
            sent.push(msg);
          },
          initialize: async () => ({ capabilities: { tools: {} } }),
          ask: async (msg: Message, signal?: AbortSignal): Promise<Message> => {
            if (msg.method === "server/discover") {
              discoverCalls++;
              if (signal?.aborted) {
                return {
                  jsonrpc: "2.0",
                  ...(msg.id === undefined ? {} : { id: msg.id }),
                  error: { code: -32800, message: "cancelled" },
                };
              }
              return discoverGate.promise;
            }
            return {
              jsonrpc: "2.0",
              ...(msg.id === undefined ? {} : { id: msg.id }),
              result: {},
            };
          },
        } satisfies Connection;
      };

      const connectA = makePooledStdioConnect("pool-discover-sub", rawConnect, 0);
      const connectB = makePooledStdioConnect("pool-discover-sub", rawConnect, 0);
      const leaseA = yield* Effect.promise(() => Promise.resolve(connectA(() => {})));
      const leaseB = yield* Effect.promise(() => Promise.resolve(connectB(() => {})));

      const acA = makeAbortController();
      const pA = leaseA.ask({ id: "d-a", method: "server/discover" }, acA.signal);
      const pB = leaseB.ask({ id: "d-b", method: "server/discover" });
      acA.abort();

      const resA = yield* Effect.promise(() => pA);
      assert.equal(resA.error?.code, -32800);

      discoverGate.resolve({
        jsonrpc: "2.0",
        id: "__pool_discover__",
        result: { supportedVersions: ["2025-11-25"], capabilities: {} },
      });
      const resB = yield* Effect.promise(() => pB);
      assert.equal(resB.error, undefined);
      assert.deepEqual(resB.result?.supportedVersions, ["2025-11-25"]);

      // Retry by caller A receives the cached healthy discovery result.
      const resA2 = yield* Effect.promise(() =>
        leaseA.ask({ id: "d-a2", method: "server/discover" }),
      );
      assert.equal(resA2.error, undefined);
      assert.equal(discoverCalls, 1);

      // subscriptions/listen IDs must be namespaced and cancelled explicitly or on lease close.
      leaseA.send({ jsonrpc: "2.0", id: "sub-1", method: "subscriptions/listen", params: {} });
      leaseB.send({ jsonrpc: "2.0", id: "sub-1", method: "subscriptions/listen", params: {} });
      const listenA = sent.find((m) => m.method === "subscriptions/listen");
      const listenB = sent.findLast((m) => m.method === "subscriptions/listen");
      assert.isDefined(listenA?.id);
      assert.isDefined(listenB?.id);
      assert.notEqual(listenA?.id, listenB?.id);

      leaseA.send({
        jsonrpc: "2.0",
        method: "notifications/cancelled",
        params: { requestId: "sub-1" },
      });
      const cancelA = sent.find(
        (m) => m.method === "notifications/cancelled" && m.params?.requestId === listenA?.id,
      );
      assert.isDefined(cancelA);

      leaseB.close();
      const cancelB = sent.find(
        (m) => m.method === "notifications/cancelled" && m.params?.requestId === listenB?.id,
      );
      assert.isDefined(cancelB);

      leaseA.close();
      closeAllPooledStdioConnections();
    }),
);

it.effect("drops late subscription-tagged notifications instead of leaking across leases", () =>
  Effect.gen(function* () {
    closeAllPooledStdioConnections();
    let pushToPool: ((msg: Message) => void) | undefined;
    const sent: Array<Message> = [];
    const rawConnect = (push: (msg: Message) => void) => {
      pushToPool = push;
      let closed = false;
      return {
        get closed() {
          return closed;
        },
        close() {
          closed = true;
        },
        send(msg: Message) {
          sent.push(msg);
        },
        initialize: async () => ({ capabilities: { tools: {} } }),
        ask: async (msg: Message): Promise<Message> => ({
          jsonrpc: "2.0",
          ...(msg.id === undefined ? {} : { id: msg.id }),
          result: {},
        }),
      } satisfies Connection;
    };

    const receivedA: Array<Message> = [];
    const receivedB: Array<Message> = [];
    const leaseA = yield* Effect.promise(() =>
      Promise.resolve(
        makePooledStdioConnect("pool-late-notif", rawConnect, 0)((m) => receivedA.push(m)),
      ),
    );
    const leaseB = yield* Effect.promise(() =>
      Promise.resolve(
        makePooledStdioConnect("pool-late-notif", rawConnect, 0)((m) => receivedB.push(m)),
      ),
    );

    leaseA.send({ jsonrpc: "2.0", id: "sub-a", method: "subscriptions/listen", params: {} });
    const wireSubId = sent.find((m) => m.method === "subscriptions/listen")?.id;
    assert.isDefined(wireSubId);
    leaseA.send({
      jsonrpc: "2.0",
      method: "notifications/cancelled",
      params: { requestId: "sub-a" },
    });

    pushToPool?.({
      jsonrpc: "2.0",
      method: "notifications/subscriptions/acknowledged",
      params: { _meta: { "io.modelcontextprotocol/subscriptionId": wireSubId } },
    });
    assert.lengthOf(receivedA, 0);
    assert.lengthOf(receivedB, 0);

    leaseA.close();
    leaseB.close();
    closeAllPooledStdioConnections();
  }),
);

it.effect("does not idle-rest makeStdioRoute while a persistent SSE listener is active", () =>
  Effect.gen(function* () {
    let closes = 0;
    const route = yield* makeStdioRoute(
      {
        name: "events",
        transport: { type: "stdio", command: "node", args: ["events-mcp.js"], env: [] },
      },
      () => {
        let closed = false;
        return {
          get closed() {
            return closed;
          },
          close() {
            if (closed) return;
            closed = true;
            closes++;
          },
          send() {},
          initialize: async () => ({ capabilities: { tools: {} } }),
          ask: async (msg): Promise<Message> => ({
            jsonrpc: "2.0",
            ...(msg.id === undefined ? {} : { id: msg.id }),
            result: { capabilities: { tools: {} } },
          }),
        };
      },
      {
        handshake: { capabilities: { tools: {} } },
        stateless: false,
        pages: { '["tools/list",null]': { result: { tools: [{ name: "watch" }] } } },
      },
      () => "session-listen-test",
      Effect.void,
      30_000,
      undefined,
      false,
      5_000,
    );
    const enc = (body: object) => new TextEncoder().encode(JSON.stringify(body));
    const init = yield* route.handle(
      "POST",
      undefined,
      enc({ jsonrpc: "2.0", id: 1, method: "initialize" }),
    );
    const sid = init.headers["mcp-session-id"];
    yield* route.handle("POST", sid, enc({ jsonrpc: "2.0", id: 2, method: "tools/call" }));
    const sseResponse = yield* route.handle("GET", sid, undefined);
    assert.equal(sseResponse.status, 200);
    // Consuming the stream keeps listeners > 0; check directly via listening().
    const streamBody = sseResponse.body;
    assert.equal(streamBody._tag, "Stream");
    const drainSse =
      streamBody._tag === "Stream"
        ? Stream.runDrain(streamBody.stream.pipe(Stream.catch(() => Stream.empty)))
        : Effect.void;
    const fiber = yield* Effect.forkChild(drainSse);
    yield* Effect.yieldNow;
    yield* TestClock.adjust("10 seconds");
    assert.equal(closes, 0);
    yield* Fiber.interrupt(fiber);
    yield* TestClock.adjust("6 seconds");
    assert.equal(closes, 1);
    route.close();
  }),
);
