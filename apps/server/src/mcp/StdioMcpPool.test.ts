import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as TestClock from "effect/testing/TestClock";

import { type Catalog, type Connection, makeStdioRoute, type Message } from "./StdioMcp.ts";
import {
  closeAllPooledStdioConnections,
  isBrowserMcpTransport,
  isPoolableStdioCatalog,
  makePooledStdioConnect,
  shouldPoolStdioServer,
} from "./StdioMcpPool.ts";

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
      closeAllPooledStdioConnections();
    }),
);

it.effect("classifies poolable catalogs and never pools browser or stateful servers", () =>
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
      pages: {},
    };

    assert.isTrue(isPoolableStdioCatalog(readOnlyCatalog));
    assert.isTrue(isPoolableStdioCatalog(statelessCatalog));
    assert.isFalse(isPoolableStdioCatalog(statefulCatalog));

    const normalTransport = { type: "stdio" as const, command: "node", args: ["mcp.js"], env: [] };
    const sharedTransport = { ...normalTransport, shared: true as const };
    const browserTransport = {
      type: "stdio" as const,
      command: "npx",
      args: ["-y", "@playwright/mcp"],
      env: [],
      shared: true as const,
    };

    assert.isTrue(isBrowserMcpTransport(browserTransport));
    assert.isFalse(isBrowserMcpTransport(normalTransport));
    assert.isFalse(shouldPoolStdioServer(browserTransport, statelessCatalog));
    assert.isTrue(shouldPoolStdioServer(sharedTransport, undefined));
    assert.isTrue(shouldPoolStdioServer(normalTransport, readOnlyCatalog));
    assert.isFalse(shouldPoolStdioServer(normalTransport, statefulCatalog));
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
