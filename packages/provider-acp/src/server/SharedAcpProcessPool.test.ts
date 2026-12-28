import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";

import * as AcpSessionRuntime from "./AcpSessionRuntime.ts";
import { closeSharedAcpProcesses } from "./SharedAcpProcessPool.ts";

const makeMockAgentScript = (supportsClose: boolean) => `
const rl = require("node:readline").createInterface({ input: process.stdin, crlfDelay: Infinity });
let nextSession = 0;
const sessions = new Map();
const send = (msg) => process.stdout.write(JSON.stringify({ jsonrpc: "2.0", ...msg }) + "\\n");
rl.on("line", (line) => {
  if (!line.trim()) return;
  const msg = JSON.parse(line);
  if (msg.method === "initialize") {
    send({
      id: msg.id,
      result: {
        protocolVersion: 1,
        agentCapabilities: {
          ${supportsClose ? "sessionCapabilities: { close: {} }," : ""}
        },
        agentInfo: { name: "mock-acp", version: String(process.pid) },
      },
    });
    return;
  }
  if (msg.method === "session/new") {
    const sessionId = "sess-" + process.pid + "-" + (++nextSession);
    sessions.set(sessionId, { cwd: msg.params.cwd });
    send({ id: msg.id, result: { sessionId } });
    return;
  }
  if (msg.method === "session/prompt") {
    const sessionId = msg.params.sessionId;
    const text = msg.params.prompt?.[0]?.text ?? "";
    const delayMs = text.includes("SLOW") ? 120 : 10;
    setTimeout(() => {
      if (!sessions.has(sessionId)) {
        send({ id: msg.id, result: { stopReason: "cancelled" } });
        return;
      }
      send({
        method: "session/update",
        params: {
          sessionId,
          update: {
            sessionUpdate: "agent_message_chunk",
            content: {
              type: "text",
              text: "reply:" + text + ":pid=" + process.pid + ":leakedAuth=" + String(process.env.T3_ACP_MCP_AUTHORIZATION || ""),
            },
          },
        },
      });
      send({ id: msg.id, result: { stopReason: "end_turn" } });
    }, delayMs);
    return;
  }
  if (msg.method === "session/close") {
    sessions.delete(msg.params.sessionId);
    send({ id: msg.id, result: {} });
    return;
  }
  if (msg.id !== undefined) {
    send({ id: msg.id, result: {} });
  }
});
`;

it.effect(
  "shares one ACP process across concurrent leases, isolates session updates, strips per-session auth env, and respects env/namespace isolation",
  () =>
    Effect.gen(function* () {
      const script = makeMockAgentScript(true);
      const makeOptions = (
        poolKey: string,
        cwd: string,
        extraEnv: Record<string, string> = {},
      ): AcpSessionRuntime.AcpSessionRuntimeOptions => ({
        spawn: {
          command: process.execPath,
          args: ["-e", script],
          env: {
            ...extraEnv,
            T3CODE_THREAD_ID: `thread-${cwd}`,
            T3_ACP_MCP_AUTHORIZATION: `Bearer secret-${cwd}`,
          },
        },
        cwd,
        clientInfo: { name: "t3-test", version: "0.0.1" },
        sharedProcessPoolKey: poolKey,
        sharedProcessIdleMs: 50,
      });

      const scopeA = yield* Scope.make();
      const scopeB = yield* Scope.make();
      const scopeDifferentSecret = yield* Scope.make();

      try {
        const [rtA, rtB, rtDiff] = yield* Effect.all(
          [
            AcpSessionRuntime.make(makeOptions("pool-test-1", "/tmp/ws-a")).pipe(
              Effect.provideService(Scope.Scope, scopeA),
            ),
            AcpSessionRuntime.make(makeOptions("pool-test-1", "/tmp/ws-b")).pipe(
              Effect.provideService(Scope.Scope, scopeB),
            ),
            AcpSessionRuntime.make(
              makeOptions("pool-test-1", "/tmp/ws-c", { GH_TOKEN: "distinct-workspace-token" }),
            ).pipe(Effect.provideService(Scope.Scope, scopeDifferentSecret)),
          ],
          { concurrency: "unbounded" },
        );

        const updatesA = yield* Queue.unbounded<string>();
        const updatesB = yield* Queue.unbounded<string>();
        yield* rtA.handleSessionUpdate((n) =>
          n.update.sessionUpdate === "agent_message_chunk" && n.update.content.type === "text"
            ? Queue.offer(updatesA, `${n.sessionId}|${n.update.content.text}`).pipe(Effect.asVoid)
            : Effect.void,
        );
        yield* rtB.handleSessionUpdate((n) =>
          n.update.sessionUpdate === "agent_message_chunk" && n.update.content.type === "text"
            ? Queue.offer(updatesB, `${n.sessionId}|${n.update.content.text}`).pipe(Effect.asVoid)
            : Effect.void,
        );

        const [startA, startB, startDiff] = yield* Effect.all(
          [rtA.start(), rtB.start(), rtDiff.start()],
          { concurrency: "unbounded" },
        );

        // Same poolKey + same sanitized env => SAME child process PID!
        assert.equal(
          startA.initializeResult.agentInfo?.version,
          startB.initializeResult.agentInfo?.version,
        );
        assert.notEqual(startA.sessionId, startB.sessionId);

        // Distinct workspace secret env => DIFFERENT child process PID (strict isolation)!
        assert.notEqual(
          startA.initializeResult.agentInfo?.version,
          startDiff.initializeResult.agentInfo?.version,
        );

        // Run concurrent prompts: B (fast) finishes while A (SLOW) is still running (no head-of-line blocking!).
        const finishOrder: Array<string> = [];
        const fiberA = yield* rtA.prompt({ prompt: [{ type: "text", text: "SLOW-A" }] }).pipe(
          Effect.tap(() => Effect.sync(() => finishOrder.push("A"))),
          Effect.forkChild,
        );
        const fiberB = yield* rtB.prompt({ prompt: [{ type: "text", text: "FAST-B" }] }).pipe(
          Effect.tap(() => Effect.sync(() => finishOrder.push("B"))),
          Effect.forkChild,
        );
        const [resA, resB] = yield* Effect.all([Fiber.join(fiberA), Fiber.join(fiberB)], {
          concurrency: "unbounded",
        });
        assert.equal(resA.stopReason, "end_turn");
        assert.equal(resB.stopReason, "end_turn");
        assert.deepEqual(finishOrder, ["B", "A"]);

        const msgA = yield* Queue.take(updatesA);
        const msgB = yield* Queue.take(updatesB);
        assert.isTrue(msgA.startsWith(`${startA.sessionId}|reply:SLOW-A:`));
        assert.isTrue(msgB.startsWith(`${startB.sessionId}|reply:FAST-B:`));
        // Per-session bearer token must NOT leak into shared parent process env.
        assert.isTrue(msgA.endsWith(":leakedAuth="));
        assert.isTrue(msgB.endsWith(":leakedAuth="));

        // Closing lease A must NOT break lease B on the same shared process.
        yield* Scope.close(scopeA, Exit.void);
        const resB2 = yield* rtB.prompt({ prompt: [{ type: "text", text: "AFTER-A-CLOSED" }] });
        assert.equal(resB2.stopReason, "end_turn");
        const msgB2 = yield* Queue.take(updatesB);
        assert.isTrue(msgB2.includes("AFTER-A-CLOSED"));
      } finally {
        yield* Scope.close(scopeA, Exit.void);
        yield* Scope.close(scopeB, Exit.void);
        yield* Scope.close(scopeDifferentSecret, Exit.void);
        yield* closeSharedAcpProcesses("pool-test-");
      }
    }).pipe(Effect.provide(NodeServices.layer)),
);

it.effect("falls back to dedicated processes when agent does not advertise session/close", () =>
  Effect.gen(function* () {
    const script = makeMockAgentScript(false);
    const scope1 = yield* Scope.make();
    const scope2 = yield* Scope.make();
    try {
      const opts = (cwd: string): AcpSessionRuntime.AcpSessionRuntimeOptions => ({
        spawn: { command: process.execPath, args: ["-e", script] },
        cwd,
        clientInfo: { name: "t3-test", version: "0.0.1" },
        sharedProcessPoolKey: "pool-noclose",
      });
      const rt1 = yield* AcpSessionRuntime.make(opts("/tmp/nc1")).pipe(
        Effect.provideService(Scope.Scope, scope1),
      );
      const rt2 = yield* AcpSessionRuntime.make(opts("/tmp/nc2")).pipe(
        Effect.provideService(Scope.Scope, scope2),
      );
      const s1 = yield* rt1.start();
      const s2 = yield* rt2.start();
      assert.notEqual(
        s1.initializeResult.agentInfo?.version,
        s2.initializeResult.agentInfo?.version,
      );
    } finally {
      yield* Scope.close(scope1, Exit.void);
      yield* Scope.close(scope2, Exit.void);
      yield* closeSharedAcpProcesses("pool-noclose");
    }
  }).pipe(Effect.provide(NodeServices.layer)),
);
