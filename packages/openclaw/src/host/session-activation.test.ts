import assert from "node:assert/strict";
import { test } from "node:test";
import * as activation from "./session-activation.ts";
const { sourceActivation } = activation;
import { optionalTargets } from "./capture-data.ts";

const worker = { agentId: "om-worker", sourceAgentIds: ["main"] };

test("turn-start activation uses only explicit context identity and freezes its snapshot", () => {
  const context = { agentId: "main", sessionKey: "agent:main:main", sessionId: "source-id", storePath: "/synthetic/source.sqlite",
    get prompt() { return assert.fail("prompt read"); }, get messages() { return assert.fail("messages read"); },
    get sessionTarget() { return assert.fail("bootstrap target read"); } };
  const captured = activation.turnStartActivation(context, worker);
  assert.deepEqual(captured, target); assert.ok(Object.isFrozen(captured));
  context.sessionId = "mutated"; context.storePath = "/changed";
  assert.deepEqual(captured, target);
  assert.deepEqual(activation.turnStartActivation({ ...target, storePath: undefined }, worker), {
    agentId: "main", sessionKey: "agent:main:main", sessionId: "source-id",
  });
});
test("turn-start ignores missing, foreign, dedicated and memory contexts without inspecting irrelevant data", () => {
  for (const context of [undefined, null, {}, { sessionKey: target.sessionKey, sessionId: target.sessionId },
    { ...target, agentId: "foreign" }, { agentId: worker.agentId },
    { agentId: "main", sessionKey: "agent:om-worker:dedicated" },
    { trigger: "memory", get agentId() { return assert.fail("memory identity read"); } }]) {
    assert.equal(activation.turnStartActivation(context, worker), undefined);
  }
});
test("turn-start refuses malformed/accessor/proxy identity without running getters or traps", () => {
  let accessed = false;
  for (const context of [42, { ...target, agentId: "" }, { ...target, sessionKey: null }, { ...target, sessionId: "x".repeat(1025) },
    { ...target, storePath: false }, ...["agentId", "sessionKey", "sessionId", "storePath", "trigger"].map(key =>
      Object.defineProperty({ ...target }, key, { get() { accessed = true; return "secret"; } })),
    new Proxy(target, { getOwnPropertyDescriptor() { accessed = true; throw Error("trap"); } })]) {
    assert.throws(() => activation.turnStartActivation(context, worker));
  }
  assert.equal(accessed, false);
});
const target = { agentId: "main", sessionId: "source-id", sessionKey: "agent:main:main", storePath: "/synthetic/source.sqlite" };
const input = () => ({ sessionId: target.sessionId, sessionKey: target.sessionKey, sessionTarget: { ...target } });

test("bootstrap activation snapshots only matching operational source identity", () => {
  const params = input(), captured = sourceActivation(params, worker);
  assert.deepEqual(captured, target); assert.ok(Object.isFrozen(captured));
  params.sessionTarget.agentId = "other"; params.sessionKey = "changed";
  assert.deepEqual(captured, target);
  assert.deepEqual(sourceActivation({ sessionId: target.sessionId, sessionKey: target.sessionKey, runtimeContext: { sessionTarget: target } }, worker), target);
  assert.equal(sourceActivation({ sessionId: target.sessionId, sessionKey: target.sessionKey }, worker), undefined);
  for (const change of [{ agentId: "other" }, { sessionId: "other" }, { sessionKey: "other" }, { storePath: "/other" }]) {
    assert.throws(() => sourceActivation({ ...input(), runtimeContext: { sessionTarget: { ...target, ...change } } }, worker));
  }
});
test("bootstrap projects host-shaped targets to public identity without inspecting opaque values", () => {
  let accessed = false;
  const opaque = new Proxy({}, { get() { accessed = true; throw new Error("must not inspect"); }, ownKeys() { accessed = true; throw new Error("must not enumerate"); } });
  const publicTarget = { ...target, threadId: "synthetic-thread" };
  const params = { ...input(), sessionTarget: { ...publicTarget, expectedLifecycleRevision: opaque, expectedWriterRunId: 1n },
    runtimeContext: { sessionTarget: publicTarget } };
  assert.deepEqual(sourceActivation(params, worker), target);
  const projected = optionalTargets(params, "bootstrap");
  assert.deepEqual(projected.map(t => ({ ...t })), [publicTarget, publicTarget]);
  assert.equal(accessed, false);
  for (const change of [{ agentId: "other" }, { sessionId: "other" }, { sessionKey: "other" }, { storePath: "/other" }]) {
    assert.throws(() => sourceActivation({ ...params, runtimeContext: { sessionTarget: { ...publicTarget, ...change } } }, worker));
  }
  assert.throws(() => optionalTargets(params), "default target handling must remain strict");
});
test("bootstrap rejects unknown target keys, accessors and proxies without invoking callbacks", () => {
  let accessed = false;
  const callback = () => { accessed = true; return "opaque"; };
  const guarded = { ...target, expectedLifecycleRevision: null, expectedWriterRunId: undefined };
  const invalid = [
    { ...guarded, unknownHostGuard: "unknown" },
    ...["agentId", "expectedLifecycleRevision", "expectedWriterRunId"].map(key => Object.defineProperty({ ...guarded }, key, { get: callback })),
    Object.defineProperty({ ...guarded }, "expectedWriterRunId", { value: "opaque", enumerable: false }),
    new Proxy(guarded, { ownKeys() { accessed = true; return []; }, getPrototypeOf() { accessed = true; return Object.prototype; } }),
  ];
  for (const sessionTarget of invalid) {
    assert.throws(() => sourceActivation({ ...input(), sessionTarget }, worker));
    assert.throws(() => sourceActivation({ ...input(), runtimeContext: { sessionTarget } }, worker));
  }
  assert.equal(accessed, false);
});
test("worker bootstrap never inspects source targets; malformed data cannot invoke getters", () => {
  let accessed = false;
  assert.equal(sourceActivation({ sessionKey: "agent:om-worker:om-worker:opaque", get sessionTarget() { accessed = true; return target; } }, worker), undefined);
  assert.equal(accessed, false);
  assert.throws(() => sourceActivation({ ...input(), get sessionTarget() { accessed = true; return target; } }, worker));
  assert.equal(accessed, false);
});
