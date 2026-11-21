// Deferred until the parent builds the combined addon. Metadata control only:
// these tests do not establish native task/callback/SQL local-effect closure.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "./bridge.ts";
import type { WorkCoordinator, WorkDispatch, WorkDispatchResult } from "./work-coordinator.ts";
import type { RuntimeScope } from "./runtime-store-wire.ts";
const addonPath = fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url));
const binding = () => loadNativeBinding(addonPath);
function scope(key: string, generation: string | null = null): RuntimeScope {
  return { hostNamespace: "host", persistenceDomain: "domain", agentId: "agent", nativeStoreId: "store", sessionKey: key, sessionId: "id", lineageId: "lineage", nativeGeneration: generation, pluginScopeEpoch: "epoch" };
}
function owner(max?: number): WorkCoordinator {
  const r = binding().createWorkCoordinator(max); assert.equal(r.status, "ok"); if (r.status !== "ok") throw new Error(); return r.coordinator;
}
function dispatches(r: WorkDispatchResult): readonly WorkDispatch[] {
  assert.equal(r.status, "ok"); if (r.status !== "ok") throw new Error(); return r.dispatches;
}
test("real synchronous coordinator defaults to four and does not clamp configured six", () => {
  for (const limit of [undefined, 6]) {
    const c = owner(limit); const started: WorkDispatch[] = [];
    for (let i = 0; i < (limit ?? 4) + 1; i++) started.push(...dispatches(c.wake(scope(String(i)))));
    assert.equal(started.length, limit ?? 4);
    const closed = c.close(); assert.equal(closed.status, "ok");
    if (closed.status !== "ok") return;
    assert.equal(closed.liveCount, limit ?? 4); assert.equal(closed.pendingCount, 0);
    assert.equal(closed.attempts.length, limit ?? 4);
    for (const d of started) assert.deepEqual(dispatches(c.finish(d.attempt, "caught_up")), []);
    const done = c.close(); assert.equal(done.status, "ok"); if (done.status === "ok") assert.equal(done.liveCount, 0);
  }
});
test("real coordinator coalesces wakes, retains cleanup arrivals, and ignores stale finish", () => {
  const c = owner(1); const s = scope("one");
  const [first] = dispatches(c.wake(s)); assert.deepEqual(first.scope, s);
  assert.deepEqual(dispatches(c.wake(s)), []);
  const updated = c.refresh(first.attempt); assert.equal(updated.status, "ok");
  if (updated.status !== "ok") return;
  assert.notEqual(updated.dispatch.wake, first.wake);
  // Arrival after the stage snapshot survives caught-up cleanup.
  assert.deepEqual(dispatches(c.wake(s)), []);
  const [next] = dispatches(c.finish(first.attempt, "caught_up")); assert.notEqual(next.attempt, first.attempt);
  assert.deepEqual(c.finish(first.attempt, "caught_up"), { wireVersion: 1, status: "error", code: "UNKNOWN_ATTEMPT" });
  const live = c.refresh(next.attempt); assert.equal(live.status, "ok");
  assert.deepEqual(dispatches(c.finish(next.attempt, "failed")), []);
  const [other] = dispatches(c.wake(scope("other")));
  assert.deepEqual(dispatches(c.finish(other.attempt, "caught_up")), []);
  assert.equal(dispatches(c.wake(s)).length, 1);
  c.close();
});
test("real coordinator preserves generations without session overlap or monotonic-attempt assumptions", () => {
  const c = owner(6); const a = scope("same", "old"); const b = scope("same", "new");
  const [first] = dispatches(c.wake(a));
  assert.deepEqual(dispatches(c.wake(b)), []);
  assert.deepEqual(dispatches(c.wake(a)), []);
  const [again] = dispatches(c.finish(first.attempt, "caught_up")); assert.deepEqual(again.scope, a);
  const [olderWake] = dispatches(c.finish(again.attempt, "caught_up"));
  assert.deepEqual(olderWake.scope, b); assert.ok(BigInt(olderWake.attempt) < BigInt(again.attempt));
  assert.deepEqual(dispatches(c.finish(olderWake.attempt, "caught_up")), []);
});
test("real revoke and close retain live ownership until explicit finish", () => {
  const c = owner(1); const s = scope("same"); const [first] = dispatches(c.wake(s));
  assert.deepEqual(dispatches(c.wake(scope("same", "next"))), []);
  const revoked = c.revoke(s); assert.equal(revoked.status, "ok");
  if (revoked.status !== "ok") return;
  assert.deepEqual(revoked.attempts, [first.attempt]); assert.equal(revoked.liveCount, 1); assert.equal(revoked.pendingCount, 0);
  assert.deepEqual(dispatches(c.wake(scope("other"))), []);
  const closed = c.close(); assert.equal(closed.status, "ok");
  if (closed.status === "ok") { assert.equal(closed.liveCount, 1); assert.deepEqual(closed.attempts, [first.attempt]); }
  assert.deepEqual(c.wake(s), { wireVersion: 1, status: "error", code: "CLOSED" });
  assert.deepEqual(dispatches(c.finish(first.attempt, "caught_up")), []);
  const done = c.close(); assert.equal(done.status, "ok"); if (done.status === "ok") assert.equal(done.liveCount, 0);
});
test("raw native wire rejects malformed versions, decimals, Unicode, limits and scopes with fixed errors", () => {
  const raw = createRequire(import.meta.url)(addonPath);
  for (const input of [null, {}, "\ud800", "x".repeat(32 * 1024 + 1), '{"wireVersion":1,"maxWorkers":"4","extra":0}', '{"wireVersion":1,"maxWorkers":4}']) {
    assert.throws(() => raw.createWorkCoordinator(input), /^Error: INVALID_REQUEST$/);
  }
  assert.throws(() => raw.createWorkCoordinator('{"wireVersion":2,"maxWorkers":"4"}'), /^Error: INCOMPATIBLE_WIRE$/);
  for (const value of ["0", "01", "-1", "1.0", "9007199254740992", "18446744073709551616"]) {
    assert.throws(() => raw.createWorkCoordinator(JSON.stringify({ wireVersion: 1, maxWorkers: value })), /^Error: INVALID_LIMIT$/);
  }
  const native = raw.createWorkCoordinator('{"wireVersion":1,"maxWorkers":"9007199254740991"}');
  for (const value of [null, {}, "\ud800", "x".repeat(32 * 1024 + 1), '{"wireVersion":1,"operation":"close","extra":0}', '{"wireVersion":1,"operation":"refresh","attempt":"01"}']) {
    assert.throws(() => native.command(value), /^Error: INVALID_REQUEST$/);
  }
  assert.throws(() => native.command('{"wireVersion":2,"operation":"close"}'), /^Error: INCOMPATIBLE_WIRE$/);
  const { nativeGeneration: _omitted, ...missing } = scope("key");
  for (const s of [null, missing, { ...scope("key"), extra: true }, { ...scope("key"), sessionId: null }]) {
    assert.throws(() => native.command(JSON.stringify({ wireVersion: 1, operation: "wake", scope: s })), /^Error: INVALID_REQUEST$/);
  }
  assert.throws(() => native.command(JSON.stringify({ wireVersion: 1, operation: "wake", scope: { ...scope("key"), sessionId: "" } })), /^Error: INVALID_SCOPE$/);
  assert.throws(() => native.command('{"wireVersion":1,"operation":"finish","attempt":"1","outcome":"caught_up"}'), /^Error: UNKNOWN_ATTEMPT$/);
  const closed = JSON.parse(native.command('{"wireVersion":1,"operation":"close"}'));
  assert.deepEqual(closed, { wireVersion: 1, status: "ok", operation: "close", liveCount: 0, pendingCount: 0, attempts: [] });
});
