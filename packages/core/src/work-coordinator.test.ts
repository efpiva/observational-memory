import assert from "node:assert/strict";
import { test } from "node:test";
import { createWorkCoordinator } from "./work-coordinator.ts";
import type { WorkCoordinator, WorkFailure } from "./work-coordinator.ts";
import type { RuntimeScope } from "./runtime-store-wire.ts";
const scope: RuntimeScope = { hostNamespace: "host", persistenceDomain: "domain", agentId: "agent", nativeStoreId: "store", sessionKey: "key", sessionId: "id", lineageId: "lineage", nativeGeneration: null, pluginScopeEpoch: "epoch" };
const dispatch = { attempt: "1", wake: "1", scope };
function ok(operation: string, fields: object, liveCount = 1, pendingCount = 1): string {
  return JSON.stringify({ wireVersion: 1, status: "ok", operation, liveCount, pendingCount, ...fields });
}
function owner(command: (wire: string) => unknown): WorkCoordinator {
  const result = createWorkCoordinator(() => ({ command }));
  assert.equal(result.status, "ok"); if (result.status !== "ok") throw new Error(); return result.coordinator;
}
function code(result: unknown, expected: WorkFailure["code"]): void {
  assert.deepEqual(result, { wireVersion: 1, status: "error", code: expected });
}
test("factory defaults to four, accepts six and exact safe maximum without invoking invalid configuration", () => {
  for (const [limit, expected] of [[undefined, "4"], [6, "6"], [Number.MAX_SAFE_INTEGER, String(Number.MAX_SAFE_INTEGER)]] as const) {
    let captured = "";
    const result = createWorkCoordinator(wire => { captured = wire; return { command() {} }; }, limit);
    assert.equal(result.status, "ok"); assert.deepEqual(JSON.parse(captured), { wireVersion: 1, maxWorkers: expected });
  }
  for (const limit of [0, -1, 1.5, Infinity, NaN, Number.MAX_SAFE_INTEGER + 1, "6", null]) {
    code(createWorkCoordinator(() => { throw new Error("must not call"); }, limit as number), "INVALID_LIMIT");
  }
});
test("synchronous owned snapshots preserve nullable nine-field identity and actual method receiver", () => {
  class Native {
    command(wire: string) {
      assert.equal(this, native);
      const request = JSON.parse(wire);
      assert.deepEqual(request.scope, scope);
      original.sessionId = "mutated after capture";
      return ok("wake", { dispatches: [{ ...dispatch, scope: request.scope }] });
    }
  }
  const native = new Native(); const original = { ...scope };
  const created = createWorkCoordinator(() => native);
  assert.equal(created.status, "ok"); if (created.status !== "ok") return;
  const result = created.coordinator.wake(original);
  assert.equal(result.status, "ok");
  if (result.status !== "ok") return;
  assert.equal(result.dispatches[0].scope.sessionId, "id");
  assert.ok(Object.isFrozen(created)); assert.ok(Object.isFrozen(created.coordinator));
  assert.ok(Object.isFrozen(result)); assert.ok(Object.isFrozen(result.dispatches));
  assert.ok(Object.isFrozen(result.dispatches[0])); assert.ok(Object.isFrozen(result.dispatches[0].scope));
});
test("rejects accessor, proxy, missing, foreign, malformed Unicode and oversized scopes without callbacks", () => {
  let calls = 0; const c = owner(() => { calls++; throw new Error(); });
  let getters = 0;
  const accessor = { ...scope, get sessionId() { getters++; return "id"; } };
  const { nativeGeneration: _omitted, ...missing } = scope;
  for (const s of [accessor, new Proxy(scope, { ownKeys() { throw new Error(); } }), missing, { ...scope, extra: true }, { ...scope, sessionId: "\ud800" }, { ...scope, sessionId: "x".repeat(1025) }, { ...scope, nativeGeneration: undefined }, null]) {
    code(c.wake(s as RuntimeScope), "INVALID_REQUEST");
  }
  assert.equal(getters, 0); assert.equal(calls, 0);
  for (const value of ["0", "01", "-1", "1.0", "18446744073709551616", 1, null]) code(c.refresh(value as string), "INVALID_REQUEST");
  code(c.finish("1", "invalid" as "failed"), "INVALID_REQUEST");
});
test("validates factory and command capabilities without invoking accessors or proxy traps", () => {
  let getters = 0;
  for (const value of [null, Promise.resolve({}), {}, { command: 1 }, { get command() { getters++; return () => ""; } }, Object.create({ get command() { getters++; return () => ""; } }), new Proxy({}, { getOwnPropertyDescriptor() { throw new Error(); } })]) {
    code(createWorkCoordinator(() => value), "NATIVE_FAILURE");
  }
  assert.equal(getters, 0);
});
test("validates refresh attempt, finish dispatch, revoke and close counters", () => {
  const c = owner(wire => {
    const r = JSON.parse(wire);
    switch (r.operation) {
      case "refresh": return ok("refresh", { dispatch: { ...dispatch, wake: "8" } });
      case "finish": assert.equal(r.outcome, "caught_up"); return ok("finish", { dispatches: [{ ...dispatch, attempt: "9", wake: "9", scope: { ...scope, sessionKey: "other" } }] });
      case "revoke": return ok("revoke", { attempts: ["9"] }, 1, 0);
      case "close": return ok("close", { attempts: ["9"] }, 1, 0);
    }
  });
  assert.equal(c.refresh("1").status, "ok"); assert.equal(c.finish("1", "caught_up").status, "ok");
  assert.equal(c.revoke(scope).status, "ok"); assert.equal(c.close().status, "ok");
  // Retained older generations can dispatch after a newer wake's task exits.
  const older = owner(() => ok("finish", { dispatches: [{ ...dispatch, attempt: "2", wake: "2", scope: { ...scope, lineageId: "older" } }] }));
  assert.equal(older.finish("3", "caught_up").status, "ok");
});
test("malformed or uncorrelated native replies hold subsequent scheduling, with close still callable", () => {
  const invalid = [
    ok("finish", { dispatches: [dispatch] }),
    ok("wake", { dispatches: [dispatch] }, 5),
    ok("wake", { dispatches: [dispatch] }, 1, -1),
    ok("wake", { dispatches: [dispatch] }, 1, Number.MAX_SAFE_INTEGER + 1),
    ok("wake", { dispatches: [{ ...dispatch, attempt: "01" }] }),
    ok("wake", { dispatches: [{ ...dispatch, scope: { ...scope, lineageId: "other" } }] }),
    ok("wake", { dispatches: [{ ...dispatch, scope: { ...scope, nativeGeneration: "other" } }] }),
    ok("wake", { dispatches: [dispatch, dispatch] }, 2, 2),
    ok("wake", { dispatches: [dispatch], attempts: [] }),
    JSON.stringify({ wireVersion: 2, status: "ok" }), "not json", Promise.resolve("{}"),
  ];
  for (const value of invalid) {
    let calls = 0;
    const c = owner(wire => { calls++; return JSON.parse(wire).operation === "close" ? ok("close", { attempts: ["1"] }, 1, 0) : value; });
    code(c.wake(scope), "INVALID_REPLY"); code(c.wake(scope), "UNTRUSTED_OWNER");
    code(c.finish("1", "failed"), "UNTRUSTED_OWNER"); code(c.revoke(scope), "UNTRUSTED_OWNER");
    assert.equal(c.close().status, "ok"); assert.equal(calls, 2);
    code(c.refresh("1"), "UNTRUSTED_OWNER");
  }
  for (const [operation, value] of [
    ["refresh", ok("refresh", { dispatch: { ...dispatch, attempt: "2" } })],
    ["finish", ok("finish", { dispatches: [dispatch] })],
    ["close", ok("close", { attempts: [] }, 1, 0)],
    ["close", ok("close", { attempts: ["1", "1"] }, 2, 0)],
    ["revoke", ok("revoke", { attempts: ["1", "2"] }, 2, 0)],
  ] as const) {
    const c = owner(() => value);
    code(operation === "refresh" ? c.refresh("1") : operation === "finish" ? c.finish("1", "caught_up") : operation === "revoke" ? c.revoke(scope) : c.close(), "INVALID_REPLY");
  }
});
test("fixed errors disclose no arbitrary exception text; uncertain transport is never replayed", () => {
  for (const error of [new Error("private path"), { get message() { throw new Error("must not read"); } }, new Error("NATIVE_FAILURE"), new Error("TOO_LARGE")]) {
    let calls = 0;
    const c = owner(wire => { calls++; if (JSON.parse(wire).operation === "close") return ok("close", { attempts: [] }, 0, 0); throw error; });
    code(c.wake(scope), error instanceof Error && error.message === "TOO_LARGE" ? "TOO_LARGE" : "NATIVE_FAILURE");
    code(c.wake(scope), "UNTRUSTED_OWNER"); assert.equal(c.close().status, "ok"); assert.equal(calls, 2);
  }
  let calls = 0;
  const c = owner(() => { calls++; throw new Error("UNKNOWN_ATTEMPT"); });
  code(c.finish("1", "caught_up"), "UNKNOWN_ATTEMPT"); code(c.finish("1", "failed"), "UNKNOWN_ATTEMPT"); assert.equal(calls, 2);
});
