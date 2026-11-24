import assert from "node:assert/strict";
import { test } from "node:test";
import { createRuntimeStore } from "./runtime-store.ts";
import { RUNTIME_ERROR_CODES } from "./runtime-store-wire.ts";
import { nativeCheckpointDiagnostic, nativeStoreDiagnostic } from "./diagnostics.ts";
import type { StoreDiagnostic } from "./diagnostics.ts";

const scope = { hostNamespace: "host", persistenceDomain: "domain", agentId: "agent", nativeStoreId: "native", sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: null, pluginScopeEpoch: "epoch" };
const request = { databasePath: "/synthetic/memory.sqlite", scope };
const native = { version: 1, layer: "native", operation: "read_checkpoint", site: "reader_acquisition", sqliteCode: 5 } as const;
const captureNative = { ...native, operation: "capture", site: "capture_store_acquisition" } as const;
const captureExecution = { ...captureNative, site: "capture_execution", phase: "commit_capture" } as const;
const anchor = { agentId: "agent", nativeStoreId: "native", sessionKey: "key", sessionId: "session", nativeGeneration: null, entryId: "entry", sequence: null, effectiveParentId: null, messagePosition: null, idempotencyKey: null };
const captureRequest = { ...request, captureFormat: "delivered-messages-json-v1" as const, messagesJson: "[]", target: { advancementId: "A", owner: { engineId: "engine", pluginId: null }, admission: { anchor, logicalTurnId: "turn", role: "user" as const }, terminal: anchor, deliveredMessagesDigest: { scheme: "delivered-messages-json-v1-sha256" as const, value: "0".repeat(64) } } };
const failure = (code = "STORAGE_FAILURE") => ({ wireVersion: 3, status: "error", code });

const acquireNative = { ...native, operation: "acquire", site: "acquire_execution", phase: "schema_begin" } as const;
const acquireRequest = { databasePath: request.databasePath, locator: { hostNamespace: "host", agentId: "agent", nativeStoreId: "native", sessionKey: "key", sessionId: "session" }, nativeGeneration: null };

test("acquire phases are closed, bounded and exclusive to acquire execution", () => {
  const phases = ["setup", "schema_begin", "schema_read", "schema_initialize", "schema_commit", "acquire_begin",
    "identity_insert", "identity_read", "retirement_check", "session_insert", "session_read", "scope_check", "scope_insert", "window_initialize", "acquire_commit"];
  for (const phase of phases) for (const sqliteCode of [null, 5, 517, -2147483648, 2147483647]) {
    const event = { ...acquireNative, phase, sqliteCode }, parsed = nativeStoreDiagnostic(JSON.stringify(event));
    assert.deepEqual(parsed, event); assert.ok(Object.isFrozen(parsed));
    assert.equal(nativeCheckpointDiagnostic(JSON.stringify(event)), undefined);
  }
  const { phase: _phase, ...optional } = acquireNative;
  assert.deepEqual(nativeStoreDiagnostic(JSON.stringify(optional)), optional);
  assert.equal(Object.hasOwn(nativeStoreDiagnostic(JSON.stringify(optional))!, "phase"), false);
  for (const event of [
    ...[null, "", "unknown", "commit_capture", "begin_immediate", 5, {}, [], true].map(phase => ({ ...acquireNative, phase })),
    ...["reader_acquisition", "checkpoint_execution", "capture_execution", "capture_store_acquisition"].map(site => ({ ...acquireNative, site })),
    { ...captureExecution, phase: "schema_begin" }, { ...native, phase: "schema_begin" },
    { ...acquireNative, extra: "private" }, { ...acquireNative, sqliteCode: 0.1 }, { ...acquireNative, sqliteCode: 2147483648 },
    { ...acquireNative, sqliteCode: undefined }, { ...acquireNative, sqliteCode: "5" },
  ]) assert.equal(nativeStoreDiagnostic(JSON.stringify(event)), undefined);
  assert.equal(nativeStoreDiagnostic(JSON.stringify(acquireNative).padEnd(513)), undefined);
});

test("acquire callback owns correlation, one event and late fencing, including throwing sinks", async () => {
  const events: StoreDiagnostic[] = [], callbacks: ((event: unknown) => void)[] = [];
  const store = createRuntimeStore((_wire, callback) => {
    assert.ok(callback); callbacks.push(callback);
    callback(JSON.stringify(native)); callback(JSON.stringify(captureExecution));
    callback(JSON.stringify({ ...acquireNative, phase: "commit_capture" }));
    callback(JSON.stringify(acquireNative)); callback(JSON.stringify({ ...acquireNative, sqliteCode: 517 }));
    return JSON.stringify(failure());
  }, event => { events.push(event); throw new Error("private"); });
  assert.deepEqual(await store.acquire(acquireRequest), failure());
  callbacks[0](JSON.stringify(acquireNative));
  assert.deepEqual(await store.acquire(acquireRequest), failure());
  assert.notEqual(callbacks[0], callbacks[1]);
  const refused = { version: 1, layer: "typescript", operation: "acquire", site: "reply_refused", code: "STORAGE_FAILURE" };
  assert.deepEqual(events, [acquireNative, refused, acquireNative, refused]);
  assert.deepEqual(await createRuntimeStore((_wire, callback) => { assert.equal(callback, undefined); return JSON.stringify(failure()); }).acquire(acquireRequest), failure());
  for (const command of [() => { throw Error("private"); }, () => Promise.reject(Error("private")), () => "{", () => JSON.stringify(failure("private"))]) {
    let late: ((event: unknown) => void) | undefined; const before: number = events.length;
    const broken = createRuntimeStore((_wire, callback) => { late = callback; return command(); }, event => events.push(event));
    const result = await broken.acquire(acquireRequest);
    assert.ok(result.status === "error" && ["NATIVE_FAILURE", "INVALID_REPLY"].includes(result.code));
    late?.(JSON.stringify(acquireNative)); assert.equal(events.length, before);
  }
});

test("checkpoint diagnostic parser accepts only closed bounded native classifications", () => {
  for (const site of ["reader_acquisition", "checkpoint_execution"]) for (const sqliteCode of [null, 5, 517, -2147483648, 2147483647]) {
    const event = { ...native, site, sqliteCode };
    assert.deepEqual(nativeCheckpointDiagnostic(JSON.stringify(event)), event);
  }
  let accessed = false;
  for (const input of [null, {}, native, "{", "x".repeat(513), '\uD800',
    ...[{ ...native, private: "SQL/path/content" }, { ...native, version: 2 }, { ...native, operation: "capture" },
      { ...native, layer: "typescript" }, { ...native, site: "arbitrary SQL" }, { ...native, sqliteCode: "5" },
      { ...native, sqliteCode: 0.1 }, { ...native, sqliteCode: 2147483648 }, { ...native, sqliteCode: -2147483649 },
      { ...native, sqliteCode: undefined }].map(value => JSON.stringify(value)),
    { get version() { accessed = true; return 1; } }, new Proxy({}, { ownKeys() { accessed = true; return []; } }),
  ]) assert.equal(nativeCheckpointDiagnostic(input), undefined);
  assert.equal(accessed, false);
});

test("capture diagnostics require matching closed pairs and keep checkpoint-only compatibility", () => {
  for (const site of ["capture_store_acquisition", "capture_execution"]) for (const sqliteCode of [null, 5, 517, -2147483648, 2147483647]) {
    const event = { ...captureNative, site, sqliteCode };
    assert.deepEqual(nativeStoreDiagnostic(JSON.stringify(event)), event);
    assert.equal(nativeCheckpointDiagnostic(JSON.stringify(event)), undefined);
  }
  assert.deepEqual(nativeStoreDiagnostic(JSON.stringify(native)), native);
  for (const input of ["x".repeat(513), '\uD800', JSON.stringify({ ...captureNative, private: "SQL/path/content" }),
    ...[{ ...captureNative, site: "reader_acquisition" }, { ...captureNative, site: "checkpoint_execution" },
      { ...native, site: "capture_store_acquisition" }, { ...native, site: "capture_execution" },
      { ...captureNative, sqliteCode: "private" }, { ...captureNative, sqliteCode: 0.1 },
      { ...captureNative, sqliteCode: 2147483648 }, { ...captureNative, sqliteCode: undefined }].map(event => JSON.stringify(event)),
  ]) assert.equal(nativeStoreDiagnostic(input), undefined);
});

test("capture execution phase is optional, closed, bounded and exclusive to its operation/site", () => {
  const phases = ["begin_immediate", "scope_check", "read_revision", "read_existing", "commit_duplicate",
    "insert_capture", "update_revision", "verify_revision", "commit_capture"];
  for (const phase of phases) for (const sqliteCode of [null, 5, 517, -2147483648, 2147483647]) {
    const event = { ...captureExecution, phase, sqliteCode };
    const parsed = nativeStoreDiagnostic(JSON.stringify(event));
    assert.deepEqual(parsed, event); assert.ok(Object.isFrozen(parsed));
    assert.equal(nativeCheckpointDiagnostic(JSON.stringify(event)), undefined);
  }
  for (const phase of [null, "", "unknown", "COMMIT_CAPTURE", 5, {}, [], true]) {
    assert.equal(nativeStoreDiagnostic(JSON.stringify({ ...captureExecution, phase })), undefined);
  }
  for (const event of [native, { ...native, site: "checkpoint_execution" }, captureNative]) {
    for (const phase of [...phases, null]) assert.equal(nativeStoreDiagnostic(JSON.stringify({ ...event, phase })), undefined);
  }
  for (const event of [{ ...captureExecution, extra: true }, { ...captureExecution, site: "unknown" },
    { ...captureExecution, sqliteCode: null, operation: "read_checkpoint" }, { ...captureExecution, sqliteCode: undefined }]) {
    assert.equal(nativeStoreDiagnostic(JSON.stringify(event)), undefined);
  }
  const json = JSON.stringify(captureExecution);
  assert.equal(nativeStoreDiagnostic(json.padEnd(513)), undefined);
  assert.equal(nativeStoreDiagnostic(json.slice(0, -1)), undefined);
  const { phase: _phase, ...oldShape } = captureExecution;
  const parsed = nativeStoreDiagnostic(JSON.stringify(oldShape));
  assert.deepEqual(parsed, oldShape); assert.ok(Object.isFrozen(parsed));
  assert.equal(Object.hasOwn(parsed!, "phase"), false, "old shape must not gain an undefined phase");
});

test("capture callback is invocation-owned, suppresses wrong-op/late/duplicate events and isolates throwing sinks", async () => {
  const events: StoreDiagnostic[] = [], callbacks: ((event: unknown) => void)[] = [], wires: string[] = [];
  const store = createRuntimeStore((wire, callback) => {
    wires.push(wire); assert.ok(callback); callbacks.push(callback);
    callback(JSON.stringify(native)); // Valid checkpoint event, wrong invocation.
    callback(JSON.stringify({ ...captureNative, site: "checkpoint_execution" }));
    callback(JSON.stringify({ ...captureNative, private: "never log" }));
    callback(JSON.stringify(captureExecution));
    callback(JSON.stringify({ ...captureExecution, phase: "begin_immediate", sqliteCode: 517 }));
    return JSON.stringify(failure());
  }, event => { events.push(event); throw new Error("private"); });
  const saved = structuredClone(captureRequest), pending = store.capture(saved);
  saved.scope.sessionId = "mutated"; saved.messagesJson = "mutated";
  assert.deepEqual(await pending, failure());
  callbacks[0](JSON.stringify(captureExecution));
  assert.deepEqual(await store.capture(captureRequest), failure());
  assert.notEqual(callbacks[0], callbacks[1]);
  assert.equal(JSON.parse(wires[0]).command.scope.sessionId, "session");
  assert.equal(JSON.parse(wires[0]).command.messagesJson, "[]");
  const refused = { version: 1, layer: "typescript", operation: "capture", site: "reply_refused", code: "STORAGE_FAILURE" };
  assert.deepEqual(events, [captureExecution, refused, captureExecution, refused]);
  let calls = 0;
  assert.deepEqual(await createRuntimeStore((_wire, callback) => { calls++; assert.equal(callback, undefined); return JSON.stringify(failure()); }).capture(captureRequest), failure());
  assert.equal(calls, 1);
  for (const command of [() => { throw new Error("private"); }, () => Promise.reject(new Error("private")), () => JSON.stringify(failure("private")), () => "{"]) {
    let late: ((event: unknown) => void) | undefined;
    const before: number = events.length;
    const broken = createRuntimeStore((_wire, callback) => { late = callback; return command(); }, event => events.push(event));
    const result = await broken.capture(captureRequest);
    assert.ok(result.status === "error" && ["NATIVE_FAILURE", "INVALID_REPLY"].includes(result.code));
    late?.(JSON.stringify(captureExecution)); assert.equal(events.length, before);
  }
});

test("each checkpoint owns one callback; malformed, duplicate, wrong-op and late events cannot escape", async () => {
  const events: StoreDiagnostic[] = [], callbacks: ((event: unknown) => void)[] = [], requests: string[] = [];
  const saved = structuredClone(request);
  const store = createRuntimeStore((wire, callback) => {
    requests.push(wire); assert.ok(callback); callbacks.push(callback);
    callback(JSON.stringify(captureExecution));
    callback(JSON.stringify({ ...native, private: "never log" }));
    callback(JSON.stringify(native)); callback(JSON.stringify({ ...native, sqliteCode: 517 }));
    return JSON.stringify(failure());
  }, event => events.push(event));
  const pending = store.readCheckpoint(saved); saved.scope.sessionId = "mutated";
  assert.deepEqual(await pending, failure());
  callbacks[0](JSON.stringify(native));
  assert.deepEqual(await store.readCheckpoint(request), failure());
  assert.equal(callbacks.length, 2); assert.notEqual(callbacks[0], callbacks[1]);
  assert.equal(JSON.parse(requests[0]).command.scope.sessionId, "session");
  assert.deepEqual(events, [native, { version: 1, layer: "typescript", operation: "read_checkpoint", site: "reply_refused", code: "STORAGE_FAILURE" },
    native, { version: 1, layer: "typescript", operation: "read_checkpoint", site: "reply_refused", code: "STORAGE_FAILURE" }]);
});

test("diagnostic sinks cannot change replies, request validation, non-checkpoint calls or exception handling", async () => {
  const events: StoreDiagnostic[] = [];
  for (const code of RUNTIME_ERROR_CODES.filter(code => code !== "INVALID_REPLY")) {
    const store = createRuntimeStore(() => JSON.stringify(failure(code)), event => { events.push(event); throw new Error("private"); });
    assert.deepEqual(await store.readCheckpoint(request), failure(code));
    assert.equal(events.at(-1)?.layer, "typescript");
    assert.deepEqual(await createRuntimeStore(() => JSON.stringify(failure(code))).readCheckpoint(request), failure(code));
  }
  let calls = 0;
  const store = createRuntimeStore((_wire, callback) => { calls++; assert.equal(callback, undefined); return JSON.stringify(failure()); }, event => events.push(event));
  const before = events.length;
  assert.deepEqual(await store.readCheckpoint({ ...request, databasePath: "relative" }), failure("INVALID_REQUEST"));
  assert.equal(calls, 0);
  assert.deepEqual(await store.retire(request), failure()); assert.equal(calls, 1); assert.equal(events.length, before);
  for (const command of [() => { throw new Error("private"); }, () => Promise.reject(new Error("private")), () => JSON.stringify(failure("private")), () => "{"]) {
    let late: ((event: unknown) => void) | undefined;
    const broken = createRuntimeStore((wire, callback) => { late = callback; return command(); }, event => events.push(event));
    const result = await broken.readCheckpoint(request);
    assert.ok(result.status === "error" && ["NATIVE_FAILURE", "INVALID_REPLY"].includes(result.code));
    late?.(JSON.stringify(native)); assert.equal(events.length, before);
  }
  const success = { wireVersion: 3, status: "ok", operation: "read_checkpoint", scope, result: { start: "0", current: "0" } };
  assert.equal((await createRuntimeStore(() => JSON.stringify(success), event => events.push(event)).readCheckpoint(request)).status, "ok");
  assert.equal(events.length, before);
});
