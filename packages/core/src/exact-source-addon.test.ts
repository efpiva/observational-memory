import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "./bridge.ts";
import { createRuntimeStore } from "./runtime-store.ts";
import type { RuntimeResult, RuntimeScope, CaptureRequest, MemoryRecord } from "./runtime-store.ts";
const addon = fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url));
function ok<T>(r: RuntimeResult<T>): T { assert.equal(r.status, "ok", JSON.stringify(r)); if (r.status !== "ok") throw Error("persistence refused"); return r.result; }
const fail = (code: string) => ({ wireVersion: 3, status: "error", code });
function capture(databasePath: string, scope: RuntimeScope, advancementId: string, messagesJson: string): CaptureRequest {
  const anchor = { agentId: scope.agentId, nativeStoreId: scope.nativeStoreId, sessionKey: scope.sessionKey, sessionId: scope.sessionId, nativeGeneration: scope.nativeGeneration, entryId: "entry", sequence: "18446744073709551615", effectiveParentId: null, messagePosition: "9007199254740993", idempotencyKey: null };
  return { databasePath, scope, captureFormat: "delivered-messages-json-v1", messagesJson, target: { advancementId, owner: { engineId: "engine", pluginId: null }, admission: { anchor, logicalTurnId: "logical", role: "user" }, terminal: anchor, deliveredMessagesDigest: { scheme: "delivered-messages-json-v1-sha256", value: createHash("sha256").update("om-delivered-messages-json-v1\0").update(messagesJson).digest("hex") } } };
}
async function fixture() {
  const dir = mkdtempSync(join(tmpdir(), "om-exact-source-")), databasePath = join(dir, "memory.sqlite");
  const locator = { hostNamespace: "host", agentId: "agent", nativeStoreId: "native", sessionKey: "key", sessionId: "session" };
  const store = loadNativeBinding(addon).runtimeStore;
  const acquired = await store.acquire({ databasePath, locator, nativeGeneration: null });
  assert.equal(acquired.status, "ok"); if (acquired.status !== "ok") throw Error("acquire");
  const scope = acquired.scope, scoped = { databasePath, scope };
  const raw = '{"role":"user","timestamp":42,"opaque":9007199254740993,"dup":1,"dup":2,"n":1.2300e+4,"nil":null}';
  ok(await store.capture(capture(databasePath, scope, "A", '[{"role":"assistant","content":"not selected"}, ' + raw + ']')));
  const input = ok(await store.prepareObserver({ ...scoped, processingStart: "0", maxBytes: 8388608 })); assert.ok(input);
  const record: MemoryRecord = { id: "observation", text: "cited selected source", metadata: { sourceTime: { kind: "unknown" }, eventTime: { kind: "unknown" }, importance: "high", proposedClassification: { kind: "not_configured" }, admittedClassification: { kind: "not_configured" }, policyRevision: null, explanation: null }, derivation: { kind: "observation", sources: [input.messages[1].binding.source] } };
  ok(await store.commitObserver({ ...scoped, batchId: "B", input, records: [record] }));
  const request = { ...scoped, sourceId: input.messages[1].binding.source.entryId, upperRevision: null, maxBytes: 131072 };
  const lookup = ok(await store.readSourceHeader(request)); assert.ok(lookup.header);
  const bound = { ...scoped, header: lookup.header, upperRevision: lookup.upperRevision, maxBytes: 8388608 };
  return { dir, databasePath, locator, store, scope, scoped, raw, request, lookup, bound, header: lookup.header, clean() { rmSync(dir, { recursive: true, force: true }); } };
}
test("real addon metadata-first source reads retain exact selected bytes across cut, reset, reopen and generations without writes", async () => {
  const f = await fixture();
  try {
    assert.equal(loadNativeBinding(addon).getBindingInfo().apiVersion, 36);
    assert.deepEqual(ok(await f.store.readSourceBound(f.bound)), { header: f.header, rawJson: f.raw });
    assert.equal(f.header.binding.source.timestamp.kind, "unix_millis");
    assert.deepEqual(ok(await f.store.readSourceHeader({ ...f.request, upperRevision: "0" })), { upperRevision: "0", header: null });
    assert.equal(ok(await f.store.readSourceBound({ ...f.bound, upperRevision: "0" })), null);
    assert.deepEqual(await f.store.readSourceHeader({ ...f.request, upperRevision: "99" }), fail("INVALID_REQUEST"));
    await f.store.resetLocator({ databasePath: f.databasePath, locator: f.locator });
    ok(await f.store.capture(capture(f.databasePath, f.scope, "later", '[{"role":"user","content":"later"}]')));
    const other = await f.store.acquire({ databasePath: f.databasePath, locator: f.locator, nativeGeneration: "other" }); assert.equal(other.status, "ok");
    if (other.status === "ok") assert.equal(ok(await f.store.readSourceHeader({ ...f.request, scope: other.scope })).header, null);
    const reopened = loadNativeBinding(addon).runtimeStore, before = readFileSync(f.databasePath);
    assert.deepEqual(ok(await reopened.readSourceBound(f.bound)), { header: f.header, rawJson: f.raw });
    assert.deepEqual(ok(await reopened.readSourceHeader({ ...f.request, upperRevision: f.lookup.upperRevision })), f.lookup);
    assert.deepEqual(await reopened.readSourceBound({ ...f.bound, maxBytes: 1 }), fail("TOO_LARGE"));
    assert.deepEqual(readFileSync(f.databasePath), before);
    ok(await f.store.retire(f.scoped));
    assert.deepEqual(await reopened.readSourceBound(f.bound), fail("RETIRED_SCOPE"));
  } finally { f.clean(); }
});
test("metadata lookup ignores poisoned body, bound read verifies body only after matching header", async () => {
  const f = await fixture();
  try {
    const db = new DatabaseSync(f.databasePath);
    db.prepare("UPDATE admission_targets SET messages_json=? WHERE advancement_id='A'").run("poisoned"); db.close();
    const before = readFileSync(f.databasePath);
    assert.deepEqual(ok(await f.store.readSourceHeader(f.request)), f.lookup);
    const changed = structuredClone(f.header); changed.target.owner.engineId = "different";
    assert.deepEqual(await f.store.readSourceBound({ ...f.bound, header: changed }), fail("READ_BINDING_MISMATCH"));
    assert.deepEqual(await f.store.readSourceBound(f.bound), fail("INVALID_STORED_DATA"));
    assert.deepEqual(readFileSync(f.databasePath), before);
  } finally { f.clean(); }
});
test("source metadata corruption, foreign and tampered headers refuse without exposure", async () => {
  const f = await fixture();
  try {
    for (const change of [(h: any) => { h.scope.sessionId = "foreign"; }, (h: any) => { h.binding.origin.messageIndex = "4096"; }, (h: any) => { h.binding.origin.advancementId = "foreign"; }, (h: any) => { h.binding.origin.messageDigest = "0".repeat(64); }]) {
      const header = structuredClone(f.header); change(header);
      assert.deepEqual(await f.store.readSourceBound({ ...f.bound, header }), fail("INVALID_REQUEST"));
    }
    for (const change of [(h: any) => { h.binding.origin.messageIndex = "0"; }, (h: any) => { h.target.deliveredMessagesDigest.value = "0".repeat(64); }]) {
      const header = structuredClone(f.header); change(header);
      assert.deepEqual(await f.store.readSourceBound({ ...f.bound, header }), fail("READ_BINDING_MISMATCH"));
    }
    const db = new DatabaseSync(f.databasePath), original = db.prepare("SELECT origin FROM source_bindings").get()!.origin as string;
    for (const patch of [{ message_index: 4096 }, { captured_revision: 2 }, { advancement_id: "missing" }, { message_digest: "0".repeat(64) }]) {
      db.prepare("UPDATE source_bindings SET origin=?").run(JSON.stringify({ ...JSON.parse(original), ...patch }));
      assert.equal((await f.store.readSourceHeader(f.request)).status, "error");
    }
    db.prepare("UPDATE source_bindings SET origin=?").run(original); db.close();
    assert.deepEqual(ok(await f.store.readSourceBound(f.bound)), { header: f.header, rawJson: f.raw });
  } finally { f.clean(); }
});
test("source revisions remain lossless beyond JS safe integer range", async () => {
  const f = await fixture();
  try {
    const db = new DatabaseSync(f.databasePath);
    // Capture revision is immutable in normal use. Move this isolated fixture's
    // consistent numeric metadata together to exercise its decimal wire boundary.
    db.exec("BEGIN; PRAGMA defer_foreign_keys=ON;");
    db.prepare("UPDATE scopes SET revision=?").run(9007199254740994n);
    db.prepare("UPDATE admission_targets SET recorded_revision=?").run(9007199254740993n);
    db.prepare("UPDATE delivery_order SET captured_revision=?").run(9007199254740993n);
    const origin = db.prepare("SELECT origin FROM source_bindings").get()!.origin as string;
    db.prepare("UPDATE source_bindings SET origin=?").run(origin.replace('"captured_revision":1', '"captured_revision":9007199254740993'));
    db.exec("COMMIT;");
    assert.deepEqual(db.prepare("PRAGMA foreign_key_check").all(), []);
    db.close();
    const lookup = ok(await f.store.readSourceHeader(f.request)); assert.ok(lookup.header);
    assert.equal(lookup.upperRevision, "9007199254740994");
    assert.equal(lookup.header.binding.origin.capturedRevision, "9007199254740993");
    assert.equal(ok(await f.store.readSourceBound({ ...f.bound, header: lookup.header, upperRevision: lookup.upperRevision }))?.rawJson, f.raw);
    assert.equal(ok(await f.store.readSourceHeader({ ...f.request, upperRevision: "9007199254740992" })).header, null);
  } finally { f.clean(); }
});
test("strict source replies bind exact scope, source, cut, header and opaque bytes", async () => {
  const f = await fixture();
  try {
    const reply = { wireVersion: 3, status: "ok", operation: "read_source_header", scope: f.scope, result: f.lookup };
    for (const change of [(r: any) => { r.scope.sessionId = "foreign"; }, (r: any) => { r.result.header.binding.source.entryId = "accepted:" + "0".repeat(64); }, (r: any) => { r.result.upperRevision = "0"; }, (r: any) => { r.result.extra = true; }, (r: any) => { delete r.result.header.target.terminal.sequence; }]) {
      const r = structuredClone(reply); change(r);
      assert.deepEqual(await createRuntimeStore(() => JSON.stringify(r)).readSourceHeader({ ...f.request, upperRevision: f.lookup.upperRevision }), fail("INVALID_REPLY"));
    }
    for (const change of [(r: any) => { r.result.rawJson += " "; }, (r: any) => { r.result.header.target.owner.engineId = "changed"; }, (r: any) => { r.result.header.binding.origin.messageIndex = 1; }]) {
      const r = { ...reply, operation: "read_source_bound", result: { header: structuredClone(f.header), rawJson: f.raw } }; change(r);
      assert.deepEqual(await createRuntimeStore(() => JSON.stringify(r)).readSourceBound(f.bound), fail("INVALID_REPLY"));
    }
    let invoked = false;
    assert.deepEqual(await createRuntimeStore(() => { invoked = true; }).readSourceHeader({ ...f.request, upperRevision: undefined as any }), fail("INVALID_REQUEST"));
    assert.equal(invoked, false);
  } finally { f.clean(); }
});
