// Synthetic facade contract only. Actual addon coverage lives in installed-stage-addon.test.ts.
import assert from "node:assert/strict";
import { test } from "node:test";
import { createRuntimeStore } from "./runtime-store.ts";
import { captureRuntimeRequest } from "./runtime-store-wire.ts";
import type { RuntimeScope } from "./runtime-store.ts";
const scope: RuntimeScope = { hostNamespace: "synthetic", persistenceDomain: "domain", agentId: "agent", nativeStoreId: "store", sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: null, pluginScopeEpoch: "epoch" };
const { nativeGeneration: _, ...owner } = scope;
const base = { databasePath: "/synthetic/no-database.sqlite", scope, owner, maxBytes: 1048576 };
const reference = { scope, source: { entryId: `historical:${"a".repeat(64)}`, contentDigest: "b".repeat(64), parentEntryId: null, sequence: null, timestamp: { kind: "unix_millis", value: "-9223372036854775808" } }, origin: { kind: "historical_event", importId: "import", snapshotDigest: "c".repeat(64), ordinal: "0" } } as const;
const error = (code: string) => ({ wireVersion: 3, status: "error", code });
test("synthetic exact-evidence facade requires fixed cut and owns requests before async dispatch", async () => {
  const request = { ...base, recordId: "record", upperRevision: "9007199254740993" };
  let captured: any;
  const store = createRuntimeStore(async wire => { captured = JSON.parse(wire); await Promise.resolve(); return JSON.stringify({ wireVersion: 3, status: "ok", operation: "read_owner_record_header", scope, result: { upperRevision: "9007199254740993", header: null } }); });
  const pending = store.readOwnerRecordHeader(request);
  request.owner = { ...owner, sessionId: "mutated" }; request.upperRevision = "0";
  assert.equal((await pending).status, "ok"); assert.equal(captured.command.upperRevision, "9007199254740993"); assert.equal(captured.command.owner.sessionId, "session");
  let calls = 0;
  const never = createRuntimeStore(() => { calls++; throw Error("must not dispatch"); });
  for (const upperRevision of [undefined, null, "01", 1, "9223372036854775808"]) assert.deepEqual(await never.readOwnerRecordHeader({ ...base, recordId: "record", upperRevision } as any), error("INVALID_REQUEST"));
  for (const extra of [{ authority: true }, { expected: {} }, { nativeGeneration: null }]) assert.deepEqual(await never.readOwnerRecordHeader({ ...base, recordId: "record", upperRevision: "0", ...extra }), error("INVALID_REQUEST"));
  assert.equal(calls, 0);
});
test("synthetic exact-evidence reply rejects duplicate aliases, extra fields, mismatched cut and oversized outer envelope", async () => {
  const request = { ...base, recordId: "record", upperRevision: "0" }, valid = JSON.stringify({ wireVersion: 3, status: "ok", operation: "read_owner_record_header", scope, result: { upperRevision: "0", header: null } });
  for (const wire of [valid.replace('"result":', '"result":null,"result":'), valid.replace('"header":null', '"header":null,"heade\\u0072":null'), valid.replace('"header":null', '"header":null,"body":"forbidden"'), valid.replace('"upperRevision":"0"', '"upperRevision":"1"'), valid + " ".repeat(12 * 1024 * 1024)]) assert.deepEqual(await createRuntimeStore(() => wire).readOwnerRecordHeader(request), error("INVALID_REPLY"));
  assert.deepEqual(await createRuntimeStore(() => JSON.stringify(error("READ_BINDING_MISMATCH"))).readOwnerRecordHeader(request), error("READ_BINDING_MISMATCH"));
});
test("synthetic terminal facade retains exact nine-field scope, explicit nulls and no invented graph cut", async () => {
  const request = { ...base, reference };
  const captured = captureRuntimeRequest("read_terminal_source_header", request);
  assert.deepEqual(captured.command.reference, reference);
  const reply = JSON.stringify({ wireVersion: 3, status: "ok", operation: "read_terminal_source_header", scope, result: null });
  assert.equal((await createRuntimeStore(() => reply).readTerminalSourceHeader(request)).status, "ok");
  const noGeneration = { ...scope } as Partial<RuntimeScope>; delete noGeneration.nativeGeneration;
  for (const bad of [{ ...request, upperRevision: "0" }, { ...request, reference: { ...reference, scope: noGeneration } }, { ...request, owner: { ...owner, nativeGeneration: null } }, { ...request, reference: { ...reference, source: { ...reference.source, sequence: undefined } } }, { ...request, maxBytes: 3 * 1024 * 1024 + 1 }]) assert.deepEqual(await createRuntimeStore(() => { throw Error("must not call"); }).readTerminalSourceHeader(bad as any), error("INVALID_REQUEST"));
  assert.deepEqual(await createRuntimeStore(() => reply).readTerminalSourceHeader({ ...request, maxBytes: 1 }), error("INVALID_REPLY"));
});
