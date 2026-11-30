import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import { captureRuntimeRequest, coreScope, validateRuntimeReply } from "./runtime-store-wire.ts";
import { createRuntimeStore } from "./runtime-store.ts";
import { coreRecordPayload } from "./memory-record-wire.ts";
import type { HistoricalDescriptor, HistoricalEntry, HistoricalObserverInput, HistoricalReflectorInput, MemoryRecord, RuntimeScope } from "./runtime-store.ts";

const scope: RuntimeScope = { hostNamespace: "host", persistenceDomain: "domain", agentId: "agent", nativeStoreId: "store", sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: null, pluginScopeEpoch: "epoch" };
const rawJson = ' \n{"id":"native","x":1,"x":2,"text":"é雪"}\t ';
const sha = (domain: string, text: string) => createHash("sha256").update(domain).update(text).digest("hex");
const descriptor: HistoricalDescriptor = { scope, importId: "import", sourceFormat: "original-json-v1", snapshotDigest: sha("", rawJson + "\n"), expectedEventCount: "1", expectedEncodedBytes: String(Buffer.byteLength(rawJson) + 1) };
const contentDigest = sha("om-historical-event-json-v1\0", rawJson);
const sourceId = `historical:${sha("om-historical-source-id-v1\0", JSON.stringify([coreScope(scope), "import", descriptor.snapshotDigest, 0, contentDigest]))}`;
const entry: HistoricalEntry = { ordinal: "0", rawJson, native: { entryId: "native", parentEntryId: null, timestamp: { kind: "unix_millis", value: "-9007199254740993" } }, source: { entryId: sourceId, contentDigest, parentEntryId: null, sequence: null, timestamp: { kind: "unix_millis", value: "-9007199254740993" } }, origin: { kind: "historical_snapshot", acceptance: "acceptance_unknown" } };
const sourceHeader = { ordinal: entry.ordinal, native: entry.native, source: entry.source, origin: entry.origin, encodedBytes: String(Buffer.byteLength(rawJson)) };
const observer: HistoricalObserverInput = { descriptor, expectedStageRevision: "0", startOrdinal: "0", endOrdinal: "1", entries: [entry], limit: 16, maxBytes: 2097152 };
const record: MemoryRecord = { id: "observation", text: "protected text", metadata: { sourceTime: entry.source.timestamp, eventTime: { kind: "unix_millis", value: "9223372036854775807" }, importance: "high", proposedClassification: { kind: "not_configured" }, admittedClassification: { kind: "not_configured" }, policyRevision: null, explanation: null }, derivation: { kind: "observation", sources: [entry.source] } };
const payload = coreRecordPayload(record);
const header = { id: record.id, kind: "observation" as const, coordinate: { stageRevision: "1", appendOrdinal: "0" }, span: { startOrdinal: "0", endOrdinal: "0" }, payloadDigest: `om-record-payload-v1-sha256:${sha("om-record-payload-v1\0", payload)}`, encodedBytes: String(Buffer.byteLength(payload)), origin: entry.origin, reflected: false };
const reflector: HistoricalReflectorInput = { descriptor, expectedStageRevision: "0", after: null, upperObserverRevision: "1", limit: 64, maxBytes: 2097152, observations: [{ header, record }] };
const scoped = { databasePath: "/tmp/historical-wire.sqlite", scope };
const requested = { ...scoped, descriptor, limit: 16, maxBytes: 2097152 };
const error = (code: string) => ({ wireVersion: 3, status: "error", code });
function reply(operation: string, result: unknown) { return JSON.stringify({ wireVersion: 3, status: "ok", operation, scope, result }); }
function parse(operation: Parameters<typeof captureRuntimeRequest>[0], request: unknown, result: unknown) { return validateRuntimeReply(reply(operation, result), captureRuntimeRequest(operation, request)); }

test("historical entry/prepared correspondence preserves opaque bytes, digest domains, timestamp and explicit nulls", () => {
  assert.deepEqual(parse("prepare_historical_observer", requested, observer).status, "ok");
  const captured = captureRuntimeRequest("commit_historical_observer", { ...scoped, batchId: "batch", input: observer, dispositions: [{ ordinal: "0", disposition: { kind: "examined" } }], records: [record] });
  assert.equal(JSON.parse(captured.json).command.input.entries[0].rawJson, rawJson);
  assert.equal(parse("prepare_historical_observer", requested, null).status, "ok");
  for (const mutate of [
    (i: any) => { i.entries[0].rawJson = rawJson.trim(); },
    (i: any) => { i.entries[0].ordinal = "1"; },
    (i: any) => { i.entries[0].native.timestamp.value = "-9007199254740992"; },
    (i: any) => { i.entries[0].source.contentDigest = "0".repeat(64); },
    (i: any) => { i.entries[0].source.entryId = "historical:" + "0".repeat(64); },
    (i: any) => { i.entries[0].source.sequence = "0"; },
    (i: any) => { i.entries[0].origin.acceptance = "accepted"; },
    (i: any) => { delete i.entries[0].native.parentEntryId; },
    (i: any) => { delete i.entries[0].source.sequence; },
    (i: any) => { i.endOrdinal = "0"; },
    // Partial-event source pages are not valid whole-event commit/preparation inputs.
    (i: any) => { i.expectedStageRevision = "1"; },
    (i: any) => { i.limit = 17; },
    (i: any) => { i.maxBytes = 1; },
  ]) { const i = structuredClone(observer); mutate(i); assert.throws(() => parse("prepare_historical_observer", requested, i)); }
});

test("all nine descriptor scope fields bind caller and reply before native invocation", async () => {
  for (const key of Object.keys(scope)) {
    const d = structuredClone(descriptor); (d.scope as any)[key] = "foreign";
    let called = false;
    const store = createRuntimeStore(() => { called = true; return reply("begin_historical_import", { outcome: "stored" }); });
    assert.deepEqual(await store.beginHistoricalImport({ ...scoped, descriptor: d }), error("INVALID_REQUEST")); assert.equal(called, false);
    const i = structuredClone(observer); (i.descriptor.scope as any)[key] = "foreign";
    assert.throws(() => parse("prepare_historical_observer", requested, i));
    const wire = JSON.parse(reply("prepare_historical_observer", observer)); wire.scope[key] = "foreign";
    assert.throws(() => validateRuntimeReply(JSON.stringify(wire), captureRuntimeRequest("prepare_historical_observer", requested)));
  }
});

test("owned snapshot precedes await, caller accessors/proxies refuse, ambiguous replies never retry", async () => {
  let calls = 0, release!: (v: string) => void, captured = "";
  const store = createRuntimeStore(json => { ++calls; captured = json; return new Promise<string>(resolve => { release = resolve; }); });
  const request = structuredClone({ ...scoped, descriptor, startOrdinal: "0", entries: [{ rawJson, native: entry.native }] });
  const pending = store.appendHistoricalEntries(request);
  request.entries[0].rawJson = "{}"; (request.descriptor.scope as any).sessionId = "changed";
  release(reply("append_historical_entries", { outcome: "stored" })); assert.equal((await pending).status, "ok");
  assert.equal(JSON.parse(captured).command.entries[0].rawJson, rawJson); assert.equal(calls, 1);
  let invoked = false;
  const reject = createRuntimeStore(() => { invoked = true; throw Error("private"); });
  const append = { ...scoped, descriptor, startOrdinal: "0", entries: [{ rawJson, native: entry.native }] };
  for (const input of [new Proxy(append, { ownKeys() { assert.fail("proxy invoked"); } }), { ...append, get entries() { assert.fail("getter invoked"); return append.entries; } }, { ...append, entries: [{ rawJson, native: { ...entry.native, parentEntryId: undefined } }] }]) assert.deepEqual(await reject.appendHistoricalEntries(input as typeof append), error("INVALID_REQUEST"));
  assert.equal(invoked, false);
  for (const malformed of ["{", reply("seal_historical_import", { outcome: "stored" }), reply("append_historical_entries", { outcome: "committed" }), reply("append_historical_entries", { outcome: "stored", extra: true })]) {
    let n = 0; assert.deepEqual(await createRuntimeStore(() => { ++n; return malformed; }).appendHistoricalEntries(append), error("INVALID_REPLY")); assert.equal(n, 1);
  }
  assert.deepEqual(await reject.appendHistoricalEntries(append), error("NATIVE_FAILURE"));
});

test("historical header/body and Reflector validate payload without inventing original citation metadata", () => {
  const request = { ...scoped, descriptor, limit: 64, maxBytes: 2097152 };
  assert.equal(parse("prepare_historical_reflector", request, reflector).status, "ok");
  const cut = { observerRevision: "1", reflectorRevision: "0", reflectedAfter: null };
  const bodyRequest = { ...scoped, descriptor, cut, header };
  assert.equal(parse("read_historical_record_body", bodyRequest, { header, record }).status, "ok");
  for (const mutate of [
    (v: any) => { v.record.text += "changed"; },
    (v: any) => { v.header.id = "foreign"; },
    (v: any) => { v.header.payloadDigest = "0".repeat(64); },
    (v: any) => { v.header.encodedBytes = "01"; },
    (v: any) => { v.record.derivation.sources[0].parentEntryId = "parent"; },
    (v: any) => { v.header.reflected = true; },
    (v: any) => { v.header.span.endOrdinal = "1"; },
  ]) { const body = structuredClone({ header, record }); mutate(body); assert.throws(() => parse("read_historical_record_body", bodyRequest, body)); }
  const large = structuredClone(reflector); (large as any).expectedStageRevision = "9007199254740993"; (large as any).after = { stageRevision: "9007199254740993", appendOrdinal: "0" }; (large as any).upperObserverRevision = "9007199254740994"; (large.observations[0].header.coordinate as any).stageRevision = "9007199254740994";
  assert.equal(parse("prepare_historical_reflector", request, large).status, "ok", "decimal parser preserves synthetic large revision metadata without Number rounding");
  for (const bad of [9007199254740993, "09007199254740993", "9223372036854775808"]) { const i = structuredClone(large); (i as any).expectedStageRevision = bad; assert.throws(() => parse("prepare_historical_reflector", request, i)); }
});

test("stage commits bind revision, cursor, ordered IDs and examination independently of clean-empty output", () => {
  const commit = { ...scoped, batchId: "batch", input: observer, dispositions: [{ ordinal: "0", disposition: { kind: "examined" as const } }], records: [] };
  const result = { stageRevision: "1", cursor: { stage: "observer", nextOrdinal: "1", fragment: null }, recordIds: [] };
  assert.equal(parse("commit_historical_observer", commit, result).status, "ok");
  for (const r of [{ ...result, stageRevision: "2" }, { ...result, cursor: { stage: "observer", nextOrdinal: "0", fragment: null } }, { ...result, recordIds: ["invented"] }]) assert.throws(() => parse("commit_historical_observer", commit, r));
  assert.throws(() => captureRuntimeRequest("commit_historical_observer", { ...commit, dispositions: [{ ordinal: "0", disposition: { kind: "excluded", reason: "generated_summary" } }], records: [record] }));
  assert.equal(parse("commit_historical_reflector", { ...scoped, batchId: "reflect", input: reflector, records: [] }, { stageRevision: "1", cursor: { stage: "reflector", after: header.coordinate }, recordIds: [] }).status, "ok");
  const zero = { stage: "observer", revision: "0", cursor: { stage: "observer", nextOrdinal: "0", fragment: null }, lastBatchId: null, lastBatchDigest: null, lastResult: null };
  assert.equal(parse("read_historical_stage_progress", { ...scoped, descriptor, stage: "observer" }, zero).status, "ok");
  const missing = structuredClone(zero); delete (missing as any).lastResult; assert.throws(() => parse("read_historical_stage_progress", { ...scoped, descriptor, stage: "observer" }, missing));
});

test("status, finite-cut headers, entry pages and dispositions refuse mismatched bindings", () => {
  const statusRequest = { ...scoped, importId: "import" }, status = { descriptor, origin: entry.origin, storedEventCount: "1", storedEncodedBytes: descriptor.expectedEncodedBytes, sealed: true };
  assert.equal(parse("read_historical_import_status", statusRequest, status).status, "ok");
  for (const r of [{ ...status, descriptor: { ...descriptor, importId: "foreign" } }, { ...status, storedEventCount: "2" }, { ...status, storedEncodedBytes: "0" }, { ...status, sealed: 1 }]) assert.throws(() => parse("read_historical_import_status", statusRequest, r));
  const pageRequest = { ...requested, startOrdinal: "0" }, page = { descriptor, entries: [entry], nextOrdinal: "1" };
  assert.equal(parse("read_sealed_historical_entries", pageRequest, page).status, "ok");
  for (const r of [{ ...page, nextOrdinal: "0" }, { ...page, entries: [] }, { ...page, descriptor: { ...descriptor, snapshotDigest: "0".repeat(64) } }]) assert.throws(() => parse("read_sealed_historical_entries", pageRequest, r));
  const ct = { observerRevision: "1", reflectorRevision: "0", reflectedAfter: null }, hr = { ...scoped, descriptor, kind: "observation", cut: ct, after: null, limit: 64 }, hp = { descriptor, kind: "observation", cut: ct, eligibleObserverRevision: "1", headers: [header], next: header.coordinate };
  assert.equal(parse("read_historical_record_headers", hr, hp).status, "ok");
  for (const r of [{ ...hp, cut: { ...ct, observerRevision: "2" } }, { ...hp, kind: "reflection" }, { ...hp, next: null }, { ...hp, headers: [header, header] }]) assert.throws(() => parse("read_historical_record_headers", hr, r));
  assert.equal(parse("read_historical_dispositions", { ...scoped, descriptor, startOrdinal: "0", limit: 16 }, [{ ordinal: "0", disposition: { kind: "excluded", reason: "runtime_bookkeeping" } }]).status, "ok");
  assert.throws(() => parse("read_historical_dispositions", { ...scoped, descriptor, startOrdinal: "0", limit: 16 }, [{ ordinal: "0", disposition: { kind: "examined", reason: "runtime_bookkeeping" } }]));
});

test("metadata-first source replies bind headers without claiming raw integrity and bound replies require exact bodies", () => {
  const req = { ...requested, startOrdinal: "0" }, page = { descriptor, headers: [sourceHeader], nextOrdinal: "1" };
  assert.equal(parse("read_historical_source_headers", req, page).status, "ok");
  const bound = { ...scoped, descriptor, headers: [sourceHeader], maxBytes: Buffer.byteLength(rawJson) };
  assert.equal(parse("read_historical_entries_bound", bound, { descriptor, entries: [entry], nextOrdinal: "1" }).status, "ok");
  // Metadata can attest syntax/ID derivation, not recompute an absent raw event digest.
  const claimedDigest = "0".repeat(64);
  const claimed = { ...sourceHeader, source: { ...sourceHeader.source, contentDigest: claimedDigest, entryId: `historical:${sha("om-historical-source-id-v1\0", JSON.stringify([coreScope(scope), descriptor.importId, descriptor.snapshotDigest, 0, claimedDigest]))}` } };
  assert.equal(parse("read_historical_source_headers", req, { ...page, headers: [claimed] }).status, "ok");
  assert.throws(() => parse("read_historical_entries_bound", { ...bound, headers: [claimed] }, { descriptor, entries: [entry], nextOrdinal: "1" }));
  for (const mutate of [
    (h: any) => { h.encodedBytes = String(rawJson.length); },
    (h: any) => { h.encodedBytes = "01"; },
    (h: any) => { h.encodedBytes = "0"; },
    (h: any) => { h.source.entryId = "historical:" + "0".repeat(64); },
    (h: any) => { h.source.timestamp.value = "-9007199254740992"; },
    (h: any) => { h.source.sequence = "0"; },
    (h: any) => { h.origin.acceptance = "accepted"; },
    (h: any) => { delete h.native.parentEntryId; },
    (h: any) => { h.ordinal = "1"; },
  ]) {
    const h = structuredClone(sourceHeader); mutate(h);
    if (h.encodedBytes === String(rawJson.length)) {
      // A plausible length is metadata only; mismatch is detected once the body arrives.
      assert.equal(parse("read_historical_source_headers", req, { ...page, headers: [h] }).status, "ok");
      assert.throws(() => parse("read_historical_entries_bound", { ...bound, headers: [h] }, { descriptor, entries: [entry], nextOrdinal: "1" }));
    } else assert.throws(() => parse("read_historical_source_headers", req, { ...page, headers: [h] }));
  }
  for (const malformed of [{ ...page, headers: [] }, { ...page, nextOrdinal: "0" }, { ...page, headers: [sourceHeader, sourceHeader] }, { ...page, rawJson }, { ...page, descriptor: { ...descriptor, importId: "foreign" } }]) assert.throws(() => parse("read_historical_source_headers", req, malformed));
  for (const malformed of [{ descriptor, entries: [], nextOrdinal: "0" }, { descriptor, entries: [{ ...entry, rawJson: rawJson.trim() }], nextOrdinal: "1" }, { descriptor, entries: [entry], nextOrdinal: "0" }]) assert.throws(() => parse("read_historical_entries_bound", bound, malformed));
  assert.throws(() => captureRuntimeRequest("read_historical_entries_bound", { ...bound, headers: [] }));
  assert.throws(() => captureRuntimeRequest("read_historical_entries_bound", { ...bound, maxBytes: Buffer.byteLength(rawJson) - 1 }));
});

test("bound source request snapshots own headers before await and rejects swapped/noncontiguous selections", async () => {
  let captured = "", release!: (s: string) => void;
  const store = createRuntimeStore(s => { captured = s; return new Promise<string>(resolve => { release = resolve; }); });
  const request = structuredClone({ ...scoped, descriptor, headers: [sourceHeader], maxBytes: 2097152 });
  const pending = store.readHistoricalEntriesBound(request);
  request.headers[0].native = { ...request.headers[0].native, entryId: "changed" }; request.headers[0].encodedBytes = "2";
  release(reply("read_historical_entries_bound", { descriptor, entries: [entry], nextOrdinal: "1" }));
  assert.equal((await pending).status, "ok"); assert.deepEqual(JSON.parse(captured).command.headers, [sourceHeader]);
  let calls = 0; const reject = createRuntimeStore(() => { calls++; throw Error("must not call"); });
  const base = { ...scoped, descriptor, headers: [sourceHeader], maxBytes: 2097152 };
  for (const r of [{ ...base, headers: [sourceHeader, sourceHeader] }, { ...base, headers: new Proxy(base.headers, {}) }, { ...base, get headers() { assert.fail("getter invoked"); return base.headers; } }]) assert.deepEqual(await reject.readHistoricalEntriesBound(r), error("INVALID_REQUEST"));
  assert.equal(calls, 0);
  const d = { ...descriptor, expectedEventCount: "2", expectedEncodedBytes: String((Buffer.byteLength(rawJson) + 1) * 2) };
  const second = { ...sourceHeader, ordinal: "1", native: { ...entry.native, entryId: "second" }, source: { ...entry.source, entryId: `historical:${sha("om-historical-source-id-v1\0", JSON.stringify([coreScope(scope), d.importId, d.snapshotDigest, 1, contentDigest]))}` } };
  const bound = { ...base, descriptor: d, headers: [sourceHeader, second] };
  assert.doesNotThrow(() => captureRuntimeRequest("read_historical_entries_bound", bound));
  assert.throws(() => captureRuntimeRequest("read_historical_entries_bound", { ...bound, headers: [second, sourceHeader] }));
  assert.throws(() => captureRuntimeRequest("read_historical_entries_bound", { ...bound, headers: [sourceHeader, sourceHeader] }));
});

test("fragment cursors and eligible header cuts are explicit and lossless, not ordinal-based completion guesses", () => {
  const req = { ...scoped, descriptor, stage: "observer" as const }, fragment = { manifestDigest: "a".repeat(64), nextFragment: "2" };
  const cursor = { stage: "observer", nextOrdinal: "0", fragment }, result = { stageRevision: "9007199254740993", cursor, recordIds: [] };
  const progress = { stage: "observer", revision: result.stageRevision, cursor, lastBatchId: "batch", lastBatchDigest: "b".repeat(64), lastResult: result };
  assert.equal(parse("read_historical_stage_progress", req, progress).status, "ok");
  for (const mutate of [(p: any) => { delete p.cursor.fragment; }, (p: any) => { p.cursor.fragment = null; }, (p: any) => { p.cursor.fragment.nextFragment = "0"; }, (p: any) => { p.cursor.fragment.nextFragment = "1024"; }, (p: any) => { p.cursor.nextOrdinal = "1"; }, (p: any) => { p.lastResult.recordIds = ["duplicate", "duplicate"]; }, (p: any) => { p.lastResult.stageRevision = "2"; }]) {
    const p = structuredClone(progress); mutate(p); assert.throws(() => parse("read_historical_stage_progress", req, p));
  }
  const cut = { observerRevision: "9007199254740993", reflectorRevision: "0", reflectedAfter: null }, headersRequest = { ...scoped, descriptor, kind: "observation" as const, cut, after: null, limit: 64 };
  const page = { descriptor, cut, eligibleObserverRevision: "9007199254740992", kind: "observation", headers: [header], next: header.coordinate };
  assert.equal(parse("read_historical_record_headers", headersRequest, page).status, "ok");
  for (const value of [undefined, "9007199254740994", "09007199254740992", 9007199254740992]) assert.throws(() => parse("read_historical_record_headers", headersRequest, { ...page, eligibleObserverRevision: value }));
  const reflected = { observerRevision: "6", reflectorRevision: "1", reflectedAfter: { stageRevision: "4", appendOrdinal: "0" } };
  assert.throws(() => parse("read_historical_record_headers", { ...headersRequest, cut: reflected }, { ...page, cut: reflected, eligibleObserverRevision: "3" }));
});

test("entry, prepared and output budgets are distinct from the 12MiB enclosing wire ceiling", () => {
  const d = { ...descriptor, expectedEventCount: "16", expectedEncodedBytes: "536870912" };
  const append = { ...scoped, descriptor: d, startOrdinal: "0", entries: Array.from({ length: 16 }, (_, i) => ({ rawJson: '{"x":"' + "x".repeat(131072) + '"}', native: { ...entry.native, entryId: String(i) } })) };
  assert.throws(() => captureRuntimeRequest("append_historical_entries", append), "aggregate raw budget");
  assert.throws(() => captureRuntimeRequest("append_historical_entries", { ...append, entries: [{ ...append.entries[0], rawJson: "x".repeat(2097153) }] }));
  assert.throws(() => captureRuntimeRequest("commit_historical_observer", { ...scoped, batchId: "big", input: observer, dispositions: [{ ordinal: "0", disposition: { kind: "examined" } }], records: [{ ...record, text: "x".repeat(65537) }] }));
  assert.throws(() => validateRuntimeReply(" ".repeat(12 * 1024 * 1024 + 1), captureRuntimeRequest("begin_historical_import", { ...scoped, descriptor })));
});
