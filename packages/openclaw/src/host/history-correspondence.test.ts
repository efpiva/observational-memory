import assert from "node:assert/strict";
import { test } from "node:test";
import { createHash } from "node:crypto";
import { captureRuntimeRequest } from "@efpiva/observational-memory/runtime-store-wire";
import type { RuntimeScope } from "@efpiva/observational-memory/runtime-store-wire";
import { descriptor, ownTurn } from "./capture-data.ts";
import { canonicalHistoryJson, installedHistoryEvents } from "./installed-history-test-fixture.ts";
import { HISTORY_INTAKE_LIMITS, matchInitialHistoryBoundary, prepareInitialHistorySnapshot } from "./history-correspondence.ts";
import type { HistoryCorrespondenceCode, HistoryCorrespondenceRequest, InitialHistorySnapshotRequest } from "./history-correspondence.ts";

const scope: RuntimeScope = { hostNamespace: "synthetic", persistenceDomain: "local", agentId: "agent", nativeStoreId: "store",
  sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: "generation", pluginScopeEpoch: "epoch" };
const message = () => ({ role: "user", content: [{ type: "text", text: "activation" }],
  __openclaw: { senderIsOwner: false, transport: { channel: "synthetic", messageId: "origin" }, runId: "run" },
  timestamp: 123, extension: { values: [true, null, "é"] } });
function fixture(): HistoryCorrespondenceRequest {
  // Deliberately unrelated native positions/effective parents: none is a snapshot ordinal/parent.
  const anchor = { agentId: scope.agentId, sessionId: scope.sessionId, sessionKey: scope.sessionKey, generation: scope.nativeGeneration!,
    storePath: "/synthetic/store", entryId: "activation", rawSeq: 9000, effectiveParentId: "effective-not-raw", activeMessagePosition: 8000 };
  const turn = ownTurn({ advancementKey: "delivery", sessionId: scope.sessionId, sessionKey: scope.sessionKey,
    admission: { ...anchor, logicalTurnId: "turn", role: "user" }, terminal: { ...anchor, entryId: "reply", rawSeq: 9100 },
    messages: [message(), { role: "assistant", content: "reply" }] });
  return { scope: { ...scope }, target: descriptor(turn, scope.nativeStoreId), firstDeliveredMessage: JSON.parse(turn.messagesJson)[0], events: [
    { type: "session", version: 4, id: scope.sessionId, cwd: "/synthetic" },
    { type: "message", id: "old", parentId: null, message: { role: "user", content: "earlier" } },
    { type: "custom_message", id: "notice", parentId: "old", customType: "openclaw.sessions_yield", content: "notice", display: false },
    { type: "compaction", id: "summary", parentId: "notice", summary: "generated", firstKeptEntryId: "old", tokensBefore: 12 },
    { type: "message", id: "activation", parentId: "summary", message: message() },
    { type: "message", id: "reply", parentId: "activation", message: { role: "assistant", content: "reply" } },
    { type: "message", id: "newer", parentId: "reply", message: { role: "user", content: "later live input" } },
  ] };
}
function refused(r: HistoryCorrespondenceRequest, code: HistoryCorrespondenceCode) {
  assert.deepEqual(matchInitialHistoryBoundary(r), { status: "refused", code });
}
function ok(r: HistoryCorrespondenceRequest) {
  const result = matchInitialHistoryBoundary(r);
  assert.equal(result.status, "ok", JSON.stringify(result));
  if (result.status !== "ok") assert.fail();
  return result.extent;
}
const event = (r: HistoryCorrespondenceRequest, ordinal: number) => r.events[ordinal] as any;
const bytes = (events: readonly unknown[]) => events.reduce<number>((n, e) => n + Buffer.byteLength(JSON.stringify(e)) + 1, 0);

function preparation(r = fixture()): InitialHistorySnapshotRequest {
  const { scope: captureScope, ...input } = r;
  return { ...input, captureScope, historicalScope: { ...captureScope, nativeGeneration: null }, importId: "initial-prefix" };
}
function prepared(r: InitialHistorySnapshotRequest) {
  const result = prepareInitialHistorySnapshot(r);
  assert.equal(result.status, "prepared", JSON.stringify(result));
  if (result.status !== "prepared") assert.fail();
  return result;
}

function normalHistory(): HistoryCorrespondenceRequest {
  const r = fixture(), events = installedHistoryEvents(scope.sessionId, r.firstDeliveredMessage, { role: "assistant", content: "synthetic reply" });
  events[8].id = "activation"; events[9].parentId = "activation";
  return { ...r, events };
}
test("normal 12-event inventory prepares the exact eight-event prefix without dropping runtime originals", () => {
  const r = normalHistory(), result = prepared(preparation(r));
  assert.equal(result.extent.retainedEventCount, 12);
  assert.equal(result.extent.endOrdinalExclusive, 8);
  assert.deepEqual(result.chunks.flatMap(c => c.entries).map(e => e.rawJson), r.events.slice(0, 8).map(canonicalHistoryJson));
  assert.equal(result.descriptor.snapshotDigest, createHash("sha256").update(r.events.slice(0, 8).map(canonicalHistoryJson).join("\n") + "\n").digest("hex"));
  const changed = normalHistory(); event(changed, 9).data.tools[0].description = "different valid runtime metadata";
  assert.deepEqual(prepared(preparation(changed)).chunks, result.chunks);
});
test("runtime bookkeeping is a closed structural allowlist, including every live-suffix event", () => {
  const changes = [
    (e: any) => { e.type = "future_type"; },
    (e: any) => { e.appendMode = "side"; },
    (e: any) => { e.supersedesEntryId = "old"; },
  ];
  for (const ordinal of [1, 2, 3, 5, 7, 9, 11]) for (const change of changes) {
    const r = normalHistory(); change(event(r, ordinal));
    assert.deepEqual(prepareInitialHistorySnapshot(preparation(r)), { status: "refused", code: "UNSUPPORTED_SOURCE" });
  }
  for (const [ordinal, change] of [
    [1, (e: any) => { delete e.provider; }], [2, (e: any) => { e.thinkingLevel = 1; }],
    [3, (e: any) => { e.customType = "not-proven-bookkeeping"; }],
    [3, (e: any) => { e.data.timestamp = "1000"; }], [3, (e: any) => { e.data.modelApi = null; }],
    [5, (e: any) => { e.data.restart = true; }], [5, (e: any) => { delete e.data.tools; }],
    [7, (e: any) => { e.data.sessionId = "foreign"; }],
    [9, (e: any) => { e.customType = "future-custom"; }], [9, (e: any) => { e.data.tools[0].parameters = []; }],
    [9, (e: any) => { e.data.tools[0].unknown = true; }], [9, (e: any) => { e.data.toolPolicy = null; }],
    [11, (e: any) => { delete e.data.runId; }], [11, (e: any) => { e.data.extra = true; }],
  ] as const) {
    const r = normalHistory(); change(event(r, ordinal));
    assert.deepEqual(prepareInitialHistorySnapshot(preparation(r)), { status: "refused", code: "UNSUPPORTED_SOURCE" });
  }
  for (const ordinal of [9, 11]) {
    const r = normalHistory(); event(r, ordinal).parentId = "wrong";
    assert.deepEqual(prepareInitialHistorySnapshot(preparation(r)), { status: "refused", code: "INVALID_CHAIN" });
  }
});

test("preparation captures exact canonical UTF-8/LF bytes, native metadata and only the prefix", () => {
  const r = fixture();
  event(r, 0).timestamp = "1970-01-01T00:00:00.001Z";
  event(r, 1).message = { timestamp: 999, role: "user", content: "café 漢字\n" };
  event(r, 1).timestamp = 123;
  event(r, 3).timestamp = "unresolved";
  const expected = [
    '{"cwd":"/synthetic","id":"session","timestamp":"1970-01-01T00:00:00.001Z","type":"session","version":4}',
    '{"id":"old","message":{"content":"café 漢字\\n","role":"user","timestamp":999},"parentId":null,"timestamp":123,"type":"message"}',
    '{"content":"notice","customType":"openclaw.sessions_yield","display":false,"id":"notice","parentId":"old","type":"custom_message"}',
    '{"firstKeptEntryId":"old","id":"summary","parentId":"notice","summary":"generated","timestamp":"unresolved","tokensBefore":12,"type":"compaction"}',
  ];
  const input = preparation(r), result = prepared(input), entries = result.chunks.flatMap(c => c.entries);
  assert.deepEqual(result.extent, ok(r));
  assert.deepEqual(entries.map(e => e.rawJson), expected);
  const framed = expected.join("\n") + "\n";
  assert.deepEqual(result.descriptor, { scope: input.historicalScope, importId: "initial-prefix",
    sourceFormat: "openclaw-2026.11.5/retained-events-v1", snapshotDigest: createHash("sha256").update(framed, "utf8").digest("hex"),
    expectedEventCount: "4", expectedEncodedBytes: String(Buffer.byteLength(framed)) });
  assert.ok(Buffer.byteLength(framed) > framed.length);
  assert.deepEqual(entries.map(e => e.native), [
    { entryId: "session", parentEntryId: null, timestamp: { kind: "unix_millis", value: "1" } },
    { entryId: "old", parentEntryId: null, timestamp: { kind: "unix_millis", value: "123" } },
    { entryId: "notice", parentEntryId: "old", timestamp: { kind: "unknown" } },
    { entryId: "summary", parentEntryId: "notice", timestamp: { kind: "unknown" } },
  ]);
  // Pure command encoding, not a store invocation, proves the store-shaped input.
  for (const chunk of result.chunks) assert.doesNotThrow(() => captureRuntimeRequest("append_historical_entries",
    { databasePath: "/synthetic/om.sqlite", scope: input.historicalScope, descriptor: result.descriptor, ...chunk }));
  const s = fixture(); event(s, 6).message.content = "changed valid live suffix";
  assert.deepEqual(prepared(preparation(s)).chunks, prepared(preparation()).chunks);
});

test("preparation does not return partial data for an invalid suffix or missing boundary", () => {
  for (const change of [
    (r: HistoryCorrespondenceRequest) => { event(r, 6).parentId = "old"; },
    (r: HistoryCorrespondenceRequest) => { event(r, 6).type = "reset"; },
    (r: HistoryCorrespondenceRequest) => { event(r, 6).id = "old"; },
    (r: HistoryCorrespondenceRequest) => { event(r, 6).message.content = undefined; },
    (r: HistoryCorrespondenceRequest) => { r.target.admission.anchor.entryId = "missing"; },
  ]) {
    const r = fixture(); change(r);
    assert.deepEqual(prepareInitialHistorySnapshot(preparation(r)), matchInitialHistoryBoundary(r));
  }
  const r = fixture();
  assert.deepEqual(prepareInitialHistorySnapshot(preparation({ ...r, limits: { maxEvents: 6 } })), { status: "refused", code: "LIMIT_EXCEEDED" });
});

test("preparation preserves separate exact historical identity and refuses foreign owners", () => {
  for (const k of Object.keys(scope) as (keyof RuntimeScope)[]) {
    if (k === "nativeGeneration") continue;
    const r = preparation(); (r.historicalScope as RuntimeScope)[k] = "foreign";
    assert.deepEqual(prepareInitialHistorySnapshot(r), { status: "refused", code: "ANCHOR_MISMATCH" });
  }
  for (const generation of [null, "historical-generation"]) {
    const r = preparation(); (r.historicalScope as RuntimeScope).nativeGeneration = generation;
    const result = prepared(r);
    assert.equal(result.descriptor.scope.nativeGeneration, generation);
    assert.equal(r.captureScope.nativeGeneration, "generation");
  }
  const r = preparation(); (r.captureScope as RuntimeScope).nativeGeneration = "foreign";
  assert.deepEqual(prepareInitialHistorySnapshot(r), { status: "refused", code: "INVALID_DATA" });
  assert.deepEqual(prepareInitialHistorySnapshot({ ...preparation(), importId: "" }), { status: "refused", code: "INVALID_DATA" });
});

test("preparation owns and freezes the captured representations and all metadata", () => {
  const r = preparation(), result = prepared(r), before = JSON.stringify(result);
  (r.events[1] as any).message.content = "caller mutation";
  (r.events[0] as any).timestamp = 100;
  (r.historicalScope as RuntimeScope).sessionId = "caller mutation";
  (r.captureScope as RuntimeScope).sessionId = "caller mutation";
  assert.equal(JSON.stringify(result), before);
  for (const value of [result, result.extent, result.descriptor, result.descriptor.scope, result.chunks,
    result.chunks[0], result.chunks[0].entries, ...result.chunks[0].entries.flatMap(e => [e, e.native, e.native.timestamp])]) assert.ok(Object.isFrozen(value));
  assert.throws(() => { (result.chunks[0].entries as any).push(null); }, TypeError);
  assert.throws(() => { (result.chunks[0].entries[0].native as any).entryId = "changed"; }, TypeError);
});

test("preparation timestamps use only safe Unix-ms numbers or exact supported UTC ISO calendar times", () => {
  for (const [value, millis] of [
    [undefined, null], [0, "0"], [-1, "-1"], [Number.MAX_SAFE_INTEGER, String(Number.MAX_SAFE_INTEGER)],
    ["1970-01-01T00:00:00Z", "0"], ["1970-01-01T00:00:00.1Z", "100"], ["1970-01-01T00:00:00.12Z", "120"],
    ["1970-01-01T00:00:00.123Z", "123"], ["1969-12-31T23:59:59.999Z", "-1"],
    ["2024-02-29T00:00:00Z", "1709164800000"], ["2023-02-29T00:00:00Z", null],
    ["2026-01-01T24:00:00Z", null], ["123", null], ["1970-01-01", null],
    ["1970-01-01T00:00:00+00:00", null], ["1970-01-01T00:00:00.0001Z", null], ["yesterday", null],
  ] as const) {
    const r = fixture(), old = { ...event(r, 1), ...(value === undefined ? {} : { timestamp: value }) };
    const result = prepared(preparation({ ...r, events: [old, { ...event(r, 4), parentId: "old" }] }));
    const entry = result.chunks[0].entries[0];
    assert.deepEqual(entry.native.timestamp, millis === null ? { kind: "unknown" } : { kind: "unix_millis", value: millis }, String(value));
    assert.equal(JSON.parse(entry.rawJson).timestamp, value);
  }
});

test("preparation groups contiguous appends by 16 entries and raw UTF-8 bytes excluding LF", () => {
  const r = fixture();
  const events = Array.from({ length: 33 }, (_, i) => ({ type: "message", id: `e${i}`, parentId: i ? `e${i - 1}` : null,
    message: { role: "user", content: "earlier" } }));
  const count = prepared(preparation({ ...r, events: [...events, { ...event(r, 4), parentId: "e32" }] }));
  assert.deepEqual(count.chunks.map(c => [c.startOrdinal, c.entries.length]), [["0", 16], ["16", 16], ["32", 1]]);
  const large = events.slice(0, 3);
  for (const e of large.slice(0, 2)) {
    e.message.content = "";
    const remaining = 1024 * 1024 - Buffer.byteLength(JSON.stringify(e));
    e.message.content = "é".repeat(Math.floor(remaining / 2)) + (remaining % 2 ? "x" : "");
  }
  const bytes = prepared(preparation({ ...r, events: [...large, { ...event(r, 4), parentId: "e2" }] }));
  assert.deepEqual(bytes.chunks.map(c => [c.startOrdinal, c.entries.length]), [["0", 2], ["2", 1]]);
  assert.equal(bytes.chunks[0].entries.reduce((n, e) => n + Buffer.byteLength(e.rawJson), 0), 2 * 1024 * 1024);
  for (const c of [...count.chunks, ...bytes.chunks]) assert.ok(c.entries.length <= 16 && c.entries.reduce((n, e) => n + Buffer.byteLength(e.rawJson), 0) <= 2 * 1024 * 1024);
  large[0].message.content = "x".repeat(2 * 1024 * 1024);
  assert.deepEqual(prepareInitialHistorySnapshot(preparation({ ...r, events: [...large, { ...event(r, 4), parentId: "e2" }] })), { status: "refused", code: "LIMIT_EXCEEDED" });
});

test("empty pre-admission prefix has SHA256(empty), zero framed bytes and no chunks", () => {
  const r = fixture(), input = preparation({ ...r, events: [{ ...event(r, 4), parentId: null }] });
  const result = prepared(input);
  assert.deepEqual(result.chunks, []);
  assert.equal(result.descriptor.expectedEventCount, "0");
  assert.equal(result.descriptor.expectedEncodedBytes, "0");
  assert.equal(result.descriptor.snapshotDigest, "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
});

test("initial boundary is the exclusive exact admission, retaining header, notice and generated summary", () => {
  const r = fixture(), before = JSON.stringify(r), extent = ok(r);
  assert.deepEqual(extent, { endOrdinalExclusive: 4, boundaryEntryId: "activation", prefixEncodedBytes: bytes(r.events.slice(0, 4)),
    retainedEventCount: 7, retainedEncodedBytes: bytes(r.events) });
  assert.equal(JSON.stringify(r), before);
  assert.ok(Object.isFrozen(extent));
  assert.deepEqual(Object.keys(extent).sort(), ["boundaryEntryId", "endOrdinalExclusive", "prefixEncodedBytes", "retainedEncodedBytes", "retainedEventCount"]);
});

test("v3/v4 headers are outside the chain, and a headerless explicit null root is supported", () => {
  for (const version of [3, 4]) { const r = fixture(); event(r, 0).version = version; assert.equal(ok(r).endOrdinalExclusive, 4); }
  const r = fixture();
  assert.equal(ok({ ...r, events: r.events.slice(1) }).endOrdinalExclusive, 3);
  const root = { ...event(r, 4), parentId: null };
  assert.deepEqual(ok({ ...r, events: [root] }), { endOrdinalExclusive: 0, boundaryEntryId: "activation", prefixEncodedBytes: 0,
    retainedEventCount: 1, retainedEncodedBytes: bytes([root]) });
});

test("canonical equality ignores only object-key order, including nested metadata", () => {
  const r = fixture(), m = message();
  event(r, 4).message = { extension: { values: [true, null, "é"] }, timestamp: m.timestamp,
    __openclaw: { runId: "run", transport: { messageId: "origin", channel: "synthetic" }, senderIsOwner: false },
    content: [{ text: "activation", type: "text" }], role: "user" };
  assert.equal(ok(r).endOrdinalExclusive, 4);
});

test("same visible text cannot conceal missing, added or changed metadata/content/role", () => {
  for (const change of [
    (m: any) => { m.__openclaw.transport.messageId = "other"; },
    (m: any) => { delete m.__openclaw; }, (m: any) => { m.extra = null; },
    (m: any) => { m.extension.values.reverse(); }, (m: any) => { m.content = "activation"; },
    (m: any) => { m.timestamp++; }, (m: any) => { m.role = "assistant"; },
  ]) {
    const r = fixture(); change(event(r, 4).message); refused(r, "ANCHOR_MISMATCH");
  }
  const r = fixture(); refused({ ...r, firstDeliveredMessage: { ...message(), role: "assistant" } }, "ANCHOR_MISMATCH");
});

test("missing admission, non-message anchor and invalid/foreign admission identity refuse", () => {
  const r = fixture();
  refused({ ...r, target: { ...r.target, admission: { ...r.target.admission, anchor: { ...r.target.admission.anchor, entryId: "absent" } } } }, "ANCHOR_MISSING");
  refused({ ...r, target: { ...r.target, admission: { ...r.target.admission, anchor: { ...r.target.admission.anchor, entryId: "summary" } } } }, "ANCHOR_MISMATCH");
  for (const key of ["agentId", "nativeStoreId", "sessionKey", "sessionId", "nativeGeneration"] as const) {
    const f = fixture(); f.target.admission.anchor[key] = "foreign"; refused(f, "INVALID_DATA");
  }
  const f = fixture(); f.target.admission.role = "assistant" as any; refused(f, "INVALID_DATA");
  const g = fixture(); g.target.deliveredMessagesDigest.value = "invalid"; refused(g, "INVALID_DATA");
});

test("all IDs and adjacent parents are checked, including after the boundary", () => {
  for (const change of [
    (r: HistoryCorrespondenceRequest) => { delete event(r, 1).parentId; },
    (r: HistoryCorrespondenceRequest) => { event(r, 1).parentId = scope.sessionId; },
    (r: HistoryCorrespondenceRequest) => { event(r, 2).parentId = null; },
    (r: HistoryCorrespondenceRequest) => { event(r, 4).parentId = "effective-not-raw"; },
    (r: HistoryCorrespondenceRequest) => { event(r, 6).parentId = "old"; },
    (r: HistoryCorrespondenceRequest) => { event(r, 6).id = "activation"; },
    (r: HistoryCorrespondenceRequest) => { event(r, 6).id = scope.sessionId; },
  ]) { const r = fixture(); change(r); refused(r, "INVALID_CHAIN"); }
});

test("misplaced/unsupported headers and navigation, side branches, reset, supersession or unknown envelopes refuse", () => {
  for (const [ordinal, patch] of [
    [0, { version: 5 }], [6, { type: "session", version: 4 }],
    [6, { type: "reset", reason: "reset" }], [6, { type: "leaf", targetId: "old" }],
    [1, { appendMode: "side" }], [6, { supersedesEntryId: "old" }],
    [6, { unknownNavigation: true }], [6, { type: "future_type" }],
  ] as const) { const r = fixture(); Object.assign(event(r, ordinal), patch); refused(r, "UNSUPPORTED_SOURCE"); }
  const r = fixture(); event(r, 0).id = "foreign-session"; refused(r, "ANCHOR_MISMATCH");
  const s = fixture(); delete event(s, 0).cwd; refused(s, "INVALID_DATA");
});

test("nested informational and generated custom notices stay in the prefix without assigning disposition", () => {
  for (const customType of ["openclaw.system-note", "openclaw.context-compaction"]) {
    const r = fixture();
    (r.events as unknown[])[2] = { type: "message", id: "notice", parentId: "old", message: { role: "custom", customType, content: "notice", display: false } };
    assert.equal(ok(r).endOrdinalExclusive, 4);
  }
  const r = fixture();
  (r.events as unknown[])[3] = { type: "branch_summary", id: "summary", parentId: "notice", fromId: "old", summary: "generated summary only" };
  assert.equal(ok(r).endOrdinalExclusive, 4);
});

test("lossy/non-JSON values, accessors and custom serialization are not boundary equality", () => {
  for (const value of [undefined, NaN, Infinity, -0, 9007199254740992, 1n, new Date(), new Proxy({}, {}), "\ud800"]) {
    const r = fixture(); event(r, 4).message.extension = value; refused(r, "INVALID_DATA");
  }
  let calls = 0;
  const r = fixture(); Object.defineProperty(event(r, 4).message, "getter", { enumerable: true, get() { calls++; return 1; } });
  refused(r, "INVALID_DATA"); assert.equal(calls, 0);
  const s = fixture(); event(s, 4).message.toJSON = () => { calls++; return message(); };
  refused(s, "INVALID_DATA"); assert.equal(calls, 0);
  const t = fixture(); Object.defineProperty(t.events, "4", { enumerable: true, get() { calls++; return event(r, 4); } });
  refused(t, "INVALID_DATA"); assert.equal(calls, 0);
  const u = fixture(); event(u, 4).message.extension = event(u, 4).message;
  refused(u, "INVALID_DATA");
});

test("post-read event/byte ceilings cover the full live suffix and include local LF framing", () => {
  assert.deepEqual(HISTORY_INTAKE_LIMITS, { maxEvents: 100_000, maxEncodedBytes: 256 * 1024 * 1024, maxEventBytes: 2 * 1024 * 1024 });
  const r = fixture(), count = r.events.length, total = bytes(r.events);
  assert.equal(ok({ ...r, limits: { maxEvents: count, maxEncodedBytes: total } }).retainedEncodedBytes, total);
  refused({ ...r, limits: { maxEvents: count - 1 } }, "LIMIT_EXCEEDED");
  refused({ ...r, limits: { maxEncodedBytes: total - 1 } }, "LIMIT_EXCEEDED");
  refused({ ...r, limits: { maxEncodedBytes: bytes(r.events.slice(0, 5)) } }, "LIMIT_EXCEEDED");
  refused({ ...r, limits: { maxEventBytes: 32 } }, "LIMIT_EXCEEDED");
  refused({ ...r, events: Array.from({ length: 100_001 }, () => null) }, "LIMIT_EXCEEDED");
  for (const limits of [{ maxEvents: 100_001 }, { maxEncodedBytes: 256 * 1024 * 1024 + 1 }, { maxEventBytes: 2 * 1024 * 1024 + 1 }, { maxEvents: 0 }]) {
    refused({ ...r, limits }, "INVALID_DATA");
  }
  const s = fixture(); event(s, 6).message.content = "x".repeat(2 * 1024 * 1024);
  refused(s, "LIMIT_EXCEEDED");
});
