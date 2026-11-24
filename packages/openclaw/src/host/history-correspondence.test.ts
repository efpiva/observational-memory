import assert from "node:assert/strict";
import { test } from "node:test";
import type { RuntimeScope } from "@efpiva/observational-memory/runtime-store-wire";
import { descriptor, ownTurn } from "./capture-data.ts";
import { HISTORY_INTAKE_LIMITS, matchInitialHistoryBoundary } from "./history-correspondence.ts";
import type { HistoryCorrespondenceCode, HistoryCorrespondenceRequest } from "./history-correspondence.ts";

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
