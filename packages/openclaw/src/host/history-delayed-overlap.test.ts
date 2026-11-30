import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import { coreScope } from "@efpiva/observational-memory/runtime-store-wire";
import type { HistoricalDescriptor, HistoricalEntry } from "@efpiva/observational-memory/historical-source-input";
import type { RuntimeScope } from "@efpiva/observational-memory/runtime-store-wire";
import { descriptor, ownTurn } from "./capture-data.ts";
import { DELAYED_OVERLAP_LIMITS, matchDelayedHistoryOverlap } from "./history-correspondence.ts";
import type { DelayedHistoryOverlapRequest, HistoryCorrespondenceCode } from "./history-correspondence.ts";
import { SOURCE_EVENT_PROFILE } from "./source-event.ts";

const scope: RuntimeScope = { persistenceDomain: "local", hostNamespace: "synthetic", agentId: "agent", nativeStoreId: "store",
  sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: "accepted-generation", pluginScopeEpoch: "epoch" };
const hash = (prefix: string, value: string) => createHash("sha256").update(prefix).update(value).digest("hex");
const messages = () => [
  { role: "user", content: [{ type: "text", text: "request" }], timestamp: 123,
    __openclaw: { senderIsOwner: false, transport: { messageId: "origin", channel: "synthetic" } } },
  { role: "assistant", content: [{ type: "thinking", thinking: "reason", signature: "signed" },
    { type: "toolCall", id: "call", name: "read", arguments: { path: "synthetic" } }], usage: { input: 12 } },
  { role: "toolResult", toolCallId: "call", toolName: "read", content: [{ type: "text", text: "result" }], isError: false },
  { role: "assistant", content: [{ type: "text", text: "reply", textSignature: "response" }], stopReason: "stop" },
];
function savedEntry(d: HistoricalDescriptor, ordinal: number, event: unknown): HistoricalEntry {
  const rawJson = JSON.stringify(event), raw = event as any, contentDigest = hash("om-historical-event-json-v1\0", rawJson);
  return { ordinal: String(ordinal), rawJson, native: { entryId: raw.id, parentEntryId: raw.parentId, timestamp: { kind: "unknown" } },
    source: { entryId: `historical:${hash("om-historical-source-id-v1\0", JSON.stringify([coreScope(d.scope), d.importId, d.snapshotDigest, ordinal, contentDigest]))}`, parentEntryId: null, sequence: null,
      timestamp: { kind: "unknown" }, contentDigest }, origin: { kind: "historical_snapshot", acceptance: "acceptance_unknown" } };
}
function fixture(delivered: readonly unknown[] = messages()): DelayedHistoryOverlapRequest {
  // The actual sealed prefix has earlier entries as well. This one-turn lookup is not
  // the snapshot, and native sequence/position/effective-parent are not its ordinals.
  const anchor = { agentId: scope.agentId, sessionId: scope.sessionId, sessionKey: scope.sessionKey, generation: scope.nativeGeneration!,
    storePath: "/synthetic/store", entryId: "admission", rawSeq: 9000, effectiveParentId: "not-raw-parent", activeMessagePosition: 8000 };
  const turn = ownTurn({ advancementKey: "delivery", admission: { ...anchor, logicalTurnId: "turn", role: "user" },
    terminal: { ...anchor, entryId: "terminal", rawSeq: 9100, activeMessagePosition: 8100 },
    sessionId: scope.sessionId, sessionKey: scope.sessionKey, messages: delivered });
  const historicalScope = { ...scope, nativeGeneration: null };
  const d: HistoricalDescriptor = { scope: historicalScope, importId: "sealed-import", sourceFormat: SOURCE_EVENT_PROFILE,
    snapshotDigest: "a".repeat(64), expectedEventCount: "20", expectedEncodedBytes: "20000" };
  const ids = ["admission", "call", "result", "terminal"];
  const entries = delivered.map((message, i) => savedEntry(d, 10 + i, { type: "message", id: ids[i], parentId: i ? ids[i - 1] : "earlier", message }));
  return { captureScope: { ...scope }, capture: { recordedRevision: "2", target: descriptor(turn, scope.nativeStoreId),
    captureFormat: "delivered-messages-json-v1", messagesJson: turn.messagesJson }, historicalScope, descriptor: d,
    interval: { descriptor: structuredClone(d), entries, nextOrdinal: "14" } };
}
function refused(r: DelayedHistoryOverlapRequest, code?: HistoryCorrespondenceCode) {
  const result = matchDelayedHistoryOverlap(r);
  assert.equal(result.status, "refused", JSON.stringify(result));
  if (code) assert.deepEqual(result, { status: "refused", code });
}
function changed(r: DelayedHistoryOverlapRequest, index: number, change: (raw: any) => void) {
  const entries = r.interval.entries as HistoricalEntry[], raw = JSON.parse(entries[index].rawJson);
  change(raw); entries[index] = savedEntry(r.descriptor, Number(entries[index].ordinal), raw);
}
function captureMessages(r: DelayedHistoryOverlapRequest, value: unknown) {
  const c = r.capture as { messagesJson: string };
  c.messagesJson = JSON.stringify(value);
  r.capture.target.deliveredMessagesDigest.value = hash("om-delivered-messages-json-v1\0", c.messagesJson);
}

test("complete annotated multi-message interval yields only an immutable descriptor/capture-bound candidate", () => {
  const r = fixture(), before = JSON.stringify(r), result = matchDelayedHistoryOverlap(r);
  assert.equal(result.status, "candidate", JSON.stringify(result));
  if (result.status !== "candidate") assert.fail();
  assert.deepEqual(result.interval, { captureScope: r.captureScope, recordedRevision: "2", target: r.capture.target,
    descriptor: r.descriptor, startOrdinal: "10", endOrdinalExclusive: "14" });
  assert.equal(result.interval.descriptor.scope.nativeGeneration, null);
  assert.equal(result.interval.captureScope.nativeGeneration, "accepted-generation");
  assert.ok(Object.isFrozen(result.interval)); assert.ok(Object.isFrozen(result.interval.target.terminal));
  assert.equal(JSON.stringify(r), before);
});

test("only object-key spelling/order may differ, not saved-byte digest", () => {
  const r = fixture();
  changed(r, 2, raw => { raw.message = { isError: false, content: [{ text: "result", type: "text" }], toolName: "read", toolCallId: "call", role: "toolResult" }; });
  assert.equal(matchDelayedHistoryOverlap(r).status, "candidate");
  const c = r.capture as { messagesJson: string }; c.messagesJson = ` ${c.messagesJson}\n`;
  refused(r, "ANCHOR_MISMATCH");
  r.capture.target.deliveredMessagesDigest.value = hash("om-delivered-messages-json-v1\0", c.messagesJson);
  assert.equal(matchDelayedHistoryOverlap(r).status, "candidate");
});

test("missing, changed, reordered or extra interior messages never match endpoints alone", () => {
  for (const change of [
    (ms: any[]) => { ms.splice(1, 1); },
    (ms: any[]) => { ms[1].usage.input++; },
    (ms: any[]) => { delete ms[0].__openclaw; },
    (ms: any[]) => { ms[2].toolCallId = "other"; },
    (ms: any[]) => { ms[3].content[0].textSignature = "changed"; },
    (ms: any[]) => { [ms[1], ms[2]] = [ms[2], ms[1]]; },
    (ms: any[]) => { ms.splice(2, 0, { role: "assistant", content: "extra" }); },
  ]) { const r = fixture(), ms = JSON.parse(r.capture.messagesJson); change(ms); captureMessages(r, ms); refused(r, "ANCHOR_MISMATCH"); }
  const r = fixture(); changed(r, 1, raw => { raw.message.content[0].signature = "changed"; }); refused(r, "ANCHOR_MISMATCH");
});

test("extra or reordered historical interior messages refuse even with a contiguous valid chain", () => {
  for (const extra of [true, false]) {
    const r = fixture(), raws = r.interval.entries.map(e => JSON.parse(e.rawJson));
    if (extra) raws.splice(2, 0, { type: "message", id: "extra", message: { role: "assistant", content: "extra" } });
    else [raws[1], raws[2]] = [raws[2], raws[1]];
    const entries = raws.map((raw, i) => savedEntry(r.descriptor, 10 + i, { ...raw, parentId: i ? raws[i - 1].id : "earlier" }));
    refused({ ...r, interval: { ...r.interval, entries, nextOrdinal: String(10 + entries.length) } }, "ANCHOR_MISMATCH");
  }
});

test("custom, runtime and interleaved projections are not direct native message correspondence", () => {
  for (const change of [
    (raw: any) => { raw.type = "custom_message"; delete raw.message; raw.customType = "notice"; raw.content = "notice"; raw.display = false; },
    (raw: any) => { raw.message = { role: "custom", customType: "openclaw.system-note", content: "notice", display: false }; },
    (raw: any) => { raw.type = "thinking_level_change"; delete raw.message; raw.thinkingLevel = "high"; },
    (raw: any) => { raw.appendMode = "side"; },
    (raw: any) => { raw.supersedesEntryId = "old"; },
  ]) { const r = fixture(); changed(r, 1, change); refused(r, "UNSUPPORTED_SOURCE"); }
});

// Both sides contain the identical complete message array. The fixture uses ownTurn
// and recomputes every saved entry digest, so refusal cannot come from unequal bodies.
for (const [name, markers, expected] of [
  ["annotated direct user", {}, "candidate"],
  ["negative deprecated flags", { runtimeContextCarrier: false, runtimeContextCarrierRetained: false }, "candidate"],
  ["synthetic user", { synthetic: true }, "UNSUPPORTED_SOURCE"],
  ["runtime context", { runtimeContext: {} }, "UNSUPPORTED_SOURCE"],
  ["retained runtime context", { runtimeContext: { retained: true } }, "UNSUPPORTED_SOURCE"],
  ["unretained runtime context", { runtimeContext: { retained: false } }, "UNSUPPORTED_SOURCE"],
  ["deprecated runtime carrier", { runtimeContextCarrier: true }, "UNSUPPORTED_SOURCE"],
  ["deprecated retained carrier", { runtimeContextCarrierRetained: true }, "UNSUPPORTED_SOURCE"],
  ["invalid false synthetic literal", { synthetic: false }, "INVALID_DATA"],
  ["invalid synthetic shape", { synthetic: "true" }, "INVALID_DATA"],
  ["null runtime context", { runtimeContext: null }, "INVALID_DATA"],
  ["array runtime context", { runtimeContext: [] }, "INVALID_DATA"],
  ["invalid retained flag", { runtimeContext: { retained: "true" } }, "INVALID_DATA"],
  ["unknown runtime context field", { runtimeContext: { other: true } }, "INVALID_DATA"],
  ["invalid deprecated carrier", { runtimeContextCarrier: {} }, "INVALID_DATA"],
  ["invalid deprecated retained flag", { runtimeContextCarrierRetained: null }, "INVALID_DATA"],
] as const) {
  test(`OVL-001 matching user-role interior: ${name}`, () => {
    const ms: unknown[] = messages();
    ms[1] = { role: "user", content: "runtime context", timestamp: 124,
      __openclaw: { senderIsOwner: false, transport: { channel: "synthetic", messageId: "interior" } }, ...markers };
    const r = fixture(ms);
    if (expected === "candidate") assert.equal(matchDelayedHistoryOverlap(r).status, "candidate");
    else refused(r, expected);
  });
}

test("all owner fields bind exactly; historical and accepted generations stay independently bound", () => {
  for (const k of Object.keys(scope) as (keyof RuntimeScope)[]) {
    if (k === "nativeGeneration") continue;
    const r = fixture(); (r.historicalScope as RuntimeScope)[k] = "foreign"; refused(r);
    const s = fixture(); (s.captureScope as RuntimeScope)[k] = "foreign"; refused(s);
  }
  const r = fixture(); r.capture.target.terminal.nativeGeneration = "foreign"; refused(r, "INVALID_DATA");
  const s = fixture(); (s.descriptor.scope as RuntimeScope).nativeGeneration = "invented-generation"; refused(s);
  const t = fixture(); t.capture.target.admission.anchor.nativeStoreId = "foreign"; refused(t, "INVALID_DATA");
});

test("stale descriptor, source ID, ordinal, event digest and raw/native ID associations refuse", () => {
  for (const change of [
    (r: any) => { r.interval.descriptor.snapshotDigest = "b".repeat(64); },
    (r: any) => { r.interval.descriptor.importId = "stale"; },
    (r: any) => { r.interval.descriptor.expectedEventCount = "19"; },
    (r: any) => { r.interval.entries[1].source.contentDigest = "b".repeat(64); },
    (r: any) => { r.interval.entries[1].source.entryId = r.interval.entries[0].source.entryId; },
    (r: any) => { r.interval.entries[1].ordinal = "12"; },
    (r: any) => { r.interval.entries[1].native.entryId = "unbound"; },
    (r: any) => { r.interval.entries[1].native.parentEntryId = "unbound"; },
    (r: any) => { r.interval.entries[1].rawJson += " "; },
    (r: any) => { r.interval.entries[1].origin.acceptance = "accepted"; },
    (r: any) => { r.capture.captureFormat = "projection"; },
  ]) { const r = fixture(); change(r); refused(r); }
});

test("missing, reversed, ambiguous, cross-cut or incomplete endpoints refuse", () => {
  for (const change of [
    (r: any) => { r.capture.target.admission.anchor.entryId = "absent"; },
    (r: any) => { r.capture.target.terminal.entryId = "boundary-outside-prefix"; },
    (r: any) => { r.capture.target.admission.anchor.entryId = "terminal"; r.capture.target.terminal.entryId = "admission"; },
    (r: any) => { r.interval.entries = r.interval.entries.slice(0, -1); r.interval.nextOrdinal = "13"; },
    (r: any) => { r.interval.entries.splice(1, 1); },
    (r: any) => { r.interval.nextOrdinal = "15"; },
    (r: any) => { r.interval.entries = []; },
  ]) { const r = fixture(); change(r); refused(r); }
  const duplicate = fixture(); changed(duplicate, 2, raw => { raw.id = "admission"; }); refused(duplicate, "INVALID_CHAIN");
  const broken = fixture(); changed(broken, 2, raw => { raw.parentId = "earlier"; }); refused(broken, "INVALID_CHAIN");
  const crossed = fixture();
  (crossed.descriptor as { expectedEventCount: string }).expectedEventCount = "13";
  (crossed.interval as { descriptor: HistoricalDescriptor }).descriptor = structuredClone(crossed.descriptor);
  (crossed.interval.entries as HistoricalEntry[]).forEach((e, i, es) => { es[i] = savedEntry(crossed.descriptor, Number(e.ordinal), JSON.parse(e.rawJson)); });
  refused(crossed, "INVALID_DATA");
});

test("real body-read and complete-delivery bounds refuse instead of partial matching", () => {
  assert.deepEqual(DELAYED_OVERLAP_LIMITS, { maxEntries: 16, maxEncodedBytes: 2 * 1024 * 1024,
    maxDeliveryBytes: 4 * 1024 * 1024, maxDeliveryMessages: 4096 });
  const r = fixture(); (r.interval as any).entries = Array(17).fill(r.interval.entries[0]); refused(r, "LIMIT_EXCEEDED");
  const s = fixture(); changed(s, 1, raw => { raw.message.content = "x".repeat(1100000); });
  changed(s, 2, raw => { raw.message.content = "x".repeat(1100000); }); refused(s, "LIMIT_EXCEEDED");
  const t = fixture(); captureMessages(t, Array(4097).fill({ role: "user", content: "x" })); refused(t, "LIMIT_EXCEEDED");
  const u = fixture(); captureMessages(u, [{ role: "user", content: "x".repeat(4 * 1024 * 1024) }]); refused(u);
});

test("invalid data and accessors refuse without invoking caller hooks", () => {
  const r = fixture(); let calls = 0;
  Object.defineProperty(r.interval.entries, "1", { enumerable: true, get() { calls++; return null; } });
  refused(r, "INVALID_DATA"); assert.equal(calls, 0);
  const s = fixture(); changed(s, 1, raw => { raw.message.content = [9007199254740992]; }); refused(s, "INVALID_DATA");
});
