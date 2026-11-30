import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import type { HistoricalDescriptor, HistoricalEntry } from "@efpiva/observational-memory/historical-source-input";
import { coreScope } from "@efpiva/observational-memory/runtime-store-wire";
import type { RuntimeScope } from "@efpiva/observational-memory/runtime-store-wire";
import { historicalSourceTimestamp } from "./historical-timestamp.ts";
import { installedHistoryEvents } from "./installed-history-test-fixture.ts";
import { HISTORICAL_RETAINED_SOURCE_FORMAT, selectHistoricalEntryFields, selectInstalledHistoricalEntryFields } from "./source-prepare.ts";

// Same synthetic owner/event forms as historical-source-prepare.test.ts. This
// branch has no addon. Injection tests TypeScript selection and refusal propagation,
// NOT the native inspector's parser, lossless field extraction or addon acceptance.
const ambiguous = new Set<string>();
const inspected: { raw: string; paths: readonly (readonly (string | number)[])[] }[] = [];
const binding: Pick<NativeBinding, "inspectJson" | "prepareSourceFields"> = {
  async inspectJson({ capturedJson, objectPaths, valuePaths }) {
    inspected.push({ raw: capturedJson, paths: objectPaths });
    if (ambiguous.has(capturedJson)) return { wireVersion: 1, status: "error", code: "AMBIGUOUS_OBJECT" };
    try {
      const raw = JSON.parse(capturedJson);
      return { wireVersion: 1, status: "ok", values: valuePaths.map(p => JSON.stringify(p.reduce((v, k) => v[k], raw))) };
    } catch { return { wireVersion: 1, status: "error", code: "INVALID_JSON" }; }
  },
  async prepareSourceFields() { throw new Error("must not prepare or dispatch"); },
};
const scope: RuntimeScope = { hostNamespace: "synthetic", persistenceDomain: "local", agentId: "agent", nativeStoreId: "store", sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: null, pluginScopeEpoch: "epoch" };
const hash = (domain: string, value: string) => createHash("sha256").update(`${domain}\0`).update(value).digest("hex");
function fixture(raw: unknown) {
  const rawJson = typeof raw === "string" ? raw : JSON.stringify(raw), event = JSON.parse(rawJson);
  const descriptor: HistoricalDescriptor = { scope, importId: "synthetic-import", sourceFormat: HISTORICAL_RETAINED_SOURCE_FORMAT,
    snapshotDigest: "a".repeat(64), expectedEventCount: "1", expectedEncodedBytes: String(Buffer.byteLength(rawJson) + 1) };
  const contentDigest = hash("om-historical-event-json-v1", rawJson);
  const entryId = `historical:${hash("om-historical-source-id-v1", JSON.stringify([coreScope(scope), descriptor.importId, descriptor.snapshotDigest, 0, contentDigest]))}`;
  const timestamp = historicalSourceTimestamp(event.timestamp);
  const entry: HistoricalEntry = { ordinal: "0", rawJson,
    native: { entryId: event.id, parentEntryId: event.parentId ?? null, timestamp },
    source: { entryId, contentDigest, parentEntryId: null, sequence: null, timestamp },
    origin: { kind: "historical_snapshot", acceptance: "acceptance_unknown" } };
  return { scope, descriptor, entry, cutoffUnixMillis: "1000" as string | null };
}
const message = (extra = {}) => ({ type: "message", id: "u", parentId: null, timestamp: 999, message: { role: "user", content: "SECRET" }, ...extra });
const summary = (type = "compaction", extra = {}) => ({ type, id: "s", parentId: null, timestamp: 999, summary: "SECRET", ...(type === "compaction" ? { firstKeptEntryId: "old", tokensBefore: 12 } : { fromId: "old" }), ...extra });
const select = (request: ReturnType<typeof fixture>) => selectInstalledHistoricalEntryFields(binding, request);
async function exclusion(request: ReturnType<typeof fixture>, reason: "generated_summary" | "runtime_bookkeeping" | "before_lookback") {
  const result = await select(request);
  assert.deepEqual(result, { status: "proposed_exclusion", ordinal: "0", source: request.entry.source, reason });
  assert.ok(Object.isFrozen(result));
  if (result.status === "proposed_exclusion") { assert.ok(Object.isFrozen(result.source)); assert.ok(Object.isFrozen(result.source.timestamp)); }
  assert.ok(!JSON.stringify(result).includes("SECRET"));
  for (const key of ["selectionProfile", "rawJson", "sources", "checkpoint", "examined", "authority"]) assert.equal(key in result, false);
}
test("validated runtime bookkeeping proposes content-free exclusion, independent of lookback", async () => {
  const events = installedHistoryEvents(scope.sessionId, {}, {});
  for (const ordinal of [1, 2, 3, 5, 7, 9, 11]) for (const cutoffUnixMillis of [null, "1000", "1001"]) {
    await exclusion({ ...fixture(events[ordinal]), cutoffUnixMillis }, "runtime_bookkeeping");
  }
  for (const ordinal of [1, 2, 3, 5, 7, 9, 11]) for (const extra of [{ mystery: true }, { appendMode: "side" }, { supersedesEntryId: "old" }]) {
    assert.equal((await select(fixture({ ...events[ordinal], ...extra }))).status, "refused");
  }
  for (const raw of [
    { ...events[3], customType: "unknown" }, { ...events[3], data: { ...events[3].data, timestamp: "1000" } },
    { ...events[5], data: { ...events[5].data, restart: true } },
    { ...events[7], data: { ...events[7].data, sessionId: "foreign" } },
    { ...events[9], data: { ...events[9].data, tools: [{ name: "tool", description: "text", parameters: [] }] } },
    { ...events[11], data: { timestamp: 1000, sessionId: scope.sessionId } },
  ]) assert.equal((await select(fixture(raw))).status, "refused");
  for (const raw of [events[3], events[5], events[7], events[9]]) {
    const request = fixture(raw); ambiguous.add(request.entry.rawJson);
    assert.deepEqual(await select(request), { status: "refused", code: "AMBIGUOUS_OBJECT" });
    ambiguous.delete(request.entry.rawJson);
  }
});
test("structural summaries propose generated_summary, never notice text or category markers", async () => {
  for (const type of ["compaction", "branch_summary"]) {
    for (const cutoffUnixMillis of ["1000", null]) await exclusion({ ...fixture(summary(type)), cutoffUnixMillis }, "generated_summary");
  }
  const notice = message({ timestamp: 1000, message: { role: "custom", customType: "openclaw.context-compaction", content: "SECRET compaction branch_summary", display: true } });
  const request = fixture(notice);
  assert.deepEqual(await select(request), await selectHistoricalEntryFields(binding, requestWithoutCutoff(request)));
  await exclusion(fixture({ ...notice, timestamp: 999 }), "before_lookback");
  await exclusion(fixture(message()), "before_lookback");
});
function requestWithoutCutoff({ cutoffUnixMillis: _, ...request }: ReturnType<typeof fixture>) { return request; }
test("strict outer-time boundary, fixed lossless cutoff, unknown dates and body dates", async () => {
  for (const timestamp of [1000, 1001, "1970-01-01T00:00:01Z", "1970-01-01T00:00:01.000Z", "not-a-date", "2026-02-30T00:00:00Z", undefined]) {
    const request = fixture(message({ timestamp }));
    assert.deepEqual(await select(request), await selectHistoricalEntryFields(binding, requestWithoutCutoff(request)));
  }
  for (const timestamp of [999, "1970-01-01T00:00:00.999Z", -1]) await exclusion(fixture(message({ timestamp })), "before_lookback");
  const undated = message({ timestamp: undefined, message: { role: "user", content: "SECRET", timestamp: 0 } });
  assert.equal((await select(fixture(undated))).status, "selected_fields");
  assert.equal((await select({ ...fixture(message()), cutoffUnixMillis: null })).status, "selected_fields");
  await exclusion({ ...fixture(message()), cutoffUnixMillis: "9223372036854775807" }, "before_lookback");
  assert.equal((await select({ ...fixture(message()), cutoffUnixMillis: "-9223372036854775808" })).status, "selected_fields");
  for (const cutoffUnixMillis of [undefined, 1000, NaN, "", "1.5", "1e3", "01", "-0", "9223372036854775808", "-9223372036854775809", {}]) {
    assert.deepEqual(await select({ ...fixture(message()), cutoffUnixMillis } as ReturnType<typeof fixture>), { status: "refused", code: "INVALID_REQUEST" });
  }
});
test("unsupported old evidence, malformed summaries and unknown navigation never get an exclusion", async () => {
  for (const raw of [
    summary("compaction", { summary: null }), summary("compaction", { firstKeptEntryId: " " }),
    summary("compaction", { tokensBefore: "12" }), summary("branch_summary", { fromHook: "yes" }),
    summary("branch_summary", { fromId: null }), summary("compaction", { category: "generated_summary" }),
    summary("compaction", { appendMode: "side" }), summary("branch_summary", { supersedesEntryId: "old" }),
    message({ appendMode: "side" }), message({ supersedesEntryId: "old" }), message({ mystery: true }),
    message({ timestamp: null }), message({ message: { role: "user", content: [{ type: "image", data: "SECRET", mimeType: "image/png" }] } }),
    message({ message: { role: "user", content: "SECRET", __openclaw: { unknown: true } } }),
    { type: "leaf", id: "n", parentId: null, timestamp: 1, targetId: null },
    { type: "reset", id: "n", parentId: null, timestamp: 1, reason: "new" },
    { type: "thinking_level_change", id: "n", parentId: null, timestamp: 1, thinkingLevel: null },
  ]) assert.equal((await select(fixture(raw))).status, "refused", JSON.stringify(raw));
});
test("foreign descriptor, digest, derived identity and raw/native time or identity disagreement fail closed", async () => {
  for (const raw of [message(), message({ timestamp: "unparseable" }), message({ timestamp: undefined }), summary(), { type: "session", version: 4, id: "session", cwd: "cwd", timestamp: 999 }]) {
    for (const mutate of [
      (r: ReturnType<typeof fixture>) => { r.descriptor = { ...r.descriptor, scope: { ...scope, sessionId: "foreign" } }; },
      (r: ReturnType<typeof fixture>) => { r.descriptor = { ...r.descriptor, sourceFormat: "openclaw-2026.11.5/session-v3" }; },
      (r: ReturnType<typeof fixture>) => { r.entry = { ...r.entry, rawJson: r.entry.rawJson + " " }; },
      (r: ReturnType<typeof fixture>) => { r.entry = { ...r.entry, native: { ...r.entry.native, entryId: "foreign" } }; },
      (r: ReturnType<typeof fixture>) => { r.entry = { ...r.entry, native: { ...r.entry.native, parentEntryId: "foreign" } }; },
      (r: ReturnType<typeof fixture>) => { const timestamp = { kind: "unix_millis" as const, value: "1" }; r.entry = { ...r.entry, native: { ...r.entry.native, timestamp }, source: { ...r.entry.source, timestamp } }; },
      (r: ReturnType<typeof fixture>) => { r.entry = { ...r.entry, source: { ...r.entry.source, entryId: `historical:${"b".repeat(64)}` } }; },
    ]) { const request = fixture(raw); mutate(request); assert.equal((await select(request)).status, "refused"); }
  }
  const unknown = fixture(message());
  unknown.entry = { ...unknown.entry, native: { ...unknown.entry.native, timestamp: { kind: "unknown" } }, source: { ...unknown.entry.source, timestamp: { kind: "unknown" } } };
  assert.equal((await select(unknown)).status, "refused", "known raw time cannot be hidden behind matching unknown assertions");
  for (const version of [3, 4]) {
    await exclusion(fixture({ type: "session", version, id: "session", cwd: "cwd", timestamp: 999 }), "before_lookback");
    assert.equal((await select(fixture({ type: "session", version, id: "foreign", cwd: "cwd", timestamp: 999 }))).status, "refused");
  }
});
test("original-byte root and nested duplicate-marker inspector refusals cannot turn into old-source exclusions", async () => {
  const raws = [
    JSON.stringify(summary()).replace('"type":"compaction"', '"type":"message","ty\\u0070e":"compaction"'),
    JSON.stringify(summary()).replace('"timestamp":999', '"timestamp":1001,"time\\u0073tamp":999'),
    JSON.stringify(summary()).replace('"summary":"SECRET"', '"summary":"first","summar\\u0079":"SECRET"'),
    JSON.stringify(message()).replace('"role":"user"', '"role":"assistant","ro\\u006ce":"user"'),
  ];
  for (const raw of raws) {
    ambiguous.add(raw);
    assert.deepEqual(await select(fixture(raw)), { status: "refused", code: "AMBIGUOUS_OBJECT" });
    assert.ok(inspected.some(c => c.raw === raw && c.paths.some(p => p.length === 0)));
  }
  const nested = JSON.stringify(message()).replace('"role":"user"', '"role":"assistant","ro\\u006ce":"user"');
  // Root succeeds, nested fails: prove existing full-message checks are required.
  const nestedBinding = { ...binding, inspectJson: async (r: Parameters<typeof binding.inspectJson>[0]) => {
    if (r.objectPaths.some(p => p[0] === "message")) return { wireVersion: 1 as const, status: "error" as const, code: "AMBIGUOUS_OBJECT" as const };
    return { wireVersion: 1 as const, status: "ok" as const, values: [] };
  } };
  assert.deepEqual(await selectInstalledHistoricalEntryFields(nestedBinding, fixture(nested)), { status: "refused", code: "AMBIGUOUS_OBJECT" });
});
