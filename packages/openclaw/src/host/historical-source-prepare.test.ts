import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { HistoricalObserverInput } from "@efpiva/observational-memory/historical-source-input";
import { coreScope } from "@efpiva/observational-memory/runtime-store-wire";
import type { RuntimeScope } from "@efpiva/observational-memory/runtime-store-wire";
import { HISTORICAL_SELECTION_PROFILE, selectHistoricalBatchFields } from "./source-prepare.ts";
import { SOURCE_EVENT_PROFILE } from "./source-event.ts";
const binding = loadNativeBinding(fileURLToPath(new URL("../../../../.native/om-node.node", import.meta.url)));
const MAX = 2 * 1024 * 1024;
const scope: RuntimeScope = { hostNamespace: "synthetic", persistenceDomain: "local", agentId: "agent", nativeStoreId: "store", sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: null, pluginScopeEpoch: "epoch" };
const hash = (domain: string, value: string) => createHash("sha256").update(`${domain}\0`).update(value).digest("hex");
const event = (id: string, message: unknown, extra = {}) => JSON.stringify({ type: "message", id, parentId: null, timestamp: "original-date", message, ...extra });
const raw = '{ "n":9007199254740993,"n":1e400,"s":"\\u0061" }';
const assistant = ` {"type":"message","id":"a","parentId":null,"timestamp":1e3,"message":{"role":"assistant","timestamp":1.20E+03,"stopReason":"error","providerReplay":"SECRET","content":[{"type":"toolCall","id":"call","name":"tool","arguments":${raw}}]}} `;
// Synthetic immutable intake assertions, not a live import or acceptance witness.
function input(captures = [assistant, event("b", { role: "user", content: " retained statement " })]): HistoricalObserverInput {
  const descriptor = { scope: { ...scope }, importId: "synthetic-import", sourceFormat: SOURCE_EVENT_PROFILE, snapshotDigest: "a".repeat(64), expectedEventCount: String(captures.length), expectedEncodedBytes: String(captures.reduce((n, s) => n + Buffer.byteLength(s), 0)) };
  return { descriptor, expectedStageRevision: "0", startOrdinal: "0", endOrdinal: String(captures.length), limit: 16, maxBytes: MAX,
    entries: captures.map((rawJson, i) => {
      const contentDigest = hash("om-historical-event-json-v1", rawJson);
      const entryId = `historical:${hash("om-historical-source-id-v1", JSON.stringify([coreScope(scope), descriptor.importId, descriptor.snapshotDigest, i, contentDigest]))}`;
      const decoded = JSON.parse(rawJson);
      const timestamp = { kind: "unknown" as const };
      return { ordinal: String(i), rawJson, native: { entryId: decoded.id, parentEntryId: decoded.parentId ?? null, timestamp },
        source: { entryId, contentDigest, parentEntryId: null, sequence: null, timestamp }, origin: { kind: "historical_snapshot", acceptance: "acceptance_unknown" } };
    }) };
}
const select = (i = input(), s = scope, profile = HISTORICAL_SELECTION_PROFILE) => selectHistoricalBatchFields(binding, { profile, scope: s, input: i });
test("historical selector retains exact raw bytes, derived IDs, selected timestamp spellings and attempt/result evidence", async () => {
  const i = input([assistant, event("t", { role: "toolResult", toolCallId: "call", toolName: "tool", isError: true, details: { result: "reported failure" }, content: [{ type: "text", text: "failure" }] }), event("u", { role: "user", content: "statement" })]);
  const selected = await select(i); assert.equal(selected.status, "selected_fields"); if (selected.status !== "selected_fields") assert.fail();
  assert.equal(selected.selectionProfile, HISTORICAL_SELECTION_PROFILE);
  assert.deepEqual(selected.sources.map(s => s.sourceId), i.entries.map(e => e.source.entryId));
  assert.deepEqual(selected.sources.map(s => s.capturedJson), i.entries.map(e => e.rawJson));
  assert.ok(Object.isFrozen(selected.sources[0].valuePaths[0]));
  const prepared = await binding.prepareSourceFields({ sources: selected.sources, maxOutputBytes: MAX });
  assert.equal(prepared.status, "ok"); if (prepared.status !== "ok") assert.fail();
  const body = JSON.parse(prepared.body);
  const field = (path: string[]) => body.sources[0].fields.find((f: any) => JSON.stringify(f.path) === JSON.stringify(path))?.valueJson;
  assert.equal(field(["id"]), '"a"'); assert.equal(field(["timestamp"]), "1e3");
  assert.equal(field(["message", "timestamp"]), "1.20E+03"); assert.equal(field(["message", "stopReason"]), '"error"');
  assert.equal(body.sources[0].fields.find((f: any) => f.path.at(-1) === "arguments").valueJson, raw);
  assert.ok(!prepared.body.includes("SECRET")); assert.ok(!prepared.body.includes("accepted:"));
  assert.equal("acceptance" in selected, false); assert.equal("dispositions" in selected, false);
});
test("descriptor-bound historical idempotency keys preserve raw spelling and no-key evidence for every message role", async () => {
  const raws = [
    event("u", { role: "user", content: "statement" }),
    assistant,
    event("t", { role: "toolResult", toolCallId: "call", toolName: "tool", isError: true, content: [{ type: "text", text: "reported failure" }] }),
  ];
  for (const valueJson of ['" historical-\\u006bey "', JSON.stringify("é".repeat(512))]) {
    const keyed = raws.map(rawJson => rawJson.replace('"role":', `"idempotency\\u004bey":${valueJson},"role":`));
    const i = input(keyed), selected = await select(i), noKey = await select(input(raws));
    assert.equal(selected.status, "selected_fields"); assert.equal(noKey.status, "selected_fields");
    if (selected.status !== "selected_fields" || noKey.status !== "selected_fields") assert.fail();
    assert.equal(selected.selectionProfile, HISTORICAL_SELECTION_PROFILE);
    assert.deepEqual(selected.sources.map(s => s.sourceId), i.entries.map(e => e.source.entryId));
    assert.deepEqual(selected.sources.map(s => s.capturedJson), keyed);
    for (const [index, source] of selected.sources.entries()) {
      assert.ok(source.valuePaths.some(p => JSON.stringify(p) === '["message","idempotencyKey"]'));
      assert.deepEqual(source.valuePaths.filter(p => p.at(-1) !== "idempotencyKey"), noKey.sources[index].valuePaths);
      assert.deepEqual(source.excludedPaths, noKey.sources[index].excludedPaths);
    }
    const prepared = await binding.prepareSourceFields({ sources: selected.sources, maxOutputBytes: MAX });
    const baseline = await binding.prepareSourceFields({ sources: noKey.sources, maxOutputBytes: MAX });
    assert.equal(prepared.status, "ok"); assert.equal(baseline.status, "ok");
    if (prepared.status !== "ok" || baseline.status !== "ok") assert.fail();
    const body = JSON.parse(prepared.body), before = JSON.parse(baseline.body);
    for (const [index, source] of body.sources.entries()) {
      assert.equal(source.fields.find((f: any) => JSON.stringify(f.path) === '["message","idempotencyKey"]').valueJson, valueJson);
      assert.deepEqual(source.fields.filter((f: any) => f.path.at(-1) !== "idempotencyKey"), before.sources[index].fields);
    }
    assert.equal("acceptance" in selected, false); assert.equal("dispositions" in selected, false);
  }
});
test("malformed, duplicate or misplaced historical idempotency keys refuse without partial selection", async () => {
  for (const role of ["user", "assistant", "toolResult"]) {
    const rawJson = event("bad", { role, content: role === "user" ? "statement" : [], ...(role === "toolResult" ? { toolCallId: "call", toolName: "tool", isError: false } : {}) });
    const invalid = [null, false, 1, {}, [], "", " ", "x".repeat(1025), "é".repeat(513)].map(value =>
      ({ rawJson: rawJson.replace('"role":', `"idempotencyKey":${JSON.stringify(value)},"role":`), code: "UNRESOLVED_SOURCE" }));
    invalid.push(...[
      '"idempotencyKey":"first","idempotencyKey":"second"',
      '"idempotencyKey":"first","idempotency\\u004bey":"second"',
    ].map(members => ({ rawJson: rawJson.replace('"role":', `${members},"role":`), code: "AMBIGUOUS_OBJECT" })));
    invalid.push({ rawJson: rawJson.replace('"type":"message"', '"type":"message","idempotencyKey":"wrong-container"'), code: "UNRESOLVED_SOURCE" });
    for (const bad of invalid) assert.deepEqual(await select(input([assistant, bad.rawJson])), { status: "refused", code: bad.code });
  }
});
test("historical descriptor, scope, ordinal, native timestamp, raw digest and derived identity mismatches refuse before native parsing", async () => {
  let calls = 0;
  const counted = { ...binding, inspectJson: async (...args: Parameters<typeof binding.inspectJson>) => { calls++; return binding.inspectJson(...args); } };
  const mutations = [
    (i: any) => { i.descriptor.scope.agentId = "foreign"; },
    (i: any) => { i.descriptor.importId = "foreign"; }, (i: any) => { i.descriptor.snapshotDigest = "b".repeat(64); },
    (i: any) => { i.descriptor.sourceFormat = "custom"; }, (i: any) => { i.entries[0].source.entryId = `accepted:${"a".repeat(64)}`; },
    (i: any) => { i.entries[0].rawJson += " "; }, (i: any) => { i.entries[0].source.contentDigest = "b".repeat(64); },
    (i: any) => { i.entries[0].ordinal = "1"; }, (i: any) => { i.endOrdinal = "1"; },
    (i: any) => { i.entries[0].native.timestamp = { kind: "unix_millis", value: "1" }; },
    (i: any) => { i.entries[0].origin.acceptance = "accepted"; }, (i: any) => { i.maxBytes = 1; },
  ];
  for (const mutate of mutations) {
    const changed = structuredClone(input()); mutate(changed);
    assert.deepEqual(await selectHistoricalBatchFields(counted, { profile: HISTORICAL_SELECTION_PROFILE, scope, input: changed }), { status: "refused", code: "INVALID_REQUEST" });
  }
  assert.equal(calls, 0); assert.equal((await select(input(), { ...scope, sessionId: "foreign" })).status, "refused");
  assert.equal((await select(input(), scope, SOURCE_EVENT_PROFILE)).status, "refused");
});
test("native envelope mismatches and unsupported/non-message/media/navigation evidence refuse the whole batch without partial selection", async () => {
  for (const mutate of [(i: any) => { i.entries[1].native.entryId = "wrong"; }, (i: any) => { i.entries[1].native.parentEntryId = "wrong"; }]) {
    const i = structuredClone(input()); mutate(i); assert.deepEqual(await select(i), { status: "refused", code: "UNRESOLVED_SOURCE" });
  }
  for (const bad of [
    event("bad", { role: "user", content: "side" }, { appendMode: "side" }),
    event("bad", { role: "user", content: "replacement" }, { supersedesEntryId: "old" }),
    event("bad", { role: "user", content: "unknown", __openclaw: { mystery: true } }),
    event("bad", { role: "user", content: [{ type: "image", data: "SECRET", mimeType: "image/png" }] }),
    event("bad", { role: "user", content: [{ type: "unknown", text: "SECRET" }] }),
    JSON.stringify({ type: "session", version: 3, id: "bad" }),
    JSON.stringify({ type: "compaction", id: "bad", parentId: null, firstKeptEntryId: "a", summary: "generated", tokensBefore: 10 }),
    JSON.stringify({ type: "leaf", id: "bad", parentId: null, targetId: "a" }),
    JSON.stringify({ type: "custom", id: "bad", parentId: null, customType: "private" }),
    event("bad", { role: "user", content: "duplicate" }).replace('"role":"user"', '"role":"user","ro\\u006ce":"user"'),
  ]) {
    const r = await select(input([assistant, bad])); assert.equal(r.status, "refused");
    assert.equal("sources" in r, false); assert.equal("dispositions" in r, false); assert.ok(!JSON.stringify(r).includes("SECRET"));
  }
  const huge = input([event("a", { role: "user", content: "x".repeat(1100000) }), event("b", { role: "user", content: "x".repeat(1100000) })]);
  assert.equal((await select(huge)).status, "refused");
});
test("historical selector snapshots the complete input before await and refuses accessor authority without invoking it", async () => {
  const i = structuredClone(input()); const pending = select(i);
  (i.descriptor as any).importId = "changed"; (i.entries[1] as any).rawJson = "{";
  const result = await pending; assert.equal(result.status, "selected_fields");
  if (result.status === "selected_fields") assert.equal(result.sources[1].capturedJson, input().entries[1].rawJson);
  let touched = false;
  const bad = { ...scope, get agentId() { touched = true; return "agent"; } };
  assert.equal((await select(input(), bad)).status, "refused");
  const withGetter = { ...input(), get entries() { touched = true; return []; } };
  assert.equal((await select(withGetter)).status, "refused"); assert.equal(touched, false);
});
