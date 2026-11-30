import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import { planHistoricalFragments, renderHistoricalFragment } from "./historical-fragment.ts";
import { coreFragmentManifest, historicalFragmentPlan, historicalFragmentInput } from "./historical-fragment-wire.ts";
import type { HistoricalFragmentManifest, HistoricalFragmentPlan } from "./historical-fragment-wire.ts";
import { historicalCoreJson as coreJson, derivedSourceId } from "./historical-store-wire.ts";
import type { HistoricalDescriptor, HistoricalEntry } from "./historical-store-wire.ts";
import type { RuntimeScope } from "./runtime-store.ts";
const sha = (domain: string, value: string) => createHash("sha256").update(domain).update(value).digest("hex");
const scope: RuntimeScope = { hostNamespace: "host", persistenceDomain: "domain", agentId: "agent", nativeStoreId: "store", sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: null, pluginScopeEpoch: "epoch" };
const rawJson = '{"text":"\\u96ea"}', contentDigest = sha("om-historical-event-json-v1\0", rawJson);
const descriptor: HistoricalDescriptor = { scope, importId: "history", sourceFormat: "original-json-v1", snapshotDigest: sha("", rawJson + "\n"), expectedEventCount: "1", expectedEncodedBytes: String(Buffer.byteLength(rawJson) + 1) };
const entry: HistoricalEntry = { ordinal: "0", rawJson, native: { entryId: "native", parentEntryId: null, timestamp: { kind: "unix_millis", value: "-9223372036854775808" } }, source: { entryId: derivedSourceId(descriptor, "0", contentDigest), contentDigest, parentEntryId: null, sequence: null, timestamp: { kind: "unix_millis", value: "-9223372036854775808" } }, origin: { kind: "historical_snapshot", acceptance: "acceptance_unknown" } };
const request = { scope, descriptor, entry, selection: { sourceId: entry.source.entryId, capturedJson: rawJson, objectPaths: [[], []], valuePaths: [["text"]], excludedPaths: [] }, selectionProfile: "openclaw-2026.11.5/historical-event-v1" as const, contextPaths: [] };
const body = JSON.stringify({ format: "om-historical-source-fragment-v1", parentSourceId: entry.source.entryId, parentContentDigest: contentDigest, fragmentIndex: 0, guidance: "These are portions of one historical event, not proof the entire event was examined. Adjacent portions may carry qualifications. Repeated context is not additional coverage; string slices are not original complete values.", contextFields: [], fields: [{ kind: "whole_json", path: ["text"], valueJson: '"\\u96ea"' }] });
const rendered = { body, bodyBytes: String(Buffer.byteLength(body)), bodyDigest: sha("om-historical-fragment-body-v1\0", body) };
const manifest: HistoricalFragmentManifest = { format: "om-historical-fragment-plan-v1", selectionProfile: request.selectionProfile, fragmentationProfile: "raw-json-string-v1", bodyLimit: "65536", descriptor, parent: { ordinal: "0", native: entry.native, source: entry.source, origin: entry.origin, encodedBytes: String(Buffer.byteLength(rawJson)) }, objectPaths: request.selection.objectPaths, fields: [{ path: ["text"], rawValueBytes: "8", fieldDigest: sha("om-historical-fragment-field-v1\0", '"\\u96ea"') }], excludedPaths: [], contextFieldIndices: [], coverageParts: [{ kind: "whole_json", fieldIndex: "0" }], fragmentRanges: [{ start: "0", end: "1" }] };
function planOf(m = manifest): HistoricalFragmentPlan { const manifestDigest = sha("om-historical-fragment-manifest-v1\0", coreJson(coreFragmentManifest(m))); return { manifest: m, manifestDigest, fragments: [{ fragmentId: `historical-fragment:${sha("om-historical-fragment-id-v1\0", JSON.stringify([manifestDigest, 0]))}`, bodyBytes: rendered.bodyBytes, bodyDigest: rendered.bodyDigest }] }; }
const plan = planOf();
function reply(operation: string, result: unknown, s: unknown = scope) { return JSON.stringify({ wireVersion: 1, status: "ok", operation, scope: s, result }); }
const error = (code: string) => ({ wireVersion: 1, status: "error", code });
test("pure facade captures/freeze owned inputs and rejects getters/proxies before native without synchronization", async () => {
  let calls = 0, wire = "", release!: (s: string) => void;
  const input = structuredClone(request), pending = planHistoricalFragments(s => { calls++; wire = s; return new Promise<string>(resolve => { release = resolve; }); }, input);
  input.scope.sessionId = "changed"; input.selection.objectPaths.length = 0; (input.entry as any).rawJson = "{}";
  release(reply("plan_historical_fragments", plan)); const r = await pending; assert.equal(r.status, "ok"); if (r.status !== "ok") assert.fail(); assert.deepEqual(r.result, plan); assert.ok(Object.isFrozen(r.result.manifest.fields[0].path)); assert.equal(calls, 1); assert.equal(JSON.parse(wire).entry.rawJson, rawJson);
  const native = () => { assert.fail("must not invoke"); };
  for (const bad of [new Proxy(request, {}), { ...request, get selection() { assert.fail("getter"); return request.selection; } }, { ...request, contextPaths: new Proxy([], {}) }, { ...request, entry: { ...entry, source: { ...entry.source, entryId: plan.fragments[0].fragmentId } } }, { ...request, selection: { ...request.selection, capturedJson: "{}" } }, { ...request, contextPaths: [["missing"]] }, { ...request, selectionProfile: "unknown" }]) assert.deepEqual(await planHistoricalFragments(native, bad as typeof request), error("INVALID_REQUEST"));
  assert.deepEqual(await renderHistoricalFragment(native, { ...request, plan, fragmentIndex: "01" }), error("INVALID_REQUEST"));
});
test("typed manifest and render correspondence reject changed scope/selection/coverage/digests and reserved errors", async () => {
  assert.deepEqual(await renderHistoricalFragment(() => reply("render_historical_fragment", rendered), { ...request, plan, fragmentIndex: "0" }), { wireVersion: 1, status: "ok", operation: "render_historical_fragment", scope, result: rendered });
  for (const key of Object.keys(scope)) {
    assert.deepEqual(await planHistoricalFragments(() => reply("plan_historical_fragments", plan, { ...scope, [key]: "foreign" }), request), error("INVALID_REPLY"));
    assert.deepEqual(await planHistoricalFragments(() => assert.fail(), { ...request, descriptor: { ...descriptor, scope: { ...scope, [key]: "foreign" } } }), error("INVALID_REQUEST"));
  }
  for (const mutate of [
    (p: any) => { p.manifestDigest = "0".repeat(64); }, (p: any) => { p.fragments[0].fragmentId = entry.source.entryId; }, (p: any) => { p.manifest.fields[0].rawValueBytes = "08"; },
    (p: any) => { p.manifest.fragmentRanges[0].end = "0"; }, (p: any) => { p.manifest.coverageParts = []; }, (p: any) => { p.manifest.coverageParts[0].fieldIndex = "1"; },
    (p: any) => { p.fragments[0].bodyBytes = "65537"; }, (p: any) => { p.manifest.extra = true; }, (p: any) => { p.manifest.parent.source.sequence = "0"; },
  ]) { const p = structuredClone(plan); mutate(p); assert.deepEqual(await planHistoricalFragments(() => reply("plan_historical_fragments", p), request), error("INVALID_REPLY")); }
  const changed = planOf({ ...manifest, objectPaths: [[]] }); assert.deepEqual(await planHistoricalFragments(() => reply("plan_historical_fragments", changed), request), error("INVALID_REPLY"));
  for (const bad of ["{", reply("render_historical_fragment", plan), JSON.stringify({ wireVersion: 1, status: "error", code: "INVALID_REPLY" }), JSON.stringify({ wireVersion: 1, status: "error", code: "private" }), " ".repeat(8 * 1024 * 1024 + 1)]) assert.deepEqual(await planHistoricalFragments(() => bad, request), error("INVALID_REPLY"));
  for (const bad of [{ ...rendered, body: body + " " }, { ...rendered, bodyDigest: "0".repeat(64) }, { ...rendered, bodyBytes: 100 }, { ...rendered, extra: true }]) assert.deepEqual(await renderHistoricalFragment(() => reply("render_historical_fragment", bad), { ...request, plan, fragmentIndex: "0" }), error("INVALID_REPLY"));
  assert.deepEqual(await planHistoricalFragments(() => { throw Error("private"); }, request), error("NATIVE_FAILURE"));
  assert.deepEqual(await planHistoricalFragments(() => JSON.stringify({ wireVersion: 1, status: "error", code: "TOO_LARGE" }), request), error("TOO_LARGE"));
});
test("source-free manifests preserve lossless times, and fragment inputs permit revisions beyond event ordinals", () => {
  assert.deepEqual(historicalFragmentPlan(plan, scope), plan);
  const input = { descriptor, expectedStageRevision: "9007199254740993", entry, plan, fragmentIndex: "0" };
  assert.equal(historicalFragmentInput(input, scope).expectedStageRevision, "9007199254740993");
  for (const revision of ["9223372036854775808", "09007199254740993", 9007199254740993]) assert.throws(() => historicalFragmentInput({ ...input, expectedStageRevision: revision }, scope));
  const max = planOf({ ...manifest, parent: { ...manifest.parent, native: { ...entry.native, timestamp: { kind: "unix_millis", value: "9223372036854775807" } }, source: { ...entry.source, timestamp: { kind: "unix_millis", value: "9223372036854775807" } } } });
  assert.equal(historicalFragmentPlan(max, scope).manifest.parent.native.timestamp.kind, "unix_millis");
});
