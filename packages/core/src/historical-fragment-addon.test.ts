import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { spawnSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "./bridge.ts";
import type { HistoricalDescriptor, HistoricalEntry, MemoryRecord, RuntimeResult } from "./runtime-store.ts";
import type { HistoricalFragmentResult } from "./historical-fragment.ts";
const addon = fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url)), binding = loadNativeBinding(addon), store = binding.runtimeStore;
const sha = (s: string) => createHash("sha256").update(s).digest("hex");
function ok<T>(r: RuntimeResult<T> | HistoricalFragmentResult<T>): T { assert.equal(r.status, "ok", JSON.stringify(r)); if (r.status !== "ok") assert.fail(); return r.result; }
const error = (code: string) => ({ wireVersion: 3, status: "error", code });
function observation(id: string, entry: HistoricalEntry, entryId = entry.source.entryId, contentDigest = entry.source.contentDigest): MemoryRecord {
  return { id, text: "synthetic fragment evidence", metadata: { sourceTime: entry.source.timestamp, eventTime: { kind: "unix_millis", value: "9223372036854775807" }, importance: "high", proposedClassification: { kind: "not_configured" }, admittedClassification: { kind: "not_configured" }, policyRevision: null, explanation: null }, derivation: { kind: "observation", sources: [{ ...entry.source, entryId, contentDigest }] } };
}
test("actual addon plans/renders and persists fragments through fresh-process reopen, replay, conflict and completion with stable E(C)", async () => {
  const dir = mkdtempSync(join(tmpdir(), "om-fragment-addon-")), databasePath = join(dir, "memory.sqlite");
  try {
    assert.equal(binding.getBindingInfo().apiVersion, 36); assert.equal(binding.getBindingInfo().storeSchemaVersion, 23); assert.equal(binding.getBindingInfo().historicalFragmentWireVersion, 1);
    const acquired = await store.acquire({ databasePath, locator: { hostNamespace: "host", agentId: "agent", nativeStoreId: "store", sessionKey: "key", sessionId: "session" }, nativeGeneration: null }); assert.equal(acquired.status, "ok"); if (acquired.status !== "ok") assert.fail();
    const scope = acquired.scope, scoped = { databasePath, scope };
    const entries = Array.from({ length: 5 }, (_, i) => ({ rawJson: i < 4 ? ` {"text":"small ${i}"} ` : ` {"context":"\\u96ea","text":"${"x".repeat(135000)}\\uD83D\\uDE00é"} `, native: { entryId: `native-${i}`, parentEntryId: null, timestamp: { kind: "unix_millis" as const, value: "-9223372036854775808" } } }));
    const descriptor: HistoricalDescriptor = { scope, importId: "fragment-history", sourceFormat: "original-json-v1", snapshotDigest: sha(entries.map(e => e.rawJson + "\n").join("")), expectedEventCount: "5", expectedEncodedBytes: String(entries.reduce((n, e) => n + Buffer.byteLength(e.rawJson) + 1, 0)) }, request = { ...scoped, descriptor };
    ok(await store.beginHistoricalImport(request)); ok(await store.appendHistoricalEntries({ ...request, startOrdinal: "0", entries })); ok(await store.sealHistoricalImport(request));
    for (let i = 0; i < 4; i++) {
      const input = ok(await store.prepareHistoricalObserver({ ...request, limit: 1, maxBytes: 2097152 })); assert.ok(input);
      ok(await store.commitHistoricalObserver({ ...scoped, batchId: `whole-${i}`, input, dispositions: [{ ordinal: String(i), disposition: { kind: "examined" } }], records: [observation(`whole-${i}`, input.entries[0])] }));
    }
    const entry = ok(await store.readSealedHistoricalEntries({ ...request, startOrdinal: "4", limit: 1, maxBytes: 2097152 })).entries[0];
    const pure = { scope, descriptor, entry, selection: { sourceId: entry.source.entryId, capturedJson: entry.rawJson, objectPaths: [[] , []], valuePaths: [["context"], ["text"]], excludedPaths: [] }, selectionProfile: "openclaw-2026.11.5/historical-event-v1" as const, contextPaths: [["context"]] };
    const before = readFileSync(databasePath), plan = ok(await binding.planHistoricalFragments(pure));
    assert.equal(plan.fragments.length, 3); assert.deepEqual(readFileSync(databasePath), before, "pure planning never opens a database"); assert.ok(Object.isFrozen(plan.manifest.coverageParts));
    assert.deepEqual(ok(await binding.planHistoricalFragments(pure)), plan);
    assert.equal(ok(await store.readHistoricalFragmentPlan({ ...request, ordinal: "4" })), null, "no independent plan save");
    const rendered = [];
    for (let i = 0; i < plan.fragments.length; i++) rendered.push(ok(await binding.renderHistoricalFragment({ ...pure, plan, fragmentIndex: String(i) })));
    assert.deepEqual(readFileSync(databasePath), before);
    assert.ok(rendered.every(r => JSON.parse(r.body).contextFields[0].valueJson === '"\\u96ea"'));
    assert.ok(rendered.at(-1)!.body.includes("\\\\uD83D\\\\uDE00é"), "original escape spelling retained");
    const fragmentCommit = (i: number, revision: number) => ({ ...scoped, batchId: `fragment-${i}`, input: { descriptor, expectedStageRevision: String(revision), entry, plan, fragmentIndex: String(i) }, records: [observation(`fragment-observation-${i}`, entry, plan.fragments[i].fragmentId, plan.fragments[i].bodyDigest)] });
    const firstRequest = fragmentCommit(0, 4), first = ok(await store.commitHistoricalObserverFragment(firstRequest));
    assert.deepEqual(first, { stageRevision: "5", cursor: { stage: "observer", nextOrdinal: "4", fragment: { manifestDigest: plan.manifestDigest, nextFragment: "1" } }, recordIds: ["fragment-observation-0"] });
    const reopened = loadNativeBinding(addon).runtimeStore;
    assert.deepEqual(ok(await reopened.readHistoricalFragmentPlan({ ...request, ordinal: "4" })), plan);
    assert.deepEqual(ok(await reopened.readHistoricalStageProgress({ ...request, stage: "observer" })).cursor, first.cursor);
    const process = spawnSync(globalThis.process.execPath, ["--conditions=development", "--input-type=module", "-e", `import assert from 'node:assert/strict'; import {loadNativeBinding} from ${JSON.stringify(fileURLToPath(new URL("./bridge.ts", import.meta.url)))}; const store=loadNativeBinding(${JSON.stringify(addon)}).runtimeStore; const plan=await store.readHistoricalFragmentPlan(${JSON.stringify({ ...request, ordinal: "4" })}); assert.equal(plan.status,'ok'); assert.equal(plan.result.manifestDigest,${JSON.stringify(plan.manifestDigest)}); const p=await store.readHistoricalStageProgress(${JSON.stringify({ ...request, stage: "observer" })}); assert.equal(p.result.cursor.fragment.nextFragment,'1');`], { encoding: "utf8", timeout: 15000 }); assert.equal(process.status, 0, process.stderr);
    assert.deepEqual(ok(await reopened.commitHistoricalObserverFragment(firstRequest)), first);
    assert.deepEqual(await store.commitHistoricalObserverFragment({ ...firstRequest, records: [{ ...firstRequest.records[0], text: "changed" }] }), error("BATCH_CONFLICT"));
    for (const source of [entry.source, { ...entry.source, entryId: plan.fragments[1].fragmentId, contentDigest: plan.fragments[1].bodyDigest }]) {
      const changed = { ...firstRequest.records[0], derivation: { kind: "observation" as const, sources: [source as typeof entry.source] } };
      assert.deepEqual(await store.commitHistoricalObserverFragment({ ...firstRequest, records: [changed] }), error("INVALID_REQUEST"));
    }
    ok(await store.commitHistoricalObserverFragment(fragmentCommit(1, 5)));
    const old = ok(await store.readHistoricalRecordHeaders({ ...request, kind: "observation", cut: null, after: null, limit: 64 })); assert.equal(old.cut.observerRevision, "6"); assert.equal(old.eligibleObserverRevision, "4"); assert.equal(old.headers.length, 6);
    assert.deepEqual(await store.prepareHistoricalObserver({ ...request, limit: 1, maxBytes: 2097152 }), error("INVALID_CURSOR"));
    const final = ok(await store.commitHistoricalObserverFragment(fragmentCommit(2, 6))); assert.deepEqual(final.cursor, { stage: "observer", nextOrdinal: "5", fragment: null }); assert.equal(final.stageRevision, "7");
    assert.equal(ok(await store.prepareHistoricalObserver({ ...request, limit: 1, maxBytes: 2097152 })), null);
    const retained = ok(await store.readHistoricalRecordHeaders({ ...request, kind: "observation", cut: old.cut, after: null, limit: 64 })); assert.equal(retained.eligibleObserverRevision, "4"); assert.deepEqual(retained.cut, old.cut); assert.equal(retained.headers.length, 6);
    const fresh = ok(await store.readHistoricalRecordHeaders({ ...request, kind: "observation", cut: null, after: null, limit: 64 })); assert.equal(fresh.cut.observerRevision, "7"); assert.equal(fresh.eligibleObserverRevision, "7"); assert.equal(fresh.headers.length, 7);
    const partialBody = ok(await store.readHistoricalRecordBody({ ...request, cut: fresh.cut, header: fresh.headers[4] })); assert.equal(partialBody.record.derivation.kind, "observation");
    assert.deepEqual(ok(await store.readHistoricalFragmentPlan({ ...request, ordinal: "4" })), plan);
    const raw = createRequire(import.meta.url)(addon);
    const carrier = { wireVersion: 1, operation: "plan_historical_fragments", ...pure };
    for (const malformed of [JSON.stringify({ ...carrier, databasePath }), JSON.stringify(carrier).replace('"operation":"plan_historical_fragments"', '"operation":"plan_historical_fragments","operation":"plan_historical_fragments"')]) assert.equal(JSON.parse(await raw.historicalFragmentCommand(malformed)).code, "INVALID_REQUEST");
    assert.equal((await binding.renderHistoricalFragment({ ...pure, plan, fragmentIndex: "01" })).status, "error");
    assert.equal((await binding.renderHistoricalFragment({ ...pure, selection: { ...pure.selection, objectPaths: [[]] }, plan, fragmentIndex: "0" })).status, "error");
  } finally { rmSync(dir, { recursive: true, force: true }); }
});
