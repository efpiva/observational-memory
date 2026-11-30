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
import { createRuntimeStore } from "./runtime-store.ts";
import type { HistoricalDescriptor, HistoricalInputEntry, HistoricalObserverInput, HistoricalReflectorInput, MemoryRecord, RuntimeResult } from "./runtime-store.ts";
import { DatabaseSync } from "./test-fixtures/sqlite-subprocess.ts";

const addon = fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url));
const store = loadNativeBinding(addon).runtimeStore;
const raw = createRequire(import.meta.url)(addon) as { runtimeStoreCommand(s: string): Promise<string> };
const sha = (domain: string, s: string) => createHash("sha256").update(domain).update(s).digest("hex");
const error = (code: string) => ({ wireVersion: 3, status: "error", code });
function ok<T>(r: RuntimeResult<T>): T { assert.equal(r.status, "ok", JSON.stringify(r)); if (r.status !== "ok") throw Error("persistence refused"); return r.result; }
function nonnull<T>(v: T | null): T { assert.notEqual(v, null); return v!; }
async function fixture(count = 3) {
  const dir = mkdtempSync(join(tmpdir(), "om-historical-addon-")), databasePath = join(dir, "memory.sqlite");
  const acquire = { databasePath, locator: { hostNamespace: "host", agentId: "agent", nativeStoreId: "native", sessionKey: "key", sessionId: "session" }, nativeGeneration: null };
  const acquired = await store.acquire(acquire); assert.equal(acquired.status, "ok"); if (acquired.status !== "ok") throw Error("acquire refused");
  const scope = acquired.scope, scoped = { databasePath, scope };
  const entries: HistoricalInputEntry[] = Array.from({ length: count }, (_, i) => ({
    rawJson: ` \n{"id":"native-${i}","x":1,"x":2,"text":"é雪 ${i}"}\t `,
    native: {
      entryId: `native-${i}`, parentEntryId: i === 0 ? null : `native-${i - 1}`,
      timestamp: i === 0 ? { kind: "unix_millis", value: "-9007199254740993" }
        : i === 1 ? { kind: "unix_millis", value: "9223372036854775807" } : { kind: "unknown" },
    },
  }));
  const descriptor: HistoricalDescriptor = { scope, importId: "history", sourceFormat: "original-json-v1", snapshotDigest: sha("", entries.map(e => e.rawJson + "\n").join("")), expectedEventCount: String(count), expectedEncodedBytes: String(entries.reduce((n, e) => n + Buffer.byteLength(e.rawJson) + 1, 0)) };
  return { dir, databasePath, acquire, scoped, entries, descriptor, request: { ...scoped, descriptor }, clean() { rmSync(dir, { recursive: true, force: true }); } };
}
function observed(id: string, input: HistoricalObserverInput): MemoryRecord {
  return { id, text: "protected observation", metadata: { sourceTime: input.entries[0].source.timestamp, eventTime: { kind: "unix_millis", value: "9007199254740993" }, importance: "high", proposedClassification: { kind: "not_configured" }, admittedClassification: { kind: "not_configured" }, policyRevision: null, explanation: null }, derivation: { kind: "observation", sources: [input.entries[0].source] } };
}
function reflected(id: string, input: HistoricalReflectorInput): MemoryRecord {
  return { ...input.observations[0].record, id, derivation: { kind: "reflection", observationIds: input.observations.map(o => o.header.id) } };
}
async function seal(f: Awaited<ReturnType<typeof fixture>>) {
  ok(await store.beginHistoricalImport(f.request));
  if (f.entries.length) ok(await store.appendHistoricalEntries({ ...f.request, startOrdinal: "0", entries: f.entries }));
  ok(await store.sealHistoricalImport(f.request));
}

test("actual historical addon routes retain exact source bytes and confirmed commits across reopen/replay/cuts/reset/retirement", async () => {
  const f = await fixture();
  try {
    assert.equal(loadNativeBinding(addon).getBindingInfo().apiVersion, 36); assert.equal(loadNativeBinding(addon).getBindingInfo().storeSchemaVersion, 23);
    assert.equal(ok(await store.readHistoricalImportStatus({ ...f.scoped, importId: "history" })), null);
    // Seed independent accepted delivery and clean-empty ordinary progress, not a historical adoption.
    const s = f.scoped.scope, messagesJson = '[{"role":"user","content":"ordinary"}]';
    const anchor = { agentId: s.agentId, nativeStoreId: s.nativeStoreId, sessionKey: s.sessionKey, sessionId: s.sessionId, nativeGeneration: s.nativeGeneration, entryId: "ordinary", sequence: null, effectiveParentId: null, messagePosition: null, idempotencyKey: null };
    ok(await store.capture({ ...f.scoped, captureFormat: "delivered-messages-json-v1", messagesJson, target: { advancementId: "ordinary", owner: { engineId: "engine", pluginId: null }, admission: { anchor, logicalTurnId: "ordinary", role: "user" }, terminal: anchor, deliveredMessagesDigest: { scheme: "delivered-messages-json-v1-sha256", value: sha("om-delivered-messages-json-v1\0", messagesJson) } } }));
    const ordinaryInput = nonnull(ok(await store.prepareObserver({ ...f.scoped, processingStart: "0", maxBytes: 8388608 })));
    ok(await store.commitObserver({ ...f.scoped, batchId: "ordinary-empty", input: ordinaryInput, records: [] }));
    const projection = ok(await store.readProjectionState(f.scoped));
    assert.deepEqual(ok(await store.beginHistoricalImport(f.request)), { outcome: "stored" });
    assert.deepEqual(ok(await store.beginHistoricalImport(f.request)), { outcome: "duplicate" });
    assert.deepEqual(ok(await store.appendHistoricalEntries({ ...f.request, startOrdinal: "0", entries: f.entries })), { outcome: "stored" });
    const bytes = readFileSync(f.databasePath);
    assert.deepEqual(ok(await store.appendHistoricalEntries({ ...f.request, startOrdinal: "0", entries: f.entries })), { outcome: "duplicate" });
    assert.deepEqual(readFileSync(f.databasePath), bytes);
    assert.deepEqual(await store.appendHistoricalEntries({ ...f.request, startOrdinal: "0", entries: [{ ...f.entries[0], rawJson: "{}" }] }), error("INVALID_REQUEST"));
    assert.deepEqual(ok(await store.sealHistoricalImport(f.request)), { outcome: "stored" }); assert.deepEqual(ok(await store.sealHistoricalImport(f.request)), { outcome: "duplicate" });
    const status = nonnull(ok(await loadNativeBinding(addon).runtimeStore.readHistoricalImportStatus({ ...f.scoped, importId: "history" })));
    assert.deepEqual(status, { descriptor: f.descriptor, origin: { kind: "historical_snapshot", acceptance: "acceptance_unknown" }, storedEventCount: "3", storedEncodedBytes: f.descriptor.expectedEncodedBytes, sealed: true });
    const page = ok(await store.readSealedHistoricalEntries({ ...f.request, startOrdinal: "0", limit: 2, maxBytes: 2097152 }));
    assert.equal(page.nextOrdinal, "2"); assert.equal(page.entries.length, 2);
    page.entries.forEach((e, i) => { assert.equal(e.rawJson, f.entries[i].rawJson); assert.deepEqual(e.native, f.entries[i].native); assert.equal(e.source.contentDigest, sha("om-historical-event-json-v1\0", f.entries[i].rawJson)); assert.deepEqual(e.source.timestamp, f.entries[i].native.timestamp); assert.equal(e.source.sequence, null); assert.equal(e.source.parentEntryId, null); assert.match(e.source.entryId, /^historical:[a-f0-9]{64}$/); });
    assert.equal(ok(await store.readSealedHistoricalEntries({ ...f.request, startOrdinal: page.nextOrdinal, limit: 16, maxBytes: 2097152 })).nextOrdinal, "3");
    assert.equal(ok(await store.readSealedHistoricalEntries({ ...f.request, startOrdinal: "3", limit: 16, maxBytes: 2097152 })).entries.length, 0);
    const prep = { ...f.request, limit: 1, maxBytes: 2097152 };
    const first = nonnull(ok(await store.prepareHistoricalObserver(prep))), observation = observed("observation-0", first);
    const commit = { ...f.scoped, batchId: "observer-0", input: first, dispositions: [{ ordinal: "0", disposition: { kind: "examined" as const } }], records: [observation] };
    const saved = ok(await store.commitHistoricalObserver(commit)); assert.deepEqual(saved, { stageRevision: "1", cursor: { stage: "observer", nextOrdinal: "1", fragment: null }, recordIds: [observation.id] });
    assert.deepEqual(ok(await loadNativeBinding(addon).runtimeStore.commitHistoricalObserver(commit)), saved);
    assert.deepEqual(await store.commitHistoricalObserver({ ...commit, records: [{ ...observation, text: "changed" }] }), error("BATCH_CONFLICT"));
    const firstHeaders = ok(await store.readHistoricalRecordHeaders({ ...f.request, kind: "observation", cut: null, after: null, limit: 1 }));
    assert.deepEqual(firstHeaders.cut, { observerRevision: "1", reflectorRevision: "0", reflectedAfter: null });
    assert.deepEqual(ok(await store.readHistoricalRecordBody({ ...f.request, cut: firstHeaders.cut, header: firstHeaders.headers[0] })).record, observation);
    const second = nonnull(ok(await store.prepareHistoricalObserver(prep)));
    const empty = ok(await store.commitHistoricalObserver({ ...f.scoped, batchId: "observer-empty", input: second, dispositions: [{ ordinal: "1", disposition: { kind: "excluded", reason: "generated_summary" } }], records: [] }));
    assert.deepEqual(empty, { stageRevision: "2", cursor: { stage: "observer", nextOrdinal: "2", fragment: null }, recordIds: [] });
    const third = nonnull(ok(await store.prepareHistoricalObserver(prep)));
    ok(await store.commitHistoricalObserver({ ...f.scoped, batchId: "observer-2", input: third, dispositions: [{ ordinal: "2", disposition: { kind: "examined" } }], records: [observed("observation-2", third)] }));
    assert.equal(ok(await store.prepareHistoricalObserver(prep)), null);
    assert.deepEqual(ok(await store.readHistoricalDispositions({ ...f.request, startOrdinal: "0", limit: 16 })), [{ ordinal: "0", disposition: { kind: "examined" } }, { ordinal: "1", disposition: { kind: "excluded", reason: "generated_summary" } }, { ordinal: "2", disposition: { kind: "examined" } }]);
    const oldTail = ok(await store.readHistoricalRecordHeaders({ ...f.request, kind: "observation", cut: firstHeaders.cut, after: firstHeaders.next, limit: 1 })); assert.deepEqual(oldTail.headers, []); assert.equal(oldTail.next, null);
    const current = ok(await store.readHistoricalRecordHeaders({ ...f.request, kind: "observation", cut: null, after: null, limit: 1 }));
    const tail = ok(await store.readHistoricalRecordHeaders({ ...f.request, kind: "observation", cut: current.cut, after: current.next, limit: 1 })); assert.equal(tail.headers[0].id, "observation-2");
    const rp = { ...f.request, limit: 1, maxBytes: 2097152 }, ri = nonnull(ok(await store.prepareHistoricalReflector(rp)));
    const reflectCommit = { ...f.scoped, batchId: "reflector-0", input: ri, records: [reflected("reflection", ri)] }, reflectedResult = ok(await store.commitHistoricalReflector(reflectCommit));
    assert.deepEqual(ok(await store.commitHistoricalReflector(reflectCommit)), reflectedResult);
    assert.deepEqual(await store.commitHistoricalReflector({ ...reflectCommit, records: [] }), error("BATCH_CONFLICT"));
    const ri2 = nonnull(ok(await store.prepareHistoricalReflector(rp))); assert.equal(ri2.observations[0].record.id, "observation-2");
    const clean = ok(await store.commitHistoricalReflector({ ...f.scoped, batchId: "reflector-empty", input: ri2, records: [] })); assert.deepEqual(clean.recordIds, []); assert.equal(clean.stageRevision, "2");
    assert.equal(ok(await store.prepareHistoricalReflector(rp)), null);
    const reflectionHeaders = ok(await store.readHistoricalRecordHeaders({ ...f.request, kind: "reflection", cut: null, after: null, limit: 64 }));
    assert.equal(reflectionHeaders.headers.length, 1); assert.equal(ok(await store.readHistoricalRecordBody({ ...f.request, cut: reflectionHeaders.cut, header: reflectionHeaders.headers[0] })).record.id, "reflection");
    assert.equal(ok(await store.readHistoricalStageProgress({ ...f.request, stage: "observer" })).revision, "3");
    assert.equal(ok(await store.readHistoricalStageProgress({ ...f.request, stage: "reflector" })).revision, "2");
    const final = ok(await store.readHistoricalRecordHeaders({ ...f.request, kind: "observation", cut: null, after: null, limit: 64 })); assert.ok(final.headers.every(h => h.reflected));
    assert.deepEqual(ok(await store.readHistoricalRecordBody({ ...f.request, cut: firstHeaders.cut, header: firstHeaders.headers[0] })).record, observation, "old unreflected cut remains stable");
    assert.deepEqual(await store.readHistoricalRecordBody({ ...f.request, cut: final.cut, header: firstHeaders.headers[0] }), error("INVALID_REQUEST"), "TS refuses cut/header inconsistency before native");
    assert.deepEqual(ok(await store.readProjectionState(f.scoped)), projection);
    assert.equal(ok(await store.page({ ...f.scoped, afterRevision: "0", upperRevision: null, limit: 64, maxBytes: 8388608 })).targets.length, 1);
    assert.equal(ok(await store.readRecordHeader({ ...f.scoped, recordId: observation.id, upperRevision: null, maxBytes: 1048576 })).header, null);
    assert.equal(ok(await store.readSourceBinding({ ...f.scoped, sourceId: first.entries[0].source.entryId })), null);
    const db = new DatabaseSync(f.databasePath), tables = ["historical_imports", "historical_entries", "historical_progress", "historical_dispositions", "historical_records"];
    const snapshot = () => tables.map(t => db.prepare(`SELECT * FROM ${t}`).all()), retained = snapshot();
    assert.equal((await store.resetLocator({ databasePath: f.databasePath, locator: f.acquire.locator })).status, "ok"); assert.deepEqual(snapshot(), retained); db.close();
    const reopen = spawnSync(process.execPath, ["--conditions=development", "--input-type=module", "-e", `import assert from 'node:assert/strict'; import {loadNativeBinding} from ${JSON.stringify(fileURLToPath(new URL("./bridge.ts", import.meta.url)))}; const r=await loadNativeBinding(${JSON.stringify(addon)}).runtimeStore.readHistoricalImportStatus(${JSON.stringify({ ...f.scoped, importId: "history" })}); assert.equal(r.status,'ok'); assert.equal(r.result.sealed,true);`], { encoding: "utf8", timeout: 15000 }); assert.equal(reopen.status, 0, reopen.stderr);
    ok(await store.retire(f.scoped)); assert.deepEqual(await store.readHistoricalImportStatus({ ...f.scoped, importId: "history" }), error("RETIRED_SCOPE"));
    const retired = new DatabaseSync(f.databasePath); for (const t of tables) assert.equal(retired.prepare(`SELECT count(*) AS n FROM ${t}`).get().n, 0); retired.close();
  } finally { f.clean(); }
});

test("actual raw transport rejects malformed/duplicate/unknown commands and nested scopes without implicit acquisition", async () => {
  const f = await fixture(1);
  try {
    const command = { operation: "begin_historical_import", scope: f.scoped.scope, descriptor: f.descriptor }, wire = { wireVersion: 3, databasePath: f.databasePath, command };
    for (const input of ["{", '{"wireVersion":3,"wireVersion":3}', JSON.stringify(wire).replace('"operation":"begin_historical_import"', '"operation":"begin_historical_import","operation":"begin_historical_import"'), JSON.stringify({ ...wire, command: { ...command, operation: "unknown" } }), JSON.stringify({ ...wire, extra: true }), JSON.stringify({ ...wire, command: { ...command, extra: true } }), JSON.stringify({ ...wire, command: { ...command, descriptor: { ...f.descriptor, expectedEventCount: "01" } } })]) assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(input)), error("INVALID_REQUEST"));
    const before = readFileSync(f.databasePath);
    for (const key of Object.keys(f.scoped.scope)) {
      const descriptor = { ...f.descriptor, scope: { ...f.scoped.scope, [key]: "foreign" } };
      assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({ ...wire, command: { ...command, descriptor } }))), error("INVALID_REQUEST"));
      assert.deepEqual(readFileSync(f.databasePath), before);
    }
    const absent = { ...f.scoped.scope, nativeGeneration: "unacquired" };
    assert.deepEqual(await store.beginHistoricalImport({ ...f.scoped, scope: absent, descriptor: { ...f.descriptor, scope: absent } }), error("SCOPE_NOT_FOUND"));
    assert.deepEqual(readFileSync(f.databasePath), before);
    ok(await store.beginHistoricalImport(f.request));
    for (const native of [{ entryId: "entry", timestamp: { kind: "unknown" } }, { ...f.entries[0].native, timestamp: { kind: "unix_millis", value: 9007199254740993 } }, { ...f.entries[0].native, timestamp: { kind: "unix_millis", value: "-0" } }]) {
      assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({ ...wire, command: { operation: "append_historical_entries", scope: f.scoped.scope, descriptor: f.descriptor, startOrdinal: "0", entries: [{ rawJson: "{}", native }] } }))), error("INVALID_REQUEST"));
    }
    const malformedRaw = { ...f.entries[0], rawJson: '{"broken":' };
    assert.deepEqual(await store.appendHistoricalEntries({ ...f.request, startOrdinal: "0", entries: [malformedRaw] }), error("INVALID_REQUEST"));
    assert.equal(nonnull(ok(await store.readHistoricalImportStatus({ ...f.scoped, importId: "history" }))).storedEventCount, "0");
    await seal(f);
    const prepared = nonnull(ok(await store.prepareHistoricalObserver({ ...f.request, limit: 16, maxBytes: 2097152 })));
    const commit = { operation: "commit_historical_observer", scope: f.scoped.scope, batchId: "batch", input: prepared, dispositions: [{ ordinal: "0", disposition: { kind: "examined" } }], records: [] };
    const wireCommit = JSON.stringify({ ...wire, command: commit });
    assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(wireCommit.replace('"parentEntryId":null,', ''))), error("INVALID_REQUEST"));
    assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(wireCommit.replace('"startOrdinal":"0"', '"startOrdinal":"0","startOrdinal":"0"'))), error("INVALID_REQUEST"));
    const missingCut = { operation: "read_historical_record_headers", scope: f.scoped.scope, descriptor: f.descriptor, kind: "observation", after: null, limit: 64 };
    assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({ ...wire, command: missingCut }))), error("INVALID_REQUEST"));
  } finally { f.clean(); }
});

test("record-bound reads do not hydrate raw historical sources; explicit source reads detect raw-only corruption", async () => {
  const f = await fixture(1);
  try {
    await seal(f);
    const input = nonnull(ok(await store.prepareHistoricalObserver({ ...f.request, limit: 16, maxBytes: 2097152 })));
    ok(await store.commitHistoricalObserver({ ...f.scoped, batchId: "observer", input, dispositions: [{ ordinal: "0", disposition: { kind: "examined" } }], records: [observed("observation", input)] }));
    const hs = ok(await store.readHistoricalRecordHeaders({ ...f.request, kind: "observation", cut: null, after: null, limit: 64 })), request = { ...f.request, cut: hs.cut, header: hs.headers[0] }, body = ok(await store.readHistoricalRecordBody(request));
    const db = new DatabaseSync(f.databasePath); db.exec("UPDATE historical_entries SET raw_json='{}'"); db.close();
    assert.deepEqual(ok(await store.readHistoricalRecordBody(request)), body);
    assert.equal(nonnull(ok(await store.prepareHistoricalReflector({ ...f.request, limit: 64, maxBytes: 2097152 }))).observations[0].record.id, "observation");
    assert.deepEqual(await store.readSealedHistoricalEntries({ ...f.request, startOrdinal: "0", limit: 16, maxBytes: 2097152 }), error("INVALID_STORED_DATA"));
    const malformed = { ...body, record: { ...body.record, text: "altered" } };
    const transport = createRuntimeStore(() => JSON.stringify({ wireVersion: 3, status: "ok", operation: "read_historical_record_body", scope: f.scoped.scope, result: malformed }));
    assert.deepEqual(await transport.readHistoricalRecordBody(request), error("INVALID_REPLY"));
  } finally { f.clean(); }
});

test("metadata-first addon reads are finite, exact, read-only and independent of Observer progress", async () => {
  const f = await fixture();
  try {
    assert.deepEqual(await store.readHistoricalSourceHeaders({ ...f.request, startOrdinal: "0", limit: 16, maxBytes: 2097152 }), error("READ_BINDING_MISMATCH"));
    ok(await store.beginHistoricalImport(f.request));
    assert.deepEqual(await store.readHistoricalSourceHeaders({ ...f.request, startOrdinal: "0", limit: 16, maxBytes: 2097152 }), error("INVALID_REQUEST"));
    await seal(f);
    const ordinary = ok(await store.readProjectionState(f.scoped)), progress = ok(await store.readHistoricalStageProgress({ ...f.request, stage: "observer" }));
    const budget = Buffer.byteLength(f.entries[0].rawJson), request = { ...f.request, startOrdinal: "0", limit: 16, maxBytes: budget };
    const page = ok(await store.readHistoricalSourceHeaders(request));
    assert.equal(page.headers.length, 1); assert.equal(page.nextOrdinal, "1");
    assert.equal(page.headers[0].encodedBytes, String(budget)); assert.deepEqual(page.headers[0].native, f.entries[0].native);
    assert.equal("rawJson" in page.headers[0], false);
    assert.deepEqual(await store.readHistoricalSourceHeaders({ ...request, maxBytes: budget - 1 }), error("TOO_LARGE"));
    const bound = { ...f.request, headers: page.headers, maxBytes: budget }, body = ok(await store.readHistoricalEntriesBound(bound));
    assert.equal(body.entries[0].rawJson, f.entries[0].rawJson); assert.equal(body.nextOrdinal, "1");
    assert.deepEqual(ok(await loadNativeBinding(addon).runtimeStore.readHistoricalEntriesBound(bound)), body);
    assert.deepEqual(ok(await store.readProjectionState(f.scoped)), ordinary);
    assert.deepEqual(ok(await store.readHistoricalStageProgress({ ...f.request, stage: "observer" })), progress);
    const second = ok(await store.readHistoricalSourceHeaders({ ...request, startOrdinal: "1", limit: 1, maxBytes: 2097152 })); assert.equal(second.nextOrdinal, "2");
    const third = ok(await store.readHistoricalSourceHeaders({ ...request, startOrdinal: "2" })); assert.equal(third.nextOrdinal, "3");
    assert.deepEqual(ok(await store.readHistoricalSourceHeaders({ ...request, startOrdinal: "3" })).headers, []);
    // Construct the existing Observer input from the captured progress and exact selected bodies.
    const input: HistoricalObserverInput = { descriptor: f.descriptor, expectedStageRevision: progress.revision, startOrdinal: page.headers[0].ordinal, endOrdinal: body.nextOrdinal, entries: body.entries, limit: page.headers.length, maxBytes: budget };
    const commit = { ...f.scoped, batchId: "selected", input, dispositions: [{ ordinal: "0", disposition: { kind: "examined" as const } }], records: [] };
    ok(await store.commitHistoricalObserver(commit));
    assert.deepEqual(ok(await store.readHistoricalSourceHeaders(request)), page); assert.deepEqual(ok(await store.readHistoricalEntriesBound(bound)), body);
    assert.deepEqual(await store.commitHistoricalObserver({ ...commit, batchId: "stale" }), error("STALE_PROGRESS"));
    assert.equal((await store.resetLocator({ databasePath: f.databasePath, locator: f.acquire.locator })).status, "ok");
    assert.deepEqual(ok(await store.readHistoricalEntriesBound(bound)), body);
    const reopen = spawnSync(process.execPath, ["--conditions=development", "--input-type=module", "-e", `import assert from 'node:assert/strict'; import {loadNativeBinding} from ${JSON.stringify(fileURLToPath(new URL("./bridge.ts", import.meta.url)))}; const r=await loadNativeBinding(${JSON.stringify(addon)}).runtimeStore.readHistoricalEntriesBound(${JSON.stringify(bound)}); assert.equal(r.status,'ok'); assert.equal(r.result.entries[0].rawJson,${JSON.stringify(f.entries[0].rawJson)});`], { encoding: "utf8", timeout: 15000 }); assert.equal(reopen.status, 0, reopen.stderr);
    ok(await store.retire(f.scoped));
    assert.deepEqual(await store.readHistoricalSourceHeaders(request), error("RETIRED_SCOPE")); assert.deepEqual(await store.readHistoricalEntriesBound(bound), error("RETIRED_SCOPE"));
  } finally { f.clean(); }
});

test("actual bound source reads check all headers before raw hydration and never read payload lookahead", async () => {
  const f = await fixture();
  try {
    await seal(f);
    const request = { ...f.request, startOrdinal: "0", limit: 16, maxBytes: 2097152 }, page = ok(await store.readHistoricalSourceHeaders(request));
    const db = new DatabaseSync(f.databasePath);
    db.prepare("UPDATE historical_entries SET raw_json=? WHERE ordinal=0").run("x".repeat(Buffer.byteLength(f.entries[0].rawJson)));
    assert.deepEqual(ok(await store.readHistoricalSourceHeaders(request)), page, "same-byte raw corruption is invisible to metadata");
    const bound = { ...f.request, headers: page.headers.slice(0, 2), maxBytes: 2097152 };
    const changed = bound.headers.map((h, i) => i === 1 ? { ...h, native: { ...h.native, entryId: "mutated" } } : h);
    const command = { operation: "read_historical_entries_bound", scope: f.scoped.scope, descriptor: f.descriptor, headers: changed, maxBytes: 2097152 }, wire = { wireVersion: 3, databasePath: f.databasePath, command };
    assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify(wire))), error("READ_BINDING_MISMATCH"), "later header mismatch precedes earlier body corruption");
    assert.deepEqual(await store.readHistoricalEntriesBound(bound), error("INVALID_STORED_DATA"));
    const later = ok(await store.readHistoricalEntriesBound({ ...f.request, headers: page.headers.slice(1, 2), maxBytes: 2097152 })); assert.equal(later.entries[0].rawJson, f.entries[1].rawJson);
    db.prepare("UPDATE historical_entries SET raw_json=? WHERE ordinal=0").run(f.entries[0].rawJson);
    db.prepare("UPDATE historical_entries SET raw_json=? WHERE ordinal=1").run("x".repeat(Buffer.byteLength(f.entries[1].rawJson)));
    const first = { ...f.request, headers: page.headers.slice(0, 1), maxBytes: 2097152 };
    assert.equal(ok(await store.readHistoricalEntriesBound(first)).entries[0].rawJson, f.entries[0].rawJson);
    assert.equal(ok(await store.readHistoricalSourceHeaders({ ...request, maxBytes: Buffer.byteLength(f.entries[0].rawJson) })).nextOrdinal, "1");
    for (const malformed of [JSON.stringify(wire).replace('"maxBytes":2097152', '"maxBytes":2097152,"maxBytes":2097152'), JSON.stringify({ ...wire, command: { ...command, extra: true } }), JSON.stringify(wire).replace('"parentEntryId":null,', ''), JSON.stringify({ ...wire, command: { ...command, descriptor: { ...f.descriptor, scope: { ...f.scoped.scope, pluginScopeEpoch: "foreign" } } } })]) assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(malformed)), error("INVALID_REQUEST"));
    db.exec("DELETE FROM historical_entries WHERE ordinal=1");
    assert.deepEqual(await store.readHistoricalEntriesBound(bound), error("READ_BINDING_MISMATCH")); db.close();
  } finally { f.clean(); }
});

test("empty sealed snapshots retain no-input nulls and explicit zero progress", async () => {
  const f = await fixture(0);
  try {
    await seal(f);
    for (const stage of ["observer", "reflector"] as const) {
      const progress = ok(await store.readHistoricalStageProgress({ ...f.request, stage })); assert.equal(progress.revision, "0"); assert.equal(progress.lastResult, null);
    }
    assert.equal(ok(await store.prepareHistoricalObserver({ ...f.request, limit: 16, maxBytes: 2097152 })), null);
    assert.deepEqual(ok(await store.readHistoricalSourceHeaders({ ...f.request, startOrdinal: "0", limit: 16, maxBytes: 2097152 })).headers, []);
    assert.equal(ok(await store.prepareHistoricalReflector({ ...f.request, limit: 64, maxBytes: 2097152 })), null);
    assert.deepEqual(ok(await store.readHistoricalRecordHeaders({ ...f.request, kind: "observation", cut: null, after: null, limit: 64 })).headers, []);
  } finally { f.clean(); }
});
