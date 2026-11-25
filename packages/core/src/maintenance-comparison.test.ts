import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "./bridge.ts";
import { compareMaintenance } from "./maintenance-comparison.ts";
import type { CompareMaintenanceResult, MaintenanceComparisonInput, MemoryPressureSummary } from "./maintenance-comparison.ts";
import type { CapturedMemoryInput, CurrentMemoryRendering } from "./memory-view.ts";
import { coreRecordPayload } from "./memory-record-wire.ts";
import { coreJson, coreProposal, coreSnapshot, maintenanceProposalDigest, snapshotDigest } from "./membership-store-wire.ts";
import { coreHeader } from "./exact-record-wire.ts";
import { coreRecord } from "./memory-record-wire.ts";
import type { ActiveMemorySnapshot, BoundRecord, MaintenanceKind, MaintenanceProposal, MemoryRecord, RecordMembership, RuntimeResult, RuntimeScope } from "./runtime-store.ts";
const addonPath = fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url));
const raw = createRequire(import.meta.url)(addonPath) as { prepareMemoryView(r: unknown): Promise<string>; runtimeStoreCommand(r: string): Promise<string> };
const binding = loadNativeBinding(addonPath), store = binding.runtimeStore;
const scope: RuntimeScope = { hostNamespace: "host", persistenceDomain: "domain", agentId: "agent", nativeStoreId: "store", sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: null, pluginScopeEpoch: "epoch" };
const error = (code: string) => ({ wireVersion: 1, status: "error", code });
function ok<T>(r: RuntimeResult<T>): T { assert.equal(r.status, "ok", JSON.stringify(r)); if (r.status !== "ok") throw Error(); return r.result; }
function compared(r: CompareMaintenanceResult) { assert.equal(r.status, "compared", JSON.stringify(r)); if (r.status !== "compared") throw Error(); return r.result; }
function summary(r: CurrentMemoryRendering): MemoryPressureSummary { const { textSha256, emittedBytes, estimatedTokens, selectedIds } = r; return { textSha256, emittedBytes, estimatedTokens, selectedIds }; }
async function rendered(c: CapturedMemoryInput) { const r = await binding.renderCurrentMemory(c); assert.equal(r.status, "rendered"); if (r.status !== "rendered") throw Error(); return r.result; }
function empty(): CapturedMemoryInput { return { snapshot: { scope: { ...scope }, processingStart: "0", cut: "9223372036854775807", viewVersion: "9007199254740993", active: [] }, bodies: [] }; }
function record(id: string, text: string, reflection = false): MemoryRecord {
  return { id, text, metadata: { sourceTime: { kind: "unix_millis", value: "9007199254740993" }, eventTime: { kind: "unix_millis", value: "-9223372036854775808" }, importance: "high", proposedClassification: { kind: "not_configured" }, admittedClassification: { kind: "not_configured" }, policyRevision: null, explanation: null }, derivation: reflection ? { kind: "reflection", observationIds: ["o1"] } : { kind: "observation", sources: [{ entryId: "source", contentDigest: "digest", parentEntryId: null, sequence: "18446744073709551615", timestamp: { kind: "unknown" } }] } };
}
function add(c: CapturedMemoryInput, id: string, value: string, source: string, created: string, reflection = false) {
  const r = record(id, value, reflection), header = { scope: { ...c.snapshot.scope }, id, kind: reflection ? "reflection" as const : "observation" as const, createdRevision: created, appendOrdinal: "0", admittedClassification: r.metadata.admittedClassification, payloadDigest: `om-record-payload-v1-sha256:${createHash("sha256").update("om-record-payload-v1\0").update(coreRecordPayload(r)).digest("hex")}` };
  const position = { segment: "1", item: source, message: "0", fragment: "0" };
  (c.snapshot.active as any[]).push({ header, birthWindow: "0", bounds: { start: position, end: position }, origin: reflection ? "reflector" : "observer" });
  (c.bodies as BoundRecord[]).push({ header: structuredClone(header), record: r });
}
function mixed(): CapturedMemoryInput { const c = empty(); add(c, "o1", '雪\\\"\n'.repeat(60), "10", "9007199254740993"); add(c, "o2", "second", "2", "9007199254740994"); add(c, "r1", "reflect", "3", "9007199254740995", true); add(c, "r2", "reflect2", "10", "9007199254740996", true); return c; }
function proposal(c: CapturedMemoryInput, kind: MaintenanceKind = "observation", ids: readonly string[] = []): MaintenanceProposal {
  return { snapshot: c.snapshot, attempt: { scope: c.snapshot.scope, processingStart: c.snapshot.processingStart, kind, id: "attempt", revision: "1", triggerDigest: "b".repeat(64), snapshotDigest: snapshotDigest(c.snapshot), viewVersion: c.snapshot.viewVersion, cut: c.snapshot.cut }, batchId: "batch", fullyRead: ids.map(id => ({ record: c.snapshot.active.find(p => p.header.id === id)!, state: "active", event: null })), additions: [], changes: [] };
}
function request(c = mixed(), p = proposal(c), targetTokens = "1"): MaintenanceComparisonInput { return { ...c, proposal: p, supportBodies: p.fullyRead.map(m => c.bodies.find(b => b.header.id === m.record.header.id)!), targetTokens }; }
function wire(c: MaintenanceComparisonInput) { return { wireVersion: 1, operation: "compare_maintenance", scope: c.snapshot.scope, ...c }; }
function consolidate(c: CapturedMemoryInput, kind: MaintenanceKind, remove = false, size = 1): MaintenanceComparisonInput {
  const ids = kind === "observation" ? ["o1", "o2"] : ["r1", "r2"], p = proposal(c, kind, ids);
  const additions = ["pending-z", "pending-a"].map(id => ({ ...record(id, "x".repeat(size)), derivation: kind === "observation" ? { kind: "consolidated_observation" as const, observationIds: ids } : { kind: "consolidated_reflection" as const, reflectionIds: ids } }));
  return request(c, { ...p, additions, changes: remove ? ids.map(recordId => ({ recordId, action: { action: "remove", reason: "superseded", rationale: "retained", replacements: additions.map(r => r.id) } })) : [] });
}

test("actual comparison empty/no-change equality and complete mixed baseline equal strictly validated rendering; maximal counters and evidence times are lossless", async () => {
  for (const c of [empty(), mixed()]) {
    const r = compared(await binding.compareMaintenance(request(c, proposal(c), "9007199254740993")));
    assert.deepEqual(r.before, summary(await rendered(c))); assert.deepEqual(r.hypotheticalAfter, r.before);
    assert.equal(r.identity.cut, "9223372036854775807"); assert.equal(r.targetTokens, "9007199254740993");
    assert.equal(r.beforeExcess, 0); assert.equal(r.afterExcess, 0); assert.equal(r.noWorse, true);
    assert.ok(Object.isFrozen(r) && Object.isFrozen(r.before.selectedIds) && Object.isFrozen(r.identity.scope));
    assert.ok(!("text" in r.before) && !("approved" in r));
  }
  const c = mixed();
  for (const kind of ["observation", "reflection"] as const) {
    const input = consolidate(c, kind), r = compared(await binding.compareMaintenance(input));
    assert.deepEqual(r.before, summary(await rendered(c))); assert.equal(r.proposalDigest, maintenanceProposalDigest(input.proposal));
    assert.deepEqual(r.hypotheticalAfter.selectedIds, kind === "observation" ? ["o2", "o1", "pending-z", "pending-a", "r1", "r2"] : ["o2", "o1", "r1", "r2", "pending-z", "pending-a"]);
    assert.equal(r.noWorse, false);
    const under = compared(await binding.compareMaintenance({ ...input, targetTokens: "9223372036854775807" }));
    assert.equal(under.noWorse, true); assert.ok(under.hypotheticalAfter.emittedBytes > under.before.emittedBytes);
  }
  const p = proposal(c, "observation", ["o1"]), reduced = compared(await binding.compareMaintenance(request(c, { ...p, changes: [{ recordId: "o1", action: { action: "remove", reason: "low_value", rationale: "partial pressure relief", replacements: [] } }] })));
  assert.equal(reduced.noWorse, true); assert.ok(reduced.afterExcess > 0 && reduced.afterExcess < reduced.beforeExcess);
});

test("comparison captures all own data before await and rejects incomplete, foreign, malformed or incoherent support without native effects", async () => {
  const c = consolidate(mixed(), "observation"), expected = await raw.prepareMemoryView(JSON.stringify(wire(c)));
  let release!: (v: string) => void; let sent = "";
  const pending = compareMaintenance(json => { sent = json; return new Promise<string>(resolve => { release = resolve; }); }, c);
  (c.proposal.additions[0] as any).text = "mutated"; (c.supportBodies[0].record as any).text = "mutated"; (c.snapshot.scope as any).sessionId = "foreign";
  release(expected); assert.equal((await pending).status, "compared"); assert.equal(JSON.parse(sent).proposal.additions[0].text, "x");
  const good = consolidate(mixed(), "observation"); let calls = 0, touched = false;
  const bad: any[] = [null, new Proxy(good, { ownKeys() { touched = true; return []; } }), { ...good, databasePath: "/tmp/forbidden" }, { ...good, get supportBodies() { touched = true; return []; } }];
  for (const mutate of [
    (x: any) => { x.supportBodies.pop(); }, (x: any) => { x.supportBodies.push(x.supportBodies[0]); }, (x: any) => { x.supportBodies[1] = x.supportBodies[0]; },
    (x: any) => { x.supportBodies[0].header.scope.agentId = "foreign"; }, (x: any) => { x.supportBodies[0].record.text = "substitution"; },
    (x: any) => { x.proposal.snapshot.viewVersion = "0"; }, (x: any) => { x.proposal.attempt.scope.sessionId = "foreign"; },
    (x: any) => { x.proposal.additions[0].metadata.eventTime.value = "-0"; }, (x: any) => { x.proposal.additions[0].text = "\ud800"; },
    (x: any) => { x.supportBodies = [, x.supportBodies[1]]; }, (x: any) => { x.targetTokens = NaN; },
    (x: any) => { delete x.snapshot.scope.nativeGeneration; }, (x: any) => { x.proposal.fullyRead[0].state = "removed"; },
    (x: any) => { x.proposal.additions[0].metadata.explanation = Infinity; },
    (x: any) => { Object.defineProperty(x.proposal.additions[0], "text", { enumerable: true, get() { touched = true; return "x"; } }); },
  ]) { const x = structuredClone(good); mutate(x); bad.push(x); }
  for (const targetTokens of [0, "0", "-1", "+1", "01", "1.0", "9223372036854775808", null]) bad.push({ ...good, targetTokens });
  for (const x of bad) assert.deepEqual(await compareMaintenance(() => { calls++; return expected; }, x), error("INVALID_REQUEST"));
  assert.equal(calls, 0); assert.equal(touched, false);
  assert.deepEqual(await compareMaintenance(() => { throw Error("protected native failure"); }, good), error("NATIVE_FAILURE"));
  assert.deepEqual(await compareMaintenance(() => JSON.stringify(error("CANNOT_FIT")), good), error("CANNOT_FIT"));
});

test("actual raw comparison wire refuses invalid scopes, duplicate fields, numeric/coerced/nullable/Unicode inputs and bounded proposal arrays; no path is accepted", async () => {
  const c = consolidate(mixed(), "observation"), w = wire(c), call = async (x: unknown) => JSON.parse(await raw.prepareMemoryView(JSON.stringify(x)));
  assert.deepEqual(await call({ ...w, wireVersion: 2 }), error("INCOMPATIBLE_WIRE"));
  for (const targetTokens of [0, 1, "0", "-1", "01", "+1", "1.0", "9223372036854775808", null]) assert.deepEqual(await call({ ...w, targetTokens }), error("INVALID_REQUEST"));
  for (const mutate of [
    (x: any) => { x.databasePath = "/tmp/never-open.sqlite"; }, (x: any) => { x.scope.sessionKey = "foreign"; },
    (x: any) => { x.snapshot.scope.agentId = "foreign"; }, (x: any) => { x.proposal.attempt.scope.agentId = "foreign"; },
    (x: any) => { x.proposal.snapshot.scope.agentId = "foreign"; }, (x: any) => { x.supportBodies[0].header.scope.agentId = "foreign"; },
    (x: any) => { x.bodies[0].header.scope.agentId = "foreign"; }, (x: any) => { x.proposal.fullyRead[0].record.header.scope.agentId = "foreign"; },
    (x: any) => { delete x.proposal.fullyRead[0].event; }, (x: any) => { delete x.supportBodies[0].record.metadata.policyRevision; },
    (x: any) => { x.proposal.additions[0].text = "\ud800"; }, (x: any) => { x.snapshot.cut = 1; },
    (x: any) => { x.proposal.changes = Array.from({ length: 65 }, () => ({ recordId: "o1", action: { action: "restore", rationale: "reason" } })); },
    (x: any) => { x.proposal.additions = Array(65).fill(x.proposal.additions[0]); },
    (x: any) => { x.proposal.fullyRead = Array(129).fill(x.proposal.fullyRead[0]); },
    (x: any) => { x.supportBodies = Array(129).fill(x.supportBodies[0]); },
  ]) { const x = structuredClone(w); mutate(x); assert.deepEqual(await call(x), error("INVALID_REQUEST")); }
  const json = JSON.stringify(w);
  for (const x of [json.replace('"targetTokens":"1"', '"targetTokens":"1","targetTokens":"1"'), json.replace('"wireVersion":1', '"wireVersion":1,"wire\\u0056ersion":1'), json.replace('"batchId":"batch"', '"batchId":"batch","batchId":"batch"')]) assert.deepEqual(JSON.parse(await raw.prepareMemoryView(x)), error("INVALID_REQUEST"));
  for (const x of [null, 4, {}, []]) assert.throws(() => raw.prepareMemoryView(x), /^Error: INVALID_REQUEST$/);
  assert.throws(() => raw.prepareMemoryView("x".repeat(12 * 1024 * 1024 + 1)), /^Error: CANNOT_FIT$/);
  // Shared ProposalIn bounded parsing also protects the existing store command before opening.
  for (const field of ["fullyRead", "additions", "changes"] as const) {
    const p = structuredClone(c.proposal) as any;
    p[field] = field === "fullyRead" ? Array(129).fill(p.fullyRead[0]) : field === "additions" ? Array(65).fill(p.additions[0]) : Array.from({ length: 65 }, () => ({ recordId: "o1", action: { action: "restore", rationale: "reason" } }));
    assert.deepEqual(JSON.parse(await raw.runtimeStoreCommand(JSON.stringify({ wireVersion: 2, databasePath: "/nonexistent/never-open.sqlite", command: { operation: "publish_maintenance", scope: c.snapshot.scope, proposal: p } }))), { wireVersion: 3, status: "error", code: "INVALID_REQUEST" });
  }
});

test("comparison withholds forged correlations, inventory/order, versions, counters, hashes, arithmetic and unequal no-change summaries", async () => {
  const c = consolidate(mixed(), "observation"), expected = JSON.parse(await raw.prepareMemoryView(JSON.stringify(wire(c)))); assert.equal(expected.status, "compared");
  for (const mutate of [
    (r: any) => { r.wireVersion = 2; }, (r: any) => { r.status = "rendered"; }, (r: any) => { r.extra = true; }, (r: any) => { r.result.approved = true; },
    (r: any) => { r.result.identity.scope.sessionId = "foreign"; }, (r: any) => { r.result.identity.cut = "1"; }, (r: any) => { r.result.identity.snapshotDigest = "0".repeat(64); },
    (r: any) => { r.result.proposalDigest = "0".repeat(64); }, (r: any) => { r.result.targetTokens = "2"; }, (r: any) => { r.result.targetTokens = 1; },
    (r: any) => { r.result.rendererVersion = "other"; }, (r: any) => { r.result.estimatorVersion = "other"; },
    ...["before", "hypotheticalAfter"].flatMap(k => [
      (r: any) => { r.result[k].selectedIds.pop(); }, (r: any) => { r.result[k].selectedIds.push("extra"); }, (r: any) => { r.result[k].selectedIds.reverse(); },
      (r: any) => { r.result[k].textSha256 = "A".repeat(64); }, (r: any) => { r.result[k].textSha256 = "a".repeat(63); },
      (r: any) => { r.result[k].emittedBytes = -1; }, (r: any) => { r.result[k].emittedBytes = 8388609; }, (r: any) => { r.result[k].emittedBytes = 0.5; },
      (r: any) => { r.result[k].estimatedTokens++; }, (r: any) => { r.result[k].estimatedTokens = 2097153; },
    ]),
    (r: any) => { const ids = r.result.hypotheticalAfter.selectedIds; [ids[2], ids[3]] = [ids[3], ids[2]]; },
    (r: any) => { r.result.beforeExcess++; }, (r: any) => { r.result.afterExcess = -1; }, (r: any) => { r.result.noWorse = !r.result.noWorse; },
  ]) { const r = structuredClone(expected); mutate(r); assert.deepEqual(await compareMaintenance(() => JSON.stringify(r), c), error("INVALID_REPLY")); }
  const unchanged = request(mixed()), reply = JSON.parse(await raw.prepareMemoryView(JSON.stringify(wire(unchanged)))); reply.result.hypotheticalAfter.textSha256 = "0".repeat(64);
  assert.deepEqual(await compareMaintenance(() => JSON.stringify(reply), unchanged), error("INVALID_REPLY"));
  for (const reply of ["{}", JSON.stringify(error("INVALID_REPLY")), JSON.stringify(error("CAPACITY")), "x".repeat(12 * 1024 * 1024 + 1)]) assert.deepEqual(await compareMaintenance(() => reply, c), error("INVALID_REPLY"));
});

test("comparison counts the exact repeated core tuple incrementally; core and wire output exhaustion return whole refusals", async () => {
  const c = empty(); for (let i = 0; i < 12; i++) add(c, `e${i}`, "\u0001".repeat(65536), "1", String(i + 2));
  // Complete baseline alone fits. Repeated fully-read supports push the tuple over 8MiB.
  assert.equal((await binding.selectMemoryOrientation({ ...c, maxRecords: 0, maxTextBytes: 0 })).status, "orientation");
  const input = request(c, proposal(c, "observation", c.snapshot.active.map(p => p.header.id)));
  const body = (b: BoundRecord) => ({ header: coreHeader(b.header), record: coreRecord(b.record) });
  assert.ok(Buffer.byteLength(`[${coreJson({ snapshot: coreSnapshot(c.snapshot), bodies: c.bodies.map(body) })},${coreJson(coreProposal(input.proposal))},${coreJson(input.supportBodies.map(body))},1]`) > 8 * 1024 * 1024);
  let calls = 0; assert.deepEqual(await compareMaintenance(() => { calls++; return "{}"; }, input), error("CANNOT_FIT")); assert.equal(calls, 0);
  assert.deepEqual(JSON.parse(await raw.prepareMemoryView(JSON.stringify(wire(input)))), error("CANNOT_FIT"));
  for (let i = 12; i < 19; i++) add(c, `e${i}`, "\u0001".repeat(65536), "1", String(i + 2));
  assert.deepEqual(await binding.compareMaintenance(request(c)), error("CANNOT_FIT"));
});

test("typed loader preserves the captured native receiver for comparison", async () => {
  const dir = mkdtempSync(join(tmpdir(), "om-compare-receiver-"));
  try {
    const path = join(dir, "receiver.cjs");
    writeFileSync(path, `const addon = module.exports = { prepareInstalledMaintenanceCandidate(){},prepareInstalledReflectorCandidate(){}, historicalFragmentCommand(){}, prepareMemoryView(json) { if (this !== addon || JSON.parse(json).operation !== 'compare_maintenance') throw Error('receiver'); return '${JSON.stringify(error("CANNOT_FIT"))}'; }, runtimeStoreCommand(){}, prepareStageCandidate(){}, prepareSourceFields(){}, inspectJson(){}, readAdmission(){}, createRecorder(){}, createWorkCoordinator(){}, getBindingInfo: () => (${JSON.stringify(binding.getBindingInfo())}) };`);
    assert.deepEqual(await loadNativeBinding(path).compareMaintenance(request(empty())), error("CANNOT_FIT"));
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test("real managed consolidation/removal then reset/restoration match fresh rendering, retain ties/escaping and leave durable state unchanged during comparisons", async () => {
  const dir = mkdtempSync(join(tmpdir(), "om-compare-store-")), databasePath = join(dir, "memory.sqlite"), locator = { hostNamespace: "host", agentId: "agent", nativeStoreId: "store", sessionKey: "key", sessionId: "session" };
  try {
    const acquired = await store.acquire({ databasePath, locator, nativeGeneration: null }); assert.equal(acquired.status, "ok"); if (acquired.status !== "ok") throw Error();
    const s = acquired.scope, scoped = { databasePath, scope: s }, anchor = { agentId: s.agentId, nativeStoreId: s.nativeStoreId, sessionKey: s.sessionKey, sessionId: s.sessionId, nativeGeneration: null, entryId: "entry", sequence: null, effectiveParentId: null, messagePosition: null, idempotencyKey: null }, messagesJson = '[{"role":"user","content":"evidence"}]';
    ok(await store.capture({ ...scoped, captureFormat: "delivered-messages-json-v1", messagesJson, target: { advancementId: "capture", owner: { engineId: "engine", pluginId: null }, admission: { anchor, logicalTurnId: "turn", role: "user" }, terminal: anchor, deliveredMessagesDigest: { scheme: "delivered-messages-json-v1-sha256", value: createHash("sha256").update("om-delivered-messages-json-v1\0").update(messagesJson).digest("hex") } } }));
    const oi = ok(await store.prepareObserver({ ...scoped, processingStart: "0", maxBytes: 8388608 })); assert.ok(oi);
    const observations = ["o1", "o2"].map(id => ({ ...record(id, '原\\\"\n'.repeat(100)), derivation: { kind: "observation" as const, sources: [oi.messages[0].binding.source] } }));
    ok(await store.commitObserver({ ...scoped, batchId: "observed", input: oi, records: observations }));
    async function captured(window: string): Promise<CapturedMemoryInput> { const snapshot = ok(await store.readActiveMemorySnapshot({ ...scoped, processingStart: window })); const bodies = []; for (const p of snapshot.active) { const b = ok(await store.readRecordBound({ ...scoped, header: p.header, upperRevision: snapshot.cut, maxBytes: 2097152 })); assert.ok(b); bodies.push(b); } return { snapshot, bodies }; }
    async function proposed(c: CapturedMemoryInput, tag: string, kind: MaintenanceKind, ids: readonly string[]) {
      const attempt = ok(await store.beginMaintenance({ ...scoped, snapshot: c.snapshot, kind, attemptId: tag, identity: { pressure: "100", target: "50", renderer: "test", estimator: "test", policy: "test", operatorRetry: tag } }));
      const headers = []; for (const recordId of ids) { const h = ok(await store.readRecordHeader({ ...scoped, recordId, upperRevision: c.snapshot.cut, maxBytes: 1048576 })).header; assert.ok(h); headers.push(h); }
      const fullyRead = ok(await store.readMemberships({ ...scoped, processingStart: c.snapshot.processingStart, cut: c.snapshot.cut, headers }));
      const supportBodies = []; for (const h of headers) { const b = ok(await store.readRecordBound({ ...scoped, header: h, upperRevision: c.snapshot.cut, maxBytes: 2097152 })); assert.ok(b); supportBodies.push(b); }
      return { attempt, snapshot: c.snapshot, batchId: tag, fullyRead, additions: [], changes: [], supportBodies };
    }
    const initial = await captured("0"), unexamined = await proposed(initial, "unexamined", "observation", ["o1"]);
    const { supportBodies: unexaminedBodies, ...base } = unexamined;
    const unexaminedProposal: MaintenanceProposal = { ...base, changes: [{ recordId: "o1", action: { action: "remove", reason: "low_value", rationale: "pressure is not authority", replacements: [] } }] };
    assert.equal(compared(await binding.compareMaintenance({ ...initial, proposal: unexaminedProposal, supportBodies: unexaminedBodies, targetTokens: "1" })).noWorse, true);
    assert.deepEqual(await store.publishMaintenance({ ...scoped, proposal: unexaminedProposal }), { wireVersion: 3, status: "error", code: "UNEXAMINED_OBSERVATION" });
    const ri = ok(await store.prepareReflector({ ...scoped, processingStart: "0", limit: 64, maxBytes: 2097152 })); assert.ok(ri);
    ok(await store.commitReflector({ ...scoped, batchId: "reflected", input: ri, records: ["r1", "r2"].map(id => ({ ...record(id, "reflection"), derivation: { kind: "reflection" as const, observationIds: ["o1", "o2"] } })) }));
    for (const kind of ["observation", "reflection"] as const) {
      const current = await captured("0"), ids = kind === "observation" ? ["o1", "o2"] : ["r1", "r2"];
      const { supportBodies, ...p } = await proposed(current, `consolidate-${kind}`, kind, ids);
      const addition: MemoryRecord = { ...record(`c-${kind}`, 'compact 雪\\\"\n'), derivation: kind === "observation" ? { kind: "consolidated_observation", observationIds: ids } : { kind: "consolidated_reflection", reflectionIds: ids } };
      // Remove only the first parent. The second committed parent must precede
      // the pending addition at their identical source-end coordinate.
      const proposal: MaintenanceProposal = { ...p, additions: [addition], changes: [{ recordId: ids[0], action: { action: "remove", reason: "superseded", rationale: "representative retained", replacements: [addition.id] } }] };
      const state = () => Promise.all([store.readActiveMemorySnapshot({ ...scoped, processingStart: "0" }), store.readCheckpoint(scoped), store.readStageProgress({ ...scoped, processingStart: "0", stage: "observer" }), store.readStageProgress({ ...scoped, processingStart: "0", stage: "reflector" }), store.readMaintenanceProgress({ ...scoped, processingStart: "0", kind }), store.readMemberships({ ...scoped, processingStart: "0", cut: current.snapshot.cut, headers: current.snapshot.active.map(p => p.header) })]);
      const before = await state(), comparison = compared(await binding.compareMaintenance({ ...current, proposal, supportBodies, targetTokens: "1" })); assert.deepEqual(await state(), before);
      assert.deepEqual(comparison.before, summary(await rendered(current)));
      ok(await store.publishMaintenance({ ...scoped, proposal }));
      const after = await captured("0"); assert.deepEqual(comparison.hypotheticalAfter, summary(await rendered(after)));
      const ordered = comparison.hypotheticalAfter.selectedIds; assert.ok(ordered.indexOf(ids[1]) < ordered.indexOf(addition.id));
    }
    const prior = await captured("0"); assert.equal((await store.resetLocator({ databasePath, locator })).status, "ok"); const window = ok(await store.readCheckpoint(scoped)).start;
    for (const kind of ["observation", "reflection"] as const) {
      const current = await captured(window), ids = kind === "observation" ? ["o1", "c-observation"] : ["r1", "c-reflection"];
      const { supportBodies, ...p } = await proposed(current, `restore-${kind}`, kind, ids);
      const proposal: MaintenanceProposal = { ...p, changes: ids.map(recordId => ({ recordId, action: { action: "restore", rationale: "retained pre-reset evidence" } })) };
      const before = await Promise.all([store.readCheckpoint(scoped), store.readActiveMemorySnapshot({ ...scoped, processingStart: window }), store.readMaintenanceProgress({ ...scoped, processingStart: window, kind })]);
      const comparison = compared(await binding.compareMaintenance({ ...current, proposal, supportBodies, targetTokens: "9007199254740993" }));
      assert.deepEqual(await Promise.all([store.readCheckpoint(scoped), store.readActiveMemorySnapshot({ ...scoped, processingStart: window }), store.readMaintenanceProgress({ ...scoped, processingStart: window, kind })]), before);
      ok(await store.publishMaintenance({ ...scoped, proposal })); const after = await captured(window); assert.deepEqual(comparison.hypotheticalAfter, summary(await rendered(after)));
      assert.ok(after.snapshot.active.every(p => BigInt(p.birthWindow) < BigInt(window)));
      for (const id of ids) { const r = after.snapshot.active.find(p => p.header.id === id)!; if (id.startsWith("c-")) assert.deepEqual(r, prior.snapshot.active.find(p => p.header.id === id)); }
    }
  } finally { rmSync(dir, { recursive: true, force: true }); }
});
