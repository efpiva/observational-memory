import assert from "node:assert/strict";
import { test } from "node:test";
import { createMaintenancePass } from "./maintenance-pass.ts";
import { createTelemetry } from "./telemetry.ts";
import type { TelemetryObserver } from "./telemetry.ts";
import { collector, exportedSpans } from "./telemetry-test-fixture.ts";
import { createAcceptedCapture } from "./host/accepted-capture.ts";
import { parseOmConfig } from "./config.ts";
import { target } from "./host/capture-test-fixture.ts";
import { binding, ok, route, setup } from "./maintenance-worker-test-fixture.ts";
import type { Context } from "./maintenance-worker-test-fixture.ts";
import type { NativeMaintenanceResult } from "./workers.ts";
import type { MaintenanceProposal, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import type { SessionAccess, SessionScopeAccess } from "./host/session-access.ts";
import type { InputManifest, PolicyBoundary } from "@efpiva/observational-memory/policy/types";

type Fixture = Awaited<ReturnType<typeof setup>>;
type Archive = Fixture["f"];
async function append(f: Archive, id: string, text = "untouched evidence") {
  const parsed = parseOmConfig(f.f.cfg.plugins.entries["observational-memory"].config);
  assert.equal(parsed.status, "enabled"); if (parsed.status !== "enabled") assert.fail();
  const capture = createAcceptedCapture({ host: f.f.host, config: parsed.config, environment: target, loadSdk: async () => f.f.sdk, loadStore: async () => f.store });
  try { await capture.commitTurn(f.f.turn(id)); } finally { await capture.dispose(); }
  const args = { databasePath: f.databasePath, scope: f.scope };
  const window = ok(await f.store.readCheckpoint(args));
  const input = ok(await f.store.prepareObserver({ ...args, processingStart: window.start, maxBytes: 8388608 })); assert.ok(input);
  ok(await f.store.commitObserver({ ...args, input, batchId: `batch-${id}`, records: [{ ...f.records[0], id, text,
    derivation: { kind: "observation", sources: input.messages.map(m => m.binding.source) } }] }));
}
async function examine(f: Archive) {
  const args = { databasePath: f.databasePath, scope: f.scope }, window = ok(await f.store.readCheckpoint(args));
  const input = ok(await f.store.prepareReflector({ ...args, processingStart: window.start, limit: 64, maxBytes: 2097152 }));
  if (input) ok(await f.store.commitReflector({ ...args, input, batchId: "examined", records: [] }));
}
async function finish(c: Context, kind: "observation" | "reflection", additions: unknown[] = [], changes: unknown[] = []) {
  const recorded = await c.call(`record_${kind}_maintenance`, { outcome: "complete", additions, changes });
  assert.equal(recorded.status, "complete"); c.turn([{ type: "text", text: "done" }]); return c.finish();
}
const remove = (recordId: string, localKey?: string) => ({ recordId, action: { action: "remove", reason: localKey ? "superseded" : "low_value", rationale: "explicit maintenance choice",
  replacements: localKey ? [{ kind: "addition", localKey }] : [] } });
const addition = (text = "combined") => ({ localKey: "merged", text, importance: "high", proposedClassification: { state: "not_configured" }, parentIds: ["one", "two"] });
function harness(f: Fixture, seams: {
  worker?: (result: NativeMaintenanceResult) => NativeMaintenanceResult | Promise<NativeMaintenanceResult>;
  store?: Partial<RuntimeStore>;
  compare?: typeof binding.compareMaintenance;
  access?: SessionAccess;
  pressure?: number;
  telemetry?: TelemetryObserver;
} = {}) {
  const counts = { begin: 0, publish: 0, fail: 0, readback: 0, worker: 0 };
  let compared: MaintenanceProposal | undefined, published: MaintenanceProposal | undefined;
  const store: RuntimeStore = { ...f.f.store,
    async beginMaintenance(r) { counts.begin++; return (seams.store?.beginMaintenance ?? f.f.store.beginMaintenance)(r); },
    async publishMaintenance(r) { counts.publish++; published = r.proposal; return (seams.store?.publishMaintenance ?? f.f.store.publishMaintenance)(r); },
    async failMaintenance(r) { counts.fail++; return (seams.store?.failMaintenance ?? f.f.store.failMaintenance)(r); },
    async readMaintenanceBatch(r) { counts.readback++; return (seams.store?.readMaintenanceBatch ?? f.f.store.readMaintenanceBatch)(r); } };
  const pass = createMaintenancePass({ binding: { ...binding, runtimeStore: store,
    async compareMaintenance(r) { compared = r.proposal; return (seams.compare ?? binding.compareMaintenance)(r); } },
    workers: { async runMaintenance(...args) { counts.worker++; const r = await f.runner.runMaintenance(...args); return seams.worker ? seams.worker(r) : r; } },
    telemetry: seams.telemetry,
    config: { memory: { pressureTokens: seams.pressure ?? 1, targetTokens: 1 } }, diagnostic() { throw Error("diagnostics have no authority"); } });
  return { counts, compared: () => compared, published: () => published,
    run: (signal = new AbortController().signal, kind: "observation" | "reflection" = "observation") => pass({ access: seams.access ?? f.access, scope: f.f.scope, kind, signal, route }) };
}
async function view(f: Fixture) {
  const checkpoint = await f.scoped.readCheckpoint();
  const stages = await Promise.all((["observer", "reflector"] as const).map(stage => f.f.store.readStageProgress({
    databasePath: f.f.databasePath, scope: f.f.scope, processingStart: checkpoint.start, stage }).then(ok)));
  return { checkpoint, stages, snapshot: await f.scoped.readActiveMemorySnapshot(checkpoint.start) };
}
function unchanged(actual: Awaited<ReturnType<typeof view>>, expected: Awaited<ReturnType<typeof view>>) {
  // Attempts and disposition writes advance the scope cut, not memory membership
  // or either accepted-source processing checkpoint.
  assert.ok(BigInt(actual.snapshot.cut) >= BigInt(expected.snapshot.cut));
  assert.deepEqual({ ...actual, snapshot: { ...actual.snapshot, cut: expected.snapshot.cut } }, expected);
}
function accessWith(f: Fixture, change: (s: SessionScopeAccess) => SessionScopeAccess): SessionAccess {
  return { ...f.access, forScope: s => change(f.access.forScope(s)) };
}

test("real pass saves a reduction using two examined parents and excludes an unused candidate from exact mutation support", async () => {
  const f = await setup("observation", false, async f => { await append(f, "unused"); await examine(f); });
  try {
    let admissionManifest: InputManifest | undefined;
    const access = accessWith(f, scoped => ({ ...scoped, createStagePolicy(manifest) {
      const p = scoped.createStagePolicy(manifest);
      return { ...p, admitClassification(request) { admissionManifest = request.manifest; return p.admitClassification(request); } };
    } }));
    const observations: unknown[] = [];
    const before = await view(f), h = harness(f, { access, telemetry: {
      begin(operation) { return { end(value) { observations.push({ operation, ...value }); } }; }, work() {}, store() {},
    } }), boundary = f.scoped.createStagePolicy([]);
    const storage = await boundary.resolveStorage(); boundary.dispose(); assert.equal(storage.status, "allowed");
    if (storage.status !== "allowed") assert.fail();
    f.scenario(c => finish(c, "observation", [addition()], [remove("one", "merged"), remove("two", "merged")]));
    const result = await h.run(); assert.equal(result.status, "saved", JSON.stringify(result));
    if (result.status !== "saved") assert.fail();
    assert.deepEqual(observations, [{ operation: "observation_maintenance", outcome: "saved", records: 1, changes: 2 }]);
    assert.deepEqual(h.counts, { begin: 1, publish: 1, fail: 0, readback: 0, worker: 1 });
    assert.equal(h.compared(), h.published(), "publish identical frozen compared proposal, never rewrite policy metadata");
    const p = h.published()!; assert.ok(Object.isFrozen(p.additions[0].metadata));
    assert.deepEqual(p.fullyRead.map(m => m.record.header.id), ["one", "two"]);
    assert.deepEqual(admissionManifest!.map(m => m.id), ["one", "two", "unused"], "unused delivered candidates still affect admission");
    assert.deepEqual(p.additions[0].derivation, { kind: "consolidated_observation", observationIds: ["one", "two"] });
    const after = await view(f); assert.deepEqual(after.checkpoint, before.checkpoint); assert.deepEqual(after.stages, before.stages);
    assert.deepEqual(after.snapshot.active.map(r => r.header.id).sort(), ["unused", p.additions[0].id].sort());
    const added = after.snapshot.active.find(r => r.header.id === p.additions[0].id)!;
    assert.deepEqual(added.bounds, before.snapshot.active.find(r => r.header.id === "one")!.bounds);
    const stored = ok(await f.scoped.readRecordBound(added.header, after.snapshot.cut))!;
    assert.deepEqual(stored.record, p.additions[0]);
    assert.equal(stored.record.metadata.policyRevision, storage.value.context.policyRevision);
    assert.deepEqual(stored.record.metadata.proposedClassification, { kind: "not_configured" });
    assert.deepEqual(stored.record.metadata.admittedClassification, { kind: "not_configured" });
    assert.deepEqual(stored.record.metadata.sourceTime, { kind: "unknown" });
    assert.deepEqual(stored.record.metadata.eventTime, { kind: "unknown" });
    assert.equal(stored.record.metadata.explanation, null);
    const memberships = await f.scoped.readMemoryMemberships({ processingStart: "0", cut: after.snapshot.cut,
      headers: before.snapshot.active.map(p => p.header) });
    assert.deepEqual(memberships.map(m => [m.record.header.id, m.state]), [["one", "removed"], ["two", "removed"], ["unused", "active"]]);
    const saved = ok(await f.f.store.readMaintenanceBatch({ databasePath: f.f.databasePath, scope: f.f.scope, processingStart: "0", batchId: result.batch.batchId, expectedDigest: result.batch.digest }));
    assert.deepEqual(saved, result.batch);
  } finally { await f.close(); }
});

test("existing replacement targets join exact used support without implicit additions or removals", async () => {
  const f = await setup("observation", false, async f => { await append(f, "unused"); await examine(f); });
  try {
    const h = harness(f);
    f.scenario(c => finish(c, "observation", [], [{ recordId: "one", action: { action: "remove", reason: "duplicate", rationale: "retained equivalent",
      replacements: [{ kind: "existing", id: "two" }] } }]));
    const result = await h.run(); assert.equal(result.status, "saved", JSON.stringify(result));
    assert.deepEqual(h.published()!.fullyRead.map(m => m.record.header.id), ["one", "two"]);
    assert.deepEqual(h.published()!.additions, []);
    assert.deepEqual((await view(f)).snapshot.active.map(r => r.header.id), ["two", "unused"]);
  } finally { await f.close(); }
});

test("unknown begin confirmation consumes no worker and causes no failure or retry write", async () => {
  const f = await setup();
  try {
    const observations: unknown[] = [];
    const h = harness(f, { telemetry: {
      begin(operation) { return { end(value) { observations.push({ operation, ...value }); } }; }, work() {}, store() {},
    }, store: { async beginMaintenance(r) { ok(await f.f.store.beginMaintenance(r)); throw Error("lost begin reply"); } } });
    assert.deepEqual(await h.run(), { status: "unconfirmed", code: "OM_MAINTENANCE_UNCONFIRMED" });
    assert.deepEqual(observations, [{ operation: "observation_maintenance", outcome: "unconfirmed" }]);
    assert.deepEqual(h.counts, { begin: 1, publish: 0, fail: 0, readback: 0, worker: 0 });
    const progress = ok(await f.f.store.readMaintenanceProgress({ databasePath: f.f.databasePath, scope: f.f.scope, processingStart: "0", kind: "observation" }));
    assert.equal(progress!.outcome, "started");
    const later = harness(f);
    assert.equal((await later.run()).status, "no_progress", "later wake recomputes from freshly prepared input");
    assert.deepEqual(await later.run(), { status: "skipped", reason: "unchanged_trigger" });
    assert.equal(later.counts.worker, 1); assert.equal(later.counts.publish, 1);
  } finally { await f.close(); }
});

for (const committed of [false, true]) test(`lost legacy publish reply committed=${committed} resolves on a later wake without duplicate publication`, async () => {
  const f = await setup();
  try {
    const first = harness(f, { store: {
      async publishMaintenance(r) {
        if (committed) ok(await f.f.store.publishMaintenance(r));
        throw Error("synthetic lost publication reply");
      },
      async readMaintenanceBatch() { throw Error("synthetic unreadable receipt"); },
    } });
    assert.equal((await first.run()).status, "unconfirmed");
    assert.equal(first.counts.publish, 1); assert.equal(first.counts.worker, 1); assert.equal(first.counts.readback, 1);
    const later = harness(f);
    assert.equal((await later.run()).status, committed ? "skipped" : "no_progress");
    assert.equal(later.counts.worker, Number(!committed)); assert.equal(later.counts.publish, Number(!committed));
    assert.deepEqual(await later.run(), { status: "skipped", reason: "unchanged_trigger" });
  } finally { await f.close(); }
});

test("clean empty draft commits no_progress with empty used support and unchanged trigger skips inference", async () => {
  const f = await setup();
  try {
    const before = await view(f), h = harness(f);
    const first = await h.run(); assert.equal(first.status, "no_progress", JSON.stringify(first));
    assert.deepEqual(h.published()!.fullyRead, []); assert.deepEqual(h.published()!.additions, []);
    const second = await h.run(); assert.deepEqual(second, { status: "skipped", reason: "unchanged_trigger" });
    unchanged(await view(f), before); assert.equal(f.calls(), 1);
    assert.deepEqual(h.counts, { begin: 2, publish: 1, fail: 0, readback: 0, worker: 1 });
  } finally { await f.close(); }
});

test("reflection restoration uses archived same-kind evidence under genuine active pressure", async () => {
  const f = await setup("reflection", false, async f => {
    ok(await f.store.resetLocator({ databasePath: f.databasePath, locator: f.locator }));
    await append(f, "fresh", "active observation");
    const args = { databasePath: f.databasePath, scope: f.scope }, checkpoint = ok(await f.store.readCheckpoint(args));
    const input = ok(await f.store.prepareReflector({ ...args, processingStart: checkpoint.start, limit: 64, maxBytes: 2097152 })); assert.ok(input);
    ok(await f.store.commitReflector({ ...args, input, batchId: "pressure", records: [{ ...f.records[0], id: "pressure-reflection", text: "large outdated context ".repeat(100),
      derivation: { kind: "reflection", observationIds: ["fresh"] } }] }));
  });
  try {
    let expectedManifest: InputManifest | undefined, finalManifest: InputManifest | undefined;
    const access = accessWith(f, scoped => ({ ...scoped, createStagePolicy(manifest) {
      const p = scoped.createStagePolicy(manifest);
      return { ...p, async guard(request, effect) {
        if (expectedManifest && request.action === "commit") { finalManifest = request.manifest; assert.deepEqual(finalManifest, expectedManifest); }
        return p.guard(request, effect);
      } } as PolicyBoundary;
    } }));
    const before = await view(f), h = harness(f, { access, worker(r) { if (r.status === "finished") expectedManifest = r.deliveredManifest; return r; } });
    f.scenario(async c => {
      let cursor: string | undefined;
      do { const read = await c.call("read_memory", { ids: ["r1"], ...(cursor ? { cursor } : {}) }); assert.equal(read.status, "ok"); cursor = read.cursor; } while (cursor);
      return finish(c, "reflection", [], [{ recordId: "r1", action: { action: "restore", rationale: "relevant again" } }, remove("pressure-reflection")]);
    });
    const result = await h.run(undefined, "reflection"); assert.equal(result.status, "saved", JSON.stringify(result));
    const after = await view(f); assert.deepEqual(after.checkpoint, before.checkpoint); assert.deepEqual(after.stages, before.stages);
    assert.deepEqual(after.snapshot.active.map(r => r.header.id).sort(), ["fresh", "r1"]);
    assert.equal(h.published()!.fullyRead.find(m => m.record.header.id === "r1")!.state, "archived_by_reset");
    assert.ok(h.published()!.fullyRead.every(m => m.record.header.kind === "reflection"));
    assert.ok(finalManifest!.some(m => m.kind === "source"));
    assert.ok(finalManifest!.some(m => m.kind === "observation" && m.id === "one"));
    assert.ok(finalManifest!.some(m => m.kind === "orientation" && m.id === "fresh"));
  } finally { await f.close(); }
});

test("below pressure, empty active corpus and actor-only accounting cannot start an attempt", async () => {
  const f = await setup();
  try {
    const h = harness(f, { pressure: 100000 }); assert.deepEqual(await h.run(), { status: "skipped", reason: "below_pressure" });
    const actor = await f.f.attach({ loadMemoryView: async () => binding, assertActorInvocationCurrent() {} });
    const a = harness(f, { access: actor.access }); assert.equal((await a.run()).status, "refused");
    ok(await f.f.store.resetLocator({ databasePath: f.f.databasePath, locator: f.f.locator }));
    const empty = harness(f); assert.deepEqual(await empty.run(), { status: "skipped", reason: "below_pressure" });
    for (const candidate of [h, a, empty]) assert.deepEqual(candidate.counts, { begin: 0, publish: 0, fail: 0, readback: 0, worker: 0 });
    assert.equal(f.calls(), 0);
  } finally { await f.close(); }
});

for (const mutation of ["receipt", "old-profile", "responses-route", "responses-count", "manifest", "full_read", "body", "reference"] as const) test(`refuses ${mutation} tampering without membership/checkpoint changes`, async () => {
  const f = await setup();
  try {
    const before = await view(f), h = harness(f, { worker(result) {
      assert.equal(result.status, "finished"); if (result.status !== "finished") return result;
      if (mutation === "receipt") return { ...result, preparedInput: { ...result.preparedInput, bodyHash: "0".repeat(64) } };
      if (mutation === "old-profile") return { ...result, accounting: { ...result.accounting, profile: "openclaw-2026.11.5-standard-http-strict40-v1" } } as unknown as NativeMaintenanceResult;
      if (mutation === "responses-route") return { ...result, responses: { ...result.responses, model: "other" } };
      if (mutation === "responses-count") return { ...result, responses: { ...result.responses, calls: result.responses.calls + 1 } };
      if (mutation === "manifest") return { ...result, deliveredManifest: result.deliveredManifest.slice(1) };
      if (mutation === "full_read") return { ...result, fullReads: result.fullReads.slice(1) };
      const first = result.fullReads[0];
      return { ...result, fullReads: [{ ...first, ...(mutation === "body" ? { record: { ...first.record, text: "tampered" } } : { reference: { ...first.reference, state: "removed" as const } }) }, ...result.fullReads.slice(1)] };
    } });
    assert.equal((await h.run()).status, "refused"); assert.equal(h.counts.publish, 0); unchanged(await view(f), before);
    const progress = ok(await f.f.store.readMaintenanceProgress({ databasePath: f.f.databasePath, scope: f.f.scope, processingStart: "0", kind: "observation" }));
    assert.equal(progress!.outcome, ["receipt", "old-profile", "responses-route", "responses-count"].includes(mutation) ? "failed" : "started");
  } finally { await f.close(); }
});

test("pressure worsening is a known prepublication refusal and records one authorized failure", async () => {
  const f = await setup();
  try {
    const before = await view(f), h = harness(f);
    f.scenario(c => finish(c, "observation", [addition("more context without explicit removal ".repeat(100))]));
    assert.deepEqual(await h.run(), { status: "refused", code: "OM_MAINTENANCE_COMPARISON_REFUSED" });
    assert.equal(h.counts.fail, 1); assert.equal(h.counts.publish, 0); unchanged(await view(f), before);
  } finally { await f.close(); }
});

test("native unexamined observation refusal and a stale affected view never publish fictional success", async () => {
  for (const phase of ["unexamined", "stale"] as const) {
    const f = await setup("observation", false, phase === "stale" ? examine : undefined);
    try {
      const before = await view(f);
      const h = harness(f, { compare: async request => {
        const compared = await binding.compareMaintenance(request);
        if (phase === "stale") {
          const rival = ok(await f.f.store.beginMaintenance({ databasePath: f.f.databasePath, scope: f.f.scope, snapshot: request.snapshot, kind: "observation", attemptId: "rival",
            identity: { pressure: "2", target: "1", renderer: "om-memory-jsonl-v1", estimator: "utf8-ceil-div4-v1", policy: "rival", operatorRetry: null } }));
          ok(await f.f.store.publishMaintenance({ databasePath: f.f.databasePath, scope: f.f.scope, proposal: { ...request.proposal, attempt: rival, batchId: "rival-batch" } }));
        }
        return compared;
      } });
      f.scenario(c => finish(c, "observation", [], [remove("one")]));
      const result = await h.run(); assert.equal(result.status, "unconfirmed", JSON.stringify(result));
      assert.equal(h.counts.publish, 1); assert.equal(h.counts.fail, 0); assert.equal(h.counts.readback, 1);
      const after = await view(f); assert.deepEqual(after.checkpoint, before.checkpoint);
      if (phase === "unexamined") unchanged(after, before);
      else assert.deepEqual(after.snapshot.active.map(r => r.header.id), ["two"]);
    } finally { await f.close(); }
  }
});

for (const phase of ["cancel", "revoke", "policy"] as const) test(`${phase} after begin withholds publication under fresh cumulative policy`, async () => {
  const f = await setup(), cancel = new AbortController(); let changed = false;
  try {
    const before = await view(f), access = accessWith(f, scoped => ({ ...scoped, createStagePolicy(manifest) {
      const p = scoped.createStagePolicy(manifest);
      return { ...p, async resolveStorage() {
        if (phase === "revoke" && changed) throw Error("revoked");
        const r = await p.resolveStorage(); return phase === "policy" && changed && r.status === "allowed"
          ? { ...r, value: { ...r.value, context: { ...r.value.context, policyRevision: "changed" } } } : r;
      } };
    } }));
    const h = harness(f, { access, compare: async request => { const r = await binding.compareMaintenance(request); changed = true; if (phase === "cancel") cancel.abort(); return r; } });
    assert.equal((await h.run(cancel.signal)).status, "refused"); assert.equal(h.counts.begin, 1); assert.equal(h.counts.publish, 0); assert.equal(h.counts.fail, 0);
    unchanged(await view(f), before);
  } finally { await f.close(); }
});

for (const phase of ["withheld", "revoked", "absent_readback"] as const) test(`post-publication ${phase} has no fail/retry and only exact authorized readback`, async () => {
  const f = await setup(); let issued = false, withheld = false;
  try {
    const access = accessWith(f, scoped => ({ ...scoped, createStagePolicy(manifest) {
      const p = scoped.createStagePolicy(manifest);
      return { ...p, async resolveStorage() { if (phase === "revoked" && issued) throw Error("revoked"); return p.resolveStorage(); },
        async guard(request, effect) {
          const r = await p.guard(request, effect);
          if (phase === "withheld" && issued && !withheld) { withheld = true; return { status: "denied", code: "access_denied" }; }
          return r;
        } } as PolicyBoundary;
    } }));
    const h = harness(f, { access, store: { async publishMaintenance(r) {
      const saved = await f.f.store.publishMaintenance(r); ok(saved); issued = true;
      if (phase === "withheld") return saved;
      throw Error("lost result");
    }, ...(phase === "absent_readback" ? { async readMaintenanceBatch(r) {
      return { wireVersion: 3 as const, status: "ok" as const, scope: r.scope, result: null };
    } } : {}) } });
    const result = await h.run();
    assert.equal(result.status, phase === "withheld" ? "no_progress" : "unconfirmed", JSON.stringify(result));
    assert.equal(h.counts.publish, 1); assert.equal(h.counts.fail, 0); assert.equal(h.counts.readback, phase === "revoked" ? 0 : 1);
    const progress = ok(await f.f.store.readMaintenanceProgress({ databasePath: f.f.databasePath, scope: f.f.scope, processingStart: "0", kind: "observation" }));
    assert.equal(progress!.outcome, "no_progress");
  } finally { await f.close(); }
});

test("maintenance emits real confirmed no-progress and unchanged-trigger outcomes through the service-owned SDK", async () => {
  const c = await collector(), telemetry = createTelemetry(true); await telemetry.start(c.environment);
  const f = await setup();
  try {
    const before = await view(f), h = harness(f, { telemetry });
    assert.equal((await h.run()).status, "no_progress"); assert.equal((await h.run()).status, "skipped");
    await telemetry.flush();
    const spans = exportedSpans(c.received);
    assert.deepEqual(spans.map(s => [s.name, s.attributes.find((a: any) => a.key === "outcome").value.stringValue]),
      [["om.observation_maintenance", "no_progress"], ["om.observation_maintenance", "skipped"]]);
    unchanged(await view(f), before); assert.equal(f.calls(), 1);
  } finally { await f.close(); await telemetry.shutdown(); await c.close(); }
});

test("lost publication reply is confirmed by one exact batch read when current policy allows", async () => {
  const f = await setup();
  try {
    const h = harness(f, { store: { async publishMaintenance(r) { ok(await f.f.store.publishMaintenance(r)); throw Error("lost reply"); } } });
    assert.equal((await h.run()).status, "no_progress");
    assert.deepEqual(h.counts, { begin: 1, publish: 1, fail: 0, readback: 1, worker: 1 });
  } finally { await f.close(); }
});
