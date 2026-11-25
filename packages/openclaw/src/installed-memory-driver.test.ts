import assert from "node:assert/strict";
import { test } from "node:test";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { RuntimeScope } from "@efpiva/observational-memory/runtime-store";
import type { WorkDispatch, WorkOutcome } from "@efpiva/observational-memory/work-coordinator";
import { addonPath, gate } from "./host/capture-test-fixture.ts";
import { createInstalledMemoryDriver } from "./installed-memory-driver.ts";
import type { ServiceDriveContext } from "./service.ts";
import type { InstalledMaintenancePublicationResult, InstalledObserverPublicationResult, InstalledReflectorPublicationResult } from "./workers.ts";

// Real extraction + memory composition and native wake owner. Publisher replies
// are synthetic: guarded pressure/model/publication evidence stays in the reviewed
// publisher suites. This suite never opens host history or calls a provider.
const native = loadNativeBinding(addonPath);
const scope: RuntimeScope = { hostNamespace: "host", persistenceDomain: "domain", agentId: "main", nativeStoreId: "store",
  sessionKey: "agent:main:main", sessionId: "session", lineageId: "lineage", nativeGeneration: null, pluginScopeEpoch: "epoch" };
const skipped: InstalledMaintenancePublicationResult = { status: "skipped", reason: "below_pressure" };
const progress = { status: "saved", records: 1, progress: {} } as InstalledReflectorPublicationResult;
const observed = { status: "saved", records: 1, progress: {}, source: "historical" } as InstalledObserverPublicationResult;
function fixture(origin: "history_first" | "live_only" = "live_only") {
  const made = native.createWorkCoordinator(1); assert.equal(made.status, "ok"); if (made.status !== "ok") assert.fail();
  const owner = made.coordinator, controller = new AbortController(), bindingController = new AbortController(), order: string[] = [];
  let checkpoint = 0;
  function wake() { const r = owner.wake(scope); assert.equal(r.status, "ok"); if (r.status !== "ok") assert.fail(); return r; }
  const dispatch = wake().dispatches[0]; assert.ok(dispatch);
  let expectedScope = dispatch.scope;
  const binding = {
    signal: bindingController.signal,
    async verifyInstalledExtraction(s: RuntimeScope) { assert.equal(s, expectedScope); return origin; },
    async intakeHistory(s: RuntimeScope) { assert.equal(s, expectedScope); order.push("intake"); return { status: "sealed" }; },
    async publishInstalledReflector(s: RuntimeScope): Promise<InstalledReflectorPublicationResult> { assert.equal(s, expectedScope); order.push("reflector"); return { status: "no_work", reason: "empty" }; },
    async publishInstalledObserver(s: RuntimeScope): Promise<InstalledObserverPublicationResult> { assert.equal(s, expectedScope); order.push("observer"); return { status: "no_work", reason: "drained" }; },
    async publishInstalledMaintenance(s: RuntimeScope, kind: "observation" | "reflection"): Promise<InstalledMaintenancePublicationResult> {
      assert.equal(s, expectedScope); assert.equal(this, binding); order.push(kind); return skipped;
    },
  };
  function context(d: WorkDispatch = dispatch): ServiceDriveContext {
    expectedScope = d.scope;
    return { dispatch: d, binding: binding as unknown as ServiceDriveContext["binding"],
      access: {} as ServiceDriveContext["access"], signal: controller.signal,
      check() { assert.equal(controller.signal.aborted || bindingController.signal.aborted, false); },
      refresh() { const r = owner.refresh(d.attempt); assert.equal(r.status, "ok"); if (r.status !== "ok") assert.fail(); return r.dispatch; } };
  }
  function finish(outcome: WorkOutcome, d = dispatch) {
    const r = owner.finish(d.attempt, outcome); assert.equal(r.status, "ok"); if (r.status !== "ok") assert.fail(); return r;
  }
  return { owner, binding, controller, bindingController, order, dispatch, context, wake, finish,
    save() { checkpoint++; }, checkpoint: () => checkpoint };
}

for (const origin of ["history_first", "live_only"] as const) test(`${origin}: real extraction is awaited before both finite maintenance kinds`, async () => {
  const f = fixture(origin), entered = gate(), release = gate();
  let reflectors = 0;
  f.binding.publishInstalledObserver = async () => { f.order.push("observer"); entered.release(); await release.promise; f.save(); return observed; };
  f.binding.publishInstalledReflector = async () => { f.order.push("reflector"); if (reflectors++ === 0) return { status: "no_work", reason: "empty" }; f.save(); return progress; };
  try {
    const running = createInstalledMemoryDriver()(f.context());
    await entered.promise;
    const intake = origin === "history_first" ? ["intake"] : [];
    assert.deepEqual(f.order, [...intake, "reflector", "observer"]);
    release.release(); assert.equal(await running, "yield");
    assert.deepEqual(f.order, [...intake, "reflector", "observer", "reflector", "observation", "reflection"]);
    assert.equal(f.checkpoint(), 2, "maintenance does not replace saved stage checkpoints");
    assert.equal(f.finish("yield").dispatches.length, 1, "extraction progress retains ordinary backlog scheduling");
  } finally { release.release(); f.owner.close(); }
});

test("prior pending Reflector catch-up precedes new sources and still permits maintenance", async () => {
  const f = fixture("history_first");
  f.binding.publishInstalledReflector = async () => { f.order.push("reflector"); f.save(); return progress; };
  try {
    assert.equal(await createInstalledMemoryDriver()(f.context()), "yield");
    assert.deepEqual(f.order, ["intake", "reflector", "observation", "reflection"]);
    assert.equal(f.checkpoint(), 1);
  } finally { f.owner.close(); }
});

for (const status of ["saved", "no_progress", "skipped"] as const) test(`caught-up extraction checks both pressures; maintenance ${status} alone never rearms`, async () => {
  const f = fixture();
  f.binding.publishInstalledMaintenance = async (_s, kind) => { f.order.push(kind); return status === "skipped" ? skipped : { status, batch: {} } as InstalledMaintenancePublicationResult; };
  try {
    const result = await createInstalledMemoryDriver()(f.context()); assert.equal(result, "caught_up");
    assert.deepEqual(f.order, ["reflector", "observer", "observation", "reflection"]);
    const done = f.finish(result); assert.equal(done.pendingCount, 0); assert.deepEqual(done.dispatches, []);
  } finally { f.owner.close(); }
});

for (const phase of ["observer", "observation", "reflection"] as const) test(`new wake during ${phase} survives all route and stage refreshes`, async () => {
  const f = fixture(); let arrived = false;
  function arrive() { if (!arrived) { arrived = true; assert.deepEqual(f.wake().dispatches, []); } }
  f.binding.publishInstalledObserver = async () => { f.order.push("observer"); if (phase === "observer") arrive(); return { status: "no_work", reason: "drained" }; };
  f.binding.publishInstalledMaintenance = async (_s, kind) => { f.order.push(kind); if (phase === kind) arrive(); return skipped; };
  try {
    const driver = createInstalledMemoryDriver(), result = await driver(f.context()); assert.equal(result, "yield");
    const done = f.finish(result); assert.equal(done.dispatches.length, 1);
    const next = done.dispatches[0]; assert.notEqual(next.wake, f.dispatch.wake);
    assert.equal(await driver(f.context(next)), "caught_up");
    assert.equal(f.finish("caught_up", next).pendingCount, 0);
  } finally { f.owner.close(); }
});

for (const kind of ["observation", "reflection"] as const) for (const failure of ["unconfirmed", "throw"] as const) for (const newerWake of [false, true]) test(`${kind} route await then ${failure}: ${newerWake ? "new wake dispatches" : "unchanged failure parks"}`, async () => {
  const f = fixture(), entered = gate(), release = gate();
  let nextKind: "observation" | "reflection" | undefined, armed = true, fail = true;
  f.binding.publishInstalledObserver = async () => { f.order.push("observer"); nextKind = "observation"; return { status: "no_work", reason: "drained" }; };
  f.binding.verifyInstalledExtraction = async () => {
    if (armed && nextKind === kind) { armed = false; entered.release(); await release.promise; }
    return "live_only";
  };
  f.binding.publishInstalledMaintenance = async (_s, current) => {
    f.order.push(current); nextKind = "reflection";
    if (fail && current === kind) {
      fail = false;
      if (failure === "throw") throw Error("synthetic lost reply after route await");
      return { status: "unconfirmed" };
    }
    return skipped;
  };
  try {
    const driver = createInstalledMemoryDriver(), running = driver(f.context());
    await entered.promise;
    assert.deepEqual(f.order, ["reflector", "observer", ...(kind === "reflection" ? ["observation"] : [])]);
    if (newerWake) assert.deepEqual(f.wake().dispatches, [], "the exact attempt still owns the slot");
    release.release();
    const result = await running; assert.equal(result, "failed", "uncertainty still stops this pass, not yield");
    assert.deepEqual(f.order, ["reflector", "observer", "observation", ...(kind === "reflection" ? ["reflection"] : [])]);
    const done = f.finish(result); assert.equal(done.pendingCount, 1);
    assert.equal(done.dispatches.length, newerWake ? 1 : 0);
    if (newerWake) {
      const next = done.dispatches[0]; assert.notEqual(next.attempt, f.dispatch.attempt); assert.notEqual(next.wake, f.dispatch.wake);
      assert.equal(await driver(f.context(next)), "caught_up");
      const settled = f.finish("caught_up", next); assert.equal(settled.pendingCount, 0); assert.deepEqual(settled.dispatches, []);
    }
  } finally { release.release(); f.owner.close(); }
});

for (const status of ["refused", "failed"] as const) test(`known ${status} maintenance preserves independent-kind handling without self-retry`, async () => {
  const f = fixture();
  f.binding.publishInstalledMaintenance = async (_s, kind) => { f.order.push(kind); return kind === "observation" ? { status } : skipped; };
  try {
    const result = await createInstalledMemoryDriver()(f.context()); assert.equal(result, "failed");
    assert.deepEqual(f.order, ["reflector", "observer", "observation", "reflection"]);
    const done = f.finish(result); assert.deepEqual(done.dispatches, []); assert.equal(done.pendingCount, 1);
    assert.equal(f.wake().dispatches.length, 1, "external wake may resume a known settled failure");
  } finally { f.owner.close(); }
});

for (const phase of ["observer", "observation", "reflection"] as const) for (const status of ["unconfirmed", "throw", "unexpected"] as const) test(`${phase} ${status} stops later effects and preserves saved checkpoints`, async () => {
  const f = fixture(); f.save();
  const uncertain = () => { if (status === "throw") throw Error("synthetic lost reply"); return { status: status === "unexpected" ? "unknown" : status }; };
  if (phase === "observer") f.binding.publishInstalledObserver = async () => { f.order.push("observer"); return uncertain() as InstalledObserverPublicationResult; };
  f.binding.publishInstalledMaintenance = async (_s, kind) => { f.order.push(kind); return kind === phase ? uncertain() as InstalledMaintenancePublicationResult : skipped; };
  try {
    const result = await createInstalledMemoryDriver()(f.context()); assert.equal(result, "failed");
    assert.deepEqual(f.order, ["reflector", "observer", ...(phase === "observer" ? [] : phase === "observation" ? ["observation"] : ["observation", "reflection"])]);
    assert.equal(f.checkpoint(), 1);
    assert.deepEqual(f.finish(result).dispatches, [], "uncertainty does not authorize a self-retry");
  } finally { f.owner.close(); }
});

test("saved Observer checkpoint survives uncertain Reflector handoff without maintenance", async () => {
  const f = fixture(); let reflected = false;
  f.binding.publishInstalledObserver = async () => { f.order.push("observer"); f.save(); return observed; };
  f.binding.publishInstalledReflector = async () => { f.order.push("reflector"); if (!reflected) { reflected = true; return { status: "no_work", reason: "empty" }; } return { status: "unconfirmed" }; };
  try {
    const result = await createInstalledMemoryDriver()(f.context()); assert.equal(result, "failed");
    assert.deepEqual(f.order, ["reflector", "observer", "reflector"]); assert.equal(f.checkpoint(), 1);
    assert.deepEqual(f.finish(result).dispatches, []);
  } finally { f.owner.close(); }
});

test("uncertainty stops this pass without swallowing a separately accepted unobserved wake", async () => {
  const f = fixture();
  f.binding.publishInstalledMaintenance = async (_s, kind) => { f.order.push(kind); assert.deepEqual(f.wake().dispatches, []); return { status: "unconfirmed" }; };
  try {
    const result = await createInstalledMemoryDriver()(f.context()); assert.equal(result, "failed");
    assert.deepEqual(f.order, ["reflector", "observer", "observation"]);
    const done = f.finish(result); assert.equal(done.dispatches.length, 1);
    assert.notEqual(done.dispatches[0].wake, f.dispatch.wake, "existing coordinator preserves the external wake, not a maintenance retry");
  } finally { f.owner.close(); }
});

for (const mode of ["paused", "foreign", "unsupported", "missing-publisher", "cancelled"] as const) test(`${mode} route refuses before owner effects`, async () => {
  const f = fixture();
  if (mode === "missing-publisher") Object.assign(f.binding, { publishInstalledMaintenance: undefined });
  else if (mode === "cancelled") f.bindingController.abort();
  else f.binding.verifyInstalledExtraction = async () => { if (mode !== "unsupported") throw Error(`synthetic ${mode}`); return "unsupported" as "live_only"; };
  try {
    assert.equal(await createInstalledMemoryDriver()(f.context()), "failed"); assert.deepEqual(f.order, []);
  } finally { f.owner.close(); }
});

for (const change of ["before-maintenance", "between-kinds"] as const) test(`fresh route proof ${change} fences subsequent owner effects`, async () => {
  const f = fixture(); let changed = false;
  f.binding.verifyInstalledExtraction = async () => changed ? "history_first" : "live_only";
  f.binding.publishInstalledObserver = async () => { f.order.push("observer"); if (change === "before-maintenance") changed = true; return { status: "no_work", reason: "drained" }; };
  f.binding.publishInstalledMaintenance = async (_s, kind) => { f.order.push(kind); changed = true; return skipped; };
  try {
    assert.equal(await createInstalledMemoryDriver()(f.context()), "failed");
    assert.deepEqual(f.order, ["reflector", "observer", ...(change === "between-kinds" ? ["observation"] : [])]);
  } finally { f.owner.close(); }
});
