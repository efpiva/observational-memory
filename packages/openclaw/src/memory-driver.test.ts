import assert from "node:assert/strict";
import { test } from "node:test";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import { addonPath, gate } from "./host/capture-test-fixture.ts";
import type { createMaintenancePass, MaintenancePassResult } from "./maintenance-pass.ts";
import { createMemoryDriver } from "./memory-driver.ts";
import type { ServiceDriveContext } from "./service.ts";
import type { RuntimeScope } from "@efpiva/observational-memory/runtime-store";
import type { WorkDispatch, WorkOutcome } from "@efpiva/observational-memory/work-coordinator";

// Composition control-flow evidence, not worker/model/publication evidence.
// Only the volatile wake/exclusion owner is real native code in this suite.
const native = loadNativeBinding(addonPath);
const scope: RuntimeScope = { hostNamespace: "host", persistenceDomain: "domain", agentId: "main", nativeStoreId: "store",
  sessionKey: "agent:main:main", sessionId: "session", lineageId: "lineage", nativeGeneration: null, pluginScopeEpoch: "epoch" };
const skipped: MaintenancePassResult = { status: "skipped", reason: "below_pressure" };
const refused: MaintenancePassResult = { status: "refused", code: "OM_MAINTENANCE_COMPARISON_REFUSED" };
const unconfirmed: MaintenancePassResult = { status: "unconfirmed", code: "OM_MAINTENANCE_UNCONFIRMED" };
function fixture() {
  const made = native.createWorkCoordinator(1); assert.equal(made.status, "ok"); if (made.status !== "ok") assert.fail();
  const owner = made.coordinator, controller = new AbortController();
  let refreshes = 0;
  function wake() { const r = owner.wake(scope); assert.equal(r.status, "ok"); if (r.status !== "ok") assert.fail(); return r; }
  const dispatch = wake().dispatches[0];
  function context(d: WorkDispatch = dispatch): ServiceDriveContext {
    return { dispatch: d, signal: controller.signal,
      access: Object.freeze({}) as ServiceDriveContext["access"], binding: Object.freeze({}) as ServiceDriveContext["binding"],
      check() { assert.equal(controller.signal.aborted, false); },
      refresh() { refreshes++; const r = owner.refresh(d.attempt); assert.equal(r.status, "ok"); if (r.status !== "ok") assert.fail(); return r.dispatch; } };
  }
  function finish(outcome: WorkOutcome, d = dispatch) {
    const r = owner.finish(d.attempt, outcome); assert.equal(r.status, "ok"); if (r.status !== "ok") assert.fail(); return r;
  }
  return { owner, controller, dispatch, context, wake, finish, refreshes: () => refreshes };
}

test("bound callbacks await extraction then observation then fresh reflection with exact capabilities", async () => {
  const f = fixture(), source = gate(), observed = gate(), reflection = gate(), entered = gate(), observing = gate(), reflecting = gate();
  const context = f.context(), order: string[] = [];
  let state = 0, settled = false;
  const options = {
    async extraction(c: ServiceDriveContext): Promise<WorkOutcome> {
      assert.equal(this, options); assert.equal(c, context); order.push("extraction"); entered.release(); await source.promise; return "caught_up";
    },
    async maintenance(c: Parameters<ReturnType<typeof createMaintenancePass>>[0]): Promise<MaintenancePassResult> {
      assert.equal(this, options);
      assert.deepEqual(Object.keys(c).sort(), ["access", "kind", "scope", "signal"]);
      assert.equal(c.access, context.binding); assert.equal(c.scope, context.dispatch.scope); assert.equal(c.signal, context.signal);
      order.push(c.kind);
      if (c.kind === "observation") { assert.equal(f.refreshes(), 1); observing.release(); await observed.promise; state = 1; }
      else { assert.equal(f.refreshes(), 1); assert.equal(state, 1); reflecting.release(); await reflection.promise; }
      return skipped;
    }, diagnostic() { assert.fail("unexpected diagnostic"); },
  };
  const driver = createMemoryDriver(options);
  try {
    const running = driver(context).then(r => { settled = true; return r; });
    await entered.promise; assert.deepEqual(order, ["extraction"]);
    // Factory captures callbacks rather than reading mutable options after await.
    options.extraction = async () => { assert.fail("replaced callback"); };
    options.maintenance = async () => { assert.fail("replaced callback"); };
    source.release(); await observing.promise; assert.deepEqual(order, ["extraction", "observation"]); assert.equal(settled, false);
    observed.release(); await reflecting.promise; assert.deepEqual(order, ["extraction", "observation", "reflection"]); assert.equal(settled, false);
    reflection.release(); assert.equal(await running, "caught_up"); assert.equal(f.refreshes(), 2);
    assert.equal(f.finish("caught_up").pendingCount, 0);
  } finally { source.release(); observed.release(); reflection.release(); f.owner.close(); }
});

for (const status of ["saved", "no_progress", "skipped"] as const) test(`${status} maintenance alone does not rearm the native owner`, async () => {
  const f = fixture(); let passes = 0;
  // The batch is deliberately opaque here. Real persistence belongs to the pass suite.
  const result = status === "skipped" ? skipped : { status, batch: {} } as MaintenancePassResult;
  try {
    const outcome = await createMemoryDriver({ extraction: async () => "caught_up", maintenance: async () => { passes++; return result; }, diagnostic() { assert.fail(); } })(f.context());
    assert.equal(outcome, "caught_up"); assert.equal(passes, 2);
    const done = f.finish(outcome); assert.equal(done.pendingCount, 0); assert.deepEqual(done.dispatches, []);
  } finally { f.owner.close(); }
});

for (const failedKind of ["observation", "reflection"] as const) test(`known ${failedKind} refusal settles the independent pass without immediate retry`, async () => {
  const f = fixture(), calls: string[] = [];
  try {
    const driver = createMemoryDriver({ extraction: async () => "caught_up", maintenance: async ({ kind }) => { calls.push(kind); return kind === failedKind ? refused : skipped; }, diagnostic() { assert.fail(); } });
    const outcome = await driver(f.context()); assert.equal(outcome, "failed"); assert.deepEqual(calls, ["observation", "reflection"]);
    const done = f.finish(outcome); assert.equal(done.liveCount, 0); assert.equal(done.pendingCount, 1); assert.deepEqual(done.dispatches, []);
    assert.equal(f.wake().dispatches.length, 1, "only an external wake re-enables failed work");
  } finally { f.owner.close(); }
});

for (const extracted of ["caught_up", "yield"] as const) test(`extraction ${extracted} preserves its yield/new-wake priority over known refusals`, async () => {
  const f = fixture();
  try {
    const driver = createMemoryDriver({ extraction: async () => { if (extracted === "caught_up") f.wake(); return extracted; }, maintenance: async () => refused, diagnostic() { assert.fail(); } });
    const outcome = await driver(f.context()); assert.equal(outcome, "yield"); assert.equal(f.finish(outcome).dispatches.length, 1);
  } finally { f.owner.close(); }
});

for (const phase of ["extraction", "observation", "reflection"] as const) test(`${phase} failed/unconfirmed stops without refresh, retry or later mutation`, async () => {
  const f = fixture(), calls: string[] = [];
  try {
    const outcome = await createMemoryDriver({ extraction: async () => { calls.push("extraction"); return phase === "extraction" ? "failed" : "caught_up"; },
      maintenance: async ({ kind }) => { calls.push(kind); return kind === phase ? unconfirmed : skipped; }, diagnostic() { assert.fail(); } })(f.context());
    assert.equal(outcome, "failed");
    assert.deepEqual(calls, phase === "extraction" ? ["extraction"] : phase === "observation" ? ["extraction", "observation"] : ["extraction", "observation", "reflection"]);
    assert.equal(f.refreshes(), 1); assert.deepEqual(f.finish(outcome).dispatches, []);
  } finally { f.owner.close(); }
});

for (const failedKind of ["observation", "reflection"] as const) for (const failure of ["unconfirmed", "throw"] as const) test(`new wake before ${failedKind} boundary survives ${failure} without yielding`, async () => {
  const f = fixture(), calls: string[] = []; let fail = true;
  const arrive = () => { assert.deepEqual(f.wake().dispatches, []); };
  const driver = createMemoryDriver({
    async extraction() { calls.push("extraction"); if (fail && failedKind === "observation") arrive(); return "caught_up"; },
    async maintenance({ kind }) {
      calls.push(kind);
      if (fail && kind === failedKind) {
        fail = false;
        if (failure === "throw") throw Error("synthetic lost reply");
        return unconfirmed;
      }
      if (fail && failedKind === "reflection") arrive();
      return skipped;
    }, diagnostic() {},
  });
  try {
    const result = await driver(f.context()); assert.equal(result, "failed");
    assert.deepEqual(calls, ["extraction", "observation", ...(failedKind === "reflection" ? ["reflection"] : [])]);
    const done = f.finish(result); assert.equal(done.dispatches.length, 1);
    const next = done.dispatches[0]; assert.notEqual(next.attempt, f.dispatch.attempt); assert.notEqual(next.wake, f.dispatch.wake);
    assert.equal(await driver(f.context(next)), "caught_up");
    const settled = f.finish("caught_up", next); assert.equal(settled.pendingCount, 0); assert.deepEqual(settled.dispatches, []);
  } finally { f.owner.close(); }
});

for (const arrival of ["extraction", "observation", "reflection", "final-refresh"] as const) test(`accepted wake at ${arrival} survives intermediate observed-wake consumption in Rust`, async () => {
  const f = fixture(); let arrived = false;
  const arrive = () => { if (!arrived) { arrived = true; const r = f.wake(); assert.deepEqual(r.dispatches, []); } };
  try {
    const driver = createMemoryDriver({ extraction: async () => { if (arrival === "extraction") arrive(); return "caught_up"; },
      maintenance: async ({ kind }) => { if (arrival === kind) arrive(); return skipped; }, diagnostic() { assert.fail(); } });
    const context = f.context();
    if (arrival === "final-refresh") {
      const refresh = context.refresh;
      context.refresh = () => { if (f.refreshes() === 1) arrive(); return refresh(); };
    }
    const outcome = await driver(context); assert.equal(outcome, "yield");
    // Final refresh consumed the new wake, so caught_up would lose it.
    assert.notEqual(f.owner.refresh(f.dispatch.attempt).status, "error");
    const done = f.finish(outcome); assert.equal(done.dispatches.length, 1); assert.equal(done.pendingCount, 1);
    const next = done.dispatches[0]; assert.notEqual(next.attempt, f.dispatch.attempt); assert.notEqual(next.wake, f.dispatch.wake);
    // One finite follow-up, not a maintenance-output loop.
    assert.equal(await driver(f.context(next)), "caught_up"); assert.equal(f.finish("caught_up", next).pendingCount, 0);
  } finally { f.owner.close(); }
});

for (const phase of ["before", "extraction", "observation", "reflection"] as const) test(`cancellation at ${phase} stops before the next boundary with content-free diagnostics`, async () => {
  const f = fixture(), calls: string[] = [], diagnostics: string[] = [];
  try {
    if (phase === "before") f.controller.abort();
    const outcome = await createMemoryDriver({ extraction: async () => { calls.push("extraction"); if (phase === "extraction") f.controller.abort(); return "caught_up"; },
      maintenance: async ({ kind }) => { calls.push(kind); if (phase === kind) f.controller.abort(); return skipped; },
      diagnostic(code) { diagnostics.push(code); throw Error("diagnostic cannot change closure"); } })(f.context());
    assert.equal(outcome, "failed"); assert.deepEqual(diagnostics, ["OM_MEMORY_DRIVER_CANCELLED"]);
    assert.equal(calls.length, ["before", "extraction", "observation", "reflection"].indexOf(phase));
  } finally { f.owner.close(); }
});

for (const phase of ["extraction", "observation", "reflection", "refresh"] as const) test(`unexpected ${phase} throw stops the invocation without exposing contents or retrying`, async () => {
  const f = fixture(), calls: string[] = [], diagnostics: string[] = [];
  const bad = () => { throw Error("protected callback contents"); };
  try {
    const context = f.context(); if (phase === "refresh") context.refresh = bad;
    const outcome = await createMemoryDriver({ extraction: async () => { calls.push("extraction"); if (phase === "extraction") bad(); return "caught_up"; },
      maintenance: async ({ kind }) => { calls.push(kind); if (phase === kind) bad(); return skipped; }, diagnostic(code) { diagnostics.push(code); } })(context);
    assert.equal(outcome, "failed"); assert.deepEqual(diagnostics, ["OM_MEMORY_DRIVER_FAILED"]);
    assert.equal(calls.length, phase === "refresh" ? 0 : ["extraction", "observation", "reflection"].indexOf(phase) + 1);
  } finally { f.owner.close(); }
});
