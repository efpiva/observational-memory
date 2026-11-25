import assert from "node:assert/strict";
import { test } from "node:test";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import { parseOmConfig } from "./config.ts";
import { MemoryService } from "./service.ts";
import type { ServiceDriveContext, ServiceOptions } from "./service.ts";
import type { WorkCoordinator, WorkDispatchResult, WorkOutcome } from "@efpiva/observational-memory/work-coordinator";
import { actualStore, addonPath, captureFixture, gate, target } from "./host/capture-test-fixture.ts";
import { createAcceptedCapture } from "./host/accepted-capture.ts";
import { hostScheduler, invocationContext } from "./service-test-scheduler.ts";

type Fixture = Awaited<ReturnType<typeof captureFixture>>;
const activation = (key = "main", sessionId = "old") => ({ agentId: "main", sessionKey: `agent:main:${key}`, sessionId });
async function save(f: Fixture, key = "main", generation = "historical-generation") {
  const c = f.consumer(), turn = f.turn(`accepted-${key}-${generation}`);
  turn.sessionKey = turn.admission.sessionKey = turn.terminal.sessionKey = activation(key).sessionKey;
  turn.admission.generation = turn.terminal.generation = generation;
  assert.equal((await c.commitTurn(turn)).status, "committed"); await c.dispose();
}
function watch<T>() {
  const items: T[] = [], waiting = new Set<() => void>();
  return { items, add(item: T) { items.push(item); for (const check of [...waiting]) check(); },
    until(predicate: (items: T[]) => boolean): Promise<void> {
      if (predicate(items)) return Promise.resolve();
      return new Promise(resolve => { const check = () => { if (predicate(items)) { waiting.delete(check); resolve(); } }; waiting.add(check); });
    } };
}
function harness(f: Fixture, extra: Partial<ServiceOptions> = {}, transport = hostScheduler()) {
  const drives = watch<{ context: ServiceDriveContext; done: (outcome: WorkOutcome) => void }>();
  const wakes = watch<WorkDispatchResult>(), finishes = watch<WorkDispatchResult>();
  const diagnostics: string[] = []; let owner!: WorkCoordinator;
  class HostedService extends MemoryService { override start() { super.start(transport.scheduler); } }
  const service = new HostedService({ host: f.host, config: f.config, environment: target,
    loadSdk: async () => f.sdk, loadStore: async () => actualStore(),
    createWorkCoordinator(limit) {
      const made = loadNativeBinding(addonPath).createWorkCoordinator(limit);
      assert.equal(made.status, "ok"); if (made.status !== "ok") return made;
      owner = made.coordinator;
      return { ...made, coordinator: { ...owner,
        wake(scope) { const result = owner.wake(scope); wakes.add(result); return result; },
        finish(attempt, outcome) { const result = owner.finish(attempt, outcome); finishes.add(result); return result; },
      } };
    },
    drive(context) { context.refresh(); return new Promise(resolve => { drives.add({ context, done: resolve }); }); },
    diagnostic(code) { diagnostics.push(code); }, ...extra });
  return { service, drives, wakes, finishes, diagnostics, transport, owner: () => owner };
}
async function release(h: ReturnType<typeof harness>, count: number) {
  for (const item of h.drives.items) item.done("caught_up");
  await h.finishes.until(items => items.length >= count);
}

for (const mode of ["pre-intake", "binding-error", "missing-boundary", "unsupported-delivery"] as const)
test(`installed service ${mode}: capture remains scheduled and uncompleted work remains pending`, async () => {
  const f = await captureFixture({ enabled: true }); await save(f);
  const store = actualStore(), transport = hostScheduler(false);
  let verified = 0, selections = 0;
  const h = harness(f, {
    loadStore: async () => ({ ...store,
      async selectInstalledObserver(r) {
        selections++;
        if (mode === "binding-error") return { wireVersion: 3, status: "error", code: "READ_BINDING_MISMATCH" };
        if (mode === "unsupported-delivery") return { wireVersion: 3, status: "ok", scope: r.scope, result: { status: "unsupported_pending_delivery" } };
        return store.selectInstalledObserver(r);
      },
      async readBackfillBoundary(r) { return mode === "missing-boundary" ? { wireVersion: 3, status: "ok", scope: r.scope, result: null } : store.readBackfillBoundary(r); },
    }),
    async drive(context) {
      assert.equal(await context.binding.verifyInstalledExtraction!(context.dispatch.scope), "history_first"); verified++;
      const checkpoint = await context.access.readCheckpoint();
      assert.equal(checkpoint.current, "0", "pre-intake proof cannot manufacture examined capture");
      // This metadata-only driver deliberately does not process saved capture.
      return "failed";
    },
  }, transport);
  try {
    h.service.start(); assert.equal(h.service.wake(activation()), true);
    await transport.jobs[0].run(); assert.equal(h.wakes.items.length, 1);
    await transport.jobs[1].run(); assert.equal(selections, 1);
    assert.equal(verified, mode === "pre-intake" ? 1 : 0);
    assert.deepEqual(h.service.status().work, { availability: "last_observed", liveCount: 0, pendingCount: 1 });
    assert.equal(transport.jobs.length, 2, "refusal does not self-rearm or discard pending capture");
    assert.deepEqual(h.diagnostics, mode === "pre-intake" ? [] : ["OM_SERVICE_DRIVE_FAILED"]);
  } finally { await h.service.dispose(); await f.clean(); }
});

test("inspection status reports only last validated native counts and preserves held state", async () => {
  const f = await captureFixture(), h = harness(f);
  try {
    assert.deepEqual(h.service.status(), { state: "not-started", work: { availability: "unavailable" } });
    h.service.start();
    assert.deepEqual(h.service.status(), { state: "running", work: { availability: "unavailable" } });
    await save(f); h.service.wake(activation()); await h.drives.until(items => items.length === 1);
    const observed = h.service.status();
    assert.equal(observed.work.availability, "last_observed");
    if (observed.work.availability !== "last_observed") throw Error();
    assert.equal(observed.work.liveCount, 1); assert.equal(observed.work.pendingCount, 1); // Rust pending retains the in-flight frontier until finish.
    h.drives.items[0].done("caught_up"); await h.finishes.until(items => items.length === 1);
    assert.deepEqual(h.service.status(), { state: "running", work: { availability: "last_observed", liveCount: 0, pendingCount: 0 } });
    h.service.stop(); assert.equal(h.service.status().state, "stopped");
    const held = harness(f, { createWorkCoordinator() { return { wireVersion: 1, status: "error", code: "NATIVE_FAILURE" }; } });
    held.service.start(); assert.deepEqual(held.service.status(), { state: "held", work: { availability: "unavailable" } });
    held.service.stop(); assert.equal(held.service.status().state, "held"); await held.service.dispose();
  } finally { for (const drive of h.drives.items) drive.done("caught_up"); await h.service.dispose(); await f.clean(); }
});

test("pending wakes reuse only accepted identical activations before live/invalidation closure", async () => {
  const f = await captureFixture(), transport = hostScheduler(false), h = harness(f, {}, transport);
  const retiring = gate();
  try {
    assert.equal(h.service.wake(activation()), false); h.service.start();
    assert.equal(h.service.wake(activation()), true);
    transport.setRefused(true);
    assert.equal(h.service.wake(activation()), true, "queued acceptance needs no new scheduler admission");
    assert.equal(transport.jobs.length, 1);
    assert.deepEqual(h.diagnostics, ["OM_SERVICE_BACKGROUND_UNAVAILABLE"]);
    for (const changed of [{ sessionId: "another" }, { sessionKey: "agent:main:another" }, { agentId: "other" },
      { storePath: f.legacyStore }]) assert.equal(h.service.wake({ ...activation(), ...changed }), false);
    assert.equal(transport.jobs.length, 1, "unmatched refusals never retry");
    transport.setRefused(false);
    assert.equal(h.service.wake({ ...activation(), storePath: f.legacyStore }), true);
    assert.equal(h.service.wake({ ...activation(), storePath: f.legacyStore }), true);
    assert.equal(h.service.wake({ ...activation(), storePath: f.nativeStore }), true);
    assert.equal(transport.jobs.length, 3, "different store hints, including absent, remain distinct");
    const invalidating = h.service.invalidate(activation(), () => retiring.promise);
    assert.equal(h.service.wake(activation()), false); assert.equal(transport.jobs.length, 3);
    retiring.release(); await invalidating;
    for (const job of transport.jobs) { assert.equal(job.canceled, true); await job.run(); }
    assert.equal(f.lookups.length, 0);
    assert.equal(h.service.wake(activation()), true); transport.controller.abort();
    assert.equal(h.service.wake(activation()), false); assert.equal(transport.jobs.length, 4);
    await h.service.dispose(); assert.equal(h.service.wake(activation()), false);
  } finally { retiring.release(); await h.service.dispose(); await f.clean(); }
});

test("started finite discovery permits post-save capture wake to discover a new generation", { timeout: 5000 }, async () => {
  const f = await captureFixture(), entered = gate(), unblock = gate(); await save(f);
  const transport = hostScheduler(false), store = actualStore(); let discoveries = 0;
  const h = harness(f, { loadStore: async () => ({ ...store, async discoverScopes(r) {
    const cut = await store.discoverScopes(r);
    if (++discoveries === 1) { entered.release(); await unblock.promise; }
    return cut;
  } }) }, transport);
  const consumer = createAcceptedCapture({ host: f.host, config: f.config, environment: target,
    loadSdk: async () => f.sdk, loadStore: async () => store, onCaptured(a) { assert.equal(h.service.wake(a), true); } });
  let first: Promise<unknown> | undefined;
  try {
    h.service.start(); h.service.wake({ ...activation(), storePath: f.nativeStore }); first = transport.jobs[0].run(); await entered.promise;
    const turn = f.turn("post-cut-generation"); turn.admission.generation = turn.terminal.generation = "new-generation";
    assert.equal((await consumer.commitTurn(turn)).status, "committed");
    assert.equal(transport.jobs.length, 2, "started lookup cannot swallow the capture wake");
    unblock.release(); await first;
    assert.equal(h.wakes.items.length, 1, "first finite discovery omitted the new generation");
    await transport.jobs[1].run();
    assert.equal(h.wakes.items.length, 3, "later discovery visits both generations");
    assert.deepEqual(h.diagnostics, []); assert.equal(h.drives.items.length, 0);
  } finally { unblock.release(); await first; await consumer.dispose(); await h.service.dispose(); await f.clean(); }
});

test("completed and failed discovery await another external wake without automatic retry", async () => {
  const f = await captureFixture(), transport = hostScheduler(false); let loads = 0;
  const h = harness(f, { async loadSdk() { if (++loads === 1) throw Error("private failed lookup"); return f.sdk; } }, transport);
  try {
    h.service.start(); h.service.wake(activation()); await transport.jobs[0].run();
    assert.equal(transport.jobs.length, 1); assert.deepEqual(h.diagnostics, ["OM_SERVICE_LOOKUP_FAILED"]);
    assert.equal(h.service.wake(activation()), true); await transport.jobs[1].run();
    assert.equal(transport.jobs.length, 2); assert.equal(h.service.wake(activation()), true);
    await transport.jobs[2].run(); assert.equal(transport.jobs.length, 3); assert.equal(h.drives.items.length, 0);
  } finally { await h.service.dispose(); await f.clean(); }
});

test("reentrant unaccepted scheduler submission is not queued acceptance", async () => {
  const f = await captureFixture(), transport = hostScheduler(false); let reentered = false, nested: boolean | undefined;
  const schedule = transport.scheduler.schedule;
  const h = harness(f, {}, transport);
  transport.scheduler.schedule = function (options) {
    if (!reentered) { reentered = true; nested = h.service.wake(activation()); return schedule.call(this, options); }
    throw Error("nested refused");
  };
  try {
    h.service.start(); assert.equal(h.service.wake(activation()), true); assert.equal(nested, false);
    assert.equal(transport.jobs.length, 1); assert.deepEqual(h.diagnostics, ["OM_SERVICE_BACKGROUND_UNAVAILABLE"]);
  } finally { await h.service.dispose(); await f.clean(); }
});

test("start is inert; wake snapshots immediately and recovery/absence never blocks caller", async () => {
  const f = await captureFixture(), entered = gate(), blocked = gate();
  const h = harness(f, { loadSdk: async () => { entered.release(); await blocked.promise; return f.sdk; } });
  try {
    assert.equal(h.service.wake(activation()), false); assert.equal(f.lookups.length, 0);
    h.service.start(); assert.equal(f.lookups.length, 0);
    const a = activation(); assert.equal(h.service.wake(a), true);
    await entered.promise; a.sessionId = "mutated";
    const stopping = h.service.dispose(); let stopped = false; void stopping.then(() => { stopped = true; });
    await Promise.resolve(); assert.equal(stopped, false);
    blocked.release(); await stopping;
    assert.equal(h.drives.items.length, 0); assert.equal(h.wakes.items.length, 0);
    h.service.wake(activation()); assert.equal(h.wakes.items.length, 0);
  } finally { blocked.release(); await h.service.dispose(); await f.clean(); }
  const absent = await captureFixture(), none = harness(absent);
  try { none.service.start(); none.service.wake(activation()); await none.service.dispose(); assert.equal(none.drives.items.length, 0); }
  finally { await absent.clean(); }
});

test("host jobs escape expired caller context and return their actual lookup and attempt promises", async () => {
  const f = await captureFixture(), entered = gate(), releaseLookup = gate(); await save(f);
  const transport = hostScheduler(false);
  const checkOwner = () => { assert.equal(invocationContext.getStore()?.owner, "service"); assert.equal(invocationContext.getStore()?.live, true); };
  const h = harness(f, { async loadSdk() { checkOwner(); entered.release(); await releaseLookup.promise; return f.sdk; },
    drive(context) { checkOwner(); return new Promise(resolve => h.drives.add({ context, done: resolve })); } }, transport);
  try {
    h.service.start(); const before = f.lookups.length, caller = { owner: "source", live: true };
    invocationContext.run(caller, () => assert.equal(h.service.wake(activation()), true));
    caller.live = false;
    assert.equal(f.lookups.length, before, "pending notification performs no lookup");
    let lookupJoined = false;
    const lookup = transport.jobs[0].run().then(() => { lookupJoined = true; });
    await entered.promise; await Promise.resolve(); assert.equal(lookupJoined, false);
    releaseLookup.release(); await lookup;
    assert.equal(transport.jobs.length, 2); assert.equal(h.drives.items.length, 0);
    let attemptJoined = false;
    const attempt = transport.jobs[1].run().then(() => { attemptJoined = true; });
    await h.drives.until(v => v.length === 1); await Promise.resolve(); assert.equal(attemptJoined, false);
    h.drives.items[0].done("caught_up"); await attempt;
    assert.equal(h.finishes.items.length, 1); assert.deepEqual(h.diagnostics, []);
  } finally { releaseLookup.release(); for (const d of h.drives.items) d.done("failed"); await h.service.dispose(); await f.clean(); }
});

test("deletion fences pending lookup and reserved attempt, including retained stale callbacks", async () => {
  const f = await captureFixture(); await save(f); const transport = hostScheduler(false), h = harness(f, {}, transport);
  try {
    h.service.start(); h.service.wake(activation()); const before = f.lookups.length;
    const staleLookup = transport.jobs[0]; await h.service.invalidate(activation());
    assert.equal(staleLookup.canceled, true); await staleLookup.run(); assert.equal(f.lookups.length, before);
    h.service.wake(activation()); await transport.jobs[1].run();
    const staleAttempt = transport.jobs[2], attached = f.lookups.length;
    await h.service.invalidate(activation());
    assert.equal(staleAttempt.canceled, true); assert.equal(h.finishes.items.length, 1);
    await staleAttempt.run(); assert.equal(f.lookups.length, attached); assert.equal(h.finishes.items.length, 1);
    assert.equal(h.drives.items.length, 0);
    f.setSession("replacement"); const c = f.consumer(); await c.commitTurn(f.turn("replacement", "replacement")); await c.dispose();
    h.service.wake(activation("main", "replacement")); await transport.jobs[3].run();
    const running = transport.jobs[4].run(); await h.drives.until(v => v.length === 1);
    assert.equal(h.drives.items[0].context.dispatch.scope.sessionId, "replacement");
    h.drives.items[0].done("caught_up"); await running; assert.equal(h.finishes.items.length, 2);
    assert.deepEqual(h.diagnostics, []);
  } finally { for (const d of h.drives.items) d.done("failed"); await h.service.dispose(); await f.clean(); }
});

test("finish transfers unrelated session to an independent host job, not a joined promise wave", async () => {
  const f = await captureFixture(); await save(f); await save(f, "other");
  f.cfg.plugins.entries["observational-memory"].config.work = { maxWorkers: 1 };
  const parsed = parseOmConfig(f.cfg.plugins.entries["observational-memory"].config); if (parsed.status !== "enabled") assert.fail();
  const transport = hostScheduler(false), h = harness(f, { config: parsed.config }, transport);
  try {
    h.service.start(); h.service.wake(activation()); await transport.jobs[0].run();
    h.service.wake(activation("other")); await transport.jobs[2].run();
    assert.equal(transport.jobs.length, 3);
    const first = transport.jobs[1].run(); await h.drives.until(v => v.length === 1);
    h.drives.items[0].done("caught_up"); await first;
    assert.equal(transport.jobs.length, 4); assert.equal(h.drives.items.length, 1);
    const second = transport.jobs[3].run(); await h.drives.until(v => v.length === 2);
    assert.equal(h.drives.items[1].context.dispatch.scope.sessionKey, activation("other").sessionKey);
    h.drives.items[1].done("caught_up"); await second; assert.deepEqual(h.diagnostics, []);
  } finally { for (const d of h.drives.items) d.done("failed"); await h.service.dispose(); await f.clean(); }
});

test("scheduler refusal fences effect-free reservation without retry or loss of Rust pending state", async () => {
  const f = await captureFixture(), entered = gate(), releaseLookup = gate(); await save(f);
  const transport = hostScheduler(false);
  const h = harness(f, { async loadSdk() { entered.release(); await releaseLookup.promise; return f.sdk; } }, transport);
  try {
    h.service.start(); transport.setRefused(true);
    assert.equal(h.service.wake(activation()), false); assert.equal(transport.jobs.length, 0);
    transport.setRefused(false); assert.equal(h.service.wake(activation()), true);
    const lookup = transport.jobs[0].run(); await entered.promise;
    transport.setRefused(true); releaseLookup.release(); await lookup;
    assert.equal(h.finishes.items.length, 1); assert.equal(h.drives.items.length, 0);
    const finish = h.finishes.items[0]; assert.equal(finish.status, "ok");
    if (finish.status === "ok") { assert.equal(finish.liveCount, 0); assert.equal(finish.pendingCount, 1); }
    assert.equal(transport.jobs.length, 1, "no automatic retry");
    assert.deepEqual(h.diagnostics, ["OM_SERVICE_BACKGROUND_UNAVAILABLE", "OM_SERVICE_BACKGROUND_UNAVAILABLE"]);
    transport.setRefused(false); h.service.wake(activation()); await transport.jobs[1].run();
    const attempt = transport.jobs[2].run(); await h.drives.until(v => v.length === 1);
    h.drives.items[0].done("caught_up"); await attempt; assert.equal(h.finishes.items.length, 2);
  } finally { releaseLookup.release(); for (const d of h.drives.items) d.done("failed"); await h.service.dispose(); await f.clean(); }
});

test("service signal closes pending reservations without waiting for callbacks", async () => {
  const f = await captureFixture(); await save(f); const transport = hostScheduler(false), h = harness(f, {}, transport);
  try {
    h.service.start(); h.service.wake(activation()); await transport.jobs[0].run();
    transport.controller.abort(); await h.service.dispose(); assert.equal(h.finishes.items.length, 1);
    await transport.jobs[1].run(); assert.equal(h.drives.items.length, 0); assert.equal(h.finishes.items.length, 1);
    assert.equal(h.service.wake(activation()), false);
    assert.deepEqual(h.diagnostics, ["OM_SERVICE_BACKGROUND_UNAVAILABLE"]);
  } finally { await h.service.dispose(); await f.clean(); }
});

test("actual owner defaults to four with a fifth pending, and configured six is not clamped", async () => {
  for (const limit of [4, 6]) {
    const f = await captureFixture(); let h: ReturnType<typeof harness> | undefined;
    try {
      for (let i = 0; i <= limit; i++) await save(f, String(i));
      if (limit === 6) f.cfg.plugins.entries["observational-memory"].config.work = { maxWorkers: 6 };
      const parsed = parseOmConfig(f.cfg.plugins.entries["observational-memory"].config); assert.equal(parsed.status, "enabled");
      if (parsed.status !== "enabled") assert.fail();
      h = harness(f, { config: parsed.config }); h.service.start();
      for (let i = 0; i <= limit; i++) h.service.wake(activation(String(i)));
      await h.wakes.until(items => items.length === limit + 1); await h.drives.until(items => items.length === limit);
      assert.equal(h.drives.items.length, limit);
      const first = h.drives.items[0]; first.done("caught_up");
      await h.drives.until(items => items.length === limit + 1);
      assert.notEqual(h.drives.items.at(-1)!.context.dispatch.attempt, first.context.dispatch.attempt);
      await release(h, limit + 1); assert.deepEqual(h.diagnostics, []);
    } finally { if (h) { for (const item of h.drives.items) item.done("failed"); await h.service.dispose(); } await f.clean(); }
  }
});

test("liveness checks preserve a new wake without refreshing and reject closed attempts", async () => {
  const f = await captureFixture(); await save(f); const h = harness(f);
  try {
    h.service.start(); h.service.wake(activation()); await h.drives.until(items => items.length === 1);
    const first = h.drives.items[0]; first.context.check();
    h.service.wake(activation()); await h.wakes.until(items => items.length === 2);
    first.context.check();
    first.done("failed"); await h.drives.until(items => items.length === 2);
    const second = h.drives.items[1];
    assert.notEqual(second.context.dispatch.attempt, first.context.dispatch.attempt);
    assert.notEqual(second.context.dispatch.wake, first.context.dispatch.wake);
    assert.throws(first.context.check); second.context.check();
    const invalidating = h.service.invalidate(activation());
    assert.throws(second.context.check);
    second.done("failed"); await invalidating;
  } finally { for (const drive of h.drives.items) drive.done("failed"); await h.service.dispose(); await f.clean(); }
});

test("repeated arrivals coalesce, refresh retains cleanup wake, stale finish cannot remove next attempt", async () => {
  const f = await captureFixture(); await save(f); const h = harness(f);
  try {
    h.service.start(); const a = activation(); h.service.wake(a); a.sessionId = "caller mutation";
    await h.drives.until(items => items.length === 1);
    const first = h.drives.items[0]; assert.equal(first.context.dispatch.scope.sessionId, "old");
    h.service.wake(activation()); h.service.wake(activation());
    await h.wakes.until(items => items.length === 2); assert.equal(h.drives.items.length, 1);
    const refreshed = first.context.refresh(); assert.notEqual(refreshed.wake, first.context.dispatch.wake);
    h.service.wake(activation()); await h.wakes.until(items => items.length === 3);
    first.done("caught_up"); await h.drives.until(items => items.length === 2);
    const second = h.drives.items[1];
    assert.deepEqual(h.owner().finish(first.context.dispatch.attempt, "caught_up"), { wireVersion: 1, status: "error", code: "UNKNOWN_ATTEMPT" });
    assert.equal(second.context.refresh().attempt, second.context.dispatch.attempt);
    assert.equal(first.context.signal.aborted, true); assert.throws(() => first.context.binding.forScope(first.context.dispatch.scope));
    second.done("failed"); await h.finishes.until(items => items.length === 2);
    assert.equal(h.drives.items.length, 2);
    h.service.wake(activation()); await h.drives.until(items => items.length === 3);
    h.drives.items[2].done("caught_up"); await h.finishes.until(items => items.length === 3);
    assert.deepEqual(h.diagnostics, []);
  } finally { for (const item of h.drives.items) item.done("failed"); await h.service.dispose(); await f.clean(); }
});

test("discovered generations never overlap, reset is not cancellation, restart rediscovers archive", async () => {
  const f = await captureFixture(); await save(f); await save(f, "main", "other-generation");
  const h = harness(f); let restarted: ReturnType<typeof harness> | undefined;
  try {
    h.service.start(); h.service.wake(activation()); await h.wakes.until(items => items.length === 2); await h.drives.until(items => items.length === 1);
    const first = h.drives.items[0], c = f.consumer();
    await c.sessionEnd({ reason: "reset", sessionKey: activation().sessionKey, sessionId: "old" }, activation()); await c.dispose();
    assert.equal(first.context.signal.aborted, false);
    first.done("caught_up"); await h.drives.until(items => items.length === 2);
    assert.equal(first.context.signal.aborted, true);
    assert.notEqual(first.context.dispatch.scope.nativeGeneration, h.drives.items[1].context.dispatch.scope.nativeGeneration);
    h.drives.items[1].done("caught_up"); await h.finishes.until(items => items.length === 2); await h.service.dispose();
    restarted = harness(f); restarted.service.start(); restarted.service.wake(activation());
    await restarted.drives.until(items => items.length === 1); restarted.drives.items[0].done("caught_up");
    await restarted.drives.until(items => items.length === 2); restarted.drives.items[1].done("caught_up");
    await restarted.finishes.until(items => items.length === 2);
    assert.deepEqual(restarted.diagnostics, []);
  } finally { for (const item of h.drives.items) item.done("failed"); await h.service.dispose(); if (restarted) { for (const item of restarted.drives.items) item.done("failed"); await restarted.service.dispose(); } await f.clean(); }
});

test("invalidation aborts pending attachment and joins it; exact incarnation does not cancel another", async () => {
  const f = await captureFixture(), entered = gate(), blocked = gate(); await save(f);
  let loads = 0; const h = harness(f, { loadSdk: async () => { if (++loads === 2) { entered.release(); await blocked.promise; } return f.sdk; } });
  try {
    h.service.start(); h.service.wake(activation()); await entered.promise;
    await h.service.invalidate(activation("main", "foreign"));
    let joined = false; const invalidating = h.service.invalidate(activation()).then(() => { joined = true; });
    await Promise.resolve(); assert.equal(joined, false); assert.equal(h.finishes.items.length, 0);
    blocked.release(); await invalidating; assert.equal(h.drives.items.length, 0); assert.equal(h.finishes.items.length, 1);
    h.service.wake(activation()); await h.drives.until(items => items.length === 1);
    const live = h.drives.items[0]; const join = h.service.invalidate(activation());
    assert.equal(live.context.signal.aborted, true); assert.throws(live.context.refresh);
    live.done("caught_up"); await join; assert.equal(h.finishes.items.length, 2); assert.equal(h.drives.items.length, 1);
  } finally { blocked.release(); for (const item of h.drives.items) item.done("failed"); await h.service.dispose(); await f.clean(); }
});

test("stop/invalidate join an already-issued real commit even after drive returns", async () => {
  for (const action of ["stop", "invalidate"] as const) {
    const f = await captureFixture(), issued = gate(), delivered = gate(); await save(f);
    let effect: Promise<unknown> | undefined; let captured: ServiceDriveContext | undefined;
    const h = harness(f, { async drive(context) {
      captured = context; context.refresh(); const input = await context.access.prepareObserver(); assert.ok(input);
      const scope = { ...input.scope, nativeGeneration: input.scope.nativeGeneration ?? undefined };
      const manifest = input.messages.map(m => ({ kind: "source" as const, id: m.binding.source.entryId, scope, contentDigest: m.binding.source.contentDigest, classification: { kind: "not_configured" as const } }));
      const policy = context.access.createStagePolicy(manifest);
      effect = policy.guard({ action: "commit", manifest }, async () => {
        const saved = actualStore().commitObserver({ databasePath: context.binding.identity.databasePath, scope: input.scope, input, batchId: "service-issued", records: [] });
        issued.release(); await delivered.promise; return saved;
      });
      await issued.promise; return "caught_up";
    } });
    try {
      h.service.start(); h.service.wake(activation()); await issued.promise;
      let hostJoined = false; const callback = h.transport.jobs[1].promise!.then(() => { hostJoined = true; });
      let joined = false; const stopping = (action === "stop" ? h.service.dispose() : h.service.invalidate(activation())).then(() => { joined = true; });
      assert.equal(captured!.signal.aborted, true); await Promise.resolve(); assert.equal(joined, false); assert.equal(hostJoined, false); assert.equal(h.finishes.items.length, 0);
      delivered.release(); await stopping; await callback; await effect; assert.equal(h.finishes.items.length, 1);
      const checkpoint = await actualStore().readCheckpoint({ databasePath: captured!.binding.identity.databasePath, scope: captured!.dispatch.scope });
      assert.equal(checkpoint.status, "ok"); if (checkpoint.status !== "ok") assert.fail(); assert.equal(checkpoint.result.current, "1");
    } finally { delivered.release(); await h.service.dispose(); await f.clean(); }
  }
});

test("wake during final binding cleanup survives until the issued effect settles", { timeout: 5000 }, async () => {
  const f = await captureFixture(), issued = gate(), delivered = gate(); await save(f);
  let calls = 0, effect: Promise<unknown> | undefined;
  const h = harness(f, { async drive(context) {
    context.refresh();
    if (++calls > 1) return "caught_up";
    const input = await context.access.prepareObserver(); assert.ok(input);
    const scope = { ...input.scope, nativeGeneration: input.scope.nativeGeneration ?? undefined };
    const manifest = input.messages.map(m => ({ kind: "source" as const, id: m.binding.source.entryId, scope, contentDigest: m.binding.source.contentDigest, classification: { kind: "not_configured" as const } }));
    const policy = context.access.createStagePolicy(manifest);
    effect = policy.guard({ action: "commit", manifest }, async () => {
      // Hold the guarded response, not an overlapping zero-wait SQL write.
      // This witness tests cleanup wake retention, not storage contention.
      const saved = await actualStore().commitObserver({ databasePath: context.binding.identity.databasePath, scope: input.scope, input, batchId: "cleanup-arrival", records: [] });
      assert.equal(saved.status, "ok");
      issued.release(); await delivered.promise; return saved;
    });
    await issued.promise; return "caught_up";
  } });
  try {
    h.service.start(); h.service.wake(activation()); await issued.promise;
    h.service.wake(activation()); await h.wakes.until(items => items.length === 2);
    assert.equal(calls, 1); assert.equal(h.finishes.items.length, 0);
    delivered.release(); await h.finishes.until(items => items.length === 2); await effect;
    assert.equal(calls, 2); assert.deepEqual(h.diagnostics, []);
  } finally { delivered.release(); await h.service.dispose(); await f.clean(); }
});

test("overlapping exact invalidations retain their own gates through retirement and hold failure", async () => {
  for (const fail of [false, true]) {
    const f = await captureFixture(), retiring = gate(), releaseRetirement = gate();
    await save(f); await save(f, "other"); let loads = 0;
    const h = harness(f, { loadSdk: async () => { loads++; return f.sdk; } });
    try {
      h.service.start(); h.service.wake(activation()); await h.drives.until(v => v.length === 1);
      const first = h.drives.items[0];
      const deletion = h.service.invalidate(activation(), async () => {
        retiring.release(); await releaseRetirement.promise;
        if (fail) throw new Error("protected retirement error");
      });
      const rejected = fail ? assert.rejects(deletion, /^Error: OM_SERVICE_REFUSED$/) : undefined;
      const cleanup = h.service.invalidateKey(activation().sessionKey);
      assert.equal(first.context.signal.aborted, true); first.done("caught_up");
      await retiring.promise; await cleanup;
      const before = loads; h.service.wake(activation()); assert.equal(loads, before, "cleanup cannot release deletion's gate");
      h.service.wake(activation("other")); await h.drives.until(v => v.length === 2);
      assert.equal(h.drives.items[1].context.signal.aborted, false);
      h.drives.items[1].done("caught_up"); await h.finishes.until(v => v.length === 2);
      releaseRetirement.release(); if (rejected) await rejected; else await deletion;
      if (fail) {
        const before = loads; h.service.wake(activation()); assert.equal(loads, before);
        await assert.rejects(h.service.invalidate(activation(), async () => { assert.fail("held retirement cannot replay"); }));
        f.setSession("replacement"); const c = f.consumer(); await c.commitTurn(f.turn("replacement", "replacement")); await c.dispose();
        h.service.wake(activation("main", "replacement"));
      } else h.service.wake(activation());
      await h.drives.until(v => v.length === 3); h.drives.items[2].done("caught_up"); await h.finishes.until(v => v.length === 3);
    } finally { releaseRetirement.release(); for (const d of h.drives.items) d.done("failed"); await h.service.dispose(); await f.clean(); }
  }
});

test("composed deletion fences capture and worker before joining both, shares duplicates and gates retirement", async () => {
  const f = await captureFixture(); await save(f); const h = harness(f);
  const captured = gate(), releaseCapture = gate(), workerClosed = gate(), retired = gate(), releaseRetirement = gate();
  const store = actualStore(); let retireCalls = 0, seams = 0, wakes = 0;
  const consumer = createAcceptedCapture({ host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk,
    loadStore: async () => ({ ...store,
      async capture(r) { const result = await store.capture(r); captured.release(); await releaseCapture.promise; return result; },
      async retireLocator(r) { retireCalls++; const result = await store.retireLocator(r); retired.release(); await releaseRetirement.promise; return result; },
    }), onCaptured(a) { wakes++; h.service.wake(a); },
    retireAfterClose(a, retire) { seams++; return h.service.invalidate(a, () => { workerClosed.release(); return retire(); }); } });
  try {
    h.service.start(); h.service.wake(activation()); await h.drives.until(v => v.length === 1);
    const pending = consumer.commitTurn(f.turn("held")), rejected = assert.rejects(pending); await captured.promise;
    const event = { reason: "deleted", sessionId: "old", sessionKey: activation().sessionKey };
    const ended = consumer.sessionEnd(event, activation());
    assert.equal(h.drives.items[0].context.signal.aborted, true);
    assert.equal(consumer.sessionEnd(event, activation()), ended); assert.equal(seams, 1);
    await assert.rejects(consumer.commitTurn(f.turn("late"))); assert.equal(retireCalls, 0);
    h.drives.items[0].done("caught_up"); await workerClosed.promise;
    assert.equal(retireCalls, 0, "worker exit cannot bypass a still-held capture");
    releaseCapture.release(); await rejected; await retired.promise;
    assert.equal(wakes, 0); assert.equal(retireCalls, 1);
    const before = f.lookups.length; h.service.wake(activation());
    assert.equal(f.lookups.length, before);
    assert.equal(consumer.sessionEnd(event, activation()), ended); assert.equal(seams, 1);
    releaseRetirement.release(); await ended;
    const read = await store.readCheckpoint({ databasePath: h.drives.items[0].context.binding.identity.databasePath, scope: h.drives.items[0].context.dispatch.scope });
    assert.equal(read.status, "error"); if (read.status === "error") assert.equal(read.code, "RETIRED_SCOPE");
  } finally { releaseCapture.release(); releaseRetirement.release(); for (const d of h.drives.items) d.done("failed"); await h.service.dispose(); await consumer.dispose(); await f.clean(); }
});

test("failed setup releases Rust reservation; failure waits external wake; control failure holds service", async () => {
  const f = await captureFixture(); await save(f); let stores = 0;
  const h = harness(f, { loadStore: async () => { if (++stores === 2) throw new Error("setup"); return actualStore(); } });
  try {
    h.service.start(); h.service.wake(activation()); await h.finishes.until(items => items.length === 1);
    assert.equal(h.drives.items.length, 0); h.service.wake(activation()); await h.drives.until(items => items.length === 1);
    const live = h.drives.items[0]; h.owner().close(); assert.throws(live.context.refresh);
    assert.equal(live.context.signal.aborted, true); assert.ok(h.diagnostics.includes("OM_SERVICE_CONTROL_HOLD"));
    live.done("failed"); await h.service.dispose(); h.service.start(); h.service.wake(activation());
    assert.equal(h.drives.items.length, 1);
  } finally { for (const item of h.drives.items) item.done("failed"); await h.service.dispose(); await f.clean(); }
});
