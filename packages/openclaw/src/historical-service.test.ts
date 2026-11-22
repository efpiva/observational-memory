import assert from "node:assert/strict";
import { test } from "node:test";
import { MemoryService } from "./service.ts";
import { hostScheduler, invocationContext } from "./service-test-scheduler.ts";
import { gate, target } from "./host/capture-test-fixture.ts";
import { historicalFixture, native } from "./historical-driver-test-fixture.ts";
import type { WorkOutcome } from "@efpiva/observational-memory/work-coordinator";

const activation = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };
function harness(h: Awaited<ReturnType<typeof historicalFixture>>) {
  const transport = hostScheduler(false), diagnostics: string[] = [], outcomes: WorkOutcome[] = [];
  let active = 0, maxActive = 0;
  const service = new MemoryService({ host: h.f.host, config: h.f.config, environment: target,
    loadSdk: async () => h.f.sdk, loadStore: async () => h.store,
    createWorkCoordinator(limit) {
      assert.equal(limit, h.f.config.work.maxWorkers); const made = native.createWorkCoordinator(limit); assert.equal(made.status, "ok"); if (made.status !== "ok") return made;
      const owner = made.coordinator;
      return { ...made, coordinator: { ...owner, finish(attempt, outcome) { outcomes.push(outcome); return owner.finish(attempt, outcome); } } };
    },
    async drive(context) {
      assert.equal(invocationContext.getStore()?.owner, "service"); active++; maxActive = Math.max(maxActive, active);
      try { return await h.driver(context); } finally { active--; }
    }, diagnostic: code => diagnostics.push(code) });
  service.start(transport.scheduler);
  return { service, transport, diagnostics, outcomes, maxActive: () => maxActive,
    // Execute only already admitted synthetic host callbacks, not a polling/retry scheduler.
    async drain(from = 0) {
      let i = from;
      for (; i < transport.jobs.length; i++) { assert.ok(i < from + 20, "finite integration pass budget"); if (!transport.jobs[i].started && !transport.jobs[i].canceled) await transport.jobs[i].run(); }
      return i;
    } };
}

test("ONE existing service drives bounded historical pages, catches up and reopens without ordinary maintenance", async () => {
  let ordinaryPrepares = 0;
  const h = await historicalFixture({ count: 33, store: s => ({ ...s,
    async prepareObserver() { ordinaryPrepares++; assert.fail("ordinary observer"); },
    async prepareReflector() { ordinaryPrepares++; assert.fail("ordinary reflector"); },
    async readWindowMemory() { ordinaryPrepares++; assert.fail("ordinary orientation"); },
  }) });
  let service = harness(h);
  try {
    const before = await h.ordinary();
    assert.equal(service.service.wake(activation), true);
    const expired = { owner: "source", live: true }; invocationContext.run(expired, () => assert.equal(service.service.wake(activation), true)); expired.live = false;
    assert.equal(service.transport.jobs.length, 1, "pending exact wake coalesced by existing service");
    await service.drain();
    assert.deepEqual(service.outcomes, ["yield", "yield", "yield", "caught_up"]); assert.equal(service.maxActive(), 1);
    assert.deepEqual(h.calls, ["observer", "reflector", "observer", "reflector", "observer", "reflector"]);
    assert.equal((await h.progress("observer")).revision, "3"); assert.equal((await h.progress("reflector")).revision, "3");
    assert.equal((await h.dispositions()).length, 33); assert.equal(ordinaryPrepares, 0);
    assert.deepEqual(await h.ordinary(), before); assert.deepEqual(service.diagnostics, []);
    assert.deepEqual(service.service.status().work, { availability: "last_observed", liveCount: 0, pendingCount: 0 });
    await service.service.dispose(); service = harness(h);
    assert.equal(service.service.wake(activation), true); await service.drain();
    assert.deepEqual(service.outcomes, ["caught_up"]); assert.equal(h.calls.length, 6); assert.equal(ordinaryPrepares, 0);
  } finally { await service.service.dispose(); await h.close(); }
});

test("failed Reflector stops service attempt; later explicit wake resumes saved Observer without replay", async () => {
  let failing = true;
  const h = await historicalFixture({ returned: (r, stage) => stage === "reflector" && failing ? { status: "error", code: "UNCLEAN_TERMINAL" } : r }), s = harness(h);
  try {
    s.service.wake(activation); const next = await s.drain();
    const saved = await h.progress("observer"); assert.equal(saved.revision, "1"); assert.equal((await h.progress("reflector")).revision, "0");
    assert.deepEqual(s.outcomes, ["failed"]); assert.equal(s.transport.jobs.length, next, "failure creates no self-rearming job");
    assert.deepEqual(h.calls, ["observer", "reflector"]); failing = false;
    assert.equal(s.service.wake(activation), true); await s.drain(next);
    assert.deepEqual(h.calls, ["observer", "reflector", "reflector"]); assert.deepEqual(await h.progress("observer"), saved);
    assert.equal((await h.progress("reflector")).revision, "1"); assert.deepEqual(s.outcomes, ["failed", "yield", "caught_up"]);
    assert.equal(s.maxActive(), 1); assert.deepEqual(s.diagnostics, []);
  } finally { await s.service.dispose(); await h.close(); }
});

test("live historical inference coalesces external wakes without a duplicate per-session task", async () => {
  const entered = gate(), release = gate(); let first = true;
  const h = await historicalFixture({ beforeModel: async stage => { if (stage === "observer" && first) { first = false; entered.release(); await release.promise; } } }), s = harness(h);
  let running: Promise<unknown> | undefined;
  try {
    s.service.wake(activation); await s.transport.jobs[0].run(); running = s.transport.jobs[1].run();
    await Promise.race([entered.promise, running.then(() => assert.fail("attempt finished before model"))]);
    assert.equal(s.maxActive(), 1);
    for (let i = 0; i < 3; i++) s.service.wake(activation);
    assert.equal(s.transport.jobs.length, 3, "existing pending lookup coalesces later wakes"); await s.transport.jobs[2].run();
    assert.equal(s.transport.jobs.length, 3, "Rust retains only one active attempt"); assert.deepEqual(h.calls, ["observer"]);
    release.release(); await running; await s.drain(3);
    assert.equal(s.maxActive(), 1); assert.deepEqual(h.calls, ["observer", "reflector"]); assert.deepEqual(s.outcomes, ["yield", "caught_up"]);
  } finally { release.release(); await running; await s.service.dispose(); await h.close(); }
});

test("service invalidation joins issued historical effects before retirement callback and releases no duplicate work", async () => {
  const entered = gate(), release = gate(); let commits = 0;
  const h = await historicalFixture({ store: s => ({ ...s, async commitHistoricalObserver(r) {
    commits++; const result = s.commitHistoricalObserver(r); entered.release(); await release.promise; return result;
  } }) }), s = harness(h);
  let running: Promise<unknown> | undefined;
  try {
    s.service.wake(activation); await s.transport.jobs[0].run(); running = s.transport.jobs[1].run();
    await Promise.race([entered.promise, running.then(() => assert.fail("attempt finished before commit"))]);
    let retired = false, invalidated = false;
    const closing = s.service.invalidate(activation, async () => { retired = true; }).then(() => { invalidated = true; });
    await Promise.resolve(); assert.equal(retired, false); assert.equal(invalidated, false); assert.equal(s.service.wake(activation), false);
    release.release(); await running; await closing;
    assert.equal(retired, true); assert.equal(invalidated, true); assert.equal(commits, 1); assert.equal(s.maxActive(), 1);
    assert.deepEqual(h.calls, ["observer"]); assert.deepEqual(h.diagnostics, ["OM_STAGE_COMMIT_UNCONFIRMED"]);
    assert.equal((await h.progress("observer")).revision, "1"); assert.deepEqual(s.outcomes, ["failed"]);
    assert.equal(s.transport.jobs.length, 2); assert.deepEqual(s.diagnostics, []);
  } finally { release.release(); await running; await s.service.dispose(); await h.close(); }
});
