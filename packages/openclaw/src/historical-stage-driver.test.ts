import assert from "node:assert/strict";
import { test } from "node:test";
import { createSessionAccess } from "./host/session-access.ts";
import { gate, target } from "./host/capture-test-fixture.ts";
import { historicalFixture, native, ok } from "./historical-driver-test-fixture.ts";
import type { Completion, Operation, TelemetryObserver } from "./telemetry.ts";

function telemetry() {
  const outcomes: [Operation, Completion][] = [];
  const observer: TelemetryObserver = { begin(stage) { return { end(value) { outcomes.push([stage, value]); } }; }, work() {}, store() {} };
  return { observer, outcomes };
}

test("historical source -> production workers/recorder -> independent checkpoints and derivations, ordinary state unchanged", async () => {
  const t = telemetry(), h = await historicalFixture({ telemetry: t.observer });
  try {
    const before = await h.ordinary();
    const input = await h.access.forHistoricalImport(h.descriptor).prepareObserver(); assert.ok(input);
    assert.equal(await h.driver(h.context()), "yield", JSON.stringify(h.diagnostics));
    assert.deepEqual(h.calls, ["observer", "reflector"]); assert.deepEqual(h.diagnostics, []);
    for (const prompt of h.prompts) {
      assert.deepEqual(prompt.provenance, { kind: "historical_snapshot", acceptance: "acceptance_unknown" });
      assert.deepEqual(prompt.orientation, []);
    }
    const [o] = await h.records("observation"), [r] = await h.records("reflection");
    assert.deepEqual(o.record.derivation, { kind: "observation", sources: input.entries.map(e => e.source) });
    assert.deepEqual(r.record.derivation, { kind: "reflection", observationIds: [o.header.id] });
    for (const item of [o, r]) {
      assert.deepEqual(item.header.origin, { kind: "historical_snapshot", acceptance: "acceptance_unknown" });
      assert.deepEqual(item.record.metadata.sourceTime, { kind: "unix_millis", value: "123456789" });
      assert.deepEqual(item.record.metadata.eventTime, { kind: "unknown" });
      assert.ok(item.record.metadata.policyRevision);
    }
    const observerRequest = h.requests[0]; assert.equal(observerRequest.stage, "observer"); if (observerRequest.stage !== "observer") assert.fail();
    assert.deepEqual(observerRequest.sources.map(s => s.fields.capturedJson), h.entries.map(e => e.rawJson));
    assert.deepEqual(observerRequest.sources.map(s => s.source), input.entries.map(e => e.source));
    const reflectorRequest = h.requests[1]; assert.equal(reflectorRequest.stage, "reflector"); if (reflectorRequest.stage !== "reflector") assert.fail();
    assert.equal(reflectorRequest.observations[0].contentDigest, o.header.payloadDigest);
    assert.deepEqual(reflectorRequest.observations[0].sourceTime, o.record.metadata.sourceTime);
    assert.deepEqual((await h.progress("observer")).cursor, { stage: "observer", nextOrdinal: "2", fragment: null });
    assert.deepEqual((await h.progress("reflector")).cursor, { stage: "reflector", after: o.header.coordinate });
    for (const stage of ["observer", "reflector"] as const) {
      const p = await h.progress(stage); assert.equal(p.revision, "1"); assert.match(p.lastBatchId!, /^[a-f0-9-]{36}$/);
      assert.deepEqual(p.lastResult?.recordIds, [stage === "observer" ? o.header.id : r.header.id]);
    }
    assert.deepEqual(await h.dispositions(), input.entries.map(e => ({ ordinal: e.ordinal, disposition: { kind: "examined" } })));
    assert.deepEqual(await h.ordinary(), before, "captures/windows/membership/projection are not historical progress");
    assert.deepEqual(t.outcomes, [["observer", { outcome: "saved", records: 1 }], ["reflector", { outcome: "saved", records: 1 }]]);
    h.finish("yield"); assert.equal(await h.driver(h.context()), "caught_up"); assert.deepEqual(h.finish("caught_up"), []);
    assert.deepEqual(h.calls, ["observer", "reflector"]);
  } finally { await h.close(); }
});

test("historical header and notices use normal clean-empty examination over the complete mixed input", async () => {
  const raws = [
    JSON.stringify({ type: "session", version: 3, id: "header", cwd: "/recorded/not-current", timestamp: "original" }),
    JSON.stringify({ type: "message", id: "notice", parentId: "header", message: { role: "custom", customType: "openclaw.system-note", content: "recorded informational notice", display: false, excludeFromContext: true } }),
    JSON.stringify({ type: "custom_message", id: "yield", parentId: "notice", customType: "openclaw.sessions_yield", content: "recorded pause", display: false, excludeFromContext: true, details: { source: "recorded", message: "different original detail" } }),
    JSON.stringify({ type: "message", id: "ordinary", parentId: "yield", message: { role: "user", content: "ordinary historical message" } }),
  ];
  const t = telemetry(), h = await historicalFixture({ empty: "both", telemetry: t.observer,
    entries: raws.map(rawJson => { const event = JSON.parse(rawJson); return { rawJson, native: { entryId: event.id, parentEntryId: event.parentId ?? null, timestamp: { kind: "unknown" as const } } }; }) });
  try {
    const before = await h.ordinary();
    const input = await h.access.forHistoricalImport(h.descriptor).prepareObserver(); assert.ok(input);
    assert.equal(await h.driver(h.context()), "yield", JSON.stringify(h.diagnostics));
    assert.deepEqual(h.calls, ["observer"]); assert.deepEqual(h.diagnostics, []);
    assert.deepEqual(h.prompts[0].provenance, { kind: "historical_snapshot", acceptance: "acceptance_unknown" });
    const request = h.requests[0]; assert.equal(request.stage, "observer"); if (request.stage !== "observer") assert.fail();
    assert.deepEqual(request.sources.map(s => s.fields.capturedJson), raws);
    assert.deepEqual(request.sources.map(s => s.source), input.entries.map(e => e.source));
    assert.ok(request.sources.every(s => s.fields.excludedPaths.length === 0));
    assert.deepEqual((await h.progress("observer")).cursor, { stage: "observer", nextOrdinal: "4", fragment: null });
    assert.equal((await h.progress("observer")).revision, "1");
    assert.deepEqual((await h.progress("observer")).lastResult?.recordIds, []);
    assert.deepEqual(await h.dispositions(), input.entries.map(e => ({ ordinal: e.ordinal, disposition: { kind: "examined" } })));
    assert.deepEqual(await h.records("observation"), []); assert.deepEqual(await h.records("reflection"), []);
    assert.equal((await h.progress("reflector")).revision, "0");
    assert.deepEqual(t.outcomes, [["observer", { outcome: "clean_empty", records: 0 }]]);
    assert.deepEqual(await h.ordinary(), before);
    h.finish("yield"); assert.equal(await h.driver(h.context()), "caught_up"); assert.deepEqual(h.calls, ["observer"]);
  } finally { await h.close(); }
});

for (const empty of ["observer", "reflector", "both"] as const) test(`clean-empty ${empty} commits examined progress without fabricated records`, async () => {
  const t = telemetry(), h = await historicalFixture({ empty, telemetry: t.observer });
  try {
    assert.equal(await h.driver(h.context()), "yield");
    assert.equal((await h.progress("observer")).revision, "1");
    assert.equal((await h.dispositions()).length, 2);
    assert.equal((await h.records("observation")).length, empty === "reflector" ? 1 : 0);
    assert.equal((await h.records("reflection")).length, 0);
    assert.equal((await h.progress("reflector")).revision, empty === "reflector" ? "1" : "0");
    assert.deepEqual(t.outcomes, empty === "reflector" ? [["observer", { outcome: "saved", records: 1 }], ["reflector", { outcome: "clean_empty", records: 0 }]]
      : [["observer", { outcome: "clean_empty", records: 0 }]]);
  } finally { await h.close(); }
});

test("failed Reflector preserves saved Observer; explicit later wake and reopened access resume without reobserving", async () => {
  let failed = true;
  const t = telemetry(), h = await historicalFixture({ telemetry: t.observer, returned: (r, stage) => stage === "reflector" && failed ? { status: "error", code: "UNCLEAN_TERMINAL" } : r });
  try {
    assert.equal(await h.driver(h.context()), "failed");
    const saved = await h.progress("observer"); assert.equal(saved.revision, "1"); assert.equal((await h.progress("reflector")).revision, "0");
    assert.deepEqual(h.diagnostics, ["OM_STAGE_WORKER_REFUSED"]);
    assert.equal(h.details[0]?.stage, "reflector"); assert.equal(h.details[0]?.workerCode, "UNCLEAN_TERMINAL"); assert.equal(h.details[0]?.branch, "error_result");
    assert.deepEqual(h.finish("failed"), []); failed = false;
    await h.binding.dispose();
    const a = await createSessionAccess({ agentId: "main", sessionKey: "agent:main:main", sessionId: "old" }, {
      host: h.f.host, config: h.f.config, environment: target, loadSdk: async () => h.f.sdk, loadStore: async () => h.store });
    assert.equal(a.status, "attached"); if (a.status !== "attached") assert.fail();
    try {
      assert.equal(h.wake().length, 1);
      assert.deepEqual(await a.binding.discoverScopes(), [h.scope]);
      const context = { ...h.context(), access: a.binding.forScope(h.scope), binding: a.binding, signal: a.binding.signal };
      assert.equal(await h.driver(context), "yield");
      assert.deepEqual(h.calls, ["observer", "reflector", "reflector"]); assert.deepEqual(await h.progress("observer"), saved);
      assert.equal((await h.progress("reflector")).revision, "1");
      assert.deepEqual(t.outcomes.map(([s, v]) => [s, v.outcome]), [["observer", "saved"], ["reflector", "refused"], ["reflector", "saved"]]);
    } finally { await a.binding.dispose(); }
  } finally { await h.close(); }
});

test("one Observer page and one Reflector page per pass; reopen advances only persisted import cursors", async () => {
  const h = await historicalFixture({ count: 33 });
  try {
    const before = await h.ordinary();
    for (const end of ["16", "32", "33"]) {
      assert.equal(await h.driver(h.context()), "yield");
      assert.deepEqual((await h.progress("observer")).cursor, { stage: "observer", nextOrdinal: end, fragment: null }); h.finish("yield");
    }
    assert.deepEqual(h.requests.filter(r => r.stage === "observer").map(r => r.sources.length), [16, 16, 1]);
    assert.deepEqual(h.calls, ["observer", "reflector", "observer", "reflector", "observer", "reflector"]);
    assert.equal((await h.progress("observer")).revision, "3"); assert.equal((await h.progress("reflector")).revision, "3");
    assert.equal((await h.dispositions()).length, 33); assert.deepEqual(await h.ordinary(), before);
    assert.equal(await h.driver(h.context()), "caught_up"); h.finish("caught_up");
  } finally { await h.close(); }
});

test("descriptor snapshot and all nine dispatch/access scope dimensions refuse before historical capability or workers", async () => {
  const h = await historicalFixture();
  try {
    const mutable = structuredClone(h.descriptor), driver = h.makeDriver(mutable);
    (mutable as any).importId = "changed"; mutable.scope.agentId = "foreign";
    let capabilities = 0;
    for (const field of Object.keys(h.scope)) for (const side of ["dispatch", "access", "refresh"] as const) {
      const context = h.context({ forHistoricalImport() { capabilities++; assert.fail("foreign capability"); } });
      const changed = { ...h.scope, [field]: h.scope[field as keyof typeof h.scope] === null ? "foreign" : field === "incarnation" ? "99" : "foreign" };
      const dispatch = { ...context.dispatch, scope: changed };
      const supplied = side === "dispatch" ? { ...context, dispatch }
        : side === "access" ? { ...context, access: { ...context.access, scope: changed } } : { ...context, refresh: () => dispatch };
      assert.equal(await driver(supplied), "failed", `${side}:${field}`);
    }
    assert.equal(capabilities, 0); assert.deepEqual(h.calls, []); assert.equal((await h.progress("observer")).revision, "0");
    assert.equal(await driver(h.context()), "yield", "construction owns original descriptor");
    let touched = false;
    assert.throws(() => h.makeDriver({ ...h.descriptor, get importId() { touched = true; return "history"; } })); assert.equal(touched, false);
  } finally { await h.close(); }
});

for (const kind of ["unknown", "non-message", "oversized"] as const) test(kind === "oversized" ? "supported near-2MiB text prepares one fragment without whole-event disposition" : `unsupported ${kind} refuses whole page without dispositions/model`, async () => {
  const entries = [{ rawJson: JSON.stringify(kind === "non-message" ? { type: "custom", id: "native-0", parentId: null, data: "unsupported" }
    : { type: "message", id: "native-0", parentId: null, message: { role: "user", content: kind === "oversized" ? "x".repeat(2 * 1024 * 1024 - 200) : "unknown", ...(kind === "unknown" ? { opaque: true } : {}) } }),
    native: { entryId: "native-0", parentEntryId: null, timestamp: { kind: "unknown" } as const } }];
  const h = await historicalFixture({ entries });
  try {
    if (kind === "oversized") {
      assert.equal(await h.driver(h.context()), "yield"); assert.deepEqual(h.calls, ["observer"]);
      const p = await h.progress("observer"); assert.equal(p.revision, "1"); assert.equal(p.cursor.stage, "observer");
      if (p.cursor.stage !== "observer") assert.fail(); assert.equal(p.cursor.nextOrdinal, "0"); assert.equal(p.cursor.fragment?.nextFragment, "1");
    } else {
      assert.equal(await h.driver(h.context()), "failed"); assert.deepEqual(h.calls, []);
      assert.equal((await h.progress("observer")).revision, "0");
    }
    assert.deepEqual(await h.dispositions(), []);
  } finally { await h.close(); }
});

for (const kind of ["missing", "changed", "manifest", "unclean", "no-submission", "cancelled", "retired"] as const) test(`${kind} input/terminal authority withholds historical publication`, async () => {
  let commits = 0;
  const h = await historicalFixture({ inputEvent: kind === "missing" || kind === "changed" ? kind : undefined,
    unclean: kind === "unclean", noSubmission: kind === "no-submission",
    store: s => ({ ...s, async commitHistoricalObserver(r) { commits++; return s.commitHistoricalObserver(r); } }),
    beforeModel: async (_stage, h) => {
      if (kind === "cancelled") h.binding.close();
      if (kind === "retired") ok(await native.runtimeStore.retire({ databasePath: h.request.databasePath, scope: h.scope }));
    }, returned: (r) => kind === "manifest" && r.status === "finished" ? { ...r, preparedInput: { ...r.preparedInput, manifestHash: "0".repeat(64) } } : r });
  try {
    assert.equal(await h.driver(h.context()), "failed", JSON.stringify(h.diagnostics)); assert.equal(commits, 0); assert.equal(h.calls.length, 1);
    if (kind !== "retired") { assert.equal((await h.progress("observer")).revision, "0"); assert.deepEqual(await h.dispositions(), []); }
    assert.deepEqual(h.finish("failed"), []);
  } finally { await h.close(); }
});

test("issued historical commit settles under closure, unconfirmed identity retained with no write/inference retry", async () => {
  const entered = gate(), release = gate(), t = telemetry(); let commits = 0, batchId: string | undefined;
  const h = await historicalFixture({ telemetry: t.observer, store: s => ({ ...s, async commitHistoricalObserver(r) {
    commits++; batchId = r.batchId; const result = s.commitHistoricalObserver(r); entered.release(); await release.promise; return result;
  } }) });
  try {
    let settled = false;
    const running = h.driver(h.context()).then(outcome => { settled = true; return outcome; });
    await Promise.race([entered.promise, running.then(r => assert.fail(`early outcome ${r}: ${h.diagnostics}`))]);
    let disposed = false; const closing = h.binding.dispose().then(() => { disposed = true; }); await Promise.resolve();
    assert.equal(settled, false); assert.equal(disposed, false);
    release.release(); assert.equal(await running, "failed"); await closing;
    assert.equal(commits, 1); assert.deepEqual(h.calls, ["observer"]); assert.deepEqual(h.diagnostics, ["OM_STAGE_COMMIT_UNCONFIRMED"]);
    assert.equal((await h.progress("observer")).lastBatchId, batchId); assert.equal((await h.progress("observer")).revision, "1");
    assert.deepEqual(t.outcomes, [["observer", { outcome: "unconfirmed" }]]); assert.deepEqual(h.finish("failed"), []);
  } finally { release.release(); await h.close(); }
});

for (const kind of ["revision", "cursor", "ids", "lost"] as const) test(`historical commit ${kind} acknowledgement remains unconfirmed, no second effect`, async () => {
  let commits = 0;
  const h = await historicalFixture({ store: s => ({ ...s, async commitHistoricalObserver(r) {
    commits++; const reply = await s.commitHistoricalObserver(r);
    if (kind === "lost") throw Error("synthetic lost reply");
    assert.equal(reply.status, "ok"); if (reply.status !== "ok") return reply;
    return { ...reply, result: { ...reply.result, ...(kind === "revision" ? { stageRevision: "2" }
      : kind === "cursor" ? { cursor: { stage: "observer" as const, nextOrdinal: "1", fragment: null } } : { recordIds: [] }) } };
  } }) });
  try {
    assert.equal(await h.driver(h.context()), "failed"); assert.equal(commits, 1); assert.deepEqual(h.calls, ["observer"]);
    assert.equal((await h.progress("observer")).revision, "1"); assert.deepEqual(h.finish("failed"), []);
    assert.equal(h.diagnostics.length, 1);
  } finally { await h.close(); }
});

test("Reflector finite pages use original payload metadata and do not reobserve seeded progress", async () => {
  const h = await historicalFixture({ count: 2 });
  try {
    const input = ok(await h.store.prepareHistoricalObserver({ ...h.request, limit: 1, maxBytes: 2097152 })); assert.ok(input);
    // Seed 65 legal observations in two actual-store batches; the driver may consume only one finite Reflector page per pass.
    const records = Array.from({ length: 64 }, (_, i) => ({ id: `seed-${i}`, text: `historical observation ${i}`, derivation: { kind: "observation" as const, sources: [input.entries[0].source] },
      metadata: { sourceTime: input.entries[0].source.timestamp, eventTime: { kind: "unknown" as const }, importance: "high" as const,
        proposedClassification: { kind: "not_configured" as const }, admittedClassification: { kind: "not_configured" as const }, policyRevision: null, explanation: null } }));
    ok(await h.store.commitHistoricalObserver({ databasePath: h.request.databasePath, scope: h.scope, input, batchId: "seed", records,
      dispositions: input.entries.map(e => ({ ordinal: e.ordinal, disposition: { kind: "examined" } })) }));
    const tail = ok(await h.store.prepareHistoricalObserver({ ...h.request, limit: 1, maxBytes: 2097152 })); assert.ok(tail);
    const last = { ...records[0], id: "seed-last", derivation: { kind: "observation" as const, sources: [tail.entries[0].source] } };
    ok(await h.store.commitHistoricalObserver({ databasePath: h.request.databasePath, scope: h.scope, input: tail, batchId: "seed-tail", records: [last],
      dispositions: tail.entries.map(e => ({ ordinal: e.ordinal, disposition: { kind: "examined" } })) }));
    assert.equal(await h.driver(h.context()), "yield", JSON.stringify(h.diagnostics)); assert.deepEqual(h.calls, ["reflector"]);
    assert.equal((await h.progress("reflector")).revision, "1");
    const request = h.requests[0]; assert.equal(request.stage, "reflector"); if (request.stage !== "reflector") assert.fail();
    assert.equal(request.observations.length, 64); assert.ok(request.observations.every(o => o.contentDigest.startsWith("om-record-payload-v1-sha256:")));
    assert.deepEqual((await h.records("reflection"))[0].record.derivation, { kind: "reflection", observationIds: records.map(r => r.id) });
    h.finish("yield"); assert.equal(await h.driver(h.context()), "yield");
    assert.deepEqual(h.calls, ["reflector", "reflector"]); assert.equal((await h.progress("observer")).revision, "2");
    assert.equal((await h.progress("reflector")).revision, "2");
    assert.deepEqual((await h.records("reflection"))[1].record.derivation, { kind: "reflection", observationIds: [last.id] });
  } finally { await h.close(); }
});
