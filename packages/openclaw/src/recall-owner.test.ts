import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { MemoryRecord, RuntimeResult, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import { actualStore, addonPath, captureFixture, gate, target } from "./host/capture-test-fixture.ts";
import { createSessionAccess } from "./host/session-access.ts";
import { createActorRecall } from "./recall.ts";

const activation = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };
const context = () => ({ ...activation, assertInvocationCurrent() {}, assertCompleteResult(_text: string) {} });
const native = loadNativeBinding(addonPath), maxBytes = 2 * 1024 * 1024;
function ok<T>(reply: RuntimeResult<T>): T { assert.equal(reply.status, "ok", JSON.stringify(reply)); if (reply.status !== "ok") assert.fail(); return reply.result; }
function record(id: string, derivation: MemoryRecord["derivation"], text = id, restricted = false): MemoryRecord {
  const classification = restricted ? { kind: "uncertain" as const, catalogId: null, labelIds: [], basis: null, explanation: "synthetic deny" } : { kind: "not_configured" as const };
  return { id, text, derivation, metadata: { sourceTime: { kind: "unknown" }, eventTime: { kind: "unknown" }, importance: "high",
    proposedClassification: classification, admittedClassification: classification, policyRevision: null, explanation: null } };
}
async function fixture(textBytes = 0, collision = false) {
  const f = await captureFixture({ enabled: true, lookbackDays: null }), store = actualStore();
  const turn = f.turn(); Object.assign(turn.admission, { rawSeq: 2, activeMessagePosition: 2, effectiveParentId: "fragment" });
  Object.assign(turn.terminal, { rawSeq: 3, activeMessagePosition: 3 });
  const consumer = f.consumer(); assert.equal((await consumer.commitTurn(turn)).status, "committed"); await consumer.dispose();
  const events = [{ type: "message", id: "history", parentId: null, message: { role: "user", content: "synthetic retained é" } },
    { type: "message", id: "fragment", parentId: "history", message: { role: "user", content: "fragment-only é ".repeat(12000) } },
    { type: "message", id: "user-entry", parentId: "fragment", message: turn.messages[0] },
    { type: "message", id: "terminal", parentId: "user-entry", message: turn.messages[1] }];
  const options = { host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => store };
  const attached = await createSessionAccess(activation, { ...options, loadHistoryIntakeModule: async () => ({ loadTranscriptEvents: async () => events }), loadHistoricalObserverPreparation: async () => native });
  assert.equal(attached.status, "attached"); if (attached.status !== "attached") assert.fail();
  const access = attached.binding, scope = (await access.discoverScopes())[0], databasePath = access.identity.databasePath;
  assert.equal(access.forScope(scope).ownerRecall, undefined, "background attachments never receive actor recall authority");
  const scoped = { databasePath, scope }, expected = ok(await store.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
  let eventRaw = "", parentRaw = "", fragmentDigest = "";
  try {
    await access.intakeHistory!(scope);
    const whole = await access.prepareHistoricalObserver!(scope); if (whole.kind !== "whole") assert.fail(JSON.stringify(whole));
    eventRaw = whole.input.entries[0].rawJson;
    ok(await store.commitInstalledHistoricalObserver({ ...owned, scope: whole.input.descriptor.scope, batchId: "event", input: whole.input, dispositions: whole.dispositions,
      records: [record("owner-event", { kind: "observation", sources: [whole.input.entries[0].source] }, textBytes ? "é".repeat(textBytes) : "event observation")] }));
    for (let i = 0; ; i++) {
      const unit = await access.prepareHistoricalObserver!(scope); if (unit.kind !== "fragment") assert.fail(JSON.stringify(unit));
      parentRaw = unit.input.entry.rawJson;
      if (i === 0) fragmentDigest = unit.sources[0].source.contentDigest;
      ok(await store.commitInstalledHistoricalObserverFragment({ ...owned, scope: unit.input.descriptor.scope, batchId: `fragment-${i}`, input: unit.input,
        records: i === 0 ? [record("owner-fragment", { kind: "observation", sources: [unit.sources[0].source] })] : [] }));
      if (i === unit.input.plan.fragments.length - 1) break;
    }
    const history = ok(await store.prepareOwnerReflector({ ...owned, limit: 64, maxBytes }));
    ok(await store.commitOwnerReflector({ ...scoped, batchId: "history-reflection", input: history,
      records: [record("owner-history-reflection", { kind: "reflection", observationIds: ["owner-event", "owner-fragment"] }, textBytes ? "雪".repeat(textBytes) : "history reflection")] }));
    const live = ok(await store.prepareInstalledObserver({ ...owned, maxBytes })); if (live.status !== "ready") assert.fail(JSON.stringify(live));
    ok(await store.commitInstalledObserver({ ...owned, batchId: "live", input: live.input,
      records: [record("owner-live", { kind: "observation", sources: [live.input.messages[0].binding.source] }),
        record("owner-denied", { kind: "observation", sources: [live.input.messages[1].binding.source] }, "SECRET denied memory", true),
        ...(collision ? [record(live.input.messages[0].binding.source.entryId, { kind: "observation", sources: [live.input.messages[0].binding.source] })] : [])] }));
    const page = ok(await store.prepareOwnerReflector({ ...owned, limit: 64, maxBytes }));
    ok(await store.commitOwnerReflector({ ...scoped, batchId: "live-reflection", input: page,
      records: [record("owner-live-reflection", { kind: "reflection", observationIds: ["owner-live"] })] }));
    return { f, store, scoped, owned, options, eventRaw, parentRaw, fragmentDigest, live: live.input };
  } finally { await access.dispose(); }
}
function actor(x: Awaited<ReturnType<typeof fixture>>, runtime = x.store, ctx = context()) {
  const owner = createActorRecall({ ...x.options, loadStore: async () => runtime });
  const tools = owner.toolFactory.create(ctx); assert.ok(tools);
  return { owner, tool: tools[0], async read(id: string, cursor?: string) {
    const result = await tools[0].execute("actor-read", { id, ...(cursor ? { cursor } : {}) }); return JSON.parse(result.content[0].text);
  } };
}

test("actor owner recall: real addon traverses mixed events/fragments/accepted provenance without graph hydration or source writes", async () => {
  const x = await fixture(); let a: ReturnType<typeof actor> | undefined;
  try {
    const reads: string[] = [], forbidden = async () => assert.fail("actor recall must not hydrate the graph, reread native history or write sources");
    const runtime: RuntimeStore = { ...x.store, page: forbidden, read: forbidden, readOwnerActiveMemorySnapshot: forbidden, prepareObserver: forbidden,
      prepareInstalledObserver: forbidden, readHistoricalEntriesBound: forbidden, capture: forbidden, commitInstalledObserver: forbidden,
      async readOwnerRecordBound(r) { reads.push(r.header.id); return x.store.readOwnerRecordBound(r); },
      async readTerminalSourceBound(r) { reads.push(r.header.reference.origin.kind); return x.store.readTerminalSourceBound(r); } };
    a = actor(x, runtime);
    const before = await readFile(x.scoped.databasePath), progress = await Promise.all([x.store.readCheckpoint(x.scoped), x.store.readInstalledObserverProgress(x.owned), x.store.readOwnerReflectorProgress(x.owned)]);
    const history = await a.read("owner-history-reflection"), live = await a.read("owner-live-reflection");
    assert.equal(history.complete, true, JSON.stringify(history)); assert.equal(live.complete, true, JSON.stringify(live));
    assert.deepEqual(history.nodes.slice(0, 3).map((n: any) => n.id), ["owner-history-reflection", "owner-event", "owner-fragment"]);
    const event = history.nodes.find((n: any) => n.representation === "historical_event"), fragment = history.nodes.find((n: any) => n.representation === "historical_fragment");
    assert.equal(event.rawJson, x.eventRaw); assert.equal(event.provenance.acceptance, "acceptance_unknown");
    assert.notEqual(fragment.rawJson, x.parentRaw); assert.ok(fragment.rawJson.length < x.parentRaw.length);
    assert.equal(createHash("sha256").update("om-historical-fragment-body-v1\0").update(fragment.rawJson).digest("hex"), x.fragmentDigest);
    assert.equal(fragment.provenance.acceptance, "acceptance_unknown");
    const accepted = live.nodes.find((n: any) => n.representation === "accepted_delivery");
    assert.equal(accepted.rawJson, x.live.messages[0].rawJson); assert.equal(accepted.rawJson.includes("answer"), false);
    assert.equal(reads.includes("owner-denied"), false, "unrelated owner payload is never loaded");
    assert.deepEqual(reads.filter(r => ["accepted", "historical_event", "historical_fragment"].includes(r)).sort(), ["accepted", "historical_event", "historical_fragment"]);
    assert.deepEqual(await Promise.all([x.store.readCheckpoint(x.scoped), x.store.readInstalledObserverProgress(x.owned), x.store.readOwnerReflectorProgress(x.owned)]), progress);
    assert.deepEqual(await readFile(x.scoped.databasePath), before);
    // Same physical database and session key do not grant another incarnation access.
    x.f.setSession("replacement"); await assert.rejects(a.read("owner-event"), /^Error: om_recall_refused$/);
    const replacement = actor(x, runtime, { ...context(), sessionId: "replacement" });
    try { assert.equal((await replacement.read("owner-event")).status, "missing"); } finally { await replacement.owner.dispose(); }
  } finally { await a?.owner.dispose(); await x.f.clean(); }
});

test("actor owner recall: classification denial and foreign/changed provenance refuse before body hydration", async () => {
  const x = await fixture();
  try {
    for (const mode of ["denied", "foreign", "source", "source_large"] as const) {
      let bodies = 0;
      const runtime: RuntimeStore = { ...x.store,
        async readOwnerRecordHeader(r) {
          const reply = await x.store.readOwnerRecordHeader(r);
          return mode === "foreign" && reply.status === "ok" && reply.result.header ? { ...reply, result: { ...reply.result,
            header: { ...reply.result.header, owner: { ...reply.result.header.owner, sessionId: "foreign" } } } } : reply;
        },
        async readTerminalSourceHeader(r) {
          const reply = await x.store.readTerminalSourceHeader(r);
          return mode === "source" && reply.status === "ok" && reply.result ? { ...reply, result: { ...reply.result,
            reference: { ...reply.result.reference, scope: { ...reply.result.reference.scope, sessionId: "foreign" } } } } : reply;
        },
        async readOwnerRecordBound(r) { bodies++; return x.store.readOwnerRecordBound(r); },
        async readTerminalSourceBound(_r) {
          if (mode === "source_large") return { wireVersion: 3, status: "error", code: "TOO_LARGE" };
          assert.fail("denied/foreign sources must never hydrate");
        },
      };
      const a = actor(x, runtime);
      try {
        const page = await a.read(mode === "denied" ? "owner-denied" : "owner-live");
        assert.equal(page.complete, false); assert.equal(JSON.stringify(page).includes("SECRET"), false);
        if (mode === "denied") { assert.equal(page.nodes[0].status, "denied"); assert.equal(bodies, 0); }
        if (mode === "foreign") { assert.equal(page.status, "unavailable"); assert.equal(bodies, 0); }
        if (mode === "source") { assert.equal(page.nodes.at(-1).status, "unavailable"); assert.equal(bodies, 1); }
        if (mode === "source_large") { assert.equal(page.nodes.at(-1).status, "too_large"); assert.equal(bodies, 1); }
      } finally { await a.owner.dispose(); }
    }
  } finally { await x.f.clean(); }
});

test("actor owner recall: bounded cursors retain their original graph cut across source arrivals", async () => {
  const x = await fixture(16000); let a: ReturnType<typeof actor> | undefined;
  try {
    const cuts: string[] = [];
    a = actor(x, { ...x.store, async readOwnerRecordBound(r) { cuts.push(r.upperRevision); return x.store.readOwnerRecordBound(r); } },
      { ...context(), assertCompleteResult(text: string) { if (Buffer.byteLength(text) > 120000) throw Error("synthetic actor result budget"); } });
    const first = await a.read("owner-history-reflection"); assert.ok(first.cursor); assert.equal(first.complete, false);
    assert.ok(Buffer.byteLength(JSON.stringify(first)) <= 120000);
    const foreign = actor(x);
    try { await assert.rejects(foreign.read("owner-history-reflection", first.cursor), /^Error: om_recall_refused$/); } finally { await foreign.owner.dispose(); }
    const consumer = x.f.consumer();
    try { assert.deepEqual(await consumer.commitTurn(x.f.turn("unrelated-source-arrival")), { status: "committed" }); } finally { await consumer.dispose(); }
    const nodes = [...first.nodes]; let cursor = first.cursor, pages = 1;
    while (cursor) {
      const page = await a.read("owner-history-reflection", cursor); nodes.push(...page.nodes); cursor = page.cursor;
      assert.ok(Buffer.byteLength(JSON.stringify(page)) <= 120000);
      if (!cursor) assert.equal(page.complete, true, JSON.stringify(nodes.map(n => ({ id: n.id, status: n.status, bytes: Buffer.byteLength(JSON.stringify(n)) })))); assert.ok(++pages < 8);
    }
    assert.deepEqual(nodes.map((n: any) => n.kind), ["record", "record", "record", "source", "source"]);
    assert.equal(new Set(cuts).size, 1, "continuations must never select a new cut");
    await assert.rejects(a.read("owner-history-reflection", first.cursor), /^Error: om_recall_refused$/);
    const tiny = actor(x, x.store, { ...context(), assertCompleteResult(text: string) { if (text.length > 350) throw Error("tiny result budget"); } });
    try {
      const page = await tiny.read("owner-history-reflection");
      assert.deepEqual(page.nodes, [{ id: "owner-history-reflection", kind: "record", status: "too_large" }]);
      assert.equal(page.complete, false); assert.equal(page.traversalExhausted, true); assert.equal(page.cursor, undefined);
    } finally { await tiny.owner.dispose(); }
  } finally { await a?.owner.dispose(); await x.f.clean(); }
});

test("actor owner recall: legacy-source/common-record collision is ambiguous without reading either payload", async () => {
  const x = await fixture(0, true); let a: ReturnType<typeof actor> | undefined;
  try {
    const forbidden = async () => assert.fail("ambiguous lookup cannot read any body");
    a = actor(x, { ...x.store, readRecordBound: forbidden, readSourceBound: forbidden, readOwnerRecordBound: forbidden, readTerminalSourceBound: forbidden });
    assert.deepEqual(await a.read(x.live.messages[0].binding.source.entryId), { status: "ambiguous", complete: false });
  } finally { await a?.owner.dispose(); await x.f.clean(); }
});

test("actor owner recall: expired invocation after owner metadata prevents all payload reads", async () => {
  const x = await fixture(), entered = gate(), release = gate(); let a: ReturnType<typeof actor> | undefined, valid = true;
  try {
    a = actor(x, { ...x.store, async readOwnerRecordHeader(r) { const result = await x.store.readOwnerRecordHeader(r); entered.release(); await release.promise; return result; },
      readOwnerRecordBound: async () => assert.fail("revoked header is not a body grant") },
      { ...context(), assertInvocationCurrent() { if (!valid) throw Error("expired"); } });
    const pending = a.read("owner-live"), rejected = assert.rejects(pending, /^Error: om_recall_refused$/);
    await entered.promise; valid = false; release.release(); await rejected;
  } finally { release.release(); await a?.owner.dispose(); await x.f.clean(); }
});

for (const mode of ["invocation", "delete", "config", "identity"] as const) test(`actor owner recall: ${mode} revocation withholds late typed source and joins issued reads`, async () => {
  const x = await fixture(), entered = gate(), release = gate(); let a: ReturnType<typeof actor> | undefined, valid = true;
  try {
    a = actor(x, { ...x.store, async readTerminalSourceBound(r) { const result = await x.store.readTerminalSourceBound(r); entered.release(); await release.promise; return result; } },
      { ...context(), assertInvocationCurrent() { if (!valid) throw Error("expired"); } });
    const pending = a.read("owner-event"), rejected = assert.rejects(pending, /^Error: om_recall_refused$/);
    await entered.promise;
    let cleanup = Promise.resolve();
    if (mode === "invocation") valid = false;
    if (mode === "delete") cleanup = a.owner.invalidate(activation);
    if (mode === "config") x.f.cfg.plugins.entries["observational-memory"].enabled = false;
    if (mode === "identity") x.f.setSession("replacement");
    let joined = false; const disposing = a.owner.dispose().then(() => { joined = true; });
    await Promise.resolve(); assert.equal(joined, false); release.release(); await rejected; await cleanup; await disposing;
  } finally { release.release(); await a?.owner.dispose(); await x.f.clean(); }
});
