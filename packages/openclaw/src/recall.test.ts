import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import { createActorRecall } from "./recall.ts";
import { createSessionAccess } from "./host/session-access.ts";
import { actualStore, captureFixture, gate, target } from "./host/capture-test-fixture.ts";
import type { MemoryRecord, RuntimeStore } from "@efpiva/observational-memory/runtime-store";

type Fixture = Awaited<ReturnType<typeof captureFixture>>;
const activation = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };
const context = () => ({ ...activation, assertInvocationCurrent() {}, assertCompleteResult(_text: string) {} });
function manager(f: Fixture, store: RuntimeStore = actualStore()) {
  return createActorRecall({ host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => store });
}
function tool(owner: ReturnType<typeof manager>, ctx: unknown = context()) {
  const tools = owner.toolFactory.create(ctx); assert.ok(tools); assert.equal(tools.length, 1); return tools[0];
}
function page(result: Awaited<ReturnType<ReturnType<typeof tool>["execute"]>>) { return JSON.parse(result.content[0].text); }
async function seed(f: Fixture, textBytes?: number, incarnation = "old") {
  const sourceActivation = { ...activation, sessionId: incarnation };
  const consumer = f.consumer(); await consumer.commitTurn(f.turn(`accepted:${incarnation}`, incarnation)); await consumer.dispose();
  const store = actualStore(), attachment = await createSessionAccess(sourceActivation, { host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => store });
  assert.equal(attachment.status, "attached"); if (attachment.status !== "attached") assert.fail();
  const access = attachment.binding, scope = (await access.discoverScopes())[0], databasePath = access.identity.databasePath;
  try {
    const scoped = access.forScope(scope), input = await scoped.prepareObserver(); assert.ok(input);
    const observation: MemoryRecord = { id: "observation", text: textBytes ? "o".repeat(textBytes) : "An admitted observation.", metadata: {
      sourceTime: { kind: "unknown" }, eventTime: { kind: "unknown" }, importance: "high", proposedClassification: { kind: "not_configured" }, admittedClassification: { kind: "not_configured" }, policyRevision: "fixture", explanation: null,
    }, derivation: { kind: "observation", sources: input.messages.map(m => m.binding.source) } };
    assert.equal((await store.commitObserver({ databasePath, scope, input, batchId: "observer", records: [observation] })).status, "ok");
    const reflect = await scoped.prepareReflector(); assert.ok(reflect);
    const reflection: MemoryRecord = { ...observation, id: "reflection", text: textBytes ? "r".repeat(textBytes) : "A reflection backed by the observation.", derivation: { kind: "reflection", observationIds: [observation.id] } };
    assert.equal((await store.commitReflector({ databasePath, scope, input: reflect, batchId: "reflector", records: [reflection] })).status, "ok");
    return { store, scope, databasePath, locator: access.locator, input, observation, reflection };
  } finally { await access.dispose(); }
}

test("trusted V2 facade snapshots identity and receiver; missing, contradictory and worker contexts have no tool", async () => {
  const f = await captureFixture(); let calls = 0;
  const recall = manager(f, { ...actualStore(), async discoverScopes() { calls++; assert.fail(); } });
  try {
    for (const ctx of [{}, { ...context(), agentId: undefined }, { ...context(), sessionKey: "main" }, { ...context(), agentId: "foreign" }, { ...context(), agentId: "om-worker", sessionKey: "agent:om-worker:main" }, { ...context(), sessionId: undefined }, { ...context(), assertInvocationCurrent: undefined }, { ...context(), assertCompleteResult: undefined }, { ...context(), assertInvocationCurrent() { throw new Error("private"); } }]) assert.equal(recall.toolFactory.create(ctx), null);
    class Facade {
      agentId = "main"; sessionKey = activation.sessionKey; sessionId = "old";
      assertInvocationCurrent() { assert.equal(this, ctx); }
      assertCompleteResult(value: string) { assert.equal(this, ctx); assert.equal(typeof value, "string"); }
    }
    const ctx = new Facade(), actor = tool(recall, ctx); ctx.sessionId = "mutated-after-factory";
    assert.equal(page(await actor.execute("read", { id: "missing" })).status, "missing");
    for (const args of [{ id: "private", sessionId: "foreign" }, { id: "private", agentId: "main" }, { id: "private", cursor: "" }, { id: "" }]) assert.throws(() => actor.prepareArguments(args), /^Error: om_recall_refused$/);
    assert.equal(calls, 0);
  } finally { await recall.dispose(); await f.clean(); }
});

test("public budget guard paginates exact records with receiver binding and final text checks", async () => {
  const f = await captureFixture(); let recall: ReturnType<typeof manager> | undefined;
  try {
    const s = await seed(f, 1400); recall = manager(f);
    const full = page(await tool(recall).execute("baseline", { id: "reflection" }));
    const budget = Math.max(...full.nodes.map((node: any) => [...JSON.stringify({ ...full, nodes: [node], complete: false, traversalExhausted: false, cursor: "x".repeat(36) })].length)) + 16;
    assert.ok([...JSON.stringify(full)].length > budget);
    const values: string[] = [], ctx = { ...context(), assertCompleteResult(text: string) {
      assert.equal(this, ctx); values.push(text); if ([...text].length > budget) throw Error("SECRET native budget");
    } };
    const actor = tool(recall, ctx), nodes: any[] = []; let cursor: string | undefined, complete = false, pages = 0;
    do {
      const output = await actor.execute("read", { id: "reflection", ...(cursor ? { cursor } : {}) });
      assert.equal(values.at(-1), output.content[0].text, "final guard checks exact delivered text");
      const p = page(output); assert.ok(p.nodes.length); nodes.push(...p.nodes); cursor = p.cursor; complete = p.complete;
      assert.ok(++pages < 8);
    } while (cursor);
    assert.ok(pages > 1); assert.equal(complete, true);
    assert.deepEqual(nodes.map(n => n.id), ["reflection", "observation", ...s.input.messages.map(m => m.binding.source.entryId)]);
    assert.deepEqual(nodes.slice(0, 2).map(n => n.record), [s.reflection, s.observation]);
    assert.deepEqual(nodes.slice(2).map(n => n.rawJson), s.input.messages.map(m => m.rawJson));
  } finally { await recall?.dispose(); await f.clean(); }
});
test("oversized exact source is too_large and never truncated or a nonprogress page", async () => {
  const f = await captureFixture(); let recall: ReturnType<typeof manager> | undefined;
  try {
    const s = await seed(f); recall = manager(f);
    const sourceId = s.input.messages[0].binding.source.entryId;
    const full = page(await tool(recall).execute("baseline", { id: sourceId }));
    const budget = JSON.stringify({ ...full, nodes: [{ id: sourceId, kind: "source", status: "too_large" }], complete: false, traversalExhausted: false, cursor: "x".repeat(36) }).length + 8;
    assert.ok(JSON.stringify(full).length > budget);
    const actor = tool(recall, { ...context(), assertCompleteResult(text: string) { if (text.length > budget) throw Error("SECRET budget"); } });
    const p = page(await actor.execute("read", { id: sourceId }));
    assert.equal(p.complete, false); assert.equal(p.traversalExhausted, true); assert.equal(p.cursor, undefined);
    assert.deepEqual(p.nodes, [{ id: s.input.messages[0].binding.source.entryId, kind: "source", status: "too_large" }]);
  } finally { await recall?.dispose(); await f.clean(); }
});
test("unknown tiny and expired result guards refuse generically including minimal feedback", async () => {
  const f = await captureFixture(); let recall: ReturnType<typeof manager> | undefined;
  try {
    await seed(f); recall = manager(f);
    for (const root of ["reflection", "missing"]) for (const expires of [false, true]) {
      let valid = true;
      const actor = tool(recall, { ...context(), assertInvocationCurrent() { if (!valid) throw Error("SECRET expired"); },
        assertCompleteResult(_text: string) { if (expires) valid = false; throw Error("SECRET unknown budget"); } });
      await assert.rejects(actor.execute("read", { id: root }), /^Error: om_recall_refused$/);
    }
  } finally { await recall?.dispose(); await f.clean(); }
});
test("final post-disposal guard rechecks current budget and authority for data and feedback", async () => {
  const f = await captureFixture(); let recall: ReturnType<typeof manager> | undefined;
  try {
    const s = await seed(f); recall = manager(f);
    for (const root of ["reflection", "missing"]) for (const expire of [false, true]) {
      let valid = true, completeChecks = 0;
      const actor = tool(recall, { ...context(), assertInvocationCurrent() { if (!valid) throw Error("SECRET revoked"); },
        assertCompleteResult(text: string) {
          const parsed = JSON.parse(text);
          // Candidate pages carry a conservative cursor. Final complete output does not.
          if (parsed.status === "missing" || parsed.complete && ++completeChecks === 2) { if (expire) valid = false; else throw Error("SECRET changed budget"); }
        } });
      await assert.rejects(actor.execute("read", { id: root }), /^Error: om_recall_refused$/);
    }
    assert.ok(s.scope);
  } finally { await recall?.dispose(); await f.clean(); }
});

test("real reflection -> observation -> exact accepted deliveries; retained reset archive and source roots are read-only", async () => {
  const f = await captureFixture(); let recall: ReturnType<typeof manager> | undefined;
  try {
    const s = await seed(f); recall = manager(f);
    const before = await readFile(s.databasePath), checkpoint = await s.store.readCheckpoint({ databasePath: s.databasePath, scope: s.scope });
    const result = page(await tool(recall).execute("read", { id: "reflection" }));
    assert.equal(result.complete, true); assert.equal(result.traversalExhausted, true);
    assert.deepEqual(result.nodes.map((n: any) => n.id), ["reflection", "observation", ...s.input.messages.map(m => m.binding.source.entryId)]);
    assert.deepEqual(result.nodes[0].parents, ["observation"]); assert.deepEqual(result.nodes[1].sources, s.input.messages.map(m => m.binding.source.entryId));
    assert.deepEqual(result.nodes.slice(2).map((n: any) => n.rawJson), s.input.messages.map(m => m.rawJson));
    assert.ok(result.nodes.slice(2).every((n: any) => n.representation === "accepted_delivery"));
    assert.deepEqual(await s.store.readCheckpoint({ databasePath: s.databasePath, scope: s.scope }), checkpoint);
    assert.deepEqual(await readFile(s.databasePath), before);
    await s.store.resetLocator({ databasePath: s.databasePath, locator: s.locator });
    assert.equal(page(await tool(recall).execute("after-reset", { id: "reflection" })).complete, true);
    const source = page(await tool(recall).execute("source", { id: s.input.messages[0].binding.source.entryId }));
    assert.equal(source.nodes.length, 1); assert.equal(source.nodes[0].rawJson, s.input.messages[0].rawJson);
    assert.equal(page(await tool(recall).execute("missing", { id: "unknown" })).status, "missing");
    // A changed current session does not grant access to this archive by key.
    f.setSession("replacement");
    await assert.rejects(tool(recall).execute("old", { id: "reflection" }), /^Error: om_recall_refused$/);
    assert.equal(page(await tool(recall, { ...context(), sessionId: "replacement" }).execute("new", { id: "reflection" })).status, "missing");
  } finally { await recall?.dispose(); await f.clean(); }
});

for (const invalidate of ["invocation", "identity", "abort", "key", "delete", "stop"] as const) test(`late source body withheld on ${invalidate}; disposal joins issued readonly work`, async () => {
  const f = await captureFixture(), issued = gate(), release = gate(); let recall: ReturnType<typeof manager> | undefined;
  try {
    const s = await seed(f); let valid = true;
    recall = manager(f, { ...s.store, async readSourceBound(request) {
      const result = await s.store.readSourceBound(request); issued.release(); await release.promise; return result;
    } });
    const actor = tool(recall, { ...context(), assertInvocationCurrent() { if (!valid) throw new Error("private"); } }), controller = new AbortController();
    const pending = actor.execute("read", { id: s.input.messages[0].binding.source.entryId }, controller.signal), rejected = assert.rejects(pending, /^Error: om_recall_refused$/);
    await issued.promise;
    let cleanup: Promise<void> = Promise.resolve();
    if (invalidate === "invocation") valid = false;
    if (invalidate === "identity") f.setSession("replacement");
    if (invalidate === "abort") controller.abort();
    if (invalidate === "key") cleanup = recall.invalidateKey(activation.sessionKey);
    if (invalidate === "delete") cleanup = recall.invalidate(activation);
    if (invalidate === "stop") cleanup = recall.dispose();
    let joined = false; const disposing = recall.dispose().then(() => { joined = true; });
    await Promise.resolve(); assert.equal(joined, false);
    release.release(); await rejected; await cleanup; await disposing;
  } finally { release.release(); await recall?.dispose(); await f.clean(); }
});

test("cursor is invocation-owned, root-bound, consumed before await, tamper-resistant and cleared by key cleanup", async () => {
  const f = await captureFixture(); let recall: ReturnType<typeof manager> | undefined;
  try {
    await seed(f, 65536); recall = manager(f); const actor = tool(recall);
    const first = page(await actor.execute("read", { id: "reflection" }));
    assert.ok(first.cursor); assert.equal(first.complete, false);
    await assert.rejects(tool(recall).execute("foreign-factory", { id: "reflection", cursor: first.cursor }), /^Error: om_recall_refused$/);
    await assert.rejects(actor.execute("tamper", { id: "reflection", cursor: first.cursor + "x" }), /^Error: om_recall_refused$/);
    const next = actor.execute("next", { id: "reflection", cursor: first.cursor });
    await assert.rejects(actor.execute("reuse", { id: "reflection", cursor: first.cursor }), /^Error: om_recall_refused$/);
    const second = page(await next); assert.equal(second.complete, true); assert.equal(second.traversalExhausted, true);
    const wrong = page(await actor.execute("again", { id: "reflection" }));
    await assert.rejects(actor.execute("wrong-root", { id: "observation", cursor: wrong.cursor }), /^Error: om_recall_refused$/);
    await assert.rejects(actor.execute("consumed", { id: "reflection", cursor: wrong.cursor }), /^Error: om_recall_refused$/);
    const stale = page(await actor.execute("last", { id: "reflection" }));
    await recall.invalidateKey(activation.sessionKey);
    await assert.rejects(actor.execute("stale", { id: "reflection", cursor: stale.cursor }), /^Error: om_recall_refused$/);
    // Key-only cleanup is not storage retirement or a permanent replacement ban.
    assert.ok(page(await tool(recall).execute("replacement", { id: "reflection" })).cursor);
  } finally { await recall?.dispose(); await f.clean(); }
});

test("key cleanup closes completed and unused descriptors without revoking fresh invocations", async () => {
  const f = await captureFixture(); let recall: ReturnType<typeof manager> | undefined;
  try {
    const s = await seed(f); let reads = 0;
    recall = manager(f, { ...s.store, async readSourceBound(request) { reads++; return s.store.readSourceBound(request); } });
    const completed = tool(recall), unused = tool(recall), sourceId = s.input.messages[0].binding.source.entryId;
    assert.equal(page(await completed.execute("first", { id: sourceId })).complete, true);
    assert.equal(reads, 1);
    await recall.invalidateKey(activation.sessionKey);
    await assert.rejects(completed.execute("closed-completed", { id: sourceId }), /^Error: om_recall_refused$/);
    await assert.rejects(unused.execute("closed-unused", { id: sourceId }), /^Error: om_recall_refused$/);
    assert.equal(reads, 1, "closed descriptors cannot hydrate another source body");
    assert.equal(page(await tool(recall).execute("fresh", { id: sourceId })).complete, true);
    assert.equal(reads, 2);
  } finally { await recall?.dispose(); await f.clean(); }
});

test("stale native invocation during metadata await prevents record body hydration", async () => {
  const f = await captureFixture(), issued = gate(), release = gate(); let recall: ReturnType<typeof manager> | undefined;
  try {
    const s = await seed(f); let valid = true, bodies = 0;
    recall = manager(f, { ...s.store,
      async readRecordHeader(request) { const result = await s.store.readRecordHeader(request); issued.release(); await release.promise; return result; },
      async readRecordBound(request) { bodies++; return s.store.readRecordBound(request); },
    });
    const actor = tool(recall, { ...context(), assertInvocationCurrent() { if (!valid) throw new Error("private"); } });
    const pending = actor.execute("read", { id: "reflection" }), rejected = assert.rejects(pending, /^Error: om_recall_refused$/);
    await issued.promise; valid = false; release.release(); await rejected; assert.equal(bodies, 0);
  } finally { release.release(); await recall?.dispose(); await f.clean(); }
});

test("exact old-identity deletion does not close an active replacement session's recall", async () => {
  const f = await captureFixture(), issued = gate(), release = gate(); let recall: ReturnType<typeof manager> | undefined;
  try {
    await seed(f); f.setSession("replacement"); const s = await seed(f, undefined, "replacement");
    recall = manager(f, { ...s.store, async readSourceBound(request) { const result = await s.store.readSourceBound(request); issued.release(); await release.promise; return result; } });
    const actor = tool(recall, { ...context(), sessionId: "replacement" });
    const pending = actor.execute("replacement", { id: "reflection" });
    await issued.promise; await recall.invalidate(activation); release.release();
    assert.equal(page(await pending).complete, true);
  } finally { release.release(); await recall?.dispose(); await f.clean(); }
});

test("live native identity invalidation alone withholds output, without a plugin stop", async () => {
  const f = await captureFixture(), issued = gate(), release = gate(); let recall: ReturnType<typeof manager> | undefined;
  try {
    const s = await seed(f);
    recall = manager(f, { ...s.store, async readRecordBound(request) { const result = await s.store.readRecordBound(request); issued.release(); await release.promise; return result; } });
    const pending = tool(recall).execute("read", { id: "reflection" }), rejected = assert.rejects(pending, /^Error: om_recall_refused$/);
    await issued.promise; f.setSession("replacement"); release.release(); await rejected;
  } finally { release.release(); await recall?.dispose(); await f.clean(); }
});

