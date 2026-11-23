import assert from "node:assert/strict";
import { test } from "node:test";
import type { HistoricalInputEntry } from "@efpiva/observational-memory/runtime-store";
import { createSessionAccess } from "./host/session-access.ts";
import { target } from "./host/capture-test-fixture.ts";
import { historicalFixture, native, ok } from "./historical-driver-test-fixture.ts";

function entry(id: string, content: unknown): HistoricalInputEntry {
  return { rawJson: JSON.stringify({ type: "message", id, parentId: null, message: { role: "user", content } }),
    native: { entryId: id, parentEntryId: null, timestamp: { kind: "unknown" } } };
}
const large = () => {
  const e = entry("large", "raw \\ spelling 😀\n".repeat(10000));
  return { ...e, rawJson: e.rawJson.replaceAll("raw", "\\u0072aw").replaceAll("😀", "\\ud83d\\ude00") };
};

async function reopened(h: Awaited<ReturnType<typeof historicalFixture>>) {
  await h.binding.dispose();
  const attached = await createSessionAccess({ agentId: "main", sessionKey: "agent:main:main", sessionId: "old" }, {
    host: h.f.host, config: h.f.config, environment: target, loadSdk: async () => h.f.sdk, loadStore: async () => h.store });
  assert.equal(attached.status, "attached"); if (attached.status !== "attached") assert.fail();
  assert.equal(h.wake().length, 1);
  assert.deepEqual(await attached.binding.discoverScopes(), [h.scope]);
  return attached.binding;
}

test("large ordinal zero preserves raw fragment bytes, resumes persisted middle/final, then completes later whole events once", async () => {
  let readPlans = 0, partialBodies = 0;
  const h = await historicalFixture({ entries: [large(), entry("small", "later")], store: s => ({ ...s,
    async readHistoricalFragmentPlan(r) { readPlans++; return s.readHistoricalFragmentPlan(r); },
    async readHistoricalRecordBody(r) { const p = ok(await s.readHistoricalStageProgress({ ...h.request, stage: "observer" }));
      if (p.cursor.stage === "observer" && p.cursor.fragment) partialBodies++; return s.readHistoricalRecordBody(r); },
  }) });
  let fresh: Awaited<ReturnType<typeof reopened>> | undefined;
  try {
    const before = await h.ordinary();
    assert.equal(await h.driver(h.context()), "yield", JSON.stringify(h.diagnostics));
    const saved = await h.progress("observer"); assert.equal(saved.cursor.stage, "observer"); if (saved.cursor.stage !== "observer") assert.fail();
    assert.equal(saved.cursor.nextOrdinal, "0"); assert.equal(saved.cursor.fragment?.nextFragment, "1");
    assert.deepEqual(h.calls, ["observer"]); assert.deepEqual(await h.dispositions(), []);
    const plan = ok(await native.runtimeStore.readHistoricalFragmentPlan({ ...h.request, ordinal: "0" })); assert.ok(plan); assert.ok(plan.fragments.length >= 3);
    h.finish("yield"); h.finish("failed"); // Stop the existing admitted continuation, then explicitly reopen/wake.
    fresh = await reopened(h);
    const context = () => ({ ...h.context(), access: fresh!.forScope(h.scope), binding: fresh!, signal: fresh!.signal });
    for (let i = 1; i < plan.fragments.length; i++) {
      assert.equal(await h.driver(context()), "yield", JSON.stringify(h.diagnostics));
      const p = await h.progress("observer"); assert.equal(p.revision, String(i + 1));
      assert.deepEqual(p.cursor, i + 1 === plan.fragments.length ? { stage: "observer", nextOrdinal: "1", fragment: null }
        : { stage: "observer", nextOrdinal: "0", fragment: { manifestDigest: plan.manifestDigest, nextFragment: String(i + 1) } });
      h.finish("yield");
    }
    assert.equal(partialBodies, 0); assert.equal(readPlans, plan.fragments.length - 1);
    const requests = h.requests.filter(r => r.stage === "observer");
    const source = ok(await native.runtimeStore.readSealedHistoricalEntries({ ...h.request, startOrdinal: "0", limit: 1, maxBytes: 2097152 })).entries[0];
    const coverage: any[] = [];
    for (const [i, r] of requests.entries()) {
      assert.equal(r.sources.length, 1); const s = r.sources[0]; assert.equal(s.source.entryId, plan.fragments[i].fragmentId);
      assert.equal(s.source.contentDigest, plan.fragments[i].bodyDigest); assert.deepEqual(s.fields.valuePaths, [["fragment"]]);
      const rendered = await native.renderHistoricalFragment({ scope: h.scope, descriptor: h.descriptor, entry: source,
        selection: { sourceId: source.source.entryId, capturedJson: source.rawJson, objectPaths: plan.manifest.objectPaths,
          valuePaths: plan.manifest.fields.map(f => f.path), excludedPaths: plan.manifest.excludedPaths },
        selectionProfile: "openclaw-2026.11.5/historical-event-v1", contextPaths: plan.manifest.contextFieldIndices.map(j => plan.manifest.fields[Number(j)].path), plan, fragmentIndex: String(i) });
      assert.equal(rendered.status, "ok"); if (rendered.status !== "ok") assert.fail();
      assert.equal(s.fields.capturedJson, '{"fragment":' + rendered.result.body + '}');
      coverage.push(...JSON.parse(rendered.result.body).fields);
    }
    const content = coverage.filter(f => JSON.stringify(f.path) === JSON.stringify(["message", "content"]));
    const wholeFields = await native.prepareSourceFields({ sources: [{ sourceId: source.source.entryId, capturedJson: source.rawJson,
      objectPaths: plan.manifest.objectPaths, valuePaths: plan.manifest.fields.map(f => f.path), excludedPaths: plan.manifest.excludedPaths }], maxOutputBytes: 2097152 });
    assert.equal(wholeFields.status, "ok"); if (wholeFields.status !== "ok") assert.fail();
    const originalContent = JSON.parse(wholeFields.body).sources[0].fields.find((f: any) => JSON.stringify(f.path) === '["message","content"]').valueJson;
    assert.ok(originalContent.includes("\\u0072aw") && originalContent.includes("\\ud83d\\ude00"));
    assert.equal(content.map(f => f.kind === "json_string_slice" ? f.sliceJson.slice(1, -1) : f.valueJson.slice(1, -1)).join(""), originalContent.slice(1, -1));
    const records = await h.records("observation"); assert.equal(records.length, plan.fragments.length);
    assert.deepEqual(records.map(r => r.record.derivation.kind === "observation" && r.record.derivation.sources[0].entryId), plan.fragments.map(f => f.fragmentId));
    assert.equal((await h.records("reflection"))[0].record.derivation.kind, "reflection");
    assert.equal(await h.driver(context()), "yield"); h.finish("yield");
    assert.deepEqual(await h.dispositions(), ["0", "1"].map(ordinal => ({ ordinal, disposition: { kind: "examined" } })));
    assert.equal(await h.driver(context()), "caught_up");
    assert.equal(h.requests.filter(r => r.stage === "observer").length, plan.fragments.length + 1);
    assert.deepEqual(await h.ordinary(), before);
  } finally { await fresh?.dispose(); await h.close(); }
});

for (const failure of ["worker", "incomplete", "cancelled"] as const) test(`later ${failure} fragment leaves previous checkpoint and plan intact`, async () => {
  let failing = false;
  const options: NonNullable<Parameters<typeof historicalFixture>[0]> = { entries: [large()], noSubmission: false,
    returned: (r, stage) => failing && stage === "observer" && failure === "worker" ? { status: "error", code: "UNCLEAN_TERMINAL" } : r,
    beforeModel: async (_stage, h) => { if (failing && failure === "cancelled") h.binding.close(); } };
  const h = await historicalFixture(options);
  try {
    assert.equal(await h.driver(h.context()), "yield"); const saved = await h.progress("observer"); h.finish("yield"); failing = true; options.noSubmission = failure === "incomplete";
    assert.equal(await h.driver(h.context()), "failed"); assert.deepEqual(await h.progress("observer"), saved);
    assert.deepEqual(await h.dispositions(), []); assert.equal((await h.progress("reflector")).revision, "0");
    assert.deepEqual(h.finish("failed"), []);
  } finally { await h.close(); }
});

test("clean-empty fragments advance atomic checkpoints without records or premature event disposition", async () => {
  const h = await historicalFixture({ entries: [large()], empty: "both" });
  try {
    assert.equal(await h.driver(h.context()), "yield"); h.finish("yield");
    const plan = ok(await native.runtimeStore.readHistoricalFragmentPlan({ ...h.request, ordinal: "0" })); assert.ok(plan);
    for (let i = 1; i < plan.fragments.length; i++) {
      assert.deepEqual(await h.dispositions(), []); assert.equal(await h.driver(h.context()), "yield"); h.finish("yield");
    }
    assert.deepEqual(await h.dispositions(), [{ ordinal: "0", disposition: { kind: "examined" } }]);
    assert.deepEqual(await h.records("observation"), []); assert.equal((await h.progress("reflector")).revision, "0");
    assert.equal((await h.progress("observer")).revision, String(plan.fragments.length)); assert.equal(await h.driver(h.context()), "caught_up");
  } finally { await h.close(); }
});

for (const fault of ["missing-plan", "changed-plan", "lost-commit", "wrong-cursor", "invalid-request"] as const) test(`fragment ${fault} refuses without local retry or guessed confirmation`, async () => {
  let faulted = false, commits = 0;
  const h = await historicalFixture({ entries: [large()], store: s => ({ ...s,
    async readHistoricalFragmentPlan(r) { const reply = await s.readHistoricalFragmentPlan(r); if (!faulted || reply.status !== "ok" || !reply.result) return reply;
      return { ...reply, result: fault === "missing-plan" ? null : fault === "changed-plan" ? { ...reply.result, manifestDigest: "a".repeat(64) } : reply.result }; },
    async commitHistoricalObserverFragment(r) { commits++; const reply = await s.commitHistoricalObserverFragment(r);
      if (faulted && fault === "lost-commit") throw Error("synthetic unknown commit effect");
      return faulted && fault === "wrong-cursor" && reply.status === "ok" ? { ...reply, result: { ...reply.result, cursor: { stage: "observer" as const, nextOrdinal: "1", fragment: null } } } : reply; },
  }) });
  try {
    if (fault === "invalid-request") {
      const access = h.access.forHistoricalImport(h.descriptor);
      await assert.rejects(() => access.prepareObserverWork({ ...native, async prepareSourceFields() { return { wireVersion: 1, status: "error", code: "INVALID_REQUEST" }; } }));
      assert.equal(commits, 0); assert.equal((await h.progress("observer")).revision, "0"); return;
    }
    assert.equal(await h.driver(h.context()), "yield"); h.finish("yield"); const saved = await h.progress("observer"); faulted = true;
    assert.equal(await h.driver(h.context()), "failed");
    if (fault.endsWith("plan")) { assert.equal(commits, 1); assert.deepEqual(await h.progress("observer"), saved); }
    else { assert.equal(commits, 2); assert.equal((await h.progress("observer")).revision, "2"); assert.deepEqual(h.diagnostics, ["OM_STAGE_COMMIT_UNCONFIRMED"]); }
    assert.deepEqual(h.finish("failed"), []);
  } finally { await h.close(); }
});

test("whole prefixes use actual serialized 64KiB bound and aggregate 512-path bound", async () => {
  for (const content of ["x".repeat(26000), Array.from({ length: 60 }, () => ({ type: "text", text: "small" }))]) {
    const h = await historicalFixture({ entries: Array.from({ length: 5 }, (_, i) => entry(`prefix-${i}`, content)), empty: "both" });
    try {
      const sizes: number[] = [];
      while ((await h.progress("observer")).cursor.stage === "observer") {
        const result = await h.driver(h.context()); if (result === "caught_up") break; assert.equal(result, "yield", JSON.stringify(h.diagnostics));
        const request = h.requests.at(-1)!; assert.equal(request.stage, "observer"); if (request.stage !== "observer") assert.fail();
        sizes.push(request.sources.length);
        assert.ok(request.sources.reduce((n, s) => n + s.fields.objectPaths.length + s.fields.valuePaths.length + s.fields.excludedPaths.length, 0) <= 512);
        assert.equal((await native.prepareSourceFields({ sources: request.sources.map(s => s.fields), maxOutputBytes: 65536 })).status, "ok"); h.finish("yield");
      }
      assert.deepEqual(sizes, [2, 2, 1]); assert.equal((await h.dispositions()).length, 5);
    } finally { await h.close(); }
  }
});

test("oversized structured tool arguments remain unsplittable rather than truncated", async () => {
  const e = entry("object", []); const raw = JSON.parse(e.rawJson);
  raw.message = { role: "assistant", content: [{ type: "toolCall", id: "call", name: "tool", arguments: { opaque: "x".repeat(100000) } }] };
  const h = await historicalFixture({ entries: [{ ...e, rawJson: JSON.stringify(raw) }] });
  try { assert.equal(await h.driver(h.context()), "failed"); assert.deepEqual(h.calls, []); assert.equal((await h.progress("observer")).revision, "0"); }
  finally { await h.close(); }
});
