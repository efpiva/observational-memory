import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { test } from "node:test";
import { target, gate } from "./host/capture-test-fixture.ts";
import { binding, ok, setup } from "./maintenance-worker-test-fixture.ts";
import type { Context } from "./maintenance-worker-test-fixture.ts";
import type { SessionScopeAccess } from "./host/session-access.ts";
import { createAcceptedCapture } from "./host/accepted-capture.ts";
import { parseOmConfig } from "./config.ts";
import { nativeWeightedChars, nativeResultLimits, projectedToolId } from "./maintenance-worker-input.ts";
import { prepareStageArguments } from "./workers-schema.ts";

test("actual addon worker accepts timestamped llm_input before exact raw user and returns an unadmitted draft without storage changes",async () => {
  const f = await setup("observation",true);
  try {
    const before = await readFile(f.f.databasePath), checkpoint = await f.scoped.readCheckpoint();
    const result = await f.run();
    assert.equal(result.status,"finished",JSON.stringify(result)); if (result.status !== "finished") assert.fail();
    assert.equal(result.result.status,"draft"); if (result.result.status !== "draft") assert.fail();
    assert.deepEqual(result.result.additions,[]); assert.deepEqual(result.result.changes,[]);
    assert.equal(result.preparedInput.timestampPrefix,true);
    assert.equal(result.accounting.calls,2); assert.equal(result.accounting.toolCalls,1);
    assert.equal(result.accounting.observations.filter(o => o.kind === "user-observation").length,1);
    assert.equal(f.calls(),1);
    assert.deepEqual(await f.scoped.readCheckpoint(),checkpoint);
    assert.deepEqual(await readFile(f.f.databasePath),before);
  } finally { await f.close(); }
});

for (const kind of ["observation","reflection"] as const) test(`actual scoped ${kind} worker registers dynamic full reads, repairs proposals and returns only unadmitted evidence`,async () => {
  const f = await setup(kind);
  try {
    const before = await readFile(f.f.databasePath), checkpoint = await f.scoped.readCheckpoint();
    f.scenario(async c => {
      assert.equal(c.p.agentId,"om-worker");
      assert.equal(c.p.sessionPersistence,"detached");
      assert.equal(c.p.terminalReplyExpectation,"optional");
      assert.equal(c.p.sessionId,c.p.runId);
      assert.equal(c.p.sessionKey,`agent:om-worker:om-worker:${c.p.runId}`);
      for (const field of ["sandboxAgentId","sandboxSessionKey","sessionTarget","sessionFile","sessionManager"]) assert.equal(field in c.p,false,field);
      const names = ["search_memory","read_memory",`validate_${kind}_maintenance`,`record_${kind}_maintenance`];
      assert.deepEqual(c.p.toolsAllow,names); assert.deepEqual(c.p.toolExecutionAllow,names);
      const ids = kind === "observation" ? ["one","two"] : ["r1","r2"];
      const read = await c.call("read_memory",{ ids }); assert.equal(read.status,"ok"); assert.equal(read.cut,f.request.snapshot.cut);
      let cursor = read.cursor; let source = read.page.nodes.some((n: any) => n.kind === "source" && n.status === "ok");
      while (cursor) { const page = await c.call("read_memory",{ ids,cursor }); source ||= page.page.nodes.some((n: any) => n.kind === "source" && n.status === "ok"); cursor = page.cursor; }
      assert.equal(source,true);
      assert.equal(await c.call(`record_${kind}_maintenance`,{ outcome: "complete",additions: [],changes: [],bad: true }),"invalid_tool_arguments");
      const recorded = await c.call(`record_${kind}_maintenance`,{ outcome: "complete",additions: [{ localKey: "new",text: "Combined unadmitted draft",importance: "high",proposedClassification: { state: "not_configured" },parentIds: ids }],changes: [] });
      assert.equal(recorded.status,"complete");
      c.turn([{ type: "thinking",thinking: "bounded reasoning",thinkingSignature: '{"encrypted_content":"synthetic opaque replay"}',
        openclawReasoningReplay: { v: 1,source: "openai-responses",provider: c.p.provider,api: "openai-responses",model: c.p.model,sessionHash: "synthetic-hash" } },
        { type: "text",text: "done\nsource",textSignature: '{ "v": 1, "id": "msg_done", "phase": "final_answer", "sources": "\\nsource" }' }],m => { m.usage.reasoningTokens = 10; });
      return c.finish();
    });
    const r = await f.run(); assert.equal(r.status,"finished",JSON.stringify(r)); if (r.status !== "finished") assert.fail();
    assert.equal(r.result.status,"draft"); if (r.result.status !== "draft") assert.fail();
    assert.equal(r.result.additions.length,1); assert.equal("id" in r.result.additions[0],false);
    assert.equal(r.fullReads.length,2); assert.ok(r.sourceHeaders.length); assert.ok(r.deliveredManifest.some(m => m.kind === "source"));
    assert.equal(r.accounting.correspondence,"retrospective-retained-responses-representation"); assert.ok(r.accounting.calls >= 4);
    assert.ok(Object.isFrozen(r.fullReads[0].record)); assert.ok(Object.isFrozen(r.deliveredManifest));
    assert.equal(JSON.stringify(r.accounting).includes("Combined unadmitted draft"),false);
    assert.deepEqual(await f.scoped.readCheckpoint(),checkpoint); assert.deepEqual(await readFile(f.f.databasePath),before);
  } finally { await f.close(); }
});

test("same-cut real scoped indexed search filters membership and kind, never registers snippets, preserves unavailable",async () => {
  const f = await setup();
  try {
    assert.equal((await f.scoped.indexMemoryPage({ after: null,upperRevision: null })).status,"ok"); // Explicit fixture preparation only.
    const captured = { ...f.request,snapshot: await f.scoped.readActiveMemorySnapshot("0") };
    const old = await f.scoped.searchMemoryHeaders({ text: "query",limit: 8,maxRecords: 64,upperRevision: f.request.snapshot.cut });
    assert.equal(old.status,"ok"); if (old.status === "ok") { assert.equal(old.missing,2); assert.equal(old.availability,"partial"); }
    const before = await readFile(f.f.databasePath), cuts: (string | undefined)[] = [];
    const access = { ...f.scoped,async searchMemoryHeaders(r: any) { cuts.push(r.upperRevision); return f.scoped.searchMemoryHeaders(r); } };
    f.scenario(async c => {
      const result = await c.call("search_memory",{ query: "query",kind: "observation",state: "active",limit: 8 });
      assert.equal(result.availability,"partial"); assert.ok(result.partialReasons.includes("filtered_bounded_top_set")); assert.equal(result.hits.length,2);
      const inactive = await c.call("search_memory",{ query: "query",state: "inactive" }); assert.deepEqual(inactive.hits,[]);
      const unsupported = await c.call("search_memory",{ query: "query",kind: "reflection" }); assert.deepEqual(unsupported.hits,[]);
      await c.call("record_observation_maintenance",{ outcome: "complete",additions: [],changes: [] }); c.turn([{ type: "text",text: "done" }]); return c.finish();
    });
    const r = await f.run(access,undefined,captured); assert.equal(r.status,"finished",JSON.stringify(r)); if (r.status === "finished") assert.equal(r.fullReads.length,1);
    assert.deepEqual(cuts,Array(3).fill(captured.snapshot.cut)); assert.deepEqual(await readFile(f.f.databasePath),before);
    f.scenario(async c => { const r = await c.call("search_memory",{ query: "query" }); assert.equal(r.status,"unavailable"); await c.call("record_observation_maintenance",{ outcome: "incomplete" }); c.turn([{ type: "text",text: "done" }]); return c.finish(); });
    assert.equal((await f.run({ ...f.scoped,searchMemoryHeaders: async () => ({ status: "unavailable",code: "disabled" }) })).status,"finished");
  } finally { await f.close(); }
});

async function appendSynthetic(f: Awaited<ReturnType<typeof setup>>,id: string,sourceText = "accepted synthetic") {
  const parsed = parseOmConfig(f.f.f.cfg.plugins.entries["observational-memory"].config); assert.equal(parsed.status,"enabled"); if (parsed.status !== "enabled") assert.fail();
  const consumer = createAcceptedCapture({ host: f.f.f.host,config: parsed.config,environment: target,loadSdk: async () => f.f.f.sdk,loadStore: async () => f.f.store });
  const turn = f.f.f.turn(id); turn.messages.forEach(m => { m.content = sourceText; });
  try { await consumer.commitTurn(turn); } finally { await consumer.dispose(); }
  const checkpoint = await f.scoped.readCheckpoint();
  const input = ok<any>(await f.f.store.prepareObserver({ databasePath: f.f.databasePath,scope: f.f.scope,processingStart: checkpoint.start,maxBytes: 8388608 })); assert.ok(input);
  ok(await f.f.store.commitObserver({ databasePath: f.f.databasePath,scope: f.f.scope,input,batchId: id,records: [{ ...f.f.records[0],id,text: "Dynamic archived/source context",derivation: { kind: "observation",sources: input.messages.map((m: any) => m.binding.source) } }] }));
}
async function currentRequest(f: Awaited<ReturnType<typeof setup>>) {
  const checkpoint = await f.scoped.readCheckpoint(), snapshot = await f.scoped.readActiveMemorySnapshot(checkpoint.start), bodies = [];
  for (const p of snapshot.active) bodies.push(ok(await f.scoped.readRecordBound(p.header,snapshot.cut))!);
  return { ...f.request,snapshot,bodies };
}
test("same-root source continuation delivers whole accepted leaves without actor recall permission",async () => {
  const f = await setup();
  try {
    await appendSynthetic(f,"large-sources","é".repeat(3500));
    ok(await f.f.store.resetLocator({ databasePath: f.f.databasePath,locator: f.f.locator }));
    const request = await currentRequest(f), before = await readFile(f.f.databasePath), checkpoint = await f.scoped.readCheckpoint();
    assert.deepEqual(request.snapshot.active,[]); assert.deepEqual(request.bodies,[]);
    let pages = 0;
    f.scenario(async c => {
      let cursor: string | undefined; const leaves = new Set<string>();
      do {
        const result = await c.call("read_memory",{ ids: ["large-sources"],...(cursor ? { cursor } : {}) }); pages++;
        assert.equal(result.cut,request.snapshot.cut);
        for (const node of result.page.nodes) if (node.kind === "source" && node.status === "ok") { assert.equal(typeof node.rawJson,"string"); assert.ok(node.rawJson.includes("é".repeat(3500))); leaves.add(node.id); }
        cursor = result.cursor;
      } while (cursor);
      assert.equal(leaves.size,2); assert.ok(pages >= 2);
      await c.call("record_observation_maintenance",{ outcome: "complete",additions: [],changes: [] }); c.turn([{ type: "text",text: "done" }]); return c.finish();
    });
    const result = await f.run({ ...f.scoped,exposeRecall: async () => { assert.fail("maintenance cannot borrow actor recall authority"); } },undefined,request);
    assert.equal(result.status,"finished",JSON.stringify(result)); assert.deepEqual(await readFile(f.f.databasePath),before);
    assert.deepEqual(await f.scoped.readCheckpoint(),checkpoint);
  } finally { await f.close(); }
});
for (const kind of ["observation","reflection"] as const) test(`empty initial ${kind} inventory dynamically registers archived parents for unadmitted consolidation and restoration`,async () => {
  const f = await setup(kind,true);
  try {
    ok(await f.f.store.resetLocator({ databasePath: f.f.databasePath,locator: f.f.locator }));
    assert.equal((await f.scoped.indexMemoryPage({ after: null,upperRevision: null })).status,"ok");
    const request = await currentRequest(f), before = await readFile(f.f.databasePath), checkpoint = await f.scoped.readCheckpoint();
    assert.deepEqual(request.snapshot.active,[]); assert.deepEqual(request.bodies,[]);
    const candidate = await binding.prepareMaintenanceCandidate!(request);
    assert.equal(candidate.status,"candidate"); if (candidate.status !== "candidate") assert.fail();
    assert.deepEqual(candidate.inputInventory,[]); assert.deepEqual(candidate.recorderRequest.references,[]);
    const ids = kind === "observation" ? ["one","two"] : ["r1","r2"];
    f.scenario(async c => {
      const search = await c.call("search_memory",{ query: "query",state: "inactive",kind,limit: 8 });
      assert.deepEqual(search.hits.map((h: any) => h.id).sort(),ids);
      assert.ok(search.hits.every((h: any) => h.state === "archived_by_reset"));
      let cursor: string | undefined, source = false;
      do {
        const read = await c.call("read_memory",{ ids,...(cursor ? { cursor } : {}) }); assert.equal(read.status,"ok");
        source ||= read.page.nodes.some((n: any) => n.kind === "source" && n.status === "ok"); cursor = read.cursor;
      } while (cursor);
      assert.equal(source,true);
      const recorded = await c.call(`record_${kind}_maintenance`,{ outcome: "complete",
        additions: [{ localKey: "combined",text: "Consolidated retained context",importance: "high",proposedClassification: { state: "not_configured" },parentIds: ids }],
        changes: [{ recordId: ids[1],action: { action: "restore",rationale: "relevant again" } }] });
      assert.equal(recorded.status,"complete"); c.turn([{ type: "text",text: "done" }]); return c.finish();
    });
    const result = await f.run(f.scoped,undefined,request); assert.equal(result.status,"finished",JSON.stringify(result));
    if (result.status !== "finished") assert.fail();
    assert.deepEqual(result.fullReads.map(f => f.reference.id).sort(),ids);
    assert.ok(result.fullReads.every(f => f.reference.state === "archived_by_reset"));
    assert.ok(result.sourceHeaders.length); assert.ok(result.deliveredManifest.some(m => m.kind === "source"));
    assert.equal(result.result.status,"draft"); if (result.result.status !== "draft") assert.fail();
    assert.deepEqual(result.result.additions[0].parents.map(p => p.id),ids);
    assert.equal("id" in result.result.additions[0],false);
    assert.equal(result.result.changes[0].target.id,ids[1]); assert.equal(result.result.changes[0].action.action,"restore");
    assert.deepEqual(await readFile(f.f.databasePath),before); assert.deepEqual(await f.scoped.readCheckpoint(),checkpoint);
  } finally { await f.close(); }
});

test("missing/changed messages, unavailable intermediate usage, budget/ID/unsupported blocks and terminal failure withhold",async () => {
  const scenarios: ((c: Context) => Promise<unknown>)[] = [
    async c => { await c.call("record_observation_maintenance",{ outcome: "complete",additions: [],changes: [] },{ observe: false }); return c.finish(); },
    async c => { await c.call("record_observation_maintenance",{ outcome: "complete",additions: [],changes: [] },{ mutate: m => { m.content[0].text += "changed"; } }); return c.finish(); },
    async c => { await c.call("record_observation_maintenance",{ outcome: "complete",additions: [],changes: [] }); c.turn([{ type: "text",text: "bad intermediate" }],m => { m.usage.usageReport.state = "unavailable"; m.usage.contextUsage.state = "unavailable"; }); c.turn([{ type: "text",text: "later available cannot repair" }]); return c.finish(); },
    async c => { c.turn([{ type: "thinking",thinking: "unknown",redacted: true }]); return c.finish(); },
    async c => { c.turn([{ type: "text",text: "legacy API" }],m => { m.api = "openai-completions"; }); return c.finish(); },
    async c => { c.turn([{ type: "text",text: "incomplete" }],m => { m.diagnostics[0].details.incompleteReason = "max_output_tokens"; }); return c.finish(); },
    async c => { c.turn([{ type: "text",text: "benign" }],m => { m.diagnostics = [{ type: "reasoning_suppressed" }]; }); return c.finish(); },
    async c => { c.turn([{ type: "text",text: "x".repeat(128*1024+1) }]); return c.finish(); },
    async c => { c.turn([{ type: "toolCall",id: "same-id",name: "search_memory",arguments: { query: "one" } },{ type: "toolCall",id: "sameid",name: "search_memory",arguments: { query: "two" } }]); return c.finish(); },
    async c => { c.turn([{ type: "toolCall",id: "---",name: "search_memory",arguments: { query: "one" } }]); return c.finish(); },
    async c => { await c.call("record_observation_maintenance",{ outcome: "complete",additions: [],changes: [] }); return c.finish(); }, // Native stop metadata cannot replace the missing final stop assistant.
    async c => { await c.call("record_observation_maintenance",{ outcome: "complete",additions: [],changes: [] }); c.turn([{ type: "text",text: "done" }]); const r = c.finish(); r.meta.agentMeta.usage.output++; return r; },
    async c => { await c.call("record_observation_maintenance",{ outcome: "complete",additions: [],changes: [] }); c.turn([{ type: "text",text: "done" }]); const r = c.finish(); r.meta.completion.finishReason = "length"; return r; },
  ];
  for (const [i,scenario] of scenarios.entries()) {
    const f = await setup();
    try { f.scenario(scenario); const r = await f.run(); assert.equal(r.status,"error",`case ${i}: ${JSON.stringify(r)}`); }
    finally { await f.close(); }
  }
});

test("scope mismatch avoids native effects; foreign/closed hooks never read protected message bodies",async () => {
  const f = await setup(); let touched = 0; let saved!: Context;
  try {
    assert.equal((await f.run({ ...f.scoped,scope: { ...f.scoped.scope,sessionId: "foreign" } })).status,"error"); assert.equal(f.calls(),0);
    f.scenario(async c => {
      saved = c;
      const event = { get message() { touched++; throw Error("SECRET"); } };
      c.runner.messageObserver(event,{ agentId: "other",sessionKey: c.p.sessionKey });
      c.runner.messageObserver(event,{ agentId: c.p.agentId,sessionKey: "foreign" });
      c.runner.modelCallStarted({ get api() { touched++; throw Error("SECRET"); } },{ ...c.p,runId: "foreign" });
      await c.call("record_observation_maintenance",{ outcome: "complete",additions: [],changes: [] }); c.turn([{ type: "text",text: "done" }]); return c.finish();
    });
    assert.equal((await f.run()).status,"finished");
    f.runner.messageObserver({ get message() { touched++; return undefined; } },saved.p); assert.equal(touched,0);
    await assert.rejects(saved.tools[0].execute("late",{ query: "SECRET" }),/om_worker_closed/);
  } finally { await f.close(); }
});

test("current policy denial withholds protected returns and final drafts; cancellation joins issued reads without late disclosure",async () => {
  for (const phase of ["delivery","final","cancel"] as const) {
    const f = await setup(), entered = gate(), release = gate(), cancel = new AbortController(); let disclosed = false;
    try {
      ok(await f.f.store.resetLocator({ databasePath: f.f.databasePath,locator: f.f.locator }));
      const request = await currentRequest(f); assert.deepEqual(request.snapshot.active,[]); assert.deepEqual(request.bodies,[]);
      let denied = false; const manifestSizes: number[] = [];
      const access: SessionScopeAccess = { ...f.scoped,
        createStagePolicy(manifest) { manifestSizes.push(manifest.length); if (denied) throw Error("CURRENT_DENIED"); return f.scoped.createStagePolicy(manifest); },
        async readRecordBound(header,cut) {
          const result = await f.scoped.readRecordBound(header,cut);
          if (phase === "delivery") denied = true;
          if (phase === "cancel") { entered.release(); await release.promise; }
          return result;
        } };
      f.scenario(async c => {
        if (phase === "final") {
          await c.call("read_memory",{ ids: ["two"] });
          await c.call("record_observation_maintenance",{ outcome: "complete",additions: [],changes: [] }); c.turn([{ type: "text",text: "done" }]); denied = true; return c.finish();
        }
        try { await c.call("read_memory",{ ids: ["two"] }); disclosed = true; } catch { /* Expected owned refusal, never rewrite native evidence. */ }
        return c.finish();
      });
      const run = f.run(access,cancel.signal,request);
      if (phase === "cancel") { await entered.promise; cancel.abort(); release.release(); }
      const r = await run; assert.equal(r.status,"error");
      assert.equal(f.calls(),1); assert.equal(manifestSizes[0],0);
      if (phase !== "cancel") assert.ok(manifestSizes.at(-1)! > 0,"current denial must recheck the grown manifest");
      if (phase === "cancel") assert.deepEqual(r,{ status: "error",code: "CANCELLED" });
      if (phase === "final") assert.deepEqual(r,{ status: "error",code: "POLICY_REFUSED" });
      assert.equal(disclosed,false);
    } finally { release.release(); await f.close(); }
  }
});

test("native weighted Unicode arithmetic, strict injectivity inputs and finite search grammar",() => {
  assert.equal(nativeWeightedChars("Aé中文㐀𠀀𝍠"),50); // UTF16 baseline and all pinned weight classes.
  assert.equal(nativeWeightedChars("Aé中文㐀𠀀𝍠",2),52);
  assert.equal(nativeWeightedChars("雪".repeat(100)),400);
  assert.deepEqual(nativeResultLimits(32768),{ live: 16000,raw: 32768,history: 64000 });
  assert.equal(nativeResultLimits(99999).live,16000); assert.equal(nativeResultLimits(100000).live,32000); assert.equal(nativeResultLimits(200000).live,64000);
  assert.equal(projectedToolId("call_abc-def|fc_item"),"call_abc-def"); assert.equal(projectedToolId("call_"+"a".repeat(59)),"call_"+"a".repeat(59));
  for (const id of ["---","abc","call_","call_"+"a".repeat(60),"toolu_abc","functions.test:1"]) assert.throws(() => projectedToolId(id));
  const schema = { type: "object",properties: { limit: { type: "integer",minimum: 1,maximum: 8 } },required: [] };
  for (const limit of [0,9,1.1,Infinity]) assert.throws(() => prepareStageArguments(schema,{ limit }),/invalid_tool_arguments/);
  assert.equal(prepareStageArguments(schema,{ limit: 8 }).limit,8);
});
