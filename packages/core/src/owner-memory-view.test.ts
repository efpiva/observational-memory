import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { loadNativeBinding } from "./bridge.ts";
import { renderOwnerCurrentMemory, selectOwnerMemoryOrientation } from "./owner-memory-view.ts";
import type { CapturedOwnerMemoryInput } from "./owner-memory-view.ts";
import { compareOwnerPosition, coreOwnerPositioned, ownerHash, ownerSnapshotDigest, parseOwnerReply } from "./owner-memory-wire.ts";
import type { OwnerSourcePosition } from "./owner-memory-wire.ts";
import { ownerComparisonFixture } from "./owner-maintenance-test-fixture.ts";
import { createRuntimeStore } from "./runtime-store.ts";
const addon = fileURLToPath(new URL("../../../.native/om-node.node",import.meta.url));
const native = loadNativeBinding(addon), raw = createRequire(import.meta.url)(addon) as { prepareMemoryView(s:string):Promise<string> };
const empty = (): CapturedOwnerMemoryInput => ({ snapshot:{ owner:{ hostNamespace:"host",persistenceDomain:"domain",agentId:"agent",nativeStoreId:"store",sessionKey:"key",sessionId:"session",lineageId:"lineage",pluginScopeEpoch:"epoch" },window:"9223372036854775807",cut:"0",viewVersion:"0",active:[] },bodies:[] });
const error = (code:string) => ({ wireVersion:1,status:"error",code });
function positionedInput(overrides: Partial<OwnerSourcePosition> = {}): CapturedOwnerMemoryInput {
  const c = ownerComparisonFixture(), i = overrides.segment === "history" ? 0 : 1;
  const position = { ...c.snapshot.active[i].bounds.start, item:"257", ...overrides };
  const record = { ...c.snapshot.active[i], bounds:{ start:position,end:position }, positionDigest:"" };
  record.positionDigest = ownerHash("om-owner-position-v1",coreOwnerPositioned(record));
  return { snapshot:{ ...c.snapshot,active:[record] },bodies:[c.bodies[i]] };
}
function readSnapshot(c: CapturedOwnerMemoryInput) {
  const scope = { ...c.snapshot.owner,nativeGeneration:"generation" };
  return createRuntimeStore(() => JSON.stringify({ wireVersion:3,status:"ok",operation:"read_owner_active_memory_snapshot",scope,result:c.snapshot }))
    .readOwnerActiveMemorySnapshot({ databasePath:"/synthetic/owner.sqlite",scope,owner:c.snapshot.owner,window:c.snapshot.window,upperRevision:c.snapshot.cut });
}
test("owner snapshot and bounded orientation accept nonempty records beyond delivery 256 without decimal loss",async()=>{
  for (const item of ["256","257","261","9007199254740993","9223372036854775807"]) {
    const c = positionedInput({ item,message:"4095" }), snapshot = await readSnapshot(c);
    assert.equal(snapshot.status,"ok",item); if (snapshot.status !== "ok") assert.fail();
    assert.deepEqual(snapshot.result,c.snapshot);
    const orientation = await native.selectOwnerMemoryOrientation({ snapshot:snapshot.result,bodies:c.bodies,maxRecords:1,maxTextBytes:Buffer.byteLength(c.bodies[0].record.text) });
    assert.equal(orientation.status,"owner_orientation",item); if (orientation.status !== "owner_orientation") assert.fail();
    assert.deepEqual(orientation.result.selected,c.snapshot.active);
    assert.equal(orientation.result.selected[0].bounds.end.item,item);
    assert.equal(orientation.result.selectedTextBytes,Buffer.byteLength(c.bodies[0].record.text));
    assert.equal(orientation.result.identity.snapshotDigest,ownerSnapshotDigest(c.snapshot));
  }
  const history = positionedInput({ segment:"history",item:"99999",message:"0",fragment:"1023" });
  assert.equal((await readSnapshot(history)).status,"ok");
  assert.equal((await native.selectOwnerMemoryOrientation({ ...history,maxRecords:1,maxTextBytes:65536 })).status,"owner_orientation");
});
test("owner positions still refuse malformed decimals, segment limits and unbound position changes on public paths",async()=>{
  const bad = [
    ...["0","-1","9223372036854775808","18446744073709551615"].map(item=>positionedInput({ item })),
    positionedInput({ message:"4096" }),positionedInput({ fragment:"0" }),
    positionedInput({ segment:"history",item:"100000" }),
    positionedInput({ segment:"history",item:"0",message:"1" }),
    positionedInput({ segment:"history",item:"0",fragment:"1024" }),
  ];
  for (const item of ["0257","257.0","2.57e2",257,null]) {
    const c = positionedInput();
    bad.push({ ...c,snapshot:{ ...c.snapshot,active:c.snapshot.active.map(p=>({ ...p,bounds:{ ...p.bounds,start:{ ...p.bounds.start,item:item as string } } })) } });
  }
  const staleDigest = positionedInput();
  bad.push({ ...staleDigest,snapshot:{ ...staleDigest.snapshot,active:staleDigest.snapshot.active.map(p=>({ ...p,bounds:{ ...p.bounds,end:{ ...p.bounds.end,item:"261" } } })) } });
  let calls = 0;
  for (const c of bad) {
    assert.deepEqual(await readSnapshot(c),{ wireVersion:3,status:"error",code:"INVALID_REPLY" });
    assert.deepEqual(await selectOwnerMemoryOrientation(()=>{ calls++;throw Error("must not run"); },{ ...c,maxRecords:1,maxTextBytes:65536 }),error("INVALID_REQUEST"));
  }
  assert.equal(calls,0);
});
test("owner view: owner window is independent of graph cut; empty real-addon render and zero orientation have distinct protected identities",async()=>{
  const c = empty(), r = await native.renderOwnerCurrentMemory(c), o = await native.selectOwnerMemoryOrientation({ ...c,maxRecords:0,maxTextBytes:0 });
  assert.equal(r.status,"owner_rendered"); if (r.status !== "owner_rendered") assert.fail();
  assert.equal(o.status,"owner_orientation"); if (o.status !== "owner_orientation") assert.fail();
  assert.deepEqual(r.result.identity,{ owner:c.snapshot.owner,window:c.snapshot.window,cut:"0",viewVersion:"0",snapshotDigest:ownerSnapshotDigest(c.snapshot) });
  assert.deepEqual(o.result.identity,r.result.identity); assert.deepEqual(r.result.selectedIds,[]); assert.deepEqual(o.result.selected,[]);
  assert.equal(r.result.rendererVersion,"om-owner-memory-jsonl-v1"); assert.ok(!("scope" in r.result.identity));
  assert.ok(!("estimatedTokens" in o.result)); assert.ok(Object.isFrozen(r.result.identity.owner));
  const p = { window:"1",segment:"history" as const,item:"0",message:"0",fragment:null };
  assert.equal(compareOwnerPosition(p,{ ...p,fragment:"0" }),-1);
  assert.equal(compareOwnerPosition({ ...p,item:"99999" },{ ...p,segment:"accepted",item:"1" }),-1);
});
test("owner view: strict capture refuses synthetic scopes, proxies, getters, unknown keys and invalid decimals before native",async()=>{
  let calls = 0; const noNative = ()=>{ calls++; throw Error("must not run"); };
  const c = empty();
  for (const bad of [null,new Proxy(c,{}),{ ...c,scope:{} },{ ...c,get bodies(){ throw Error("must not read"); } },{ ...c,snapshot:{ ...c.snapshot,owner:{ ...c.snapshot.owner,nativeGeneration:null } } },{ ...c,snapshot:{ ...c.snapshot,window:"0" } },{ ...c,snapshot:{ ...c.snapshot,window:"01" } },{ ...c,snapshot:{ ...c.snapshot,cut:"9223372036854775808" } },{ ...c,snapshot:{ ...c.snapshot,viewVersion:"1" } }]) assert.deepEqual(await renderOwnerCurrentMemory(noNative,bad as CapturedOwnerMemoryInput),error("INVALID_REQUEST"));
  assert.deepEqual(await selectOwnerMemoryOrientation(noNative,{ ...c,maxRecords:0,maxTextBytes:Infinity }),error("INVALID_REQUEST"));
  assert.equal(calls,0);
});
test("owner view: fixed native failures, wrong-operation replies, duplicate aliases and unknown fields refuse without payload leakage",async()=>{
  const c = empty();
  assert.deepEqual(await renderOwnerCurrentMemory(()=>{ throw Error("private path"); },c),error("NATIVE_FAILURE"));
  assert.deepEqual(await renderOwnerCurrentMemory(()=>JSON.stringify(error("CANNOT_FIT")),c),error("CANNOT_FIT"));
  for (const reply of ["{}",JSON.stringify({ ...error("CANNOT_FIT"),detail:"private" }),JSON.stringify(error("private")),"x".repeat(12*1024*1024+1)]) assert.deepEqual(await renderOwnerCurrentMemory(()=>reply,c),error("INVALID_REPLY"));
  const wire = JSON.stringify({ wireVersion:1,operation:"owner_render",...c });
  const rendered = await raw.prepareMemoryView(wire);
  assert.deepEqual(await selectOwnerMemoryOrientation(()=>rendered,{ ...c,maxRecords:0,maxTextBytes:0 }),error("INVALID_REPLY"));
  assert.throws(()=>parseOwnerReply('{"x":0,"\\u0078":1}'));
  assert.deepEqual(parseOwnerReply(' {"a":[{"b":0}],"b":"{\\\"a\\\":1}"} '),{ a:[{ b:0 }],b:'{"a":1}' });
  for (const bad of [wire.replace('"window":"9223372036854775807"','"window":9223372036854775807'),wire.replace('"bodies":[]','"bodies":[],"scope":{}'),wire.replace('"owner":{','"owner":{"nativeGeneration":null,')]) assert.deepEqual(JSON.parse(await raw.prepareMemoryView(bad)),error("INVALID_REQUEST"));
});
