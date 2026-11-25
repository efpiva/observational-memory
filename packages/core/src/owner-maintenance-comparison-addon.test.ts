// STAGED: run only after the parent creates the synchronized integration addon.
import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import { test } from "node:test";
import { loadNativeBinding } from "./bridge.ts";
import { compareOwnerMaintenance } from "./owner-maintenance-comparison.ts";
import { ownerComparisonFixture } from "./owner-maintenance-test-fixture.ts";
import { ownerSnapshotDigest } from "./owner-memory-wire.ts";
const addon = fileURLToPath(new URL("../../../.native/om-node.node",import.meta.url));
const native = loadNativeBinding(addon), raw = createRequire(import.meta.url)(addon) as { prepareMemoryView(s:string):Promise<string> };
const wire = (c: ReturnType<typeof ownerComparisonFixture>)=>JSON.stringify({wireVersion:1,operation:"compare_owner_maintenance",...c});
const error = (code:string)=>({wireVersion:1,status:"error",code});
test("matched addon: mixed history/live full baseline, no-op, worsening and exact proposal digest roundtrip",async()=>{
  for (const additions of [false,true]) {
    const c=ownerComparisonFixture(additions), r=await native.compareOwnerMaintenance(c), rendered=await native.renderOwnerCurrentMemory({snapshot:c.snapshot,bodies:c.bodies});
    assert.equal(r.status,"owner_compared"); assert.equal(rendered.status,"owner_rendered"); if(r.status!=="owner_compared"||rendered.status!=="owner_rendered")assert.fail(JSON.stringify({r,rendered}));
    const {textSha256,emittedBytes,estimatedTokens,selectedIds}=rendered.result;
    assert.deepEqual(r.result.before,{textSha256,emittedBytes,estimatedTokens,selectedIds});
    assert.deepEqual(r.result.hypotheticalAfter.selectedIds,additions?["history","live","pending-z","pending-a"]:["history","live"]);
    assert.equal(r.result.noWorse,!additions);
    if(!additions)assert.deepEqual(r.result.before,r.result.hypotheticalAfter);
    const reply=await raw.prepareMemoryView(wire(c));
    assert.deepEqual(await compareOwnerMaintenance(()=>reply,c),r); // Includes Rust/TS exact digest agreement.
    const forged=JSON.parse(reply); forged.result.hypotheticalAfter.selectedIds.reverse();
    assert.deepEqual(await compareOwnerMaintenance(()=>JSON.stringify(forged),c),error("INVALID_REPLY"));
  }
});
test("matched addon: restored prior-window support compares against the complete captured inventory without fabricating a successor",async()=>{
  const original=ownerComparisonFixture(true), snapshot={...original.snapshot,window:"2",active:[]};
  const proposal={...original.proposal,snapshot,attempt:{...original.proposal.attempt,window:"2",snapshotDigest:ownerSnapshotDigest(snapshot)},fullyRead:original.proposal.fullyRead.map(m=>({...m,state:"archived_by_reset" as const})),additions:[],changes:original.proposal.fullyRead.map(m=>({recordId:m.record.header.id,action:{action:"restore" as const,rationale:"synthetic prior-window restoration"}}))};
  const r=await native.compareOwnerMaintenance({...original,snapshot,bodies:[],proposal});
  assert.equal(r.status,"owner_compared");if(r.status!=="owner_compared")assert.fail(JSON.stringify(r));
  assert.deepEqual(r.result.before.selectedIds,[]);assert.deepEqual(r.result.hypotheticalAfter.selectedIds,["history","live"]);assert.equal(r.result.noWorse,false);
});
test("matched addon: malformed private operation rejects unknown/duplicate fields, non-decimal counters, missing nullable event and binding changes",async()=>{
  const c=ownerComparisonFixture(true), encoded=wire(c);
  for(const bad of [encoded.replace('"targetTokens":"1"','"targetTokens":1'),encoded.replace(',"event":null',''),encoded.replace('"event":null','"event":null,"event":null'),encoded.replace('"targetTokens":"1"','"targetTokens":"1","targetTokens":"1"'),encoded.replace('"operation":"compare_owner_maintenance"','"operation":"compare_owner_maintenance","scope":{}')])assert.deepEqual(JSON.parse(await raw.prepareMemoryView(bad)),error("INVALID_REQUEST"));
  const changed=structuredClone(c);(changed.proposal.attempt as {snapshotDigest:string}).snapshotDigest="0".repeat(64);
  assert.deepEqual(JSON.parse(await raw.prepareMemoryView(wire(changed))),error("INVALID_REQUEST"));
});
