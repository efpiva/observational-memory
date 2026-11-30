// Synthetic test data only. No store, host or native addon access.
import { createHash } from "node:crypto";
import { coreOwnerHeader } from "./installed-stage-wire.ts";
import type { BoundOwnerRecord } from "./installed-stage-wire.ts";
import { coreRecordPayload } from "./memory-record-wire.ts";
import { historicalCoreJson } from "./historical-store-wire.ts";
import { coreOwnerPositioned, ownerHash, ownerSnapshotDigest } from "./owner-memory-wire.ts";
import type { PositionedOwnerRecord } from "./owner-memory-wire.ts";
import type { OwnerMaintenanceComparisonInput } from "./owner-maintenance-comparison.ts";
const owner = { hostNamespace:"host",persistenceDomain:"domain",agentId:"agent",nativeStoreId:"store",sessionKey:"key",sessionId:"session",lineageId:"lineage",pluginScopeEpoch:"epoch" }, nc = { kind:"not_configured" as const };
function body(id: string, i: number, textBytes?: number): BoundOwnerRecord {
  const source = { entryId:`${i===0?"historical":"accepted"}:${(i+1).toString(16).padStart(64,"0")}`,contentDigest:"a".repeat(64),parentEntryId:null,sequence:null,timestamp:{ kind:"unix_millis" as const,value:"9007199254740993" } };
  const origin = i===0 ? { kind:"historical_event" as const,importId:"import",snapshotDigest:"b".repeat(64),ordinal:"0" } : { kind:"accepted" as const,delivery:{ source,origin:{ kind:"accepted_delivery" as const,advancementId:"arrival",capturedRevision:"1",messageIndex:"0",messageDigest:source.contentDigest } } };
  const b: BoundOwnerRecord = { header:{ owner:{...owner},birthWindow:"1",createdAtMs:"9007199254740993",id,kind:"observation",createdRevision:String(i+2),appendOrdinal:"0",admittedClassification:nc,payloadDigest:"",integrityDigest:"",lineage:[{ kind:"terminal",reference:{ scope:{...owner,nativeGeneration:i===0?null:"generation"},source,origin } }] },record:{ id,text:textBytes === undefined ? `${id} 雪\n` : "x".repeat(textBytes),metadata:{ sourceTime:source.timestamp,eventTime:{kind:"unknown"},importance:"high",proposedClassification:nc,admittedClassification:nc,policyRevision:null,explanation:null },derivation:{ kind:"observation",sources:[source] } } };
  const h = b.header as { payloadDigest:string;integrityDigest:string };
  h.payloadDigest = `om-record-payload-v1-sha256:${createHash("sha256").update("om-record-payload-v1\0").update(coreRecordPayload(b.record)).digest("hex")}`;
  h.integrityDigest = createHash("sha256").update("om-owner-record-integrity-v1\0").update(historicalCoreJson(coreOwnerHeader(b.header))).digest("hex");
  return b;
}
export function ownerComparisonFixture(additions = false, size = 2, textBytes?: number): OwnerMaintenanceComparisonInput {
  const bodies = Array.from({length:size},(_,i)=>body(i===0?"history":i===1?"live":`synthetic-${i}`,i,textBytes));
  const active = bodies.map((b,i): PositionedOwnerRecord=>{
    const pos = { window:"1",segment:i===0?"history" as const:"accepted" as const,item:String(i),message:"0",fragment:null };
    const p = { header:b.header,bounds:{start:pos,end:pos},origin:"observer" as const,positionDigest:"" };
    p.positionDigest = ownerHash("om-owner-position-v1",coreOwnerPositioned(p)); return p;
  });
  const snapshot = { owner:{...owner},window:"1",cut:"9223372036854775807",viewVersion:"9007199254740993",active };
  const proposal = { snapshot,attempt:{ owner:{...owner},window:"1",kind:"observation" as const,id:"attempt",revision:"9007199254740993",triggerDigest:"b".repeat(64),snapshotDigest:ownerSnapshotDigest(snapshot),viewVersion:snapshot.viewVersion,cut:snapshot.cut },batchId:"batch",fullyRead:additions?active.map(record=>({record,state:"active" as const,event:null})):[],additions:additions?["pending-z","pending-a"].map(id=>({ ...bodies[0].record,id,text:"new text",derivation:{kind:"consolidated_observation" as const,observationIds:["history","live"]} })):[],changes:[] };
  return { snapshot,bodies,proposal,supportBodies:additions?bodies:[],targetTokens:"1" };
}
