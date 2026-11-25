// Common Reflector preparation validation, not a second renderer or store receipt.
import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { plainData, text } from "./admission-wire.ts";
import { array, invalid } from "./recording-wire.ts";
import { captureOwnerBody, captureOwnerReflectorPage, coreOwnerReflectorPage } from "./installed-stage-wire.ts";
import type { BoundOwnerRecord, OwnerReflectorPage } from "./installed-stage-wire.ts";
import { memoryOwner, memoryOwnerBinding } from "./installed-intake-wire.ts";
import type { MemoryOwnerBinding } from "./installed-intake-wire.ts";
import { coreRecordPayload } from "./memory-record-wire.ts";
import { historicalCoreJson } from "./historical-store-wire.ts";
import { bounded } from "./stage-store-wire.ts";
import { captureOwnerOrientation, orientationBinding, ownerBodyView, validateTools } from "./stage-candidate.ts";
import type { OwnerOrientationBinding, StageCode, StageTool } from "./stage-candidate.ts";
import type { OwnerPriorMemory, ProtectedOwnerOrientation } from "./owner-memory-view.ts";
import { canonicalReply, ownerReflectorBinding } from "./owner-reflector-wire.ts";
import type { OwnerReflectorBinding, OwnerReflectorRecorder } from "./owner-reflector-wire.ts";
export type * from "./owner-reflector-wire.ts";
const WIRE = 8*1024*1024, REQUEST = 2*1024*1024;
export interface InstalledReflectorCandidateRequest {
  readonly stage: "installed_reflector"; readonly expected: MemoryOwnerBinding; readonly page: OwnerReflectorPage;
  readonly bodies: readonly BoundOwnerRecord[]; readonly ownerOrientation: ProtectedOwnerOrientation;
  readonly classificationMode: "not_configured" | "required"; readonly maxOutputBytes: number;
}
export interface OwnerReflectorCandidate {
  readonly wireVersion:3; readonly status:"candidate"; readonly stage:"installed_reflector";
  readonly completeness:"unassessed"; readonly inputAccounting:"constructed_candidate_only"; readonly tokenFit:"unassessed";
  readonly promptVersion:"om-reflector-v5"; readonly systemPrompt:string; readonly body:string; readonly requestBytes:number;
  readonly tools:readonly StageTool[]; readonly recorderRequest:{readonly profile:"installed_owner_reflector_v1";readonly binding:OwnerReflectorBinding};
  readonly inputInventory:readonly {readonly role:"observation";readonly citable:true;readonly id:string;readonly recordKind:"observation";readonly contentDigest:string;readonly classification:{readonly kind:"not_configured"}}[];
  readonly excluded:readonly never[]; readonly ownerOrientationBinding:OwnerOrientationBinding;
}
export type InstalledReflectorCandidateResult = Readonly<{wireVersion:1;status:"error";code:StageCode}> |
  Readonly<OwnerReflectorCandidate & {readonly recorder:OwnerReflectorRecorder}>;
const equal = (a:unknown,b:unknown) => {if (!isDeepStrictEqual(a,b)) invalid();};
const sha = (v:string) => createHash("sha256").update(v).digest("hex");
export function ownerBodyPrior(b:BoundOwnerRecord): OwnerPriorMemory {
  const h=b.header,m=b.record.metadata;
  return {id:h.id,recordKind:h.kind,text:b.record.text,sourceTime:m.sourceTime,eventTime:m.eventTime,importance:m.importance,
    classification:m.admittedClassification,headerBinding:{birthWindow:h.birthWindow,createdRevision:h.createdRevision,
      appendOrdinal:h.appendOrdinal,payloadDigest:h.payloadDigest,integrityDigest:h.integrityDigest}};
}
export function captureInstalledReflector(input:unknown) {
  const r=plainData(input,["stage","expected","page","bodies","ownerOrientation","classificationMode","maxOutputBytes"]);
  if (r.stage!=="installed_reflector" || (r.classificationMode!=="not_configured" && r.classificationMode!=="required")) invalid();
  const e=plainData(r.expected,["owner","activeWindow"]),expected=memoryOwnerBinding(r.expected,memoryOwner(e.owner));
  const page=captureOwnerReflectorPage(r.page,expected.owner); equal(page.binding,expected);
  const rawBodies=array(r.bodies,64); if (!page.headers.length || rawBodies.length!==page.headers.length) invalid();
  const pageJson=historicalCoreJson(coreOwnerReflectorPage(page));
  let pageBytes=Buffer.byteLength(pageJson),memoryBytes=0;
  const bodies=Object.freeze(rawBodies.map((value,i)=>{
    const b=captureOwnerBody(value,page.headers[i]);
    if (b.record.derivation.kind!=="observation" || b.record.metadata.proposedClassification.kind!=="not_configured" || b.record.metadata.admittedClassification.kind!=="not_configured") invalid();
    pageBytes+=Buffer.byteLength(coreRecordPayload(b.record)); memoryBytes+=Buffer.byteLength(b.record.text);
    if (pageBytes>page.maxBytes || memoryBytes>65536) invalid(); return b;
  }));
  const o=captureOwnerOrientation(r.ownerOrientation),identity=o.identity;
  equal(identity.owner,expected.owner);
  if (identity.window!==expected.activeWindow || BigInt(identity.viewVersion)>BigInt(identity.cut)) invalid();
  const seen=new Set<string>(),coordinates=new Set<string>(),distinct:OwnerPriorMemory[]=[];
  for(const v of o.selected) {
    const h=v.headerBinding,key=`${h.createdRevision}:${h.appendOrdinal}`;
    if(seen.has(v.id)||coordinates.has(key)||BigInt(h.createdRevision)>BigInt(identity.cut)||BigInt(h.birthWindow)>BigInt(identity.window)||v.classification.kind!=="not_configured") invalid();
    seen.add(v.id);coordinates.add(key);
    const evidence=bodies.find(b=>b.header.id===v.id);
    if(evidence) {equal(v,ownerBodyPrior(evidence));continue;}
    memoryBytes+=Buffer.byteLength(v.text);if(memoryBytes>65536)invalid();distinct.push(v);
  }
  const maxOutputBytes=bounded(r.maxOutputBytes,REQUEST);
  const observationIds=Object.freeze(page.headers.map(h=>h.id)),length=Buffer.alloc(8);
  length.writeBigUInt64BE(BigInt(Buffer.byteLength(pageJson)));
  const pageDigest=createHash("sha256").update("om-owner-reflector-page-v1\0").update(length).update(pageJson).update(JSON.stringify(observationIds)).digest("hex");
  const binding:OwnerReflectorBinding=Object.freeze({version:1,owner:expected,pageDigest,observationIds});
  const json=text(JSON.stringify({wireVersion:3,stage:"installed_reflector",expected,page,bodies,ownerOrientation:o,
    classificationMode:r.classificationMode,maxOutputBytes}),WIRE,false);
  return {json,binding,bodies,orientation:o,distinct:Object.freeze(distinct),maxOutputBytes,classificationMode:r.classificationMode};
}
export type CapturedInstalledReflector=ReturnType<typeof captureInstalledReflector>;
export function validateInstalledReflector(input:unknown,c:CapturedInstalledReflector):OwnerReflectorCandidate {
  const r=plainData(canonicalReply(input,WIRE),["wireVersion","status","completeness","inputAccounting","tokenFit","stage","promptVersion","systemPrompt","body","requestBytes","tools","recorderRequest","inputInventory","excluded","ownerOrientationBinding"]);
  if(r.wireVersion!==3||r.status!=="candidate"||r.stage!=="installed_reflector"||r.completeness!=="unassessed"||r.inputAccounting!=="constructed_candidate_only"||r.tokenFit!=="unassessed"||r.promptVersion!=="om-reflector-v5"||c.classificationMode!=="not_configured")invalid();
  const systemPrompt=text(r.systemPrompt,REQUEST),body=text(r.body,REQUEST),tools=validateTools(r.tools,"reflector");
  if(sha(systemPrompt)!=="6a921cc17f18dab813fdae171d98c5d7c4be8381d4aee7d86c2164b0412182af"||
    sha(JSON.stringify(r.tools))!=="1a1cbb20464dcb4460c92336bc2ef37abc3eb012d302d8359b56e3a83da8288b")invalid();
  const requestBytes=Buffer.byteLength(systemPrompt)+Buffer.byteLength(body)+Buffer.byteLength(JSON.stringify(r.tools));
  if(requestBytes!==r.requestBytes||requestBytes>c.maxOutputBytes)invalid();
  const rr=plainData(r.recorderRequest,["profile","binding"]);if(rr.profile!=="installed_owner_reflector_v1")invalid();
  const binding=ownerReflectorBinding(rr.binding,c.binding);
  const expectedOrientation=orientationBinding(c.orientation);equal(r.ownerOrientationBinding,expectedOrientation);
  const b=plainData(canonicalReply(body,REQUEST),["format","stage","classificationMode","observations","orientation"]);
  if(b.format!=="om-stage-input-v1"||b.stage!=="reflector"||b.classificationMode!=="not_configured")invalid();
  equal(b.observations,c.bodies.map(v=>ownerBodyView(ownerBodyPrior(v))));equal(b.orientation,c.distinct.map(ownerBodyView));
  const inventory=Object.freeze(c.bodies.map(b=>Object.freeze({role:"observation" as const,citable:true as const,id:b.header.id,
    recordKind:"observation" as const,contentDigest:b.header.payloadDigest,classification:Object.freeze({kind:"not_configured" as const})})));
  equal(r.inputInventory,inventory);equal(r.excluded,[]);
  return Object.freeze({wireVersion:3,status:"candidate",stage:"installed_reflector",completeness:"unassessed",inputAccounting:"constructed_candidate_only",tokenFit:"unassessed",
    promptVersion:"om-reflector-v5",systemPrompt,body,requestBytes,tools,recorderRequest:Object.freeze({profile:"installed_owner_reflector_v1",binding}),
    inputInventory:inventory,excluded:Object.freeze([]),ownerOrientationBinding:expectedOrientation});
}
