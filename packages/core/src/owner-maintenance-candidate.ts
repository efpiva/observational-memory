// Strict constructor correspondence, not a second policy or publication boundary.
import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { plainData, text } from "./admission-wire.ts";
import { array, invalid } from "./recording-wire.ts";
import { revision } from "./stage-store-wire.ts";
import { fit, limit } from "./memory-view.ts";
import { historicalCoreJson } from "./historical-store-wire.ts";
import { coreRecord } from "./memory-record-wire.ts";
import { captureOwnerMemoryInput, compareOwnerPresentation, coreOwnerMemoryIdentity, expectedOwnerOrientation, expectedOwnerRenderingBytes, ownerMemoryIdentity } from "./owner-memory-view.ts";
import type { CapturedOwnerMemoryInput } from "./owner-memory-view.ts";
import { ownerSnapshotDigest } from "./owner-memory-wire.ts";
import { MAINTENANCE_FINGERPRINTS, canonicalBody, valueWire, freeze } from "./maintenance-candidate.ts";
import type { MaintenanceCandidateRequest } from "./maintenance-candidate.ts";
import { canonicalReply } from "./owner-reflector-wire.ts";
import { ownerBodyPrior } from "./owner-reflector-candidate.ts";
import { ownerBodyView } from "./stage-candidate.ts";
import type { StageCode, StageTool } from "./stage-candidate.ts";
import { ownerReadReference, OWNER_MAINTENANCE_INPUT_BYTES } from "./owner-maintenance-recording-wire.ts";
import type { OwnerMaintenanceBinding, OwnerMaintenanceRecorder, CapturedOwnerMaintenanceRecorder, OwnerFullReadReference } from "./owner-maintenance-recording-wire.ts";
export type { OwnerMaintenanceBinding, OwnerMaintenanceRecorder, OwnerMaintenanceFinishResult, OwnerFullReadInput, OwnerFullReadReference } from "./owner-maintenance-recording-wire.ts";
export interface InstalledMaintenanceCandidateRequest extends CapturedOwnerMemoryInput, Omit<MaintenanceCandidateRequest,keyof import("./memory-view.ts").CapturedMemoryInput> { readonly stage: "installed_maintenance" }
interface Inventory { readonly role: "observation" | "reflection" | "orientation"; readonly citable: boolean; readonly id: string; readonly recordKind: "observation" | "reflection"; readonly contentDigest: string; readonly integrityDigest: string; readonly positionDigest: string; readonly classification: {readonly kind:"not_configured"} }
export interface OwnerMaintenanceCandidate {
  readonly wireVersion:3; readonly status:"candidate"; readonly stage:"observation_maintenance"|"reflection_maintenance";
  readonly completeness:"unassessed";readonly inputAccounting:"constructed_candidate_only";readonly tokenFit:"unassessed";
  readonly promptVersion:string;readonly systemPrompt:string;readonly body:string;readonly requestBytes:number;readonly tools:readonly StageTool[];
  readonly recorderRequest:{readonly profile:"installed_owner_maintenance_v1";readonly binding:OwnerMaintenanceBinding;readonly references:readonly OwnerFullReadReference[]};
  readonly inputInventory:readonly Inventory[];readonly excluded:readonly never[];
}
export type InstalledMaintenanceCandidateResult=Readonly<{wireVersion:1;status:"error";code:StageCode}>|Readonly<OwnerMaintenanceCandidate & {readonly recorder:OwnerMaintenanceRecorder}>;
const REQUEST=2*1024*1024, WIRE=8*1024*1024;
const sha=(v:string)=>createHash("sha256").update(v).digest("hex");
function equal(a:unknown,b:unknown){if(!isDeepStrictEqual(a,b))invalid();}
export function captureInstalledMaintenance(input:unknown) {
  const r=plainData(input,["stage","snapshot","bodies","recordKind","classificationMode","pressureTokens","targetTokens","maxCandidates","maxCandidateTextBytes","maxOrientationRecords","maxOrientationTextBytes","maxOutputBytes"]);
  if(r.stage!=="installed_maintenance"||(r.recordKind!=="observation"&&r.recordKind!=="reflection")||(r.classificationMode!=="not_configured"&&r.classificationMode!=="required"))invalid();
  const c=captureOwnerMemoryInput({snapshot:r.snapshot,bodies:r.bodies},"owner_render",false),pressureTokens=revision(r.pressureTokens,true),targetTokens=revision(r.targetTokens,true);
  if(BigInt(targetTokens)>BigInt(pressureTokens))invalid();
  const options={recordKind:r.recordKind as "observation"|"reflection",classificationMode:r.classificationMode as "not_configured"|"required",pressureTokens,targetTokens,maxCandidates:limit(r.maxCandidates,64),maxCandidateTextBytes:limit(r.maxCandidateTextBytes,65536),maxOrientationRecords:limit(r.maxOrientationRecords,64),maxOrientationTextBytes:limit(r.maxOrientationTextBytes,65536),maxOutputBytes:limit(r.maxOutputBytes,REQUEST)};
  if(!options.maxOutputBytes)invalid();
  const json=text(JSON.stringify({wireVersion:3,stage:"installed_maintenance",snapshot:c.snapshot,bodies:c.bodies,...options}),OWNER_MAINTENANCE_INPUT_BYTES,false);
  return {...c,...options,json};
}
export type CapturedInstalledMaintenance=ReturnType<typeof captureInstalledMaintenance>;
export function validateInstalledMaintenance(input:unknown,c:CapturedInstalledMaintenance):{candidate:OwnerMaintenanceCandidate;captured:CapturedOwnerMaintenanceRecorder} {
  const r=plainData(canonicalReply(input,WIRE),["wireVersion","status","completeness","inputAccounting","tokenFit","stage","promptVersion","systemPrompt","body","requestBytes","tools","recorderRequest","inputInventory","excluded"]);
  const stage=c.recordKind==="observation"?"observation_maintenance":"reflection_maintenance";
  if(r.wireVersion!==3||r.status!=="candidate"||r.stage!==stage||r.completeness!=="unassessed"||r.inputAccounting!=="constructed_candidate_only"||r.tokenFit!=="unassessed"||r.promptVersion!==`om-${c.recordKind}-maintenance-v1`||c.classificationMode!=="not_configured")invalid();
  for(const b of c.bodies)if(b.record.metadata.proposedClassification.kind!=="not_configured"||b.record.metadata.admittedClassification.kind!=="not_configured")invalid();
  const byId=new Map(c.bodies.map(b=>[b.header.id,b])),eligible=c.snapshot.active.filter(p=>p.header.kind===c.recordKind),selected:typeof eligible=[];
  let used=0;
  for(const p of eligible){if(selected.length===c.maxCandidates)break;const bytes=Buffer.byteLength(byId.get(p.header.id)!.record.text);if(bytes<=c.maxCandidateTextBytes-used){used+=bytes;selected.push(p);}}
  selected.sort(compareOwnerPresentation);const selectedIds=new Set(selected.map(p=>p.header.id));
  const orientation=expectedOwnerOrientation(c,c.maxOrientationRecords,Math.min(c.maxOrientationTextBytes,65536-used)).selected.filter(p=>!selectedIds.has(p.header.id));
  const identity=ownerMemoryIdentity({owner:c.snapshot.owner,window:c.snapshot.window,cut:c.snapshot.cut,viewVersion:c.snapshot.viewVersion,snapshotDigest:ownerSnapshotDigest(c.snapshot)},c.snapshot);
  const binding:OwnerMaintenanceBinding=Object.freeze({identity,recordKind:c.recordKind});
  // Never parse the native model body. Build its expected immutable contents
  // with lossless core codecs, compare exact strings, and return the original.
  const body=text(r.body,REQUEST,false);
  const expected=JSON.stringify({format:"om-owner-maintenance-input-v1",stage,classificationMode:"not_configured",
    memoryIdentity:valueWire(canonicalBody(historicalCoreJson(coreOwnerMemoryIdentity(identity)))),
    budget:valueWire({pressureTokens:c.pressureTokens,targetTokens:c.targetTokens,estimatedTokens:Math.ceil(expectedOwnerRenderingBytes(c)/4),rendererVersion:"om-owner-memory-jsonl-v1",estimatorVersion:"utf8-ceil-div4-v1"}),
    selection:valueWire({eligibleCandidateCount:eligible.length,selectedCandidateCount:selected.length,omittedCandidateCount:eligible.length-selected.length,selectedOrientationCount:orientation.length,unshownActiveCount:c.snapshot.active.length-selected.length-orientation.length}),
    records:selected.map(p=>({id:p.header.id,recordKind:p.header.kind,contentDigest:p.header.payloadDigest,integrityDigest:p.header.integrityDigest,positionDigest:p.positionDigest,state:"active",sourceBounds:valueWire(p.bounds),record:canonicalBody(historicalCoreJson(coreRecord(byId.get(p.header.id)!.record)))})),
    orientation:orientation.map(p=>valueWire(ownerBodyView(ownerBodyPrior(byId.get(p.header.id)!)))),
  });
  if(body!==expected)invalid();
  const references=Object.freeze(selected.map(p=>ownerReadReference(p))),recorderRequest=Object.freeze({profile:"installed_owner_maintenance_v1" as const,binding,references});equal(r.recorderRequest,recorderRequest);
  const inventory=Object.freeze([...selected.map(p=>({p,role:c.recordKind,citable:true})),...orientation.map(p=>({p,role:"orientation" as const,citable:false}))].map(({p,role,citable}):Inventory=>Object.freeze({role,citable,id:p.header.id,recordKind:p.header.kind,contentDigest:p.header.payloadDigest,integrityDigest:p.header.integrityDigest,positionDigest:p.positionDigest,classification:Object.freeze({kind:"not_configured"})})));
  equal(r.inputInventory,inventory);equal(r.excluded,[]);
  const systemPrompt=text(r.systemPrompt,REQUEST,false),pins=MAINTENANCE_FINGERPRINTS[c.recordKind],tools=array(r.tools,4);
  if(tools.length!==4||sha(systemPrompt)!==pins.prompt||sha(JSON.stringify(tools))!==pins.tools)invalid();
  const requestBytes=Buffer.byteLength(systemPrompt)+Buffer.byteLength(body)+Buffer.byteLength(JSON.stringify(tools));
  if(requestBytes!==r.requestBytes||requestBytes>c.maxOutputBytes)invalid();
  fit(Buffer.byteLength(JSON.stringify(r)),WIRE);
  // Only compact immutable commitments enter the continuation driver.
  const captured:CapturedOwnerMaintenanceRecorder={binding,active:Object.freeze(c.snapshot.active.map(p=>ownerReadReference(p))),references};
  return {candidate:Object.freeze({wireVersion:3,status:"candidate",stage,completeness:"unassessed",inputAccounting:"constructed_candidate_only",tokenFit:"unassessed",promptVersion:r.promptVersion as string,systemPrompt,body,requestBytes,tools:freeze(tools) as readonly StageTool[],recorderRequest,inputInventory:inventory,excluded:Object.freeze([])}),captured};
}
