// Synthetic exact inputs only. No host, provider, installed memory or publication.
import assert from "node:assert/strict";
import { test } from "node:test";
import { createHash } from "node:crypto";
import { createRequire } from "node:module";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "./bridge.ts";
import { prepareInstalledMaintenanceCandidate } from "./recording-bridge.ts";
import { captureInstalledMaintenance, validateInstalledMaintenance } from "./owner-maintenance-candidate.ts";
import { captureOwnerFullReads, registeredOwnerInventory } from "./owner-maintenance-recording-wire.ts";
import { finalizeOwnerMaintenanceProposal } from "./owner-maintenance-finalization.ts";
import type { OwnerMaintenanceFinalizationInput } from "./owner-maintenance-finalization.ts";
import { ownerSnapshotDigest } from "./owner-memory-wire.ts";
import type { NativeBinding } from "./bridge.ts";
import type { InstalledMaintenanceCandidateRequest, InstalledMaintenanceCandidateResult } from "./owner-maintenance-candidate.ts";
import { ownerComparisonFixture } from "./owner-maintenance-test-fixture.ts";
import { coreOwnerHeader } from "./installed-stage-wire.ts";
import { coreRecord, coreRecordPayload } from "./memory-record-wire.ts";
import { coreOwnerPositioned, ownerHash } from "./owner-memory-wire.ts";
import { historicalCoreJson } from "./historical-store-wire.ts";
import { MAINTENANCE_FINGERPRINTS } from "./maintenance-candidate.ts";
const addon=fileURLToPath(new URL("../../../.native/om-node.node",import.meta.url)),native=loadNativeBinding(addon),raw=createRequire(import.meta.url)(addon);
const nc={kind:"not_configured" as const},unsafe="9007199254740993";
const error=(code:string)=>({wireVersion:1,status:"error",code});
function candidate(r:InstalledMaintenanceCandidateResult){assert.equal(r.status,"candidate",JSON.stringify(r));if(r.status!=="candidate")assert.fail();return r;}
function seal(p:any,b:any){
  b.header.payloadDigest=`om-record-payload-v1-sha256:${createHash("sha256").update("om-record-payload-v1\0").update(coreRecordPayload(b.record)).digest("hex")}`;
  b.header.integrityDigest="";b.header.integrityDigest=createHash("sha256").update("om-owner-record-integrity-v1\0").update(historicalCoreJson(coreOwnerHeader(b.header))).digest("hex");
  p.header=b.header;p.positionDigest="";p.positionDigest=ownerHash("om-owner-position-v1",coreOwnerPositioned(p));
}
function input(kind:"observation"|"reflection"="observation"):InstalledMaintenanceCandidateRequest {
  const f=structuredClone(ownerComparisonFixture(false,4)) as any;
  f.bodies.forEach((b:any,i:number)=>{
    const k=i===3?(kind==="observation"?"reflection":"observation"):kind;
    b.header.createdRevision=(BigInt(unsafe)+BigInt(i)).toString();
    if(k==="reflection") {b.header.kind=k;b.header.lineage=[{kind:"memory",id:"parent",recordKind:"observation",createdRevision:"1",appendOrdinal:"0"}];b.record.derivation={kind:"reflection",observationIds:["parent"]};f.snapshot.active[i].origin="reflector";}
    seal(f.snapshot.active[i],b);
  });
  f.snapshot.viewVersion=(BigInt(unsafe)+100n).toString();
  return {stage:"installed_maintenance",snapshot:f.snapshot,bodies:f.bodies,recordKind:kind,classificationMode:"not_configured",pressureTokens:"100",targetTokens:"50",maxCandidates:2,maxCandidateTextBytes:65536,maxOrientationRecords:64,maxOrientationTextBytes:65536,maxOutputBytes:2*1024*1024};
}
function proposal(){return JSON.stringify({outcome:"complete",additions:[{localKey:"history",text:"combined",importance:"high",proposedClassification:{state:"not_configured"},parentIds:["history","live"]}],changes:[{recordId:"history",action:{action:"remove",reason:"superseded",rationale:"preserved",replacements:[{kind:"addition",localKey:"history"},{kind:"existing",id:"live"}]}}]});}
function inactive(kind:"observation"|"reflection"="observation") {
  const f=structuredClone(ownerComparisonFixture(false,5)) as any,b=f.bodies[4],p=f.snapshot.active[4];
  if(kind==="reflection"){b.header.kind=kind;b.header.lineage=[{kind:"memory",id:"parent",recordKind:"observation",createdRevision:"1",appendOrdinal:"0"}];b.record.derivation={kind:"reflection",observationIds:["parent"]};p.origin="reflector";seal(p,b);}
  return {body:b,membership:{record:p,state:"removed" as const,event:{batchId:"removal",revision:unsafe,ordinal:"0",action:{action:"remove" as const,reason:"low_value" as const,rationale:"prior",replacements:[]}}}};
}

async function finalizationFixture(kind: "observation" | "reflection" = "observation", restore = false) {
  const request = structuredClone(input(kind)) as any;
  for (let i = 0; i < 3; i++) {
    const b = request.bodies[i]; b.record.text = `${b.header.id} long before memory `.repeat(100);
    b.record.metadata.sourceTime = kind === "reflection" && i === 0 ? { kind: "unknown" } : { kind: "unix_millis", value: unsafe };
    b.record.metadata.eventTime = kind === "reflection" ? { kind: "unix_millis", value: "-9223372036854775808" } : { kind: "unknown" };
    seal(request.snapshot.active[i], b);
  }
  const c = candidate(await native.prepareInstalledMaintenanceCandidate(request)), { recorder, ...data } = c;
  const captured = validateInstalledMaintenance(JSON.stringify(data), captureInstalledMaintenance(request)).captured;
  const reads = request.bodies.map((body: any, i: number) => ({ body, membership: { record: request.snapshot.active[i], state: "active" as const, event: null } }));
  // Synthetic trusted caller marks this real registration as delivered. A
  // protected re-read below, without the compact inventory, must not suffice.
  const extra = restore ? inactive(kind) : reads[2];
  assert.equal((await recorder.registerFullReads([extra])).status, "ok");
  captured.references = registeredOwnerInventory(captured, captureOwnerFullReads([extra], captured).references);
  const model = restore ? { outcome: "complete", additions: [], changes: [
    { recordId: "history", action: { action: "remove", reason: "low_value", rationale: "synthetic shrink", replacements: [] } },
    { recordId: "synthetic-4", action: { action: "restore", rationale: "whole inactive evidence" } }] } : {
    outcome: "complete", additions: [{ localKey: "live", text: "short consolidated memory", importance: "high", proposedClassification: { state: "uncertain", catalogId: null, labelIds: [], basis: null, explanation: "synthetic proposal" }, parentIds: ["live", "history"] }],
    changes: [
      { recordId: "history", action: { action: "remove", reason: "superseded", rationale: "preserved", replacements: [{ kind: "addition", localKey: "live" }, { kind: "existing", id: "live" }] } },
      { recordId: "live", action: { action: "remove", reason: "superseded", rationale: "preserved", replacements: [{ kind: "addition", localKey: "live" }] } }] };
  assert.equal((await recorder.submit(JSON.stringify(model))).status, "complete");
  const draft = await recorder.finish("clean"); if (draft.status !== "draft") assert.fail(JSON.stringify(draft));
  const attempt = { ...ownerComparisonFixture().proposal.attempt, owner: request.snapshot.owner, window: request.snapshot.window, kind,
    cut: request.snapshot.cut, viewVersion: request.snapshot.viewVersion, snapshotDigest: ownerSnapshotDigest(request.snapshot) };
  const args: OwnerMaintenanceFinalizationInput = { request, candidate: data, draft, recorded: captured, fullReads: [...reads, ...(restore ? [extra] : [])], attempt,
    batchId: "issued-batch", additionIds: restore ? [] : [{ localKey: "live", id: "issued-record" }], policyRevision: "approved-policy-v7",
    admissions: draft.additions.map(a => ({ localKey: a.localKey, admission: { proposed: a.proposedClassification,
      admitted: { kind: "classified", catalogId: "approved", labelIds: ["b", "a"], basis: "mixed", explanation: null } } })) };
  return { args, c, extra };
}

test("owner finalization: real clean drafts for both kinds preserve exact IDs, used support, classifications and immediate parent times", async () => {
  for (const kind of ["observation", "reflection"] as const) {
    const { args } = await finalizationFixture(kind); let calls = 0, comparedInput: Parameters<NativeBinding["compareOwnerMaintenance"]>[0] | undefined;
    const finalized = await finalizeOwnerMaintenanceProposal(args, { async compareOwnerMaintenance(value) {
      calls++; comparedInput = value;
      // All input materialization must precede this sole await/effect boundary.
      (args.request.bodies[0].record as any).text = "caller mutation after capture";
      return native.compareOwnerMaintenance(value);
    } });
    assert.equal(calls, 1); assert.ok(comparedInput); assert.equal(finalized.proposal, comparedInput.proposal);
    assert.equal(finalized.expectedComparedDigest, finalized.comparison.proposalDigest); assert.equal(finalized.comparison.noWorse, true);
    assert.equal(finalized.proposal.batchId, "issued-batch"); assert.equal(finalized.proposal.additions[0].id, "issued-record");
    assert.deepEqual(finalized.proposal.changes[0].action.action === "remove" ? finalized.proposal.changes[0].action.replacements : [], ["issued-record", "live"]);
    assert.deepEqual(finalized.proposal.fullyRead.map(m => m.record.header.id), ["live", "history"]);
    assert.deepEqual(comparedInput.supportBodies.map(b => b.header.id), ["live", "history"], "registered-but-unused and opposite-kind/orientation reads are excluded");
    assert.equal("nativeGeneration" in finalized.proposal.attempt.owner, false);
    const added = finalized.proposal.additions[0], derivation = added.derivation;
    assert.deepEqual(derivation.kind === "consolidated_observation" ? derivation.observationIds : derivation.kind === "consolidated_reflection" ? derivation.reflectionIds : [], ["live", "history"]);
    assert.deepEqual(added.metadata.sourceTime, kind === "reflection" ? { kind: "unknown" } : { kind: "unix_millis", value: unsafe });
    assert.deepEqual(added.metadata.eventTime, kind === "reflection" ? { kind: "unix_millis", value: "-9223372036854775808" } : { kind: "unknown" });
    assert.deepEqual(added.metadata.proposedClassification, args.admissions[0].admission.proposed);
    assert.deepEqual(added.metadata.admittedClassification, args.admissions[0].admission.admitted);
    assert.equal(added.metadata.policyRevision, "approved-policy-v7"); assert.equal(added.metadata.explanation, null);
    assert.ok(Object.isFrozen(finalized.proposal)); assert.ok(Object.isFrozen(added.metadata));
  }
});

test("owner finalization: admissions and issued IDs correlate by local key, not incidental array position", async () => {
  const { args } = await finalizationFixture(), c = candidate(await native.prepareInstalledMaintenanceCandidate(args.request)), { recorder, ...candidateData } = c;
  const recorded = validateInstalledMaintenance(JSON.stringify(candidateData), captureInstalledMaintenance(args.request)).captured;
  const model = JSON.parse(proposal()); model.additions.push({ ...model.additions[0], localKey: "other", text: "second short addition", parentIds: ["live", "history"],
    proposedClassification: { state: "uncertain", catalogId: null, labelIds: [], basis: null, explanation: "second proposal" } });
  model.changes.push({ recordId: "live", action: { action: "remove", reason: "superseded", rationale: "shorter", replacements: [{ kind: "addition", localKey: "other" }] } });
  assert.equal((await recorder.submit(JSON.stringify(model))).status, "complete"); const draft = await recorder.finish("clean"); if (draft.status !== "draft") assert.fail();
  const proposed = draft.additions[1].proposedClassification, approved = { kind: "classified" as const, catalogId: "approved", labelIds: ["kept"], basis: "mixed" as const, explanation: null };
  const input: OwnerMaintenanceFinalizationInput = { ...args, candidate: candidateData, recorded, draft,
    additionIds: [{ localKey: "other", id: "issued-z" }, { localKey: "history", id: "issued-a" }],
    admissions: [{ localKey: "other", admission: { proposed, admitted: approved } }, { localKey: "history", admission: { proposed: nc, admitted: nc } }] };
  const result = await finalizeOwnerMaintenanceProposal(input, native);
  assert.deepEqual(result.proposal.additions.map(r => [r.id, r.metadata.admittedClassification]), [["issued-a", nc], ["issued-z", approved]]);
  const swapped = structuredClone(input) as any; swapped.admissions[0].localKey = "history"; swapped.admissions[1].localKey = "other"; let calls = 0;
  await assert.rejects(finalizeOwnerMaintenanceProposal(swapped, { async compareOwnerMaintenance() { calls++; throw Error("must not compare uncorrelated admissions"); } }), /^Error: OM_OWNER_MAINTENANCE_FINALIZATION_REFUSED$/);
  assert.equal(calls, 0);
});

test("owner finalization: inactive actual registration restores only used evidence; valid clean empty remains an exact no-op", async () => {
  for (const kind of ["observation", "reflection"] as const) {
    const { args } = await finalizationFixture(kind, true);
    const restored = await finalizeOwnerMaintenanceProposal(args, native);
    assert.deepEqual(restored.proposal.fullyRead.map(m => [m.record.header.id, m.state]), [["history", "active"], ["synthetic-4", "removed"]]);
    assert.equal(restored.proposal.changes[1].action.action, "restore"); assert.deepEqual(restored.proposal.additions, []);
    const c = candidate(await native.prepareInstalledMaintenanceCandidate(args.request));
    assert.equal((await c.recorder.submit(JSON.stringify({ outcome: "complete", additions: [], changes: [] }))).status, "complete");
    const draft = await c.recorder.finish("clean");
    const empty = await finalizeOwnerMaintenanceProposal({ ...args, draft, recorded: { ...args.recorded, references: c.recorderRequest.references }, fullReads: [], additionIds: [], admissions: [] }, native);
    assert.deepEqual(empty.proposal.fullyRead, []); assert.deepEqual(empty.proposal.changes, []);
    assert.deepEqual(empty.comparison.before, empty.comparison.hypotheticalAfter);
  }
});

test("owner finalization: missing, re-read-only, orientation, stale/foreign references and uncorrelated issuance/admissions refuse before comparison", async () => {
  const { args } = await finalizationFixture();
  const invalid = [
    (q: any) => { q.fullReads = q.fullReads.filter((r: any) => r.body.header.id !== "history"); },
    (q: any) => { q.recorded.references = q.recorded.references.filter((r: any) => r.id !== "live"); },
    (q: any) => { q.draft.additions[0].parents[0] = { ...q.draft.additions[0].parents[0], id: "synthetic-3" }; },
    (q: any) => { q.draft.additions[0].parents[0].integrityDigest = "0".repeat(64); },
    (q: any) => { q.fullReads[0].body.record.text = "body substitution"; },
    (q: any) => { q.fullReads[0].body.header.owner.sessionId = "foreign"; },
    (q: any) => { q.recorded.binding.identity.cut = "1"; },
    (q: any) => { q.attempt.kind = "reflection"; },
    (q: any) => { q.attempt.owner.sessionId = "foreign"; },
    (q: any) => { q.attempt.cut = "1"; },
    (q: any) => { q.request.targetTokens = "1"; },
    (q: any) => { q.additionIds[0].id = "live"; },
    (q: any) => { q.additionIds[0].id = "synthetic-2"; },
    (q: any) => { q.additionIds.push(q.additionIds[0]); },
    (q: any) => { q.admissions[0].localKey = "other"; },
    (q: any) => { q.admissions[0].admission.proposed = { kind: "not_configured" }; },
  ];
  for (const change of invalid) {
    const q = structuredClone(args); change(q); let calls = 0;
    await assert.rejects(finalizeOwnerMaintenanceProposal(q, { async compareOwnerMaintenance() { calls++; throw Error("must not call"); } }), /^Error: OM_OWNER_MAINTENANCE_FINALIZATION_REFUSED$/);
    assert.equal(calls, 0);
  }
  const inactive = await finalizationFixture("observation", true), stale = structuredClone(inactive.args) as any;
  stale.fullReads.at(-1).membership.event.batchId = "stale-membership";
  await assert.rejects(finalizeOwnerMaintenanceProposal(stale, native), /^Error: OM_OWNER_MAINTENANCE_FINALIZATION_REFUSED$/);
  const unrecorded = structuredClone(inactive.args); unrecorded.recorded.references = unrecorded.candidate.recorderRequest.references;
  await assert.rejects(finalizeOwnerMaintenanceProposal(unrecorded, native), /^Error: OM_OWNER_MAINTENANCE_FINALIZATION_REFUSED$/, "a protected full re-read alone is not delivery evidence");
});

test("owner finalization: non-draft, worse, malformed, mismatched and non-fitting results never become finalized proposals", async () => {
  const { args } = await finalizationFixture();
  const c = candidate(await native.prepareInstalledMaintenanceCandidate(args.request)), nonDraft = await c.recorder.finish("clean");
  await assert.rejects(finalizeOwnerMaintenanceProposal({ ...args, draft: nonDraft }, native), /^Error: OM_OWNER_MAINTENANCE_FINALIZATION_REFUSED$/);
  const c2 = candidate(await native.prepareInstalledMaintenanceCandidate(args.request));
  const rawModel = JSON.parse(proposal()); rawModel.changes = []; rawModel.additions[0].text = "larger".repeat(9000);
  assert.equal((await c2.recorder.submit(JSON.stringify(rawModel))).status, "complete");
  const worse = await c2.recorder.finish("clean"); let calls = 0;
  await assert.rejects(finalizeOwnerMaintenanceProposal({ ...args, draft: worse, additionIds: [{ localKey: "history", id: "issued-worse" }], admissions: [{ localKey: "history", admission: { proposed: nc, admitted: nc } }] },
    { async compareOwnerMaintenance(value) { calls++; const r = await native.compareOwnerMaintenance(value); assert.equal(r.status, "owner_compared"); if (r.status === "owner_compared") assert.equal(r.result.noWorse, false); return r; } }), /^Error: OM_OWNER_MAINTENANCE_FINALIZATION_REFUSED$/);
  assert.equal(calls, 1);
  for (const change of [(r: any) => { r.status = "compared"; }, (r: any) => { r.result.proposalDigest = "0".repeat(64); }, (r: any) => { r.result.targetTokens = "1"; }, (r: any) => { r.result.identity.cut = "1"; }]) {
    let compared = 0;
    await assert.rejects(finalizeOwnerMaintenanceProposal(args, { async compareOwnerMaintenance(value) { compared++; const r = structuredClone(await native.compareOwnerMaintenance(value)); change(r); return r; } }), /^Error: OM_OWNER_MAINTENANCE_FINALIZATION_REFUSED$/);
    assert.equal(compared, 1);
  }
  await assert.rejects(finalizeOwnerMaintenanceProposal(args, { async compareOwnerMaintenance() { return { wireVersion: 1, status: "error", code: "CANNOT_FIT" }; } }), /^Error: OM_OWNER_MAINTENANCE_FINALIZATION_REFUSED$/);
});

test("owner finalization: a real large draft cannot bypass the complete comparison tuple bound", async () => {
  const view = ownerComparisonFixture(false, 64, 65536), request = { ...input(), snapshot: view.snapshot, bodies: view.bodies, maxCandidates: 1, maxOrientationRecords: 0 };
  const c = candidate(await native.prepareInstalledMaintenanceCandidate(request)), { recorder, ...candidateData } = c;
  const recorded = validateInstalledMaintenance(JSON.stringify(candidateData), captureInstalledMaintenance(request)).captured;
  const reads = view.bodies.map((body, i) => ({ body, membership: { record: view.snapshot.active[i], state: "active" as const, event: null } }));
  assert.equal((await recorder.registerFullReads(reads)).status, "ok");
  recorded.references = registeredOwnerInventory(recorded, captureOwnerFullReads(reads, recorded).references);
  assert.equal((await recorder.submit(JSON.stringify({ outcome: "complete", additions: [], changes: reads.map(r => ({ recordId: r.body.header.id,
    action: { action: "remove", reason: "low_value", rationale: "synthetic boundedness", replacements: [] } })) }))).status, "complete");
  const draft = await recorder.finish("clean"); assert.equal(draft.status, "draft"); let comparisons = 0;
  await assert.rejects(finalizeOwnerMaintenanceProposal({ request, candidate: candidateData, draft, recorded, fullReads: reads, attempt: view.proposal.attempt,
    batchId: "large-issued-batch", additionIds: [], admissions: [], policyRevision: "synthetic" }, { async compareOwnerMaintenance() { comparisons++; throw Error("must not issue oversized comparison"); } }), /^Error: OM_OWNER_MAINTENANCE_FINALIZATION_REFUSED$/);
  assert.equal(comparisons, 0);
});

test("installed maintenance: actual constructor-owned pair for both kinds preserves unsafe numbers and noncitable orientation",async()=>{
  assert.equal(native.getBindingInfo().apiVersion,36);
  for(const kind of ["observation","reflection"] as const){
    const r=input(kind),c=candidate(await native.prepareInstalledMaintenanceCandidate(r)),pins=MAINTENANCE_FINGERPRINTS[kind];
    assert.equal(c.wireVersion,3);assert.equal(c.stage,`${kind}_maintenance`);
    assert.equal(createHash("sha256").update(c.systemPrompt).digest("hex"),pins.prompt);assert.equal(createHash("sha256").update(JSON.stringify(c.tools)).digest("hex"),pins.tools);
    assert.ok(c.body.includes(`"UnixMillis":${unsafe}`));assert.ok(c.body.includes('"cut":9223372036854775807'));
    assert.equal(c.recorderRequest.binding.identity.cut,"9223372036854775807");assert.equal(c.recorderRequest.binding.identity.viewVersion,r.snapshot.viewVersion);assert.equal(c.recorderRequest.references[0].createdRevision,unsafe);
    assert.deepEqual(c.recorderRequest.references.map(r=>r.id),["history","live"]);
    assert.deepEqual(c.inputInventory.filter(i=>!i.citable).map(i=>i.id).sort(),["synthetic-2","synthetic-3"]);
    assert.deepEqual(await c.recorder.preflight(["synthetic-2"]),{...error("UNKNOWN_CITATION"),index:0});
    assert.deepEqual(await c.recorder.registerFullReads([{membership:{record:r.snapshot.active[2],state:"active",event:null},body:r.bodies[2]}]),{wireVersion:1,status:"ok"});
    assert.deepEqual(await c.recorder.preflight(["synthetic-2","history"]),{wireVersion:1,status:"ok"});
    assert.deepEqual(await c.recorder.submit(proposal()),{wireVersion:1,status:"complete",additions:1,changes:1});
    const f=await c.recorder.finish("clean");assert.equal(f.status,"draft");if(f.status!=="draft")assert.fail();
    assert.equal(f.stage,"installed_maintenance");assert.deepEqual(f.binding,c.recorderRequest.binding);assert.deepEqual(f.additions[0].parents.map(r=>r.id),["history","live"]);
    assert.equal(f.additions[0].parents[0].integrityDigest,r.bodies[0].header.integrityDigest);
    assert.deepEqual(await c.recorder.finish("clean"),error("CLOSED"));
    await assert.rejects(raw.createRecorder(JSON.stringify({wireVersion:3,stage:"installed_maintenance",...c.recorderRequest})),/INVALID_REQUEST/);
    assert.deepEqual(await native.createMaintenanceRecorder(c.recorderRequest as any),error("INVALID_REQUEST"));
  }
});

test("installed maintenance: inactive full reads restore/consolidate, bind exact membership and reject immutable substitutions",async()=>{
  for(const kind of ["observation","reflection"] as const){
    const c=candidate(await native.prepareInstalledMaintenanceCandidate(input(kind))),read=inactive(kind);
    assert.equal((await c.recorder.registerFullReads([read])).status,"ok");
    assert.equal((await c.recorder.registerFullReads([read])).status,"ok");
    const p=JSON.parse(proposal());p.additions[0].parentIds=["synthetic-4","live"];p.changes.push({recordId:"synthetic-4",action:{action:"restore",rationale:"reconsider"}});
    assert.equal((await c.recorder.submit(JSON.stringify(p))).status,"complete");
    const f=await c.recorder.finish("clean");assert.equal(f.status,"draft");if(f.status!=="draft")assert.fail();
    assert.equal(f.additions[0].parents[0].state,"removed");assert.match(f.additions[0].parents[0].membershipEventDigest!,/^[a-f0-9]{64}$/);
    assert.equal(f.changes[1].action.action,"restore");
    const d=candidate(await native.prepareInstalledMaintenanceCandidate(input(kind))),changed=structuredClone(read) as any;
    await d.recorder.submit(proposal());await d.recorder.registerFullReads([read]);
    changed.body.record.text+="!";seal(changed.membership.record,changed.body);
    assert.deepEqual(await d.recorder.registerFullReads([changed]),{...error("INVALID_REFERENCE"),index:0});
    assert.equal((await d.recorder.preflight(["history","synthetic-4"])).status,"ok");
    assert.equal((await d.recorder.finish("clean")).status,"rejected");
  }
  for(const kind of ["observation","reflection"] as const){
    const r=structuredClone(input(kind)) as any;r.snapshot.window="2";
    r.bodies.forEach((b:any,i:number)=>{b.header.birthWindow="2";r.snapshot.active[i].bounds.start.window="2";r.snapshot.active[i].bounds.end.window="2";seal(r.snapshot.active[i],b);});
    const read=inactive(kind) as any;read.membership.state="archived_by_reset";read.membership.event=null;
    const c=candidate(await native.prepareInstalledMaintenanceCandidate(r));assert.equal((await c.recorder.registerFullReads([read])).status,"ok");
    await c.recorder.submit(JSON.stringify({outcome:"complete",additions:[],changes:[{recordId:"synthetic-4",action:{action:"restore",rationale:"prior window"}}]}));
    const f=await c.recorder.finish("clean");assert.equal(f.status,"draft");if(f.status!=="draft")assert.fail();assert.equal(f.changes[0].target.state,"archived_by_reset");assert.equal(f.changes[0].target.birthWindow,"1");
  }
  // Native input cannot redirect an existing invocation to a different cut.
  const r=input(),e=await raw.prepareInstalledMaintenanceCandidate(captureInstalledMaintenance(r).json),binding=JSON.parse(e.reply).recorderRequest.binding;
  const read=inactive(),registration={wireVersion:3,profile:"installed_owner_maintenance_v1",identity:{...binding.identity,cut:"100"},reads:[read]};
  const next=await e.recorder.registerFullReads(JSON.stringify(registration));assert.equal(JSON.parse(next.reply).code,"FOREIGN_SCOPE");next.recorder.abandon();
  const closed=candidate(await native.prepareInstalledMaintenanceCandidate(r));
  assert.deepEqual(await closed.recorder.registerFullReads([{...read,identity:binding.identity}] as any),error("INVALID_REQUEST"));
  assert.deepEqual(await closed.recorder.finish("clean"),error("CLOSED"));
});

test("installed maintenance: clean empty, invalid last, inability and all nonclean terminal outcomes remain distinct",async()=>{
  for(const [json,end,status] of [[undefined,"clean","no_submission"],[JSON.stringify({outcome:"complete",additions:[],changes:[]}),"clean","draft"],[JSON.stringify({outcome:"incomplete"}),"clean","incomplete"],[JSON.stringify({outcome:"cannot_fit"}),"clean","cannot_fit"],["{}","clean","rejected"],[proposal(),"failure","withheld"],[proposal(),"cancelled","withheld"],[proposal(),"length","withheld"],[proposal(),"nonterminal","withheld"]] as const){
    const c=candidate(await native.prepareInstalledMaintenanceCandidate(input()));if(json!==undefined)await c.recorder.submit(json);
    const f=await c.recorder.finish(end);assert.equal(f.status,status);if(f.status==="withheld")assert.equal(f.reason,end);
  }
  const c=candidate(await native.prepareInstalledMaintenanceCandidate(input()));await c.recorder.submit(proposal());await c.recorder.submit(proposal().replace('"parentIds"','"owner"'));
  assert.equal((await c.recorder.finish("clean")).status,"rejected");
  for(const kind of ["observation","reflection"] as const){
    const c=candidate(await native.prepareInstalledMaintenanceCandidate(input(kind))),pending=c.recorder.submit(proposal());c.recorder.abandon();
    assert.deepEqual(await pending,error("CLOSED"));assert.deepEqual(await c.recorder.finish("clean"),error("CLOSED"));
  }
});

test("installed maintenance: exact full-input registration exceeds 512 KiB without enlarging legacy or submit caps",async(t)=>{
  const r=structuredClone(input()) as any,read=inactive() as any;
  for(const key of ["agentId","sessionKey","lineageId"])r.snapshot.owner[key]="k".repeat(1024);
  const owner=r.snapshot.owner;
  for(let i=0;i<r.bodies.length;i++){
    const b=r.bodies[i];b.header.owner=owner;for(const e of b.header.lineage)if(e.kind==="terminal")Object.assign(e.reference.scope,owner);seal(r.snapshot.active[i],b);
  }
  const b=read.body,p=read.membership.record;b.header.owner=owner;
  const reference=b.header.lineage[0].reference;
  b.header.lineage=Array.from({length:128},(_,i)=>{const source={...reference.source,entryId:`accepted:${i.toString(16).padStart(64,"0")}`};return {kind:"terminal",reference:{...reference,scope:{...reference.scope,...owner},source,origin:{kind:"accepted",delivery:{source,origin:reference.origin.delivery.origin}}}};});
  b.record.derivation.sources=b.header.lineage.map((e:any)=>e.reference.source);seal(p,b);
  const bodyBytes=Buffer.byteLength(historicalCoreJson({header:coreOwnerHeader(b.header),record:coreRecord(b.record)}));
  assert.ok(bodyBytes>512*1024,"actual canonical bound body exceeds ordinary recorder transport");
  const c=candidate(await native.prepareInstalledMaintenanceCandidate(r));assert.equal((await c.recorder.registerFullReads([read])).status,"ok");c.recorder.abandon();
  const envelope=await raw.prepareInstalledMaintenanceCandidate(captureInstalledMaintenance(r).json),identity=JSON.parse(envelope.reply).recorderRequest.binding.identity;
  const registration=JSON.stringify({wireVersion:3,profile:"installed_owner_maintenance_v1",identity,reads:[read]});assert.ok(Buffer.byteLength(registration)>512*1024);t.diagnostic(JSON.stringify({canonicalBoundBodyBytes:bodyBytes,registrationWireBytes:Buffer.byteLength(registration)}));
  const next=await envelope.recorder.registerFullReads(registration);assert.equal(JSON.parse(next.reply).status,"ok");next.recorder.abandon();
  const legacy=await raw.createRecorder(JSON.stringify({wireVersion:1,scope:{...r.bodies[1].header.lineage[0].reference.scope},stage:"observation_maintenance",references:[]}));
  assert.throws(()=>legacy.registerFullReads(" ".repeat(512*1024+1)),/TOO_LARGE/);
  const submit=await raw.prepareInstalledMaintenanceCandidate(captureInstalledMaintenance(input()).json);
  assert.throws(()=>submit.recorder.submit(" ".repeat(512*1024+1)),/TOO_LARGE/);
  assert.throws(()=>raw.prepareInstalledMaintenanceCandidate(" ".repeat(12*1024*1024+1)),/CANNOT_FIT/);
  const over=await raw.prepareInstalledMaintenanceCandidate(captureInstalledMaintenance(input()).json);
  assert.throws(()=>over.recorder.registerFullReads(" ".repeat(12*1024*1024+1)),/TOO_LARGE/);
});

test("installed maintenance: expanded compact drafts remain capped at 512 KiB and withhold the prior proposal",async()=>{
  const f=structuredClone(ownerComparisonFixture(false,64)) as any;
  f.bodies.forEach((b:any,i:number)=>{b.header.id=`${i.toString().padStart(4,"0")}${"x".repeat(1020)}`;b.record.id=b.header.id;b.record.text="v";seal(f.snapshot.active[i],b);});
  const c=candidate(await native.prepareInstalledMaintenanceCandidate({...input(),snapshot:f.snapshot,bodies:f.bodies,maxCandidates:64,maxOrientationRecords:0}));
  const ids=c.recorderRequest.references.map(r=>r.id),a={localKey:"a",text:"v",importance:"high",proposedClassification:{state:"not_configured"},parentIds:ids};
  const small=JSON.stringify({outcome:"complete",additions:[a],changes:[]});assert.equal((await c.recorder.submit(small)).status,"complete");
  const large=JSON.stringify({outcome:"complete",additions:Array.from({length:7},(_,i)=>({...a,localKey:`k${i}`})),changes:[]});assert.ok(Buffer.byteLength(large)<512*1024);
  assert.deepEqual(await c.recorder.submit(large),error("TOO_LARGE"));assert.equal((await c.recorder.finish("clean")).status,"rejected");
});

function holder(next:()=>unknown,c:{disposed:number},pending?:Promise<unknown>){return {abandon(){c.disposed++;},preflight(){return pending??next();},registerFullReads(){return next();},submit(){return next();},finish(){return next();}};}
test("installed maintenance: strict envelope/body/commitment refusal and abandoned late continuation disposal",async()=>{
  const e=await raw.prepareInstalledMaintenanceCandidate(captureInstalledMaintenance(input()).json);e.recorder.abandon();const good=JSON.parse(e.reply);
  for(const mutate of [(r:any)=>r.body=r.body.replace(unsafe,"9007199254740992"),(r:any)=>r.stage="installed_reflector",(r:any)=>r.tools[0].name="changed",(r:any)=>r.recorderRequest.binding.identity.cut="1",(r:any)=>r.recorderRequest.references[0].positionDigest="f".repeat(64),(r:any)=>r.inputInventory[2].citable=true]){
    const reply=structuredClone(good);mutate(reply);const c={disposed:0};assert.deepEqual(await prepareInstalledMaintenanceCandidate(()=>({reply:JSON.stringify(reply),recorder:holder(()=>({}),c)}),input()),error("INVALID_REPLY"));assert.equal(c.disposed,1);
  }
  for(const envelope of [{reply:e.reply},{reply:e.reply,recorder:null},{reply:e.reply,recorder:{}}])assert.deepEqual(await prepareInstalledMaintenanceCandidate(()=>envelope,input()),error("INVALID_REPLY"));
  const validTerminal={wireVersion:3,stage:"installed_maintenance",binding:good.recorderRequest.binding,status:"draft",additions:[],changes:[]};
  for(const mutate of [(r:any)=>r.stage="installed_reflector",(r:any)=>r.wireVersion=1,(r:any)=>r.binding.identity.viewVersion="1",(r:any)=>r.additions=[{localKey:"a",text:"forged",importance:"high",proposedClassification:nc,parents:[good.recorderRequest.references[0],{...good.recorderRequest.references[1],id:"unknown"}]}]]){
    const reply=structuredClone(validTerminal);mutate(reply);const counts={disposed:0};const c=candidate(await prepareInstalledMaintenanceCandidate(()=>({reply:e.reply,recorder:holder(()=>({reply:JSON.stringify(reply),recorder:null}),counts)}),input()));assert.deepEqual(await c.recorder.finish("clean"),error("INVALID_REPLY"));
  }
  const nonclean=candidate(await prepareInstalledMaintenanceCandidate(()=>({reply:e.reply,recorder:holder(()=>({reply:JSON.stringify(validTerminal),recorder:null}),{disposed:0})}),input()));assert.deepEqual(await nonclean.recorder.finish("failure"),error("INVALID_REPLY"));
  let release!:(v:unknown)=>void;const wait=new Promise(resolve=>{release=resolve;}),counts={disposed:0};
  const c=candidate(await prepareInstalledMaintenanceCandidate(()=>({reply:e.reply,recorder:holder(()=>({}),counts,wait)}),input()));
  const pending=c.recorder.preflight(["history"]);assert.deepEqual(await c.recorder.submit(proposal()),error("BUSY"));c.recorder.abandon();release({reply:JSON.stringify({wireVersion:1,status:"ok"}),recorder:holder(()=>({}),counts)});assert.deepEqual(await pending,error("CLOSED"));assert.equal(counts.disposed,1);
  const duplicate={disposed:0};const d=candidate(await prepareInstalledMaintenanceCandidate(()=>({reply:e.reply,recorder:holder(()=>({reply:'{"wireVersion":1,"status":"ok","status":"ok"}',recorder:holder(()=>({}),duplicate)}),duplicate)}),input()));assert.deepEqual(await d.recorder.preflight([]),error("INVALID_REPLY"));assert.equal(duplicate.disposed,2);
});

test("installed maintenance: native strict scalar/duplicate/shape bounds and captured mutable caller inputs",async()=>{
  const r=input(),original=structuredClone(r),pending=native.prepareInstalledMaintenanceCandidate(r);(r.bodies[0].record as any).text="replaced";
  const c=candidate(await pending);assert.equal(c.recorderRequest.references[0].integrityDigest,original.bodies[0].header.integrityDigest);c.recorder.abandon();
  const wire=captureInstalledMaintenance(input()).json;
  for(const json of [wire.replace('"wireVersion":3','"wireVersion":3,"wireVersion":3'),wire.replace('"wireVersion":3','"wireVersion":2'),wire.replace('"cut":"9223372036854775807"','"cut":9223372036854775807'),wire.replace('"stage":"installed_maintenance"','"stage":"observation_maintenance"')])await assert.rejects(raw.prepareInstalledMaintenanceCandidate(json));
  assert.deepEqual(await native.prepareInstalledMaintenanceCandidate({...input(),maxOutputBytes:1}),error("CANNOT_FIT"));
  const malformed=structuredClone(input()) as any;malformed.bodies[3].record.text="unselected substitution";assert.deepEqual(await native.prepareInstalledMaintenanceCandidate(malformed),error("INVALID_REQUEST"));
  const d=candidate(await native.prepareInstalledMaintenanceCandidate(input()));assert.deepEqual(await d.recorder.registerFullReads(Array(129).fill(inactive())),error("INVALID_REQUEST"));
});
