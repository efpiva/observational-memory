import { randomUUID } from "node:crypto";
import { observeOperation } from "./telemetry.ts";
import type { TelemetryObserver } from "./telemetry.ts";
import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import type { OmConfig } from "./config.ts";
import type { SessionAccess } from "./host/session-access.ts";
import { captureMaintenanceRequest } from "@efpiva/observational-memory/maintenance-candidate";
import { captureMaintenanceRecorder, validateMaintenanceReply } from "@efpiva/observational-memory/maintenance-recording-wire";
import type { FullReadReference } from "@efpiva/observational-memory/maintenance-recording-wire";
import { immutable } from "./maintenance-tools.ts";
import { capturePositionedBody } from "@efpiva/observational-memory/memory-view";
import { maintenanceProposalDigest, proposal, validateMembershipReply } from "@efpiva/observational-memory/membership-store-wire";
import type { MaintenanceAttempt, MaintenanceBatch, MaintenanceKind, MaintenanceProposal } from "@efpiva/observational-memory/membership-store-wire";
import { capturedSourceHeader } from "@efpiva/observational-memory/exact-source-wire";
import type { InputManifest, PolicyBoundary, PolicyScope } from "@efpiva/observational-memory/policy/types";
import { array, policyScope, scope } from "@efpiva/observational-memory/recording-wire";
import type { EvidenceTimestamp } from "@efpiva/observational-memory/recording-wire";
import { recordReadManifest, sourceReadManifest } from "./recall-reader.ts";
import type { MemoryRecord, RuntimeScope } from "@efpiva/observational-memory/runtime-store";
import { canonical, inputHash } from "./worker-input.ts";
import { RESPONSES_PROFILE, verifyResponsesReceipt } from "./responses-evidence.ts";
import type { NativeMaintenanceResult, NativeStageOptions, createNativeStageWorkers } from "./workers.ts";

export type MaintenancePassCode = "OM_MAINTENANCE_PREPARATION_REFUSED" | "OM_MAINTENANCE_WORKER_REFUSED" | "OM_MAINTENANCE_EVIDENCE_REFUSED"
  | "OM_MAINTENANCE_POLICY_REFUSED" | "OM_MAINTENANCE_COMPARISON_REFUSED" | "OM_MAINTENANCE_CANCELLED" | "OM_MAINTENANCE_UNCONFIRMED";
export type MaintenancePassResult = { readonly status: "saved" | "no_progress"; readonly batch: MaintenanceBatch }
  | { readonly status: "skipped"; readonly reason: "below_pressure" | "unchanged_trigger" }
  | { readonly status: "refused" | "unconfirmed"; readonly code: MaintenancePassCode };
const same = (a: unknown, b: unknown) => canonical(a) === canonical(b);
const boundScope = (s: RuntimeScope | PolicyScope) => policyScope(scope({ ...s, nativeGeneration: s.nativeGeneration ?? undefined }, false));
class Refusal extends Error {
  readonly code: MaintenancePassCode;
  constructor(code: MaintenancePassCode) { super(code); this.code = code; }
}
function refuse(code: MaintenancePassCode): never { throw new Refusal(code); }
function sharedTime(values: readonly EvidenceTimestamp[]): EvidenceTimestamp {
  const first = values[0];
  return first?.kind === "unix_millis" && values.every(v => same(v, first)) ? first : { kind: "unknown" };
}

/** A finite, manually invoked internal pass. The caller owns invocation exclusion.
 * Complete delivered policy evidence is deliberately distinct from used mutation support. */
export function createMaintenancePass(options: {
  readonly binding: Pick<NativeBinding, "prepareMaintenanceCandidate" | "compareMaintenance" | "runtimeStore">;
  readonly workers: Pick<ReturnType<typeof createNativeStageWorkers>, "runMaintenance">;
  readonly config: Pick<OmConfig, "memory">;
  readonly diagnostic: (code: MaintenancePassCode) => void;
  readonly telemetry?: TelemetryObserver;
}) {
  const prepare = options.binding.prepareMaintenanceCandidate.bind(options.binding), compare = options.binding.compareMaintenance.bind(options.binding);
  const store = options.binding.runtimeStore, begin = store.beginMaintenance.bind(store), fail = store.failMaintenance.bind(store);
  const publish = store.publishMaintenance.bind(store), readBatch = store.readMaintenanceBatch.bind(store);
  const run = options.workers.runMaintenance.bind(options.workers), diagnostic = options.diagnostic;
  const { pressureTokens, targetTokens } = options.config.memory;
  if (![pressureTokens, targetTokens].every(n => Number.isSafeInteger(n) && n > 0) || targetTokens > pressureTokens) throw Error("OM_INVALID_CONFIGURATION");
  return async (context: { readonly access: SessionAccess; readonly scope: RuntimeScope; readonly kind: MaintenanceKind;
    readonly signal: AbortSignal; readonly route?: NativeStageOptions["route"] }): Promise<MaintenancePassResult> => {
    const { access: session, signal, kind } = context;
    const observation = observeOperation(options.telemetry, kind === "observation" ? "observation_maintenance" : "reflection_maintenance");
    let observedResult: MaintenancePassResult | undefined;
    const observed = (result: MaintenancePassResult): MaintenancePassResult => { observedResult = result; return result; };
    const route = context.route ? Object.freeze({ ...context.route }) : undefined;
    const boundaries: PolicyBoundary[] = [];
    let attempt: MaintenanceAttempt | undefined, completePolicy: PolicyBoundary | undefined, completeManifest: InputManifest | undefined;
    let policyRevision: string | undefined, databasePath: string | undefined, finalProposal: MaintenanceProposal | undefined;
    let beginIssued = false, publicationIssued = false;
    const live = () => { if (signal.aborted || session.signal.aborted) refuse("OM_MAINTENANCE_CANCELLED"); };
    const policy = (manifest: InputManifest) => { const p = scoped.createStagePolicy(manifest); boundaries.push(p); return p; };
    // forScope is the discovery fence. No acquisition or inferred session identity.
    let scoped: ReturnType<SessionAccess["forScope"]>;
    let expectedScope: PolicyScope;
    const check = (s: PolicyScope, revision: string) => {
      live();
      if (!same(boundScope(s), expectedScope) || revision !== policyRevision) refuse("OM_MAINTENANCE_POLICY_REFUSED");
    };
    async function storage(p: PolicyBoundary) {
      live(); const result = await p.resolveStorage(); live();
      if (result.status !== "allowed" || result.value.mode !== "local_database"
        || result.value.databasePath !== session.identity.databasePath || !same(boundScope(result.value.context.scope), expectedScope)) refuse("OM_MAINTENANCE_POLICY_REFUSED");
      if (policyRevision !== undefined) check(result.value.context.scope, result.value.context.policyRevision);
      return result.value;
    }
    function confirmed(value: MaintenanceBatch): MaintenanceBatch {
      const p = finalProposal!;
      return validateMembershipReply("publish_maintenance", value, { proposal: p }, p.snapshot.scope) as MaintenanceBatch;
    }
    async function readback(): Promise<MaintenanceBatch | undefined> {
      if (!completePolicy || !completeManifest || !finalProposal) return;
      try {
        const p = finalProposal; await storage(completePolicy);
        const result = await completePolicy.guard({ action: "commit", manifest: completeManifest }, access => {
          check(access.context.scope, access.context.policyRevision); live();
          return readBatch({ databasePath: databasePath!, scope: p.snapshot.scope, processingStart: p.snapshot.processingStart,
            batchId: p.batchId, expectedDigest: maintenanceProposalDigest(p) });
        });
        if (result.status === "allowed" && result.value.status === "ok" && result.value.result) return confirmed(result.value.result);
      } catch { /* One authorized read only. Uncertainty is not a retry grant. */ }
    }
    try {
      live(); expectedScope = boundScope(context.scope); scoped = session.forScope(context.scope);
      if (!same(boundScope(scoped.scope), expectedScope) || !["observation", "reflection"].includes(kind)) refuse("OM_MAINTENANCE_PREPARATION_REFUSED");
      const checkpoint = await scoped.readCheckpoint(); live();
      const accounting = await scoped.prepareMemoryAccounting(checkpoint.start); live();
      if (!same(boundScope(accounting.input.snapshot.scope), expectedScope) || accounting.input.snapshot.processingStart !== checkpoint.start) refuse("OM_MAINTENANCE_PREPARATION_REFUSED");
      if (!accounting.input.snapshot.active.length || accounting.rendering.estimatedTokens <= pressureTokens) return observed({ status: "skipped", reason: "below_pressure" });
      const request = captureMaintenanceRequest({ ...accounting.input, recordKind: kind, classificationMode: "not_configured",
        pressureTokens: String(pressureTokens), targetTokens: String(targetTokens), maxCandidates: 64, maxCandidateTextBytes: 65536,
        maxOrientationRecords: 64, maxOrientationTextBytes: 65536, maxOutputBytes: 2 * 1024 * 1024 });
      const candidate = await prepare(request); live();
      if (candidate.status !== "candidate") refuse("OM_MAINTENANCE_PREPARATION_REFUSED");
      const initialManifest: InputManifest = candidate.inputInventory.map(({ role, ...rest }) => ({ kind: role, ...rest }));
      const initialPolicy = policy(initialManifest), approved = await storage(initialPolicy);
      databasePath = approved.databasePath; policyRevision = approved.context.policyRevision;
      const attemptId = randomUUID();
      const started = await initialPolicy.guard({ action: "commit", manifest: initialManifest }, access => {
        check(access.context.scope, access.context.policyRevision); live(); beginIssued = true;
        return begin({ databasePath: databasePath!, scope: request.snapshot.scope, snapshot: request.snapshot, kind, attemptId,
          identity: { pressure: request.pressureTokens, target: request.targetTokens, renderer: accounting.rendering.rendererVersion,
            estimator: accounting.rendering.estimatorVersion, policy: policyRevision!, operatorRetry: null } });
      });
      if (started.status !== "allowed") refuse(beginIssued ? "OM_MAINTENANCE_UNCONFIRMED" : "OM_MAINTENANCE_POLICY_REFUSED");
      if (started.value.status !== "ok") {
        if (started.value.code === "UNCHANGED_MAINTENANCE_TRIGGER") return observed({ status: "skipped", reason: "unchanged_trigger" });
        refuse("OM_MAINTENANCE_UNCONFIRMED");
      }
      attempt = validateMembershipReply("begin_maintenance", started.value.result, { snapshot: request.snapshot, kind, attemptId }, request.snapshot.scope) as MaintenanceAttempt;
      live();
      const result = await run(request, scoped, { signal: AbortSignal.any([signal, session.signal]), ...(route ? { route } : {}) });
      live();
      if (result.status !== "finished") refuse("OM_MAINTENANCE_WORKER_REFUSED");
      // Validate roles independently: orientation is not a citable read; source
      // containers and other-kind graph nodes remain policy evidence only.
      const delivered = array(result.deliveredManifest, 128) as unknown as InputManifest;
      const cumulative = policy(delivered); // Owns/validates exact scope, roles, labels and bounds.
      const has = (m: InputManifest[number]) => delivered.some(v => same(v, m));
      if (initialManifest.some(m => !has(m))) refuse("OM_MAINTENANCE_EVIDENCE_REFUSED");
      const facts = array(result.fullReads, 128) as unknown as Extract<NativeMaintenanceResult, { status: "finished" }>["fullReads"];
      const byId = new Map<string, typeof facts[number]>();
      for (const f of facts) {
        const h = f.header;
        if (byId.has(h.id) || h.kind !== kind || !same(boundScope(h.scope), expectedScope)) refuse("OM_MAINTENANCE_EVIDENCE_REFUSED");
        const memberships = validateMembershipReply("read_memberships", [f.membership],
          { processingStart: request.snapshot.processingStart, cut: request.snapshot.cut, headers: [h] }, request.snapshot.scope) as readonly typeof f.membership[];
        capturePositionedBody({ header: h, record: f.record }, request.snapshot, memberships[0].record);
        const ref: FullReadReference = { scope: expectedScope, id: h.id, recordKind: h.kind, state: f.membership.state as FullReadReference["state"] };
        if (f.membership.state === "not_yet_in_window" || !same(ref, f.reference) || recordReadManifest(h).some(m => !has(m))) refuse("OM_MAINTENANCE_EVIDENCE_REFUSED");
        byId.set(h.id, f);
      }
      for (const ref of candidate.recorderRequest.references) if (!same(byId.get(ref.id)?.reference, ref)) refuse("OM_MAINTENANCE_EVIDENCE_REFUSED");
      const sources = array(result.sourceHeaders, 128), sourceIds = new Set<string>();
      for (const raw of sources) {
        const h = capturedSourceHeader(raw, request.snapshot.scope), id = h.binding.source.entryId;
        if (sourceIds.has(id) || BigInt(h.binding.origin.capturedRevision) > BigInt(request.snapshot.cut) || sourceReadManifest(h).some(m => !has(m))) refuse("OM_MAINTENANCE_EVIDENCE_REFUSED");
        sourceIds.add(id);
      }
      if (delivered.some(m => m.kind === "source" && !sourceIds.has(m.id))) refuse("OM_MAINTENANCE_EVIDENCE_REFUSED");
      completeManifest = delivered; completePolicy = cumulative;
      const receipt = result.preparedInput, retrospective = result.accounting;
      if (result.inputAccounting !== "invocation_delivered_input" || result.tokenFit !== "retrospective_profile_acceptance"
        || receipt?.version !== 1 || receipt.profile !== "openclaw-2026.11.5-llm-input-v1" || receipt.promptVersion !== candidate.promptVersion
        || receipt.bodyHash !== inputHash(candidate.body) || receipt.bodyChars !== candidate.body.length
        || receipt.manifestHash !== inputHash(JSON.stringify(candidate.inputInventory))
        || retrospective?.version !== 1 || retrospective.profile !== RESPONSES_PROFILE
        || retrospective.correspondence !== "retrospective-retained-responses-representation" || !retrospective.observations?.length
        || retrospective.calls < 1 || retrospective.toolCalls < 1
        || retrospective.nativeInitialEstimatedTokens !== receipt.budget.estimatedPromptTokens
        || !verifyResponsesReceipt(result.responses, receipt) || result.responses.calls !== retrospective.calls
        || result.responses.contextTokenBudget !== retrospective.contextTokenBudget) refuse("OM_MAINTENANCE_EVIDENCE_REFUSED");
      // Reuse the strict recorder reply validator with wire scopes restored.
      const wireRef = (r: FullReadReference) => ({ ...r, scope: { ...r.scope, nativeGeneration: r.scope.nativeGeneration ?? null } });
      const rawDraft = result.result;
      if (rawDraft.status !== "draft") refuse("OM_MAINTENANCE_WORKER_REFUSED");
      const draft = validateMaintenanceReply(JSON.stringify({ ...rawDraft, scope: { ...rawDraft.scope, nativeGeneration: rawDraft.scope.nativeGeneration ?? null },
        additions: rawDraft.additions.map(a => ({ ...a, parents: a.parents.map(wireRef) })),
        changes: rawDraft.changes.map(c => ({ ...c, target: wireRef(c.target), action: c.action.action === "restore" ? c.action : { ...c.action,
          replacements: c.action.replacements.map(r => r.kind === "existing" ? { ...r, reference: wireRef(r.reference) } : r) } })) }),
      "finish", captureMaintenanceRecorder({ scope: expectedScope, stage: candidate.stage, references: facts.map(f => f.reference) }), "clean");
      if (draft.status !== "draft") refuse("OM_MAINTENANCE_EVIDENCE_REFUSED");
      const used = new Set<string>();
      draft.additions.forEach(a => a.parents.forEach(r => used.add(r.id)));
      draft.changes.forEach(c => { used.add(c.target.id); if (c.action.action === "remove") c.action.replacements.forEach(r => { if (r.kind === "existing") used.add(r.reference.id); }); });
      await storage(cumulative);
      const allocated = new Map(draft.additions.map(a => [a.localKey, randomUUID()]));
      const additions: MemoryRecord[] = [];
      for (const a of draft.additions) {
        live(); const admitted = await cumulative.admitClassification({ manifest: delivered, proposed: a.proposedClassification }); live();
        if (admitted.status !== "allowed" || !same(admitted.value.proposed, a.proposedClassification)) refuse("OM_MAINTENANCE_POLICY_REFUSED");
        const parents = a.parents.map(p => byId.get(p.id)!.record);
        additions.push({ id: allocated.get(a.localKey)!, text: a.text, derivation: kind === "observation"
          ? { kind: "consolidated_observation", observationIds: a.parents.map(p => p.id) }
          : { kind: "consolidated_reflection", reflectionIds: a.parents.map(p => p.id) }, metadata: {
          sourceTime: sharedTime(parents.map(p => p.metadata.sourceTime)), eventTime: sharedTime(parents.map(p => p.metadata.eventTime)), importance: a.importance,
          proposedClassification: admitted.value.proposed, admittedClassification: admitted.value.admitted, policyRevision, explanation: null } });
      }
      await storage(cumulative);
      const selected = [...used].map(id => byId.get(id)!);
      finalProposal = immutable(proposal({ attempt, snapshot: request.snapshot, batchId: randomUUID(), fullyRead: selected.map(f => f.membership), additions,
        changes: draft.changes.map(c => ({ recordId: c.target.id, action: c.action.action === "restore" ? c.action : { ...c.action,
          replacements: c.action.replacements.map(r => r.kind === "existing" ? r.reference.id : allocated.get(r.localKey)!) } })) }, request.snapshot.scope));
      const compared = await compare({ snapshot: request.snapshot, bodies: request.bodies, proposal: finalProposal,
        supportBodies: selected.map(f => ({ header: f.header, record: f.record })), targetTokens: request.targetTokens });
      live();
      if (compared.status !== "compared") refuse("OM_MAINTENANCE_COMPARISON_REFUSED");
      const c = compared.result, before = accounting.rendering;
      if (c.proposalDigest !== maintenanceProposalDigest(finalProposal) || !same(c.identity, before.identity) || c.targetTokens !== request.targetTokens
        || c.rendererVersion !== before.rendererVersion || c.estimatorVersion !== before.estimatorVersion || c.before.textSha256 !== before.textSha256
        || c.before.emittedBytes !== before.emittedBytes || c.before.estimatedTokens !== before.estimatedTokens || !same(c.before.selectedIds, before.selectedIds) || !c.noWorse) refuse("OM_MAINTENANCE_COMPARISON_REFUSED");
      await storage(cumulative);
      const published = await cumulative.guard({ action: "commit", manifest: delivered }, access => {
        check(access.context.scope, access.context.policyRevision); live(); publicationIssued = true;
        return publish({ databasePath: databasePath!, scope: request.snapshot.scope, proposal: finalProposal! });
      });
      if (published.status === "allowed" && published.value.status === "ok") {
        const batch = confirmed(published.value.result); return observed({ status: batch.outcome === "completed" ? "saved" : "no_progress", batch });
      }
      refuse(publicationIssued ? "OM_MAINTENANCE_UNCONFIRMED" : "OM_MAINTENANCE_POLICY_REFUSED");
    } catch (error) {
      if (publicationIssued) {
        const batch = await readback();
        if (batch) return observed({ status: batch.outcome === "completed" ? "saved" : "no_progress", batch });
      } else if (attempt && completePolicy && completeManifest) {
        // Only a known prepublication failure, under all known delivered input.
        // Denied authority may leave the attempt started. Only a later ordinary
        // wake with fresh authorization can replace that unpublished attempt.
        try {
          await storage(completePolicy);
          await completePolicy.guard({ action: "commit", manifest: completeManifest }, access => {
            check(access.context.scope, access.context.policyRevision); live();
            return fail({ databasePath: databasePath!, scope: attempt!.scope, attempt: attempt! });
          });
        } catch { /* No retry or compensation after any unknown effect. */ }
      }
      const unconfirmed = publicationIssued || (!attempt && beginIssued);
      const code = unconfirmed ? "OM_MAINTENANCE_UNCONFIRMED" : error instanceof Refusal ? error.code : "OM_MAINTENANCE_EVIDENCE_REFUSED";
      try { diagnostic(code); } catch { /* Content-free diagnostics have no authority. */ }
      return observed({ status: unconfirmed ? "unconfirmed" : "refused", code });
    } finally {
      const status = observedResult?.status ?? "unconfirmed";
      observation.end({ outcome: status, ...((status === "saved" || status === "no_progress") && finalProposal
        ? { records: finalProposal.additions.length, changes: finalProposal.changes.length } : {}) });
      for (const boundary of boundaries) boundary.dispose();
    }
  };
}
