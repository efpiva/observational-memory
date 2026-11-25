import { counter, id, plainData, scopeKeys, text } from "@efpiva/observational-memory/admission-wire";
import { array, classification, policyScope, scope as recorderScope } from "@efpiva/observational-memory/recording-wire";
import { memoryOwner } from "@efpiva/observational-memory/runtime-store-wire";
import type { InputManifest, InstalledObserverDisclosureRequest, PolicyScope } from "@efpiva/observational-memory/policy/types";
import type { InstalledObserverCandidateResult } from "@efpiva/observational-memory/stage-candidate";
import { canonical, inputHash } from "../worker-input.ts";

export type InstalledCandidate = Extract<InstalledObserverCandidateResult, { status: "candidate" }>;
const invalid = (): never => { throw Error("OM_INSTALLED_DISCLOSURE_INVALID"); };
const digest = (v: unknown): string => typeof v === "string" && /^[a-f0-9]{64}$/.test(v) ? v : invalid();
const revision = (v: unknown, positive = false) => counter(v, "9223372036854775807", positive);
function freeze<T>(value: T): T {
  if (value && typeof value === "object") { Object.values(value).forEach(freeze); Object.freeze(value); }
  return value;
}
/** Strict additive API-3 codec. Owner records never acquire a source scope. */
export function captureInstalledDisclosure(value: unknown, manifest: InputManifest, scope: PolicyScope): InstalledObserverDisclosureRequest["disclosure"] {
  const d = plainData(value, ["version", "ownerOrientation", "worker", "promptVersion", "candidateDigest", "sourceAuthorityDigest"]);
  const o = plainData(d.ownerOrientation, ["purpose", "identity", "selected"]);
  const i = plainData(o.identity, ["owner", "window", "cut", "viewVersion", "snapshotDigest"]);
  const owner = memoryOwner(i.owner, scope), window = revision(i.window, true), cut = revision(i.cut), viewVersion = revision(i.viewVersion);
  if (d.version !== 1 || d.promptVersion !== "om-observer-v5" || o.purpose !== "bounded_orientation" || BigInt(viewVersion) > BigInt(cut)
    || !manifest.length || manifest.length > 16 || manifest.some(m => m.kind !== "source" || m.classification.kind !== "not_configured")) invalid();
  for (const value of manifest) {
    const m = plainData(value, ["kind", "id", "scope", "contentDigest", "classification"]);
    const s = policyScope(recorderScope(m.scope, false));
    id(m.id); id(m.contentDigest);
    if (!scopeKeys.every(k => s[k] === scope[k]) || classification(m.classification).kind !== "not_configured") invalid();
  }
  const ids = new Set(manifest.map(m => m.id)), coordinates = new Set<string>();
  const selected = array(o.selected, 64).map(value => {
    const v = plainData(value, ["role", "citable", "id", "recordKind", "headerBinding", "classification"]);
    const h = plainData(v.headerBinding, ["integrityDigest", "payloadDigest", "birthWindow", "createdRevision", "appendOrdinal"]);
    const recordId = id(v.id), birthWindow = revision(h.birthWindow, true), createdRevision = revision(h.createdRevision, true), appendOrdinal = counter(h.appendOrdinal, "63");
    const c = classification(v.classification), coordinate = `${createdRevision}:${appendOrdinal}`;
    if (v.role !== "owner_orientation" || v.citable !== false || (v.recordKind !== "observation" && v.recordKind !== "reflection")
      || c.kind !== "not_configured" || ids.has(recordId) || coordinates.has(coordinate) || BigInt(birthWindow) > BigInt(window) || BigInt(createdRevision) > BigInt(cut)
      || typeof h.payloadDigest !== "string" || !/^om-record-payload-v1-sha256:[a-f0-9]{64}$/.test(h.payloadDigest)) invalid();
    ids.add(recordId); coordinates.add(coordinate);
    return { role: "owner_orientation" as const, citable: false as const, id: recordId, recordKind: v.recordKind as "observation" | "reflection", classification: c,
      headerBinding: { integrityDigest: digest(h.integrityDigest), payloadDigest: h.payloadDigest as string, birthWindow, createdRevision, appendOrdinal } };
  });
  const w = plainData(d.worker, ["agentId", "provider", "model", "api"]);
  if (w.api !== "openai-responses" || w.agentId === scope.agentId) invalid();
  const result = { version: 1 as const, ownerOrientation: { purpose: "bounded_orientation" as const,
    identity: { owner, window, cut, viewVersion, snapshotDigest: digest(i.snapshotDigest) }, selected },
    worker: { agentId: id(w.agentId), provider: text(w.provider, 1024), model: text(w.model, 1024), api: "openai-responses" as const },
    promptVersion: "om-observer-v5" as const, candidateDigest: digest(d.candidateDigest), sourceAuthorityDigest: digest(d.sourceAuthorityDigest) };
  if (Buffer.byteLength(JSON.stringify(result)) > 256 * 1024) invalid();
  return freeze(result);
}
export function installedDisclosureRequest(candidate: InstalledCandidate, worker: { agentId: string; provider: string; model: string }, sourceAuthorityDigest: string): InstalledObserverDisclosureRequest {
  const manifest: InputManifest = Object.freeze(candidate.inputInventory.map(({ role, ...m }) => Object.freeze({ kind: role, ...m })));
  const disclosure = captureInstalledDisclosure({ version: 1, sourceAuthorityDigest, ownerOrientation: candidate.ownerOrientationBinding,
    worker: { ...worker, api: "openai-responses" }, promptVersion: candidate.promptVersion,
    candidateDigest: inputHash(`om-installed-observer-candidate-v1\0${canonical({ systemPrompt: candidate.systemPrompt, body: candidate.body, tools: candidate.tools,
      recorderRequest: candidate.recorderRequest, inputInventory: candidate.inputInventory, ownerOrientationBinding: candidate.ownerOrientationBinding })}`) }, manifest, candidate.recorderRequest.scope);
  return Object.freeze({ action: "installed_observer_disclosure", manifest, disclosure });
}
