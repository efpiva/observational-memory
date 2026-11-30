import { id, plainData, scopeKeys, text } from "@efpiva/observational-memory/admission-wire";
import { classification, policyScope, scope as recorderScope } from "@efpiva/observational-memory/recording-wire";
import { memoryOwnerBinding } from "@efpiva/observational-memory/runtime-store-wire";
import type { OwnerReflectorCandidate } from "@efpiva/observational-memory/bridge";
import type { InputManifest, InstalledReflectorDisclosureRequest, PolicyScope } from "@efpiva/observational-memory/policy/types";
import { canonical, candidateManifestHash, inputHash } from "../worker-input.ts";

const invalid = (): never => { throw Error("OM_INSTALLED_REFLECTOR_DISCLOSURE_INVALID"); };
const digest = (v: unknown): string => typeof v === "string" && /^[a-f0-9]{64}$/.test(v) ? v : invalid();
/** Compact exact captured-inventory binding. No observation acquires a source scope. */
export function captureReflectorDisclosure(value: unknown, manifest: InputManifest, scope: PolicyScope): InstalledReflectorDisclosureRequest["disclosure"] {
  const d = plainData(value, ["version", "owner", "pageDigest", "inventoryDigest", "candidateDigest", "promptVersion", "worker"]);
  const owner = memoryOwnerBinding(d.owner, scope), pageDigest = digest(d.pageDigest), inventoryDigest = digest(d.inventoryDigest);
  const w = plainData(d.worker, ["agentId", "provider", "model", "api"]);
  if (d.version !== 1 || d.promptVersion !== "om-reflector-v5" || w.api !== "openai-responses" || w.agentId === scope.agentId
    || manifest.length !== 1 || manifest[0].kind !== "read" || manifest[0].id !== "om-installed-reflector-inventory-v1"
    || manifest[0].contentDigest !== inventoryDigest || manifest[0].classification.kind !== "not_configured") invalid();
  const m = plainData(manifest[0], ["kind", "id", "scope", "contentDigest", "classification"]);
  const caller = policyScope(recorderScope(m.scope, false));
  if (!scopeKeys.every(k => caller[k] === scope[k]) || classification(m.classification).kind !== "not_configured") invalid();
  return Object.freeze({ version: 1, owner, pageDigest, inventoryDigest, candidateDigest: digest(d.candidateDigest), promptVersion: "om-reflector-v5",
    worker: Object.freeze({ agentId: id(w.agentId), provider: text(w.provider, 1024), model: text(w.model, 1024), api: "openai-responses" }) });
}
export function reflectorDisclosureRequest(candidate: OwnerReflectorCandidate, scope: PolicyScope,
  worker: { agentId: string; provider: string; model: string }): InstalledReflectorDisclosureRequest {
  const inventoryDigest = candidateManifestHash(candidate);
  const manifest: InputManifest = Object.freeze([Object.freeze({ kind: "read", id: "om-installed-reflector-inventory-v1", scope,
    contentDigest: inventoryDigest, classification: Object.freeze({ kind: "not_configured" }) })]);
  const disclosure = captureReflectorDisclosure({ version: 1, owner: candidate.recorderRequest.binding.owner,
    pageDigest: candidate.recorderRequest.binding.pageDigest, inventoryDigest, promptVersion: candidate.promptVersion,
    candidateDigest: inputHash(`om-installed-reflector-candidate-v1\0${canonical({ systemPrompt: candidate.systemPrompt, body: candidate.body,
      tools: candidate.tools, recorderRequest: candidate.recorderRequest, inputInventory: candidate.inputInventory, ownerOrientationBinding: candidate.ownerOrientationBinding })}`),
    worker: { ...worker, api: "openai-responses" } }, manifest, scope);
  return Object.freeze({ action: "installed_reflector_disclosure", manifest, disclosure });
}
