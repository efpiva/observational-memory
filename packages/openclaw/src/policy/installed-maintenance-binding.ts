import { counter, id, plainData, scopeKeys, text } from "@efpiva/observational-memory/admission-wire";
import { array, classification, policyScope, scope as recorderScope } from "@efpiva/observational-memory/recording-wire";
import { memoryOwner } from "@efpiva/observational-memory/runtime-store-wire";
import type { OwnerMaintenanceCandidate } from "@efpiva/observational-memory/bridge";
import type { InputManifest, InstalledMaintenanceDisclosureRequest, PolicyScope } from "@efpiva/observational-memory/policy/types";
import { canonical, inputFields, inputHash, installedMaintenanceManifestHash } from "../worker-input.ts";

const invalid = (): never => { throw Error("OM_INSTALLED_MAINTENANCE_DISCLOSURE_INVALID"); };
const digest = (v: unknown): string => typeof v === "string" && /^[a-f0-9]{64}$/.test(v) ? v : invalid();
const revision = (v: unknown, positive = false) => counter(v, "9223372036854775807", positive);
const inventoryId = "om-installed-maintenance-inventory-v1";
/** Strict initial-input metadata only. The caller has a verified source attachment;
 * owner records do not acquire that generation as fabricated source provenance. */
export function captureMaintenanceDisclosure(value: unknown, manifest: InputManifest, scope: PolicyScope): InstalledMaintenanceDisclosureRequest["disclosure"] {
  const caller = policyScope(recorderScope(scope, false)); id(caller.nativeGeneration);
  const d = plainData(value, ["version", "identity", "recordKind", "stage", "promptVersion", "inventory", "inventoryDigest", "candidateDigest", "worker"]);
  const i = plainData(d.identity, ["owner", "window", "cut", "viewVersion", "snapshotDigest"]);
  const owner = memoryOwner(i.owner, caller), window = revision(i.window, true), cut = revision(i.cut), viewVersion = revision(i.viewVersion);
  if (d.version !== 1 || (d.recordKind !== "observation" && d.recordKind !== "reflection") || BigInt(viewVersion) > BigInt(cut)
    || d.stage !== `${d.recordKind}_maintenance` || d.promptVersion !== `om-${d.recordKind}-maintenance-v1`) invalid();
  const recordKind = d.recordKind as "observation" | "reflection";
  const identity = Object.freeze({ owner, window, cut, viewVersion, snapshotDigest: digest(i.snapshotDigest) });
  const ids = new Set<string>(); let citableCount = 0, orientationCount = 0;
  const inventory = Object.freeze(array(d.inventory, 128).map(value => {
    const v = plainData(value, ["role", "citable", "id", "recordKind", "contentDigest", "integrityDigest", "positionDigest", "classification"]);
    const key = id(v.id), c = classification(v.classification);
    if (ids.has(key) || (v.recordKind !== "observation" && v.recordKind !== "reflection") || c.kind !== "not_configured"
      || typeof v.contentDigest !== "string" || !/^om-record-payload-v1-sha256:[a-f0-9]{64}$/.test(v.contentDigest)) invalid();
    if (v.role === "orientation") { if (v.citable !== false || ++orientationCount > 64) invalid(); }
    else if (v.role !== d.recordKind || v.recordKind !== d.recordKind || v.citable !== true || orientationCount || ++citableCount > 64) invalid();
    ids.add(key);
    return Object.freeze({ role: v.role as "observation" | "reflection" | "orientation", citable: v.citable as boolean, id: key,
      recordKind: v.recordKind as "observation" | "reflection", contentDigest: v.contentDigest as string,
      integrityDigest: digest(v.integrityDigest), positionDigest: digest(v.positionDigest), classification: c as { readonly kind: "not_configured" } });
  }));
  const inventoryDigest = installedMaintenanceManifestHash({ identity, recordKind }, inventory);
  const items = array(manifest, 1); if (items.length !== 1 || digest(d.inventoryDigest) !== inventoryDigest) invalid();
  const m = plainData(items[0], ["kind", "id", "scope", "contentDigest", "classification"]), attached = policyScope(recorderScope(m.scope, false));
  if (m.kind !== "read" || m.id !== inventoryId || m.contentDigest !== inventoryDigest || classification(m.classification).kind !== "not_configured"
    || !scopeKeys.every(k => attached[k] === caller[k])) invalid();
  const w = plainData(d.worker, ["agentId", "provider", "model", "api"]);
  if (w.api !== "openai-responses" || w.agentId === caller.agentId) invalid();
  const result = Object.freeze({ version: 1 as const, identity, recordKind,
    stage: d.stage as "observation_maintenance" | "reflection_maintenance",
    promptVersion: d.promptVersion as "om-observation-maintenance-v1" | "om-reflection-maintenance-v1",
    inventory, inventoryDigest, candidateDigest: digest(d.candidateDigest),
    worker: Object.freeze({ agentId: id(w.agentId), provider: text(w.provider, 1024), model: text(w.model, 1024), api: "openai-responses" as const }) });
  if (Buffer.byteLength(JSON.stringify(result)) > 256 * 1024) invalid();
  return result;
}
/** Already checked native candidate only. No raw holder, body, or tool result
 * enters policy metadata. Body lexemes remain opaque in the exact commitment. */
export function maintenanceDisclosureRequest(candidate: OwnerMaintenanceCandidate, scope: PolicyScope,
  worker: { agentId: string; provider: string; model: string }): InstalledMaintenanceDisclosureRequest {
  if (candidate.recorderRequest.profile !== "installed_owner_maintenance_v1") invalid();
  const caller = policyScope(recorderScope(scope, false)), inventoryDigest = installedMaintenanceManifestHash(candidate.recorderRequest.binding, candidate.inputInventory);
  const manifest: InputManifest = Object.freeze([Object.freeze({ kind: "read", id: inventoryId, scope: caller,
    contentDigest: inventoryDigest, classification: Object.freeze({ kind: "not_configured" }) })]);
  const exact = plainData(inputFields(candidate, ["wireVersion", "status", "stage", "completeness", "inputAccounting", "tokenFit", "promptVersion", "systemPrompt", "body", "requestBytes", "tools", "recorderRequest", "inputInventory", "excluded"]),
    ["wireVersion", "status", "stage", "completeness", "inputAccounting", "tokenFit", "promptVersion", "systemPrompt", "body", "requestBytes", "tools", "recorderRequest", "inputInventory", "excluded"]);
  const disclosure = captureMaintenanceDisclosure({ version: 1, ...candidate.recorderRequest.binding, stage: candidate.stage,
    promptVersion: candidate.promptVersion, inventory: candidate.inputInventory, inventoryDigest,
    candidateDigest: inputHash(`om-installed-maintenance-candidate-v1\0${canonical(exact)}`), worker: { ...worker, api: "openai-responses" } }, manifest, caller);
  return Object.freeze({ action: "installed_maintenance_disclosure", manifest, disclosure });
}
