import { id, plainData, text } from "@efpiva/observational-memory/admission-wire";
import { array, classification, policyScope, scope as recorderScope } from "@efpiva/observational-memory/recording-wire";
import { memoryOwner, scope as runtimeScope } from "@efpiva/observational-memory/runtime-store-wire";
import type { InputManifest, InstalledMaintenanceToolDeliveryRequest, MaintenanceDeliveryEvidence, PolicyScope } from "@efpiva/observational-memory/policy/types";
import { POLICY_LIMITS } from "@efpiva/observational-memory/policy/types";
import { captureMaintenanceDisclosure } from "./installed-maintenance-binding.ts";
import { canonical, inputHash } from "../worker-input.ts";
import { responsesToolId } from "../responses-content.ts";
import { MAINTENANCE_INPUT_LIMITS } from "../maintenance-worker-input.ts";

const invalid = (): never => { throw Error("OM_MAINTENANCE_TOOL_DELIVERY_INVALID"); };
const digest = (v: unknown): string => typeof v === "string" && /^[a-f0-9]{64}$/.test(v) ? v : invalid();
const bytes = (v: unknown): number => typeof v === "number" && Number.isSafeInteger(v) && v > 0 && v <= MAINTENANCE_INPUT_LIMITS.resultBytes ? v : invalid();
const same = (a: unknown, b: unknown) => canonical(JSON.parse(JSON.stringify(a))) === canonical(JSON.parse(JSON.stringify(b)));
export const deliveryHash = (domain: string, value: unknown): string => inputHash(`om-maintenance-tool-${domain}-v1\0${canonical(JSON.parse(JSON.stringify(value)))}`);
export function evidenceKey(e: Omit<MaintenanceDeliveryEvidence, "key">): string { return deliveryHash("evidence-item", e); }
type Delivery = InstalledMaintenanceToolDeliveryRequest["delivery"];
export function deliveryCommitment(d: Delivery): string {
  const { part: _part, selected: _selected, ...common } = d;
  return deliveryHash("delivery", common);
}
export function captureMaintenanceToolDelivery(value: unknown, manifest: InputManifest, scope: PolicyScope): Delivery {
  const d = plainData(value, ["version", "initial", "invocationId", "callId", "projectedCallId", "tool", "argumentsDigest", "outputBytes", "outputDigest", "evidence", "evidenceDigest", "part", "selected"]);
  const raw = plainData(d.initial, ["action", "manifest", "disclosure"]), inventory = array(raw.manifest, 1);
  if (raw.action !== "installed_maintenance_disclosure" || inventory.length !== 1) invalid();
  const initialScope = policyScope(recorderScope(plainData(inventory[0], ["kind", "id", "scope", "contentDigest", "classification"]).scope, false));
  const disclosure = captureMaintenanceDisclosure(raw.disclosure, raw.manifest as InputManifest, initialScope);
  const initial = Object.freeze({ action: "installed_maintenance_disclosure" as const,
    manifest: Object.freeze([Object.freeze({ kind: "read" as const, id: "om-installed-maintenance-inventory-v1", scope: initialScope,
      contentDigest: disclosure.inventoryDigest, classification: Object.freeze({ kind: "not_configured" as const }) })]), disclosure });
  const bound = policyScope(recorderScope(scope, false));
  if (d.version !== 1 || (d.tool !== "read_memory" && d.tool !== "search_memory") || (d.part !== "owner" && d.part !== "source")) invalid();
  const invocationId = id(d.invocationId), callId = text(d.callId, 1024), projectedCallId = text(d.projectedCallId, 1024);
  if (responsesToolId(callId) !== projectedCallId) invalid();
  const seen = new Set<string>();
  const evidence = Object.freeze(array(d.evidence, POLICY_LIMITS.manifestItems).map(v => {
    const o = plainData(v, ["kind", "key", "owner", "window", "cut", "id", "recordKind", "integrityDigest", "payloadDigest", "membershipDigest", "scope", "sourceId", "sourceDigest", "originDigest", "containerDigest", "manifestDigest", "nodeDigest", "nodeBytes", "classification", "citable"], ["citable", "classification", "owner", "window", "cut", "id", "recordKind", "integrityDigest", "payloadDigest", "membershipDigest", "scope", "sourceId", "sourceDigest", "originDigest", "containerDigest", "manifestDigest"]);
    let item: MaintenanceDeliveryEvidence;
    if (o.kind === "owner_record" || o.kind === "owner_excerpt") {
      const excerpt = o.kind === "owner_excerpt";
      plainData(o, ["kind", "key", "owner", "window", "cut", "id", "recordKind", "integrityDigest", "payloadDigest", "membershipDigest", "classification", "nodeDigest", "nodeBytes", ...(excerpt ? ["citable"] : [])]);
      if (excerpt && o.citable !== false) invalid();
      if (classification(o.classification).kind !== "not_configured") return invalid();
      if (!same(memoryOwner(o.owner, disclosure.identity.owner), disclosure.identity.owner) || o.window !== disclosure.identity.window || o.cut !== disclosure.identity.cut
        || (o.recordKind !== "observation" && o.recordKind !== "reflection") || typeof o.payloadDigest !== "string" || !/^om-record-payload-v1-sha256:[a-f0-9]{64}$/.test(o.payloadDigest)) invalid();
      item = Object.freeze({ kind: o.kind, ...(excerpt ? { citable: false as const } : {}), key: digest(o.key), owner: disclosure.identity.owner, window: disclosure.identity.window, cut: disclosure.identity.cut,
        id: id(o.id), recordKind: o.recordKind as "observation" | "reflection", integrityDigest: digest(o.integrityDigest), payloadDigest: o.payloadDigest as string,
        membershipDigest: digest(o.membershipDigest), classification: Object.freeze({ kind: "not_configured" }), nodeDigest: digest(o.nodeDigest), nodeBytes: bytes(o.nodeBytes) }) as MaintenanceDeliveryEvidence;
    } else {
      plainData(o, ["kind", "key", "scope", "sourceId", "sourceDigest", "originDigest", "containerDigest", "manifestDigest", "nodeDigest", "nodeBytes"]);
      if (o.kind !== "terminal_source") invalid();
      const sourceScope = Object.freeze(runtimeScope(o.scope)); memoryOwner(disclosure.identity.owner, sourceScope);
      item = Object.freeze({ kind: "terminal_source", key: digest(o.key), scope: sourceScope, sourceId: id(o.sourceId), sourceDigest: digest(o.sourceDigest),
        originDigest: digest(o.originDigest), containerDigest: digest(o.containerDigest), manifestDigest: digest(o.manifestDigest), nodeDigest: digest(o.nodeDigest), nodeBytes: bytes(o.nodeBytes) });
    }
    const { key, ...unsigned } = item;
    if (seen.has(key) || evidenceKey(unsigned) !== key) invalid(); seen.add(key); return item;
  }));
  if (Buffer.byteLength(JSON.stringify(evidence)) > POLICY_LIMITS.manifestBytes || d.evidenceDigest !== deliveryHash("evidence", evidence)) invalid();
  const result: Delivery = Object.freeze({ version: 1, initial, invocationId, callId, projectedCallId, tool: d.tool as "read_memory" | "search_memory", argumentsDigest: digest(d.argumentsDigest),
    outputBytes: bytes(d.outputBytes), outputDigest: digest(d.outputDigest), evidence, evidenceDigest: digest(d.evidenceDigest), part: d.part as "owner" | "source", selected: d.selected === null ? null : digest(d.selected) });
  const items = array(manifest, POLICY_LIMITS.manifestItems);
  if (result.part === "owner") {
    if (result.selected !== null || !same(bound, initialScope) || items.length !== 1) invalid();
    const m = plainData(items[0], ["kind", "id", "scope", "contentDigest", "classification"]);
    if (m.kind !== "read" || m.id !== "om-installed-maintenance-tool-delivery-v1" || m.contentDigest !== deliveryCommitment(result)
      || !same(policyScope(recorderScope(m.scope, false)), bound) || classification(m.classification).kind !== "not_configured") invalid();
  } else {
    const selected = evidence.find(e => e.key === result.selected);
    if (!selected || selected.kind !== "terminal_source") return invalid();
    if (!same(bound, policyScope(recorderScope(selected.scope, true))) || selected.manifestDigest !== deliveryHash("manifest", manifest) || !items.length) return invalid();
    let containers = 0, sources = 0, selectedSource = false;
    for (const v of items) {
      const m = plainData(v, ["kind", "id", "scope", "contentDigest", "classification"]); id(m.id); digest(m.contentDigest);
      if (!same(policyScope(recorderScope(m.scope, false)), bound) || classification(m.classification).kind !== "not_configured") invalid();
      if (m.kind === "read") containers++;
      else if (m.kind === "source") { sources++; if (m.id === selected.sourceId && m.contentDigest === selected.sourceDigest) selectedSource = true; }
      else invalid();
    }
    if (!selectedSource || containers !== 2 || sources < 1 || sources > 2) invalid();
  }
  if (Buffer.byteLength(JSON.stringify(result)) > POLICY_LIMITS.manifestBytes) invalid();
  return result;
}
