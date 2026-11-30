// Exact result/fact correspondence only, never a delivery or full-read grant.
import { counter, id, plainData, text } from "@efpiva/observational-memory/admission-wire";
import { array, classification } from "@efpiva/observational-memory/recording-wire";
import { membershipEvent } from "@efpiva/observational-memory/membership-store-wire";
import type { InstalledMaintenanceDisclosureRequest, MaintenanceDeliveryEvidence } from "@efpiva/observational-memory/policy/types";
import { deliveryHash, evidenceKey } from "./policy/maintenance-tool-delivery-binding.ts";
import { canonical, inputHash } from "./worker-input.ts";
import { MAINTENANCE_INPUT_LIMITS } from "./maintenance-worker-input.ts";
const invalid = (): never => { throw Error("OM_MAINTENANCE_SEARCH_EVIDENCE_REFUSED"); };
const digest = (v: unknown) => typeof v === "string" && /^[a-f0-9]{64}$/.test(v) ? v : invalid();
const count = (v: unknown, max: number) => typeof v === "number" && Number.isSafeInteger(v) && v >= 0 && v <= max ? v : invalid();
export function checkedSearchResult(value: unknown, identity: InstalledMaintenanceDisclosureRequest["disclosure"]["identity"], limit: number) {
  const p = plainData(value,["value","inventory","resultBytes","resultDigest"]), raw = plainData(p.value,["status","code","cut","availability","examined","missing","hasMore","ranked","partialReasons","filtered","hits"],["code","availability","examined","missing","hasMore","ranked","partialReasons","filtered","hits"]);
  const encoded = JSON.stringify(p.value), size = Buffer.byteLength(encoded);
  if (size > MAINTENANCE_INPUT_LIMITS.resultBytes || p.resultBytes !== size || p.resultDigest !== inputHash(encoded) || raw.cut !== identity.cut) invalid();
  const facts = array(p.inventory,8), evidence: MaintenanceDeliveryEvidence[] = [];
  if (Buffer.byteLength(JSON.stringify(facts)) > 256*1024) invalid();
  if (raw.status === "unavailable") {
    plainData(p.value,["status","code","cut"]);
    if (facts.length || !["disabled","search_limit","invalid_input","source_refused","policy_refused","cancelled","deadline","missing_host","auth_unavailable","http_error","invalid_response","response_too_large"].includes(raw.code as string)) invalid();
    return {encoded,evidence};
  }
  plainData(p.value,["status","availability","cut","examined","missing","hasMore","ranked","partialReasons","filtered","hits"]);
  if (raw.status !== "ok" || raw.availability !== "partial" || typeof raw.hasMore !== "boolean") invalid();
  const examined = count(raw.examined,64), ranked = count(raw.ranked,limit); count(raw.missing,examined); count(raw.filtered,ranked);
  const reasons = array(raw.partialReasons,8);
  if (!reasons.includes("filtered_bounded_top_set") || reasons.some(r=>!["missing_vectors","scan_limit","filtered_bounded_top_set","result_limit","evidence_limit"].includes(r as string))) invalid();
  const hits = array(raw.hits,limit); if (hits.length !== facts.length || hits.length > ranked) invalid();
  const seen = new Set<string>();
  for (const [at,value] of hits.entries()) {
    const item = plainData(value,["id","kind","state","snippet","excerpt","citable"]), fact = plainData(facts[at],["identity","purpose","citable","headerBinding","classification","membership","itemBytes","itemDigest"]);
    const h = plainData(fact.headerBinding,["id","recordKind","birthWindow","createdRevision","appendOrdinal","integrityDigest","payloadDigest","positionDigest"]), m = plainData(fact.membership,["state","event"]);
    const key = id(item.id), birth = counter(h.birthWindow,"9223372036854775807",true), created = counter(h.createdRevision,"9223372036854775807",true);
    counter(h.appendOrdinal,"63"); digest(h.positionDigest); text(item.snippet,512,false);
    const event = m.event === null ? null : membershipEvent(m.event);
    const state = event === null ? (birth === identity.window ? "active" : "archived_by_reset") : event.action.action === "restore" ? "active" : "removed";
    if (seen.has(key) || (item.kind !== "observation" && item.kind !== "reflection") || item.citable !== false || typeof item.excerpt !== "boolean"
      || fact.purpose !== "rediscovery_excerpt" || fact.citable !== false || classification(fact.classification).kind !== "not_configured"
      || canonical(fact.identity) !== canonical(identity) || h.id !== key || h.recordKind !== item.kind || item.state !== state || m.state !== state
      || BigInt(birth)>BigInt(identity.window) || BigInt(created)>BigInt(identity.cut)
      || (event && (BigInt(event.revision)<=BigInt(created) || BigInt(event.revision)>BigInt(identity.viewVersion)))
      || fact.itemDigest !== inputHash(JSON.stringify(value)) || fact.itemBytes !== Buffer.byteLength(JSON.stringify(value))
      || typeof h.payloadDigest !== "string" || !/^om-record-payload-v1-sha256:[a-f0-9]{64}$/.test(h.payloadDigest)) invalid();
    seen.add(key);
    const unsigned = {kind:"owner_excerpt" as const,owner:identity.owner,window:identity.window,cut:identity.cut,id:key,recordKind:item.kind as "observation"|"reflection",
      integrityDigest:digest(h.integrityDigest),payloadDigest:h.payloadDigest as string,membershipDigest:deliveryHash("excerpt-membership",{positionDigest:h.positionDigest,membership:m}),
      classification:{kind:"not_configured" as const},citable:false as const,nodeBytes:fact.itemBytes as number,nodeDigest:digest(fact.itemDigest)};
    evidence.push(Object.freeze({...unsigned,key:evidenceKey(unsigned)}));
  }
  return {encoded,evidence};
}
