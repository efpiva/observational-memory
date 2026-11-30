import { isAbsolute } from "node:path";
import { counter, plainData } from "@efpiva/observational-memory/admission-wire";
import { memoryOwner, ownerHeader } from "@efpiva/observational-memory/runtime-store-wire";
import { captureMaintenanceToolDelivery } from "./maintenance-tool-delivery-binding.ts";
import { captureMaintenanceDisclosure } from "./installed-maintenance-binding.ts";
import { captureReflectorDisclosure } from "./installed-reflector-binding.ts";
import { captureInstalledDisclosure } from "./installed-observer-binding.ts";
import { captureEmbeddingBinding } from "./embedding-binding.ts";
import { standalonePolicyFactory } from "./standalone.ts";
import { POLICY_API_VERSION, POLICY_LIMITS } from "@efpiva/observational-memory/policy/types";
import type {
  AccessBinding, AccessRequest, Admission, AdmissionRequest, ApprovedStorage, Classification, ClassificationBasis,
  ExposureBinding, ExposureRequest, FailureCode, FailureStatus, GuardRequest, InputKind,
  InputManifest, Outcome, PolicyBoundary, PolicyContext, PolicyScope,
} from "@efpiva/observational-memory/policy/types";

class Refusal {
  readonly status: FailureStatus;
  readonly code: FailureCode;
  constructor(status: FailureStatus, code: FailureCode) { this.status = status; this.code = code; }
}
function refuse(status: FailureStatus, code: FailureCode): never { throw new Refusal(status, code); }
const invalid = (): never => refuse("invalid", "invalid_request");
type ObjectValue = Record<string, unknown>;
function object(value: unknown): ObjectValue {
  if (typeof value !== "object" || value === null || Array.isArray(value)) return invalid();
  return value as ObjectValue;
}
function text(value: unknown, limit: number = POLICY_LIMITS.opaqueBytes): string {
  if (typeof value !== "string" || !value.trim() || Buffer.byteLength(value, "utf8") > limit) return invalid();
  return value;
}
function explanation(value: unknown): string {
  if (typeof value !== "string" || Buffer.byteLength(value, "utf8") > POLICY_LIMITS.explanationBytes) return invalid();
  return value;
}
function basis(value: unknown): ClassificationBasis {
  if (value !== "inherited" && value !== "inferred" && value !== "mixed") return invalid();
  return value;
}
function scope(value: unknown): PolicyScope {
  const s = object(value);
  return Object.freeze({
    hostNamespace: text(s.hostNamespace), persistenceDomain: text(s.persistenceDomain),
    agentId: text(s.agentId), nativeStoreId: text(s.nativeStoreId), sessionKey: text(s.sessionKey),
    sessionId: text(s.sessionId), lineageId: text(s.lineageId),
    nativeGeneration: s.nativeGeneration === undefined ? undefined : text(s.nativeGeneration),
    pluginScopeEpoch: text(s.pluginScopeEpoch),
  });
}
function sameScope(a: PolicyScope, b: PolicyScope): boolean {
  return a.hostNamespace === b.hostNamespace && a.persistenceDomain === b.persistenceDomain &&
    a.agentId === b.agentId && a.nativeStoreId === b.nativeStoreId && a.sessionKey === b.sessionKey &&
    a.sessionId === b.sessionId && a.lineageId === b.lineageId &&
    a.nativeGeneration === b.nativeGeneration && a.pluginScopeEpoch === b.pluginScopeEpoch;
}
function context(value: unknown): PolicyContext {
  const c = object(value);
  const mode = c.classificationMode;
  if (mode !== "not_configured" && mode !== "required") return invalid();
  return Object.freeze({ scope: scope(c.scope), policyRevision: text(c.policyRevision),
    classificationMode: mode, trustedCaller: text(c.trustedCaller) });
}
function sameContext(a: PolicyContext, b: PolicyContext): boolean {
  return sameScope(a.scope, b.scope) && a.policyRevision === b.policyRevision &&
    a.classificationMode === b.classificationMode && a.trustedCaller === b.trustedCaller;
}
function classification(value: unknown): Classification {
  const c = object(value);
  const keys = c.kind === "not_configured" ? ["kind"] : ["kind", "catalogId", "labelIds", "basis", "explanation"];
  const actualKeys = Object.keys(c);
  if (actualKeys.length !== keys.length || actualKeys.some((key) => !keys.includes(key))) return invalid();
  if (c.kind === "not_configured") return Object.freeze({ kind: "not_configured" });
  if (c.kind !== "classified" && c.kind !== "uncertain") return invalid();
  if (!Array.isArray(c.labelIds) || c.labelIds.length > POLICY_LIMITS.labels) return invalid();
  const labelIds = Object.freeze(Array.from(c.labelIds, (label: unknown) => text(label)));
  if (new Set(labelIds).size !== labelIds.length) return invalid();
  if (c.kind === "classified") {
    if (labelIds.length === 0) return invalid();
    return Object.freeze({ kind: "classified", catalogId: text(c.catalogId), labelIds,
      basis: basis(c.basis), explanation: c.explanation === null ? null : explanation(c.explanation) });
  }
  const catalogId = c.catalogId === null ? null : text(c.catalogId);
  const reason = explanation(c.explanation);
  if (!reason.trim() || (labelIds.length > 0 && catalogId === null)) return invalid();
  return Object.freeze({ kind: "uncertain", catalogId, labelIds,
    basis: c.basis === null ? null : basis(c.basis), explanation: reason });
}
const inputKinds: readonly InputKind[] = ["source", "observation", "reflection", "orientation", "search", "read"];
function manifest(value: unknown, expected: PolicyScope): InputManifest {
  if (!Array.isArray(value) || value.length > POLICY_LIMITS.manifestItems) return invalid();
  const ids = new Map<InputKind, Set<string>>();
  const items = Array.from(value, (entry: unknown) => {
    const item = object(entry);
    if (!inputKinds.includes(item.kind as InputKind)) return invalid();
    const kind = item.kind as InputKind;
    const id = text(item.id);
    const seen = ids.get(kind) ?? new Set<string>();
    if (seen.has(id)) return invalid();
    seen.add(id); ids.set(kind, seen);
    const itemScope = scope(item.scope);
    if (!sameScope(expected, itemScope)) return invalid();
    return Object.freeze({ kind, id, scope: itemScope, contentDigest: text(item.contentDigest),
      classification: classification(item.classification) });
  });
  if (Buffer.byteLength(JSON.stringify(items), "utf8") > POLICY_LIMITS.manifestBytes) return invalid();
  return Object.freeze(items);
}
function admissionRequest(value: unknown, expected: PolicyScope): AdmissionRequest {
  const r = object(value);
  return Object.freeze({ manifest: manifest(r.manifest, expected), proposed: classification(r.proposed) });
}
function exposureRequest(value: unknown, expected: PolicyScope): ExposureRequest {
  const r = object(value);
  if (r.use !== "projection" && r.use !== "recall") return invalid();
  return Object.freeze({ ...admissionRequest(r, expected), contentDigest: text(r.contentDigest), use: r.use });
}
function guardRequest(value: unknown, expected: PolicyScope): GuardRequest {
  const r = object(value);
  switch (r.action) {
    case "installed_maintenance_tool_delivery": {
      try {
        const d = plainData(value, ["action", "manifest", "delivery"]), inventory = manifest(d.manifest, expected);
        return Object.freeze({ action: "installed_maintenance_tool_delivery", manifest: inventory,
          delivery: captureMaintenanceToolDelivery(d.delivery, inventory, expected) });
      } catch { return invalid(); }
    }
    case "installed_maintenance_disclosure": {
      try {
        const d = plainData(value, ["action", "manifest", "disclosure"]);
        const inventory = manifest(d.manifest, expected);
        const disclosure = captureMaintenanceDisclosure(d.disclosure, d.manifest as InputManifest, expected);
        return Object.freeze({ action: "installed_maintenance_disclosure", manifest: inventory, disclosure });
      } catch { return invalid(); }
    }
    case "installed_reflector_disclosure": {
      try {
        const d = plainData(value, ["action", "manifest", "disclosure"]);
        const inventory = manifest(d.manifest, expected);
        const disclosure = captureReflectorDisclosure(d.disclosure, d.manifest as InputManifest, expected);
        return Object.freeze({ action: "installed_reflector_disclosure", manifest: inventory, disclosure });
      } catch { return invalid(); }
    }
    case "installed_observer_disclosure": {
      try {
        const d = plainData(value, ["action", "manifest", "disclosure"]);
        const inventory = manifest(d.manifest, expected);
        return Object.freeze({ action: "installed_observer_disclosure", manifest: inventory,
          disclosure: captureInstalledDisclosure(d.disclosure, inventory, expected) });
      } catch { return invalid(); }
    }
    case "owner_record_read": {
      try {
        const n = plainData(value, ["action", "manifest", "ownerRecord"]);
        const item = plainData(n.ownerRecord, ["owner", "window", "cut", "header"]);
        const inventory = manifest(n.manifest, expected), owner = memoryOwner(item.owner, expected);
        const window = counter(item.window, "9223372036854775807", true), cut = counter(item.cut, "9223372036854775807");
        const header = ownerHeader(item.header, owner);
        if (inventory.length || BigInt(header.birthWindow) > BigInt(window) || BigInt(header.createdRevision) > BigInt(cut)) return invalid();
        return Object.freeze({ action: "owner_record_read", manifest: inventory,
          ownerRecord: Object.freeze({ owner, window, cut, header }) });
      } catch { return invalid(); }
    }
    case "native_history_container_read": {
      try {
        const n = plainData(value, ["action", "manifest", "container"]);
        const c = plainData(n.container, ["bindingDigest"]);
        const inventory = manifest(n.manifest, expected);
        if (inventory.length || typeof c.bindingDigest !== "string" || !/^[a-f0-9]{64}$/.test(c.bindingDigest)) return invalid();
        return Object.freeze({ action: "native_history_container_read", manifest: inventory,
          container: Object.freeze({ bindingDigest: c.bindingDigest }) });
      } catch { return invalid(); }
    }
    case "embedding_request": {
      try {
        const e = plainData(value, ["action", "manifest", "embedding"]);
        const inventory = manifest(e.manifest, expected);
        return Object.freeze({ action: "embedding_request", manifest: inventory, embedding: captureEmbeddingBinding(e.embedding, inventory) });
      } catch { return invalid(); }
    }
    case "source_access": case "record_access": case "search_rank": case "model_request": case "commit":
      return Object.freeze({ action: r.action, manifest: manifest(r.manifest, expected),
        ...(r.proposed === undefined ? {} : { proposed: classification(r.proposed) }) });
    default: return invalid();
  }
}
// All failures use fixed codes. No callback strings, paths, labels or explanations are diagnostic data.
function failure(error: unknown): { status: FailureStatus; code: FailureCode } {
  return error instanceof Refusal ? { status: error.status, code: error.code }
    : { status: "unavailable", code: "authority_unavailable" };
}
function authority<T>(parse: () => T): T {
  try { return parse(); } catch { return refuse("invalid", "invalid_authority_reply"); }
}
function decision(value: unknown, denial: FailureCode): void {
  const d = object(value);
  if (d.status === "denied") return refuse("denied", denial);
  if (d.status !== "allowed") return invalid();
}
function approved<T>(value: unknown, denial: FailureCode, parse: (value: unknown) => T): T {
  const d = object(value);
  if (d.status === "denied") return refuse("denied", denial);
  if (d.status !== "allowed") return invalid();
  return parse(d.value);
}
/** Preserve explicit denials while sanitizing malformed authority data. */
function reply<T>(parse: () => T): T {
  try { return parse(); } catch (error) {
    if (error instanceof Refusal && error.status === "denied") throw error;
    return refuse("invalid", "invalid_authority_reply");
  }
}
function exposureBinding(value: unknown, expected: PolicyScope): ExposureBinding {
  const b = object(value);
  return Object.freeze({ context: context(b.context), ...exposureRequest(b, expected), admitted: classification(b.admitted) });
}
function sameClassification(a: Classification, b: Classification): boolean {
  if (a.kind !== b.kind) return false;
  if (a.kind === "not_configured" || b.kind === "not_configured") return true;
  return a.catalogId === b.catalogId && a.basis === b.basis && a.explanation === b.explanation &&
    a.labelIds.length === b.labelIds.length && a.labelIds.every((label, index) => label === b.labelIds[index]);
}
function sameExposure(a: ExposureBinding, b: ExposureBinding): boolean {
  return sameContext(a.context, b.context) && a.contentDigest === b.contentDigest && a.use === b.use &&
    sameClassification(a.proposed, b.proposed) && sameClassification(a.admitted, b.admitted) &&
    a.manifest.length === b.manifest.length && a.manifest.every((item, index) => {
      const other = b.manifest[index];
      return item.kind === other.kind && item.id === other.id && item.contentDigest === other.contentDigest &&
        sameScope(item.scope, other.scope) && sameClassification(item.classification, other.classification);
    });
}
function storage(value: unknown): ApprovedStorage {
  const s = object(value);
  const databasePath = text(s.databasePath, POLICY_LIMITS.databasePathBytes);
  if (s.mode !== "local_database" || !isAbsolute(databasePath) || databasePath.includes("\0")) return invalid();
  return Object.freeze({ context: context(s.context), mode: "local_database", databasePath });
}

// Capture capability functions at construction, not a mutable caller-owned host/policy object.
type Callback = (...args: unknown[]) => unknown;
function capabilities(value: unknown, names: readonly string[]): Record<string, Callback> {
  const o = object(value);
  if (o.apiVersion !== POLICY_API_VERSION) return invalid();
  const captured: Record<string, Callback> = {};
  for (const name of names) {
    const fn = o[name];
    if (typeof fn !== "function") return invalid();
    captured[name] = fn.bind(value) as Callback;
  }
  return Object.freeze(captured);
}

/** Construction requires a complete trusted host and a compatible factory. No effect is wired here. */
export function createPolicyBoundary(
  boundScope: PolicyScope,
  trustedHost: unknown,
  factory: unknown = standalonePolicyFactory,
): Outcome<PolicyBoundary> {
  try {
    const bound = scope(boundScope);
    const host = capabilities(trustedHost, ["resolvePolicyContext", "authorizeAccess", "attachExposure", "resolveStorage", "subscribeInvalidation"]);
    const policyFactory = capabilities(factory, ["create"]);
    const policyInstance = policyFactory.create();
    const policy = capabilities(policyInstance, ["authorizeAccess", "admitClassification", "authorizeExposure", "authorizeStorage"]);
    const installedDisclosure = object(trustedHost).installedObserverDisclosureVersion === 1 && object(policyInstance).installedObserverDisclosureVersion === 1;
    const reflectorDisclosure = object(trustedHost).installedReflectorDisclosureVersion === 1 && object(policyInstance).installedReflectorDisclosureVersion === 1;
    const maintenanceDisclosure = object(trustedHost).installedMaintenanceDisclosureVersion === 1 && object(policyInstance).installedMaintenanceDisclosureVersion === 1;
    const maintenanceDelivery = object(trustedHost).installedMaintenanceToolDeliveryVersion === 1 && object(policyInstance).installedMaintenanceToolDeliveryVersion === 1;
    const maintenanceSearch = object(trustedHost).installedMaintenanceSearchDeliveryVersion === 1 && object(policyInstance).installedMaintenanceSearchDeliveryVersion === 1;
    let invalidated = false;
    let disposed = false;
    const unsubscribe = host.subscribeInvalidation(bound, () => { invalidated = true; });
    if (typeof unsubscribe !== "function") return refuse("invalid", "invalid_configuration");
    function live(): void {
      if (disposed) return refuse("stale", "boundary_disposed");
      if (invalidated) return refuse("stale", "boundary_invalidated");
    }
    async function fresh(expected?: PolicyContext): Promise<PolicyContext> {
      live();
      const value = await host.resolvePolicyContext(bound);
      const captured = authority(() => context(value));
      live();
      if (!sameScope(captured.scope, bound) || (expected && !sameContext(captured, expected))) {
        return refuse("stale", "context_changed");
      }
      return captured;
    }
    async function step<T>(ctx: PolicyContext, call: () => unknown, parse: (value: unknown) => T): Promise<T> {
      await fresh(ctx);
      live();
      const value = await call();
      // Snapshot replies before another await, never retain caller-owned authority data.
      const captured = reply(() => parse(value));
      await fresh(ctx);
      return captured;
    }
    async function access(ctx: PolicyContext, request: AccessRequest): Promise<AccessBinding> {
      const binding = Object.freeze({ context: ctx, request });
      await step(ctx, () => host.authorizeAccess(binding), (v) => decision(v, "access_denied"));
      await step(ctx, () => policy.authorizeAccess(binding), (v) => decision(v, "policy_denied"));
      return binding;
    }
    async function admit(ctx: PolicyContext, request: AdmissionRequest): Promise<Admission> {
      await access(ctx, Object.freeze({ ...request, action: "classification_admission" }));
      const admitted = await step(ctx, () => policy.admitClassification(ctx, request),
        (v) => approved(v, "policy_denied", classification));
      if (ctx.classificationMode === "required" && admitted.kind === "not_configured") {
        return refuse("denied", "classification_mode");
      }
      return Object.freeze({ proposed: request.proposed, admitted });
    }
    async function run<T>(operation: () => Promise<T>): Promise<Outcome<T>> {
      try {
        live();
        const value = await operation();
        live();
        return { status: "allowed", value };
      } catch (error) { return failure(error); }
    }
    async function consume<T>(ctx: PolicyContext, call: () => T | Promise<T>): Promise<T> {
      await fresh(ctx);
      live();
      // These callbacks are synthetic. Stale output is withheld, not cancelled or rolled back.
      let value: T;
      try { value = await call(); } catch { return refuse("unavailable", "effect_failed"); }
      await fresh(ctx);
      return value;
    }
    const boundary: PolicyBoundary = Object.freeze({
      guard<T>(request: GuardRequest, effect: (binding: AccessBinding) => T | Promise<T>) {
        return run(async () => {
          const captured = guardRequest(request, bound);
          if (captured.action === "installed_maintenance_tool_delivery" && captured.delivery.tool === "search_memory" && !maintenanceSearch) return refuse("denied", "policy_denied");
          if (captured.action === "installed_maintenance_tool_delivery" && !maintenanceDelivery) return refuse("denied", "policy_denied");
          if (captured.action === "installed_maintenance_disclosure" && !maintenanceDisclosure) return refuse("denied", "policy_denied");
          if (captured.action === "installed_reflector_disclosure" && !reflectorDisclosure) return refuse("denied", "policy_denied");
          if (captured.action === "installed_observer_disclosure" && !installedDisclosure) return refuse("denied", "policy_denied");
          if (typeof effect !== "function") return invalid();
          const ctx = await fresh();
          const binding = await access(ctx, captured);
          return consume(ctx, () => effect(binding));
        });
      },
      admitClassification(request: AdmissionRequest) {
        return run(async () => {
          const captured = admissionRequest(request, bound);
          const ctx = await fresh();
          const admitted = await admit(ctx, captured);
          await fresh(ctx);
          return admitted;
        });
      },
      expose<T>(request: ExposureRequest, consumer: (binding: ExposureBinding) => T | Promise<T>) {
        return run(async () => {
          const captured = exposureRequest(request, bound);
          if (typeof consumer !== "function") return invalid();
          const ctx = await fresh();
          await access(ctx, Object.freeze({ ...captured, action: captured.use }));
          const admission = await admit(ctx, captured);
          const binding = Object.freeze({ context: ctx, ...captured, admitted: admission.admitted });
          await step(ctx, () => policy.authorizeExposure(binding), (v) => decision(v, "policy_denied"));
          const attached = await step(ctx, () => host.attachExposure(binding),
            (v) => approved(v, "exposure_denied", (b) => exposureBinding(b, bound)));
          if (!sameExposure(binding, attached)) return refuse("invalid", "binding_mismatch");
          return consume(ctx, () => consumer(binding));
        });
      },
      resolveStorage() {
        return run(async () => {
          const ctx = await fresh();
          await access(ctx, Object.freeze({ action: "storage_resolution", manifest: Object.freeze([]) }));
          const approvedStorage = await step(ctx, () => host.resolveStorage(ctx),
            (v) => approved(v, "storage_denied", storage));
          if (!sameContext(approvedStorage.context, ctx)) return refuse("invalid", "binding_mismatch");
          await step(ctx, () => policy.authorizeStorage(approvedStorage), (v) => decision(v, "policy_denied"));
          await fresh(ctx);
          return approvedStorage;
        });
      },
      dispose() {
        if (disposed) return;
        disposed = true;
        try { unsubscribe(); } catch { /* Already fenced; no raw cleanup error is exposed. */ }
      },
    });
    return { status: "allowed", value: boundary };
  } catch { return { status: "invalid", code: "invalid_configuration" }; }
}
