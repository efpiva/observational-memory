import { createHash } from "node:crypto";
import { scopeKeys } from "@efpiva/observational-memory/admission-wire";
import type { GuardRequest, InputManifest, PolicyContext, PolicyHost, PolicyScope } from "@efpiva/observational-memory/policy/types";
import { backfillBoundary, captureRuntimeRequest, memoryOwnerBinding, validateRuntimeReply } from "@efpiva/observational-memory/runtime-store-wire";
import type { BackfillImportBinding, CaptureRead, NativeSessionLocator, RuntimeResult, RuntimeScope, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import { createPolicyBoundary } from "../policy/boundary.ts";
import { PLUGIN_ID } from "./capture-data.ts";
import { HISTORY_INTAKE_LIMITS, ownHistoryCapturedTurn } from "./history-correspondence.ts";
import { createInitialHistorySnapshotAcquisition, historyAcquisitionBinding } from "./history-intake.ts";
import type { HistoryIntakeModuleLoader, NativeHistoryContainerBinding } from "./history-intake.ts";
import { storeInitialHistorySnapshot } from "./history-intake-storage.ts";
import type { ConfirmedHistoricalIntake, HistoryIntakeStorageBinding } from "./history-intake-storage.ts";
import type { Placement, StorageIdentity } from "./storage-identity.ts";

export type SessionHistoryIntakeResult = ConfirmedHistoricalIntake | { readonly status: "no_boundary" };
const refuse = (): never => { throw Error("OM_HISTORY_INTAKE_UNAVAILABLE"); };
const same = (a: unknown, b: unknown): boolean => JSON.stringify(a) === JSON.stringify(b);
const hash = (domain: string, value: unknown): string => createHash("sha256").update(`${domain}\0`).update(JSON.stringify(value)).digest("hex");

/** Private composition only. No caller-selected path, descriptor, body or policy.
 * The attachment supervises this entire promise, including uncancellable native reads.
 * All policy/effect closures below are invocation-local, never returned to tools. */
interface SessionHistoryIntakeInput {
  scope: Readonly<RuntimeScope>; locator: Readonly<NativeSessionLocator>; identity: StorageIdentity;
  store: RuntimeStore; revision: string; live(): void;
  /** Fresh host identity, enabled configuration, logical locator and placement. */
  current(): Promise<{ readonly storePath: string; readonly placement: Placement }>;
  subscribe(invalidate: () => void): () => void;
  loadModule?: HistoryIntakeModuleLoader;
}
export async function intakeSessionHistory(input: SessionHistoryIntakeInput): Promise<SessionHistoryIntakeResult> {
  try { return await intake(input); } catch { return refuse(); }
}
async function intake(input: SessionHistoryIntakeInput): Promise<SessionHistoryIntakeResult> {
  const { scope, identity, store } = input;
  const databasePath = identity.databasePath, scoped = Object.freeze({ databasePath, scope });
  const policyScope: PolicyScope = Object.freeze({ ...scope, nativeGeneration: scope.nativeGeneration ?? undefined });
  const context: PolicyContext = Object.freeze({ scope: policyScope, policyRevision: input.revision,
    classificationMode: "not_configured", trustedCaller: PLUGIN_ID });
  // Capture the configured logical spelling and physical association, then renew
  // them before every protected call. No physical-path substitution for the reader.
  const placement = await input.current(); input.live();
  async function current() {
    const now = await input.current(); input.live();
    if (!same(now, placement)) return refuse();
  }
  function manifest(domain: string, metadata: unknown): InputManifest {
    return Object.freeze([Object.freeze({ kind: "read" as const, id: domain, scope: policyScope,
      contentDigest: hash(domain, metadata), classification: Object.freeze({ kind: "not_configured" as const }) })]);
  }
  async function guard<T>(request: GuardRequest, effect: () => Promise<T>): Promise<T> {
    input.live();
    const host: PolicyHost = {
      apiVersion: 3,
      async resolvePolicyContext() { await current(); return context; },
      async authorizeAccess(binding) {
        await current();
        return { status: same(binding.context, context) && same(binding.request, request) ? "allowed" : "denied" };
      },
      attachExposure: () => ({ status: "denied" }), resolveStorage: () => ({ status: "denied" }),
      subscribeInvalidation(_scope, invalidate) { return input.subscribe(invalidate); },
    };
    const made = createPolicyBoundary(policyScope, host);
    if (made.status !== "allowed") return refuse();
    try {
      const result = await made.value.guard(request, async () => {
        await current(); input.live(); // Synchronous configuration/cancellation fence at issue.
        return effect();
      });
      input.live();
      if (result.status !== "allowed") return refuse();
      return result.value;
    } finally { made.value.dispose(); }
  }
  function metadata<T>(domain: string, args: unknown, effect: () => Promise<T>, action: "record_access" | "source_access" | "commit" = "record_access"): Promise<T> {
    return guard({ action, manifest: manifest(domain, args) }, effect);
  }
  // RuntimeStore already validates native replies. Revalidate request correspondence
  // here as well, including metadata on the archived capture-generation handle.
  async function checked<T>(operation: "read_memory_owner_binding" | "read_backfill_boundary" | "read_backfill_import" | "read", args: object,
    effect: () => Promise<RuntimeResult<T>>, action: "record_access" | "source_access" = "record_access"): Promise<T> {
    const captured = captureRuntimeRequest(operation, args);
    return metadata(`om-intake-${operation}-v1`, args, async () => {
      input.live();
      const raw = await effect();
      const result = validateRuntimeReply(JSON.stringify(raw.status === "ok" ? { ...raw, operation } : raw), captured);
      if (result.status !== "ok" || !("result" in result)) return refuse();
      return result.result as T;
    }, action);
  }
  const owner = memoryOwnerBinding(await checked("read_memory_owner_binding", scoped, () => store.readMemoryOwnerBinding(scoped)), scope);
  const owned = Object.freeze({ ...scoped, expected: owner });
  const saved = await checked("read_backfill_boundary", owned, () => store.readBackfillBoundary(owned));
  if (!saved) { await current(); input.live(); return Object.freeze({ status: "no_boundary" }); }
  const boundary = backfillBoundary(saved, scope, owner);
  // Saved configId is immutable provenance, not today's permission or a reason
  // to recompute lookback. current() independently verifies the current config.
  if (boundary.setup.setupId !== "om-openclaw-initial-backfill-v1" || boundary.setup.profileId !== "openclaw-2026.11.5"
    || !/^[a-f0-9]{64}$/.test(boundary.setup.configId) || boundary.setup.sourceFormat !== "openclaw-2026.11.5/retained-events-v1"
    || boundary.target.owner.engineId !== PLUGIN_ID || boundary.target.owner.pluginId !== PLUGIN_ID) return refuse();
  // Reopen the saved first activation, not whichever generation was dispatched.
  const capturedScope = boundary.captureScope, capturedArgs = Object.freeze({ databasePath, scope: capturedScope });
  async function renew() {
    await current();
    for (const handle of [scope, capturedScope]) {
      const args = { databasePath, scope: handle };
      const actualOwner = await checked("read_memory_owner_binding", args, () => store.readMemoryOwnerBinding(args));
      if (!same(actualOwner, owner)) return refuse();
      const argsOwned = { ...args, expected: owner };
      const actualBoundary = await checked("read_backfill_boundary", argsOwned, () => store.readBackfillBoundary(argsOwned));
      if (!same(actualBoundary, boundary)) return refuse();
    }
    input.live();
  }
  await renew();
  const association = await checked("read_backfill_import", owned, () => store.readBackfillImport(owned));
  function verifyAssociation(value: BackfillImportBinding) {
    if (!same(value.boundary, boundary) || value.storage.descriptor.scope.nativeGeneration !== null) return refuse();
    for (const k of scopeKeys) if (k !== "nativeGeneration" && value.storage.descriptor.scope[k] !== scope[k]) return refuse();
  }
  if (association) verifyAssociation(association);
  // Metadata-only sealed return MUST precede the capture-body read and acquisition
  // constructor. Neither archive source bodies nor native modules are needed here.
  if (association?.storage.sealed) {
    await renew(); input.live();
    if (association.storage.storedEventCount !== association.storage.descriptor.expectedEventCount
      || association.storage.storedEncodedBytes !== association.storage.descriptor.expectedEncodedBytes) return refuse();
    return Object.freeze({ status: "sealed", metadata: association.storage });
  }
  await renew();
  const readArgs = Object.freeze({ ...capturedArgs, advancementId: boundary.target.advancementId });
  const read = await checked<CaptureRead>("read", readArgs, async () => {
    await renew(); input.live(); return store.read(readArgs);
  }, "source_access");
  if (!read.target) return refuse();
  const capture = ownHistoryCapturedTurn(read.target, capturedScope).capture;
  if (capture.recordedRevision !== boundary.recordedRevision || capture.captureFormat !== boundary.captureFormat
    || !same(capture.target, boundary.target)) return refuse();
  // Discovery is exact-locator metadata. Acquire ONLY the missing managed null
  // generation, under the renewed installed boundary and exact local destination.
  await renew();
  const discoveryArgs = Object.freeze({ databasePath, locator: input.locator, maxScopes: 64, maxBytes: 1024 * 1024 });
  const discovery = await metadata("om-intake-discover-v1", discoveryArgs, () => store.discoverScopes(discoveryArgs));
  if (discovery.status !== "ok" || discovery.result.status !== "found") return refuse();
  let historicalScope = discovery.result.scopes.map(item => item.scope).find(s => s.nativeGeneration === null
    && scopeKeys.every(k => k === "nativeGeneration" || s[k] === scope[k]));
  if (!historicalScope) {
    await renew();
    const args = Object.freeze({ databasePath, locator: input.locator, nativeGeneration: null });
    const acquired = await metadata("om-intake-acquire-historical-v1", { ...args, owner, boundary }, async () => {
      await renew(); input.live(); return store.acquire(args);
    }, "commit");
    if (acquired.status !== "ok") return refuse();
    historicalScope = acquired.scope;
  }
  if (historicalScope.nativeGeneration !== null || !scopeKeys.every(k => k === "nativeGeneration" || historicalScope![k] === scope[k])) return refuse();
  historicalScope = Object.freeze({ ...historicalScope });
  const historicalArgs = Object.freeze({ databasePath, scope: historicalScope });
  const historicalOwner = await checked("read_memory_owner_binding", historicalArgs, () => store.readMemoryOwnerBinding(historicalArgs));
  if (!same(historicalOwner, owner)) return refuse();
  const historicalOwned = Object.freeze({ ...historicalArgs, expected: owner });
  if (!same(await checked("read_backfill_boundary", historicalOwned, () => store.readBackfillBoundary(historicalOwned)), boundary)) return refuse();
  let source: NativeHistoryContainerBinding;
  async function checkSource(binding: NativeHistoryContainerBinding) {
    if (!same(binding, source)) return refuse();
    await renew();
    if (!same(await checked("read_memory_owner_binding", historicalArgs, () => store.readMemoryOwnerBinding(historicalArgs)), owner)
      || !same(await checked("read_backfill_boundary", historicalOwned, () => store.readBackfillBoundary(historicalOwned)), boundary)) return refuse();
    input.live();
  }
  const acquire = createInitialHistorySnapshotAcquisition({ locator: { agentId: input.locator.agentId, sessionKey: input.locator.sessionKey,
    sessionId: input.locator.sessionId, storePath: placement.storePath }, physicalStore: placement.placement, captureScope: capturedScope,
    historicalScope, capture, windowId: owner.activeWindow, configurationRevision: input.revision, hostProfile: "openclaw-2026.11.5",
    sourceFormat: boundary.setup.sourceFormat, importId: boundary.importId, limits: HISTORY_INTAKE_LIMITS }, {
    assertLive: input.live,
    checkCurrent: checkSource,
    async guard(binding, effect) {
      await checkSource(binding);
      const result = await guard({ action: "native_history_container_read", manifest: Object.freeze([]),
        container: Object.freeze({ bindingDigest: hash("om-native-history-container-v1", { source: binding, savedBoundary: boundary }) }) }, async () => {
        await checkSource(binding); input.live(); return effect();
      });
      await checkSource(binding); input.live(); return result;
    },
  }, undefined, input.loadModule);
  source = historyAcquisitionBinding(acquire);
  async function checkStorage(binding: HistoryIntakeStorageBinding) {
    if (binding.databasePath !== databasePath || !same(binding.ownerBinding, owner) || !same(binding.boundary, boundary)) return refuse();
    await checkSource(binding.source);
    if (binding.expected && (!same(binding.expected.scope, historicalScope) || binding.expected.importId !== boundary.importId)) return refuse();
    const installed = await checked("read_backfill_import", historicalOwned, () => store.readBackfillImport(historicalOwned));
    if (installed) {
      verifyAssociation(installed);
      if (binding.expected && !same(installed.storage.descriptor, binding.expected)) return refuse();
      if (binding.extent && (installed.prefix.endOrdinalExclusive !== String(binding.extent.endOrdinalExclusive)
        || installed.prefix.boundaryEntryId !== binding.extent.boundaryEntryId
        || installed.prefix.prefixEncodedBytes !== String(binding.extent.prefixEncodedBytes))) return refuse();
    } else if (["verify_prefix", "append", "seal"].includes(binding.operation)) return refuse();
    input.live();
  }
  const result = await storeInitialHistorySnapshot({ databasePath, ownerBinding: owner, boundary, expected: null, extent: null }, acquire, store, {
    assertLive() { input.live(); }, checkCurrent: checkStorage,
    async guard(binding, effect) {
      await checkStorage(binding);
      // Includes the exact selected descriptor/snapshot, prefix extent and append
      // range owned by the intake helper. Duplicate verification and seal hydrate
      // bodies and deliberately do NOT use the metadata-only lookup authority.
      const action = ["begin", "append", "seal"].includes(binding.operation) ? "commit"
        : ["validate_snapshot", "verify_prefix"].includes(binding.operation) ? "source_access" : "record_access";
      const result = await metadata(`om-intake-storage-${binding.operation}-v1`, binding, async () => {
        await checkStorage(binding); input.live(); return effect();
      }, action);
      await checkStorage(binding); input.live(); return result;
    },
  });
  await renew(); input.live(); return result;
}
