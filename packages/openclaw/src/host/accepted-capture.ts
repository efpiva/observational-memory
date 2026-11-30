import { id, text } from "@efpiva/observational-memory/admission-wire";
import type { OmConfig } from "../config.ts";
import type { BackfillSetup, BackfillSetupOutcome, CaptureRequest, RuntimeStore, NativeSessionLocator } from "@efpiva/observational-memory/runtime-store";
import { createSourceEnvironment } from "./source-environment.ts";
import type { HostEnvironment } from "./profile.ts";
import { descriptor, own, ownTurn, refuse, snapshotJson } from "./capture-data.ts";
import type { OwnedTurn } from "./capture-data.ts";
import { capturePolicyBoundary } from "./standalone-policy.ts";
import type { CapturePolicySelection } from "./standalone-policy.ts";
import { assertStorageIdentity, establishStorageIdentity, existingPath, preparePrivateDatabase, readBoundStore, readStorageIdentity } from "./storage-identity.ts";
import type { Placement, StorageIdentity } from "./storage-identity.ts";
import type { SessionActivation } from "./session-access.ts";

export interface PublicCaptureSdk {
  parseAgentSessionKey(key: string): { agentId: string; rest: string } | null;
  resolveSessionStoreBackupPaths(params: { agentId: string; storePath: string }): string[];
  delegateCompactionToRuntime(params: unknown): Promise<unknown>;
}
export interface CaptureHost {
  /** Captured facade used for shape revalidation, never caller-selected identity. */
  profileApi: Record<string, unknown>;
  currentConfig(): unknown;
  resolveStateDir(): string;
  resolveStorePath(store: string | undefined, options: { agentId: string }): string;
  getSessionEntryAsync(params: { agentId: string; storePath: string; sessionKey: string; readConsistency: "latest" }): Promise<unknown>;
  signal: AbortSignal;
}
const setupDiagnostics = Object.freeze({
  post_reset_window: "OM_BACKFILL_POST_RESET_WINDOW",
  prior_examination_or_results: "OM_BACKFILL_PRIOR_EXAMINATION_OR_RESULTS",
  unbound_duplicate: "OM_BACKFILL_UNBOUND_DUPLICATE",
  import_identity_collision: "OM_BACKFILL_IMPORT_IDENTITY_COLLISION",
} as const);
type SetupDiagnostic = typeof setupDiagnostics[keyof typeof setupDiagnostics];
function initialSetup(config: OmConfig, configId: string): BackfillSetup {
  const days = config.backfill.lookbackDays;
  let lookbackCutoffMs: string | null = null;
  if (days !== null) {
    const now = Date.now(), duration = Math.ceil(days * 86_400_000);
    if (!Number.isSafeInteger(now) || !Number.isSafeInteger(duration)) return refuse();
    // Round the duration up, hence the absolute cutoff down. A fractional
    // millisecond must not exclude a message on the intended boundary.
    lookbackCutoffMs = String(BigInt(now) - BigInt(duration));
  }
  return Object.freeze({ setupId: "om-openclaw-initial-backfill-v1", profileId: "openclaw-2026.11.5", configId,
    sourceFormat: "openclaw-2026.11.5/retained-events-v1", lookbackCutoffMs });
}
export interface CaptureOptions {
  host: CaptureHost; config: OmConfig; loadSdk(): Promise<PublicCaptureSdk>; loadStore(): Promise<RuntimeStore>;
  environment?: HostEnvironment; policy?: CapturePolicySelection;
  diagnostic?(code: "OM_RESET_FAILED" | "OM_WORK_WAKE_FAILED" | SetupDiagnostic): void;
  /** Synchronous scheduling notification after durable save/current checks. Never awaited. */
  onCaptured?(activation: Readonly<SessionActivation>): void;
  /** Trusted composition only. Capture is fenced before this synchronously
   * closes worker authority and joins it before invoking the retirement effect. */
  retireAfterClose?(activation: Readonly<SessionActivation>, retire: () => Promise<void>): Promise<void>;
}
interface Invocation {
  turn: OwnedTurn; fenced: boolean; invalidators: Set<() => void>; done: Promise<void>;
  settle(): void; identity?: StorageIdentity;
}
function invocation(turn: OwnedTurn): Invocation {
  let settle!: () => void;
  const done = new Promise<void>(resolve => { settle = resolve; });
  return { turn, fenced: false, invalidators: new Set(), done, settle };
}
function fence(inv: Invocation): void { inv.fenced = true; for (const invalidate of inv.invalidators) invalidate(); }
const identityKey = (agentId: string, key: string, sessionId: string) => JSON.stringify([agentId, key, sessionId]);

/** Capture-only consumer. No source generation reader, worker, projection or replay service. */
export function createAcceptedCapture(options: CaptureOptions) {
  const { host } = options;
  const invocations = new Set<Invocation>(), ended = new Set<string>();
  const retiring = new Set<Promise<unknown>>();
  // Duplicate exact deleted events share one terminal operation, including a
  // retained failure. No automatic replay of an uncertain retirement.
  const deletions = new Map<string, Promise<void>>();
  let closed = false;
  const live = (inv?: Invocation) => { if (closed || host.signal.aborted || inv?.fenced) refuse(); };
  const { configured, canonical, configuredStore, associated, placement, revision } = createSourceEnvironment({ ...options, assertLive: live });
  async function fresh(inv: Invocation, sdk: PublicCaptureSdk, expected?: Placement): Promise<Placement> {
    live(inv);
    const t = inv.turn, agentId = canonical(sdk, t.sessionKey, t.admission.agentId);
    if (ended.has(identityKey(agentId, t.sessionKey, t.sessionId))) return refuse();
    const cfg = configured(), storePath = configuredStore(cfg, agentId);
    const p = await placement(sdk, agentId, t.admission.storePath);
    if (await existingPath(t.terminal.storePath) !== p.nativeStoreId) return refuse();
    for (const target of t.targets) {
      for (const [key, value] of [["agentId", agentId], ["sessionId", t.sessionId], ["sessionKey", t.sessionKey]] as const) {
        if (target[key] !== undefined && target[key] !== value) refuse();
      }
      if (target.storePath !== undefined && await associated(sdk, agentId, storePath, text(target.storePath, 4096)) !== p.nativeStoreId) refuse();
    }
    const entry = await host.getSessionEntryAsync({ agentId, storePath, sessionKey: t.sessionKey, readConsistency: "latest" });
    if (!entry || own(entry, "sessionId") !== t.sessionId) return refuse();
    if (expected && (p.stateRoot !== expected.stateRoot || p.nativeStoreId !== expected.nativeStoreId || p.agentId !== expected.agentId)) return refuse();
    configured(); live(inv);
    return p;
  }
  async function commit(inv: Invocation): Promise<{ status: "committed" | "duplicate" }> {
    let boundary: ReturnType<typeof capturePolicyBoundary>["boundary"] | undefined;
    try {
      live(inv);
      const sdk = await options.loadSdk(); live(inv);
      const p = await fresh(inv, sdk);
      live(inv);
      // Do not race cancellation against this effect. Cleanup retains supervision
      // until the actual metadata operation and any issued native command settle.
      inv.identity = await establishStorageIdentity(p);
      await fresh(inv, sdk, p); await assertStorageIdentity(inv.identity); live(inv);
      const store = await options.loadStore();
      await fresh(inv, sdk, p); live(inv);
      const locator: NativeSessionLocator = { hostNamespace: inv.identity.hostNamespace, agentId: p.agentId,
        nativeStoreId: p.nativeStoreId, sessionKey: inv.turn.sessionKey, sessionId: inv.turn.sessionId };
      await preparePrivateDatabase(inv.identity); await fresh(inv, sdk, p); live(inv);
      const acquired = await store.acquire({ databasePath: inv.identity.databasePath, locator, nativeGeneration: inv.turn.admission.generation });
      if (acquired.status !== "ok") return refuse();
      live(inv);
      const capture: CaptureRequest = { databasePath: inv.identity.databasePath, scope: acquired.scope,
        target: descriptor(inv.turn, p.nativeStoreId), captureFormat: "delivered-messages-json-v1", messagesJson: inv.turn.messagesJson };
      const backfill = options.config.backfill.enabled ? { capture, setup: initialSetup(options.config, revision) } : undefined;
      const authorized = capturePolicyBoundary({ scope: acquired.scope, identity: inv.identity, backfill,
        advancementId: inv.turn.advancementKey, digest: inv.turn.digest, policyRevision: revision,
        assertCurrent: async () => { await fresh(inv, sdk, p); }, assertLive: () => { configured(); live(inv); },
        subscribe: invalidate => { inv.invalidators.add(invalidate); return () => { inv.invalidators.delete(invalidate); }; } });
      boundary = authorized.boundary;
      const storage = await boundary.resolveStorage();
      if (storage.status !== "allowed" || storage.value.databasePath !== inv.identity.databasePath) return refuse();
      let setup: BackfillSetupOutcome | undefined;
      const saved = backfill ? await (async () => {
        const result = await authorized.captureWithBackfill(store);
        if (result.status !== "allowed") return result;
        if (result.value.status !== "ok") return { status: "allowed" as const, value: result.value };
        setup = result.value.result.setup;
        return { status: "allowed" as const, value: { ...result.value, result: result.value.result.capture } };
      })() : await boundary.guard({ action: "commit", manifest: authorized.manifest }, async () => {
        await fresh(inv, sdk, p); await assertStorageIdentity(inv.identity!); configured(); live(inv);
        return store.capture(capture);
      });
      if (saved.status !== "allowed" || saved.value.status !== "ok" || saved.value.result.advancementId !== inv.turn.advancementKey
        || !["committed", "duplicate"].includes(saved.value.result.outcome)) return refuse();
      await fresh(inv, sdk, p); live(inv);
      if (setup?.status === "unavailable") {
        try { options.diagnostic?.(setupDiagnostics[setup.reason]); } catch { /* Setup diagnostics cannot undo confirmed capture. */ }
      }
      // Scheduling is best effort, not part of durable capture acknowledgement.
      // A missed wake is recovered by the next source-session interaction.
      try {
        options.onCaptured?.(Object.freeze({ agentId: p.agentId, sessionId: inv.turn.sessionId,
          sessionKey: inv.turn.sessionKey, storePath: p.nativeStoreId }));
      } catch {
        try { options.diagnostic?.("OM_WORK_WAKE_FAILED"); } catch { /* No diagnostic can undo a capture. */ }
      }
      return { status: saved.value.result.outcome };
    } catch { return refuse(); }
    finally { boundary?.dispose(); invocations.delete(inv); inv.settle(); }
  }
  function commitTurn(params: unknown): Promise<{ status: "committed" | "duplicate" }> {
    try {
      live(); const turn = ownTurn(params); const inv = invocation(turn); invocations.add(inv);
      return commit(inv);
    } catch { return Promise.reject(new Error("OM_CAPTURE_REFUSED")); }
  }
  function cleanup(params: unknown): Promise<void> {
    // Host cleanup lacks an old incarnation ID. Fence matching local calls only.
    const reason = own(params, "reason");
    if (reason === "reset" || reason === "new") return Promise.resolve();
    const key = own(params, "sessionKey");
    if (key !== undefined) id(key);
    if (key === undefined && (reason === "disable" || reason === "restart")) closed = true;
    const matches = [...invocations].filter(inv => key === undefined || inv.turn.sessionKey === key);
    for (const inv of matches) fence(inv);
    return Promise.all(matches.map(inv => inv.done)).then(() => undefined);
  }
  function sessionEnd(event: unknown, context: unknown): Promise<void> {
    let reset = false;
    const resetFailed = () => { try { options.diagnostic?.("OM_RESET_FAILED"); } catch { /* Diagnostics cannot block host reset. */ } };
    try {
      const reason = own(event, "reason");
      reset = reason === "new" || reason === "reset";
      if (reason !== "new" && reason !== "reset" && reason !== "deleted") return Promise.resolve();
      const sessionId = id(own(event, "sessionId")), sessionKey = id(own(event, "sessionKey"));
      const agentId = id(own(context, "agentId"));
      if (own(context, "sessionId") !== sessionId || own(context, "sessionKey") !== sessionKey) return refuse();
      const key = identityKey(agentId, sessionKey, sessionId);
      if (!reset) {
        const existing = deletions.get(key); if (existing) return existing;
        ended.add(key);
      }
      const matches = [...invocations].filter(inv => inv.turn.sessionKey === sessionKey && inv.turn.sessionId === sessionId && inv.turn.admission.agentId === agentId);
      if (!reset) for (const inv of matches) fence(inv);
      const retire = async () => {
        if (!reset) await Promise.all(matches.map(inv => inv.done));
        live();
        const sdk = await options.loadSdk(); canonical(sdk, sessionKey, agentId);
        configured(); const root = await existingPath(host.resolveStateDir());
        // Read static binding, never current-session lookup or filename guessing.
        const boundStore = await readBoundStore(root, agentId);
        if (!boundStore) { if (reset) return; return refuse(); }
        const p = await placement(sdk, agentId, boundStore);
        const identity = await readStorageIdentity(p);
        if (!identity) { if (reset) return; return refuse(); }
        if (matches.some(inv => inv.identity && (inv.identity.hostNamespace !== identity.hostNamespace || inv.identity.databasePath !== identity.databasePath || inv.identity.nativeStoreId !== identity.nativeStoreId))) return refuse();
        const store = await options.loadStore();
        if (!reset) await preparePrivateDatabase(identity);
        const current = await placement(sdk, agentId, boundStore);
        if (current.stateRoot !== identity.stateRoot || current.nativeStoreId !== identity.nativeStoreId) return refuse();
        await assertStorageIdentity(identity); configured(); live();
        const locator = { hostNamespace: identity.hostNamespace, agentId, nativeStoreId: identity.nativeStoreId, sessionKey, sessionId };
        const result = reset
          ? await store.resetLocator({ databasePath: identity.databasePath, locator })
          : await store.retireLocator({ databasePath: identity.databasePath, locator });
        if (result.status !== "ok" || Object.keys(locator).some(k => result.locator[k as keyof NativeSessionLocator] !== locator[k as keyof NativeSessionLocator])) return refuse();
      };
      if (reset) {
        const operation = retire().catch(() => { resetFailed(); });
        retiring.add(operation); void operation.then(() => retiring.delete(operation));
        return operation;
      }
      // Publish duplicate ownership before calling the composition seam, which
      // closes worker authority synchronously before its first await.
      const terminal = Promise.withResolvers<void>();
      const operation = terminal.promise.catch(() => refuse());
      deletions.set(key, operation); retiring.add(operation);
      void operation.then(() => retiring.delete(operation), () => retiring.delete(operation));
      try {
        const activation = Object.freeze({ agentId, sessionKey, sessionId });
        const pending = options.retireAfterClose ? options.retireAfterClose(activation, retire) : retire();
        void pending.then(terminal.resolve, terminal.reject);
      } catch { terminal.reject(new Error("OM_CAPTURE_REFUSED")); }
      return operation;
    } catch { if (reset) { resetFailed(); return Promise.resolve(); } return Promise.reject(new Error("OM_CAPTURE_REFUSED")); }
  }
  function dispose(): Promise<void> {
    closed = true; host.signal.removeEventListener("abort", onAbort);
    for (const inv of invocations) fence(inv);
    return Promise.all([...invocations].map(inv => inv.done).concat([...retiring].map(p => p.then(() => undefined, () => undefined)))).then(() => undefined);
  }
  // Abort is a synchronous access fence; asynchronous settlement remains owned.
  function onAbort() { closed = true; for (const inv of invocations) fence(inv); }
  host.signal.addEventListener("abort", onAbort, { once: true });
  return Object.freeze({ commitTurn, cleanup, sessionEnd, dispose,
    async assemble(params: unknown) {
      // Raw preserving, including worker context. No source read or acceptance.
      const messages = own(params, "messages");
      if (!Array.isArray(messages)) return refuse();
      // Approximate engine estimate only. Native host admission remains authoritative.
      let estimatedTokens = 0;
      try { estimatedTokens = Math.ceil(Buffer.byteLength(JSON.stringify(snapshotJson(messages))) / 4); }
      catch { estimatedTokens = Number.MAX_SAFE_INTEGER; }
      return { messages, estimatedTokens, promptAuthority: "assembled" as const };
    },
    async compact(params: unknown) {
      // Caller identity/context/abort object passes through unchanged.
      const sdk = await options.loadSdk(); return sdk.delegateCompactionToRuntime(params);
    },
    async ingest() { return { ingested: false }; }, async ingestBatch() { return { ingestedCount: 0 }; },
    async afterTurn() { /* Not durable native acceptance. */ },
  });
}
