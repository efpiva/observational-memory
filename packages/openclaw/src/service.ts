import { randomUUID } from "node:crypto";
import { observeWork } from "./telemetry.ts";
import type { TelemetryObserver } from "./telemetry.ts";
import { id, plainData, scopeKeys, text } from "@efpiva/observational-memory/admission-wire";
import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import { createSessionAccess } from "./host/session-access.ts";
import type { SessionAccess, SessionAccessOptions, SessionActivation, SessionScopeAccess } from "./host/session-access.ts";
import type { RuntimeScope } from "@efpiva/observational-memory/runtime-store";
import type { WorkCoordinator, WorkDispatch, WorkDispatchResult, WorkOutcome } from "@efpiva/observational-memory/work-coordinator";

export type ServiceDiagnostic = "OM_SERVICE_LOOKUP_FAILED" | "OM_SERVICE_DRIVE_FAILED" | "OM_SERVICE_CONTROL_HOLD" | "OM_SERVICE_CLEANUP_HOLD" | "OM_SERVICE_BACKGROUND_UNAVAILABLE";
/** Narrow public PluginServiceSchedulerV1 surface, optional until service start. */
export interface ServiceScheduler {
  readonly version: 1;
  readonly signal: AbortSignal;
  schedule(options: { id: string; delayMs: 0; run(): void | Promise<unknown> }): { cancel(): void; stop(): Promise<void> };
}
interface Supervision {
  controller: AbortController;
  state: "pending" | "started" | "closed";
  handle?: ReturnType<ServiceScheduler["schedule"]>;
  promise: Promise<void>;
  settle(): void;
  closed?: boolean;
}
function supervision(): Supervision {
  const { promise, resolve } = Promise.withResolvers<void>();
  return { controller: new AbortController(), state: "pending", promise, settle: resolve };
}
export interface ServiceDriveContext {
  readonly dispatch: WorkDispatch;
  readonly access: SessionScopeAccess;
  readonly binding: SessionAccess;
  readonly signal: AbortSignal;
  /** Check attachment/abort/exact-attempt ownership without observing a new wake. */
  check(): void;
  /** Observe the input frontier immediately before a finite source read. Not publication proof. */
  refresh(): WorkDispatch;
}
export interface ServiceOptions extends SessionAccessOptions {
  createWorkCoordinator: NativeBinding["createWorkCoordinator"];
  drive(context: ServiceDriveContext): Promise<WorkOutcome>;
  diagnostic(code: ServiceDiagnostic): void;
  readonly telemetry?: TelemetryObserver;
}
interface Lookup extends Supervision { activation: Readonly<SessionActivation>; binding?: SessionAccess }
interface Attempt extends Supervision { dispatch: WorkDispatch; binding?: SessionAccess }
function snapshot(value: SessionActivation): Readonly<SessionActivation> {
  const r = plainData(value, ["agentId", "sessionKey", "sessionId", "storePath"], ["storePath"]);
  return Object.freeze({ agentId: id(r.agentId), sessionKey: id(r.sessionKey), sessionId: id(r.sessionId),
    ...(r.storePath === undefined ? {} : { storePath: text(r.storePath, 4096) }) });
}
function matches(a: SessionActivation, b: SessionActivation): boolean {
  return a.agentId === b.agentId && a.sessionKey === b.sessionKey && a.sessionId === b.sessionId;
}
function sameScope(a: RuntimeScope, b: RuntimeScope): boolean { return scopeKeys.every(k => a[k] === b[k]); }
function identity(s: RuntimeScope): string {
  return JSON.stringify([s.hostNamespace, s.persistenceDomain, s.agentId, s.nativeStoreId, s.sessionKey, s.sessionId]);
}
function activationKey(a: SessionActivation): string { return JSON.stringify([a.agentId, a.sessionKey, a.sessionId]); }
const refused = (): never => { throw new Error("OM_SERVICE_REFUSED"); };

/** Lifetime supervision only. Rust reserves every task and owns pending/exclusion/capacity. */
export class MemoryService {
  private owner?: WorkCoordinator;
  private scheduler?: ServiceScheduler;
  private stopped = false;
  private held = false;
  private lastCounts?: Readonly<{ liveCount: number; pendingCount: number }>;
  private readonly controller = new AbortController();
  private readonly lookups = new Set<Lookup>();
  private readonly attempts = new Map<string, Attempt>();
  private readonly identities = new Map<string, Readonly<RuntimeScope>>();
  // Authority withdrawal only, not a work queue. Each overlapping invalidation
  // owns its token; an unsuccessful close/retirement retains an exact hold.
  private readonly invalidating = new Map<string, { owners: Set<object>; held: boolean }>();
  private readonly hostAbort = () => { this.stop(); };
  private readonly options: ServiceOptions;
  constructor(options: ServiceOptions) {
    if (typeof options.drive !== "function") refused();
    this.options = options;
  }
  private diagnostic(code: ServiceDiagnostic): void { try { this.options.diagnostic(code); } catch { /* Diagnostics confer no authority. */ } }
  start(scheduler: ServiceScheduler): void {
    if (this.stopped || this.owner) return;
    if (!scheduler || scheduler.version !== 1 || !(scheduler.signal instanceof AbortSignal) || typeof scheduler.schedule !== "function") {
      this.diagnostic("OM_SERVICE_BACKGROUND_UNAVAILABLE"); return;
    }
    if (this.options.host.signal.aborted || scheduler.signal.aborted) { this.stop(); return; }
    try {
      const made = this.options.createWorkCoordinator(this.options.config.work.maxWorkers);
      if (made.status !== "ok") { this.hold(); return; }
      this.owner = made.coordinator; this.scheduler = scheduler;
      this.options.host.signal.addEventListener("abort", this.hostAbort, { once: true });
      scheduler.signal.addEventListener("abort", this.hostAbort, { once: true });
    } catch { this.hold(); }
  }
  status() {
    return Object.freeze({ state: this.held || [...this.invalidating.values()].some(gate => gate.held) ? "held" as const : this.stopped ? "stopped" as const : this.live() ? "running" as const : "not-started" as const,
      work: this.lastCounts ? Object.freeze({ availability: "last_observed" as const, ...this.lastCounts }) : Object.freeze({ availability: "unavailable" as const }) });
  }
  private observe<T extends { status: string; liveCount?: number; pendingCount?: number }>(result: T): T {
    if (result.status === "ok" && Number.isSafeInteger(result.liveCount) && Number.isSafeInteger(result.pendingCount)
      && result.liveCount! >= 0 && result.pendingCount! >= 0) {
      this.lastCounts = Object.freeze({ liveCount: result.liveCount!, pendingCount: result.pendingCount! });
    }
    observeWork(this.options.telemetry, result.status === "ok" && result.liveCount !== undefined && result.pendingCount !== undefined
      ? { liveCount: result.liveCount, pendingCount: result.pendingCount } : undefined);
    return result;
  }
  private live(): boolean { return !!this.owner && !!this.scheduler && !this.stopped && !this.scheduler.signal.aborted; }
  /** Returns scheduling acceptance, never completion or durable capture acknowledgement. */
  wake(value: SessionActivation): boolean {
    const activation = snapshot(value);
    if (!this.live()) { this.diagnostic("OM_SERVICE_BACKGROUND_UNAVAILABLE"); return false; }
    if (this.invalidating.has(activationKey(activation))) return false;
    // Only accepted pending discovery can cover another notification. A started
    // lookup already has a finite cut and may miss a later capture/generation.
    for (const lookup of this.lookups) {
      if (lookup.state === "pending" && lookup.handle && !lookup.closed && !lookup.controller.signal.aborted
        && matches(lookup.activation, activation) && lookup.activation.storePath === activation.storePath) return true;
    }
    const lookup: Lookup = { ...supervision(), activation };
    this.lookups.add(lookup);
    return this.submit(lookup, () => this.lookups.has(lookup) && !this.invalidating.has(activationKey(activation)),
      () => this.lookup(lookup), () => this.closePendingLookup(lookup));
  }
  private submit(entry: Supervision, owned: () => boolean, run: () => Promise<void>, closePending: () => void, refused = closePending): boolean {
    try {
      if (!this.live()) throw new Error("unavailable");
      entry.handle = this.scheduler!.schedule({ id: randomUUID(), delayMs: 0, run: () => {
        if (entry.state !== "pending") return Promise.resolve();
        if (!this.live() || entry.controller.signal.aborted || !owned()) { closePending(); return Promise.resolve(); }
        // Synchronous authority transition before any SDK/storage/model call.
        entry.state = "started";
        const running = run();
        void running.then(entry.settle, entry.settle);
        return running;
      } });
      return true;
    } catch {
      this.diagnostic("OM_SERVICE_BACKGROUND_UNAVAILABLE");
      refused(); return false;
    }
  }
  private cancel(entry: Supervision): void {
    entry.controller.abort();
    try { entry.handle?.cancel(); } catch { this.diagnostic("OM_SERVICE_CLEANUP_HOLD"); }
  }
  private closePendingLookup(lookup: Lookup): void {
    if (lookup.state !== "pending") return;
    lookup.state = "closed"; this.cancel(lookup); lookup.closed = true;
    this.lookups.delete(lookup); lookup.settle(); this.idle();
  }
  private closePendingAttempt(task: Attempt, revoke = true): void {
    if (task.state !== "pending") return;
    task.state = "closed"; this.cancel(task);
    // Cancellation revokes before slot release. A transport refusal only fences
    // this effect-free callback, preserving Rust pending state for an external wake.
    try {
      if (revoke && this.observe(this.owner!.revoke(task.dispatch.scope)).status !== "ok") { this.hold(); return; }
      task.closed = true; this.finish(task, "failed");
    } catch { this.hold(); }
    finally { task.settle(); }
  }
  private accessOptions(controller: AbortController): SessionAccessOptions {
    return { ...this.options, host: { ...this.options.host,
      signal: AbortSignal.any([this.options.host.signal, this.scheduler!.signal, this.controller.signal, controller.signal]) } };
  }
  private idle(): void { if (!this.lookups.size && !this.attempts.size) this.identities.clear(); }
  private async lookup(lookup: Lookup): Promise<void> {
    try {
      const result = await createSessionAccess(lookup.activation, this.accessOptions(lookup.controller));
      if (result.status === "no_existing_memory") return;
      lookup.binding = result.binding;
      const scopes = await result.binding.discoverScopes();
      for (const scope of scopes) {
        // Backfill selects the installed driver in registration. Its null-generation
        // import is a readable source, not a second work route. Keep every capture
        // candidate: the driver verifies the saved owner/window/activation, and a
        // refused or blocked capture must remain pending, never become idle here.
        if (this.options.config.backfill.enabled && scope.nativeGeneration === null) continue;
        if (this.stopped || lookup.controller.signal.aborted || result.binding.signal.aborted) break;
        this.identities.set(identity(scope), scope);
        try { this.dispatch(this.observe(this.owner!.wake(scope))); }
        catch { this.hold(); break; }
      }
    } catch { if (!this.stopped && !lookup.controller.signal.aborted) this.diagnostic("OM_SERVICE_LOOKUP_FAILED"); }
    finally {
      try { await lookup.binding?.dispose(); lookup.closed = true; }
      catch { this.hold("OM_SERVICE_CLEANUP_HOLD"); }
      lookup.state = "closed"; this.lookups.delete(lookup); this.idle();
    }
  }
  private dispatch(result: WorkDispatchResult): void {
    if (result.status !== "ok") { this.hold(); return; }
    for (const dispatch of result.dispatches) {
      if (this.attempts.has(dispatch.attempt)) { this.hold(); return; }
      const task: Attempt = { ...supervision(), dispatch };
      this.attempts.set(dispatch.attempt, task);
      // Rust reservation and supervision precede host acceptance. No promise wave.
      this.submit(task, () => this.attempts.get(dispatch.attempt) === task && !this.invalidating.has(activationKey(dispatch.scope)),
        () => this.run(task), () => this.closePendingAttempt(task), () => this.closePendingAttempt(task, false));
    }
  }
  private async run(task: Attempt): Promise<void> {
    let outcome: WorkOutcome = "failed";
    try {
      if (this.stopped || task.controller.signal.aborted) return;
      const s = task.dispatch.scope;
      const result = await createSessionAccess(Object.freeze({ agentId: s.agentId, sessionKey: s.sessionKey, sessionId: s.sessionId }), this.accessOptions(task.controller));
      if (result.status !== "attached") return;
      task.binding = result.binding;
      const scopes = await result.binding.discoverScopes();
      if (!scopes.some(scope => sameScope(scope, s))) return;
      if (this.stopped || task.controller.signal.aborted || result.binding.signal.aborted) return;
      const access = result.binding.forScope(s);
      const check = (): void => {
        if (this.stopped || task.controller.signal.aborted || result.binding.signal.aborted || this.attempts.get(task.dispatch.attempt) !== task) return refused();
      };
      const refresh = (): WorkDispatch => {
        check();
        const refreshed = this.observe(this.owner!.refresh(task.dispatch.attempt));
        if (refreshed.status !== "ok" || refreshed.dispatch.attempt !== task.dispatch.attempt || !sameScope(refreshed.dispatch.scope, s)) { this.hold(); return refused(); }
        return refreshed.dispatch;
      };
      const returned = await this.options.drive(Object.freeze({ dispatch: task.dispatch, access, binding: result.binding, signal: result.binding.signal, check, refresh }));
      if (!["caught_up", "yield", "failed"].includes(returned)) { this.hold(); return; }
      if (!result.binding.signal.aborted) outcome = returned;
    } catch { if (!this.stopped && !task.controller.signal.aborted) this.diagnostic("OM_SERVICE_DRIVE_FAILED"); }
    finally {
      // A driver return is not effect closure. The real binding joins every issued guard.
      let closed = false;
      try { task.binding?.close(); await task.binding?.dispose(); closed = true; task.closed = true; }
      catch { this.hold("OM_SERVICE_CLEANUP_HOLD"); }
      task.state = "closed";
      if (closed) this.finish(task, outcome);
      this.idle();
    }
  }
  private finish(task: Attempt, outcome: WorkOutcome): void {
    if (this.attempts.get(task.dispatch.attempt) !== task) return;
    try {
      const finished = this.observe(this.owner!.finish(task.dispatch.attempt, outcome));
      this.attempts.delete(task.dispatch.attempt);
      this.dispatch(finished);
    } catch { this.hold(); }
  }
  /** Reset deliberately has no route here. Keep this exact identity closed
   * through the trusted retirement callback, not merely through worker exit. */
  async invalidate(value: SessionActivation, afterClosed?: () => Promise<void>): Promise<void> {
    const activation = snapshot(value), key = activationKey(activation);
    const gate = this.invalidating.get(key) ?? { owners: new Set<object>(), held: false };
    if (gate.held) return refused();
    const token = {}; gate.owners.add(token); this.invalidating.set(key, gate);
    try {
      const lookups = [...this.lookups].filter(l => matches(l.activation, activation));
      const tasks = [...this.attempts.values()].filter(t => matches(t.dispatch.scope, activation));
      for (const lookup of lookups) { this.cancel(lookup); lookup.binding?.close(); }
      for (const task of tasks) { this.cancel(task); task.binding?.close(); }
      // Reservations carry exact identities even if their attempt never starts.
      const scopes = new Map(tasks.map(t => [identity(t.dispatch.scope), t.dispatch.scope]));
      for (const [identityKey, scope] of this.identities) if (matches(scope, activation)) scopes.set(identityKey, scope);
      for (const [identityKey, scope] of scopes) {
        try { if (this.observe(this.owner!.revoke(scope)).status !== "ok") { this.hold(); return refused(); } }
        catch { this.hold(); return refused(); }
        this.identities.delete(identityKey);
      }
      for (const lookup of lookups) this.closePendingLookup(lookup);
      for (const task of tasks) this.closePendingAttempt(task);
      const settled = await Promise.allSettled([...lookups, ...tasks].map(p => p.promise));
      if (gate.held || settled.some(p => p.status === "rejected") || [...lookups, ...tasks].some(p => p.closed !== true)) return refused();
      await afterClosed?.();
      gate.owners.delete(token);
      if (!gate.held && !gate.owners.size && this.invalidating.get(key) === gate) this.invalidating.delete(key);
    } catch {
      gate.held = true; this.diagnostic("OM_SERVICE_CLEANUP_HOLD");
      return refused();
    }
  }
  /** Key-only host cleanup closes known local identities. It grants no storage
   * retirement, latest-incarnation lookup or persistent block on replacements. */
  async invalidateKey(sessionKey: string): Promise<void> {
    const key = id(sessionKey), known = new Map<string, SessionActivation>();
    const remember = (a: SessionActivation) => {
      if (a.sessionKey === key) {
        const activation = { agentId: a.agentId, sessionKey: a.sessionKey, sessionId: a.sessionId };
        known.set(activationKey(activation), activation);
      }
    };
    for (const l of this.lookups) remember(l.activation);
    for (const t of this.attempts.values()) remember(t.dispatch.scope);
    for (const s of this.identities.values()) remember(s);
    const results = await Promise.allSettled([...known.values()].map(a => this.invalidate(a)));
    if (results.some(r => r.status === "rejected")) return refused();
  }
  private hold(code: ServiceDiagnostic = "OM_SERVICE_CONTROL_HOLD"): void {
    this.held = true;
    observeWork(this.options.telemetry); this.diagnostic(code); this.stop();
  }
  /** Synchronous admission/authority closure. dispose additionally joins actual local work. */
  stop(): void {
    if (this.stopped) return;
    this.stopped = true;
    try { if (this.owner && this.observe(this.owner.close()).status !== "ok") { this.held = true; this.diagnostic("OM_SERVICE_CONTROL_HOLD"); } }
    catch { this.held = true; observeWork(this.options.telemetry); this.diagnostic("OM_SERVICE_CONTROL_HOLD"); }
    this.controller.abort();
    for (const lookup of [...this.lookups]) { this.cancel(lookup); lookup.binding?.close(); this.closePendingLookup(lookup); }
    for (const task of [...this.attempts.values()]) { this.cancel(task); task.binding?.close(); this.closePendingAttempt(task); }
    this.identities.clear();
    this.options.host.signal.removeEventListener("abort", this.hostAbort);
    this.scheduler?.signal.removeEventListener("abort", this.hostAbort);
  }
  async dispose(): Promise<void> {
    this.stop();
    await Promise.allSettled([...this.lookups].map(l => l.promise).concat([...this.attempts.values()].map(t => t.promise)));
  }
}
