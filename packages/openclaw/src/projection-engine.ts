import { noteProjection, projectionFailureCode } from "./host/projection-diagnostic.ts";
import type { ProjectionFailureNote, ProjectionFailureSite } from "./host/projection-diagnostic.ts";
import { id, text } from "@efpiva/observational-memory/admission-wire";
import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import { optionalTargets, own } from "./host/capture-data.ts";
import { createSessionAccess } from "./host/session-access.ts";
import type { SessionAccess, SessionAccessOptions, SessionActivation, ProtectedProjectionMemory } from "./host/session-access.ts";
import type { PreparedOwnerContext, ProjectionScopeAccess, SelectedProjectionPreparation, PreparedSelectedProjection } from "./host/projection-access.ts";
import type { PreparedProjectionSource, ProjectionSdk } from "./host/projection-native-source.ts";
import { ProjectionJsonBudget, mapProjectionAssembly } from "./host/projection-source.ts";
import { additiveProjectionMessageSnapshot, assertProjectionContinuation, projectionAssemblyEstimate, projectionCarrier, projectionContent, projectionMessageSnapshot, recentProjectionTurnCount } from "./host/projection-content.ts";
import { createSourceEnvironment } from "./host/source-environment.ts";

export interface MemoryPromptContext { readonly availableTools: unknown; readonly citationsMode: unknown; readonly agentSessionKey: string }
export interface MemoryPromptSdk { buildMemorySystemPromptAddition(context: MemoryPromptContext): string | undefined }
async function publicMemoryPrompt(): Promise<MemoryPromptSdk> {
  const path = "openclaw/plugin-sdk/core", sdk = await import(path);
  if (typeof sdk.buildMemorySystemPromptAddition !== "function") throw new Error("OM_NATIVE_GUIDANCE_UNAVAILABLE");
  return { buildMemorySystemPromptAddition: sdk.buildMemorySystemPromptAddition.bind(sdk) };
}
const unavailable = (): never => { throw new Error("OM_PROJECTION_UNAVAILABLE"); };
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);
type Selected = { scope: ProjectionScopeAccess; preparation: SelectedProjectionPreparation; source?: PreparedProjectionSource<PreparedSelectedProjection> };

/** Callback lifetime composition only. No queue, worker, transcript mutation or cached assembly authority. */
export function createProjectionEngineManager(options: SessionAccessOptions & {
  binding: Pick<NativeBinding, "compareProjectionCost">;
  loadMemoryPromptSdk?: () => Promise<MemoryPromptSdk>;
  diagnostic?(code: string): void;
}) {
  let stopped = false;
  const revoked = new Set<string>();
  type Call = { key: string; sessionId: string; activation?: SessionActivation; closed: boolean; access?: SessionAccess; localDone: Promise<void>; close(): void };
  const calls = new Set<Call>(), engines = new Set<{ close(): void }>();
  const identity = (a: SessionActivation) => JSON.stringify([a.agentId, a.sessionKey, a.sessionId]);
  function diagnostic(code: string) { try { options.diagnostic?.(code); } catch { /* No diagnostic authority. */ } }
  function closeWhere(predicate: (c: Call) => boolean): Promise<void> {
    const affected = [...calls].filter(predicate);
    for (const c of affected) c.close();
    return Promise.allSettled(affected.map(c => c.localDone)).then(() => {});
  }
  function stop() { stopped = true; for (const engine of engines) engine.close(); }
  options.host.signal.addEventListener("abort", stop, { once: true });
  function createEngine() {
    let closed = stopped;
    const local = new Set<Call>();
    const engine = { close() { closed = true; for (const c of local) c.close(); } };
    if (!closed) engines.add(engine);
    function run(params: unknown, assemble: boolean): Promise<any> {
      if (closed || stopped || options.host.signal.aborted) return Promise.reject(new Error("OM_PROJECTION_UNAVAILABLE"));
      // All callback data needed after awaits is captured here, not in a scheduler.
      let key: string, sessionId: string, messages: unknown, frozen: readonly unknown[] | undefined;
      let targets: readonly Record<string, unknown>[], direct: readonly unknown[], signal: AbortSignal | undefined, runtimeContext: unknown;
      let context: MemoryPromptContext, tokenBudget: unknown;
      try {
        messages = assemble ? own(params, "messages") : undefined;
        key = id(own(params, "sessionKey")); sessionId = id(own(params, "sessionId"));
        tokenBudget = assemble && options.config.backfill.enabled && !key.startsWith(`agent:${options.config.worker!.agentId}:`)
          ? own(params, "tokenBudget") : undefined;
        if (assemble && !Array.isArray(messages)) return unavailable();
        context = { availableTools: own(params, "availableTools"), citationsMode: own(params, "citationsMode"), agentSessionKey: key };
        const runtime = runtimeContext = own(params, "runtimeContext");
        targets = optionalTargets(params);
        direct = [own(params, "agentId"), ...(runtime === undefined ? [] : [own(runtime, "agentId")])];
        if (runtime !== undefined) for (const [field, expected] of [["sessionKey", key], ["sessionId", sessionId]] as const) {
          const value = own(runtime, field); if (value !== undefined && value !== expected) return unavailable();
        }
        signal = assemble ? undefined : own(params, "abortSignal") as AbortSignal | undefined;
        if (signal !== undefined && !(signal instanceof AbortSignal)) return unavailable();
        if (assemble) try { frozen = new ProjectionJsonBudget().copy(messages) as readonly unknown[]; } catch { /* Original raw input remains available. */ }
      } catch {
        if (assemble && Array.isArray(messages)) {
          diagnostic("OM_PROJECTION_WITHHELD");
          return Promise.resolve({ messages, estimatedTokens: projectionAssemblyEstimate(messages), promptAuthority: "assembled" });
        }
        return Promise.reject(new Error("OM_PROJECTION_UNAVAILABLE"));
      }
      let phase: ProjectionFailureSite = "ACTIVATION", firstFailure: string | undefined;
      const note: ProjectionFailureNote = (site, reason) => { firstFailure ??= projectionFailureCode(site, reason); };
      const completion = Promise.withResolvers<unknown>(), localEffects = Promise.withResolvers<void>();
      const call: Call = { key, sessionId, closed: false, localDone: localEffects.promise, close() { call.closed = true; call.access?.close(); } };
      local.add(call); calls.add(call);
      function current() {
        if (closed || stopped || call.closed || options.host.signal.aborted || signal?.aborted
          || (call.activation && revoked.has(identity(call.activation)))) return unavailable();
      }
      const abort = () => call.close(); signal?.addEventListener("abort", abort, { once: true });
      let fenceClass: ProjectionSdk["SessionTranscriptReadFenceError"] | undefined;
      async function loadProjectionSdk() {
        const path = "openclaw/plugin-sdk/context-engine-transcript-runtime";
        const sdk: ProjectionSdk = await (options.loadProjectionSdk ? options.loadProjectionSdk() : import(path));
        current(); fenceClass = sdk.SessionTranscriptReadFenceError; return sdk;
      }
      async function activation() {
        const sdk = await options.loadSdk(); current();
        const parsed = sdk.parseAgentSessionKey(key);
        if (!parsed || key !== `agent:${parsed.agentId}:${parsed.rest}` || !parsed.rest
          || !options.config.worker?.sourceAgentIds.includes(parsed.agentId)) return unavailable();
        let storePath: string | undefined;
        for (const value of direct) if (value !== undefined && value !== parsed.agentId) return unavailable();
        for (const target of targets) {
          if (target.threadId !== undefined) id(target.threadId);
          for (const [field, expected] of [["agentId", parsed.agentId], ["sessionKey", key], ["sessionId", sessionId]] as const)
            if (target[field] !== undefined && target[field] !== expected) return unavailable();
          if (target.storePath !== undefined) {
            const path = text(target.storePath, 4096);
            if (storePath !== undefined && path !== storePath) return unavailable(); storePath = path;
          }
        }
        call.activation = Object.freeze({ agentId: parsed.agentId, sessionKey: key, sessionId, ...(storePath === undefined ? {} : { storePath }) });
        current(); return call.activation;
      }
      async function attach(active: SessionActivation) {
        const attached = await createSessionAccess(active, { ...options, loadProjectionSdk, assertProjectionInvocationCurrent: current, noteProjectionFailure: note });
        if (attached.status === "attached") call.access = attached.binding;
        current(); return call.access;
      }
      // Retained serialized protected data, not a preallocation or JS heap guarantee.
      let retained = 0;
      const charges = new Map<object, number>();
      function charge(value: object) {
        const bytes = Buffer.byteLength(JSON.stringify(value));
        if ((retained += bytes) > 8 * 1024 * 1024) return unavailable(); charges.set(value, bytes);
      }
      function release(value: object) { retained -= charges.get(value) ?? 0; charges.delete(value); }
      async function selectedCatalog(access: SessionAccess, scopes: Awaited<ReturnType<SessionAccess["discoverScopes"]>>) {
        const catalog: Selected[] = []; let reusable: Selected | undefined, knownUnusable = false;
        for (const s of scopes) {
          phase = "SELECTION"; current(); const scope = access.forProjectionScope!(s), preparation = await scope.prepareSelectedProjection(); current();
          const item: Selected = { scope, preparation }; catalog.push(item);
          if (preparation.status === "unusable") knownUnusable = true;
          if (preparation.status !== "prepared") continue;
          charge(preparation);
          phase = "SOURCE"; const result = await scope.revalidateSelectedProjectionSource(preparation.memory); current();
          if (result.status !== "prepared") { knownUnusable = true; continue; }
          charge(result.bundle); item.source = result.bundle;
          if (reusable) return unavailable();
          reusable = item;
        }
        return { catalog, reusable, knownUnusable };
      }
      async function compact(access: SessionAccess): Promise<boolean> {
        // This selection format commits the legacy source graph. The common
        // Observer's accepted receipts do not make that graph a replacement for
        // its raw input. Common assembly recomputes owner context and fresh
        // correspondence; compaction still delegates without saving a selection.
        if (options.config.backfill.enabled) return false;
        phase = "CATALOG";
        const scopes = await access.discoverScopes(); current();
        const { catalog, reusable, knownUnusable } = await selectedCatalog(access, scopes);
        let candidate: { item: Selected; source: PreparedProjectionSource<ProtectedProjectionMemory> } | undefined;
        for (const item of catalog) {
          const memory = await item.scope.prepareProjectionMemory(); current();
          // An empty, successfully read examined range is known ineligibility.
          if (memory.state.checkpoint.start === memory.state.checkpoint.current) continue;
          charge(memory);
          let result = await item.scope.prepareProjectionSource(memory); current();
          if (result.status !== "prepared") { release(memory); continue; }
          let source = result.bundle; charge(source);
          const minimum = reusable && same(reusable.scope.scope, item.scope.scope) ? reusable.source!.source.selectedTurnCount : 0;
          const count = recentProjectionTurnCount(source.correspondence, options.config.context.recentTokens, minimum);
          if (!count) { release(source); release(memory); continue; }
          if (count !== source.source.selectedTurnCount) {
            const previous = source;
            result = await item.scope.prepareProjectionSource(memory, count); current();
            if (result.status !== "prepared") return unavailable();
            source = result.bundle; charge(source); release(previous);
          }
          const originals = source.correspondence.source.sourcePage.entries.map(e => e.message);
          phase = "CONTINUATION"; assertProjectionContinuation(originals, originals.slice(0, source.source.selectedPrefixMessageCount).map((_, i) => i));
          if (candidate) return unavailable();
          candidate = { item, source };
        }
        if (!candidate || (reusable && !same(reusable.scope.scope, candidate.item.scope.scope))) return false;
        const { item, source } = candidate;
        const compared = await options.binding.compareProjectionCost({ scope: item.scope.scope,
          next: { source: source.source, carrierText: projectionCarrier(source.memory.rendering.text) },
          baseline: reusable ? { kind: "reusable", scope: reusable.scope.scope,
            selection: { source: reusable.source!.source, carrierText: projectionCarrier((reusable.preparation as { memory: PreparedSelectedProjection }).memory.rendering.text) } }
            : { kind: "raw", reason: knownUnusable ? "known_unusable" : "absent" },
          originals: projectionContent(source.correspondence.source.sourcePage.entries.slice(0, source.source.selectedPrefixMessageCount).map(e => e.message)) });
        current();
        if (compared.status !== "projection_compared" || compared.result.decision !== "reduced") return false;
        const outcome = await item.scope.saveProjection(source, item.preparation);
        if (outcome.status !== "saved") diagnostic(`OM_PROJECTION_SAVE_${outcome.effect.toUpperCase()}`);
        current();
        if (outcome.status !== "saved") return false;
        const selected = await item.scope.prepareSelectedProjection(); current(); charge(selected);
        if (selected.status !== "prepared" || !same(selected.memory.selected.head, outcome.head)
          || selected.memory.selected.manifest.requestDigest !== outcome.requestDigest) return false;
        const fresh = await item.scope.revalidateSelectedProjectionSource(selected.memory); current();
        if (fresh.status !== "prepared" || !same(fresh.bundle.source, source.source)) return false;
        charge(fresh.bundle);
        const freshMessages = fresh.bundle.correspondence.source.sourcePage.entries.map(e => e.message);
        phase = "CONTINUATION"; assertProjectionContinuation(freshMessages, freshMessages.slice(0, fresh.bundle.source.selectedPrefixMessageCount).map((_, i) => i));
        // Exposure grants only inert data preparation. No provider submission here.
        phase = "EXPOSURE"; const carrier = await item.scope.exposeSelectedProjection(selected.memory, projectionCarrier); current();
        return carrier === projectionCarrier(source.memory.rendering.text);
      }
      async function assembleProjection(access: SessionAccess, addition?: string) {
        if (!frozen) return undefined;
        // A marker is only a reason to withhold another insertion, never authority
        // to expose memory or remove messages. Also covers a cloned second stage.
        if (options.config.backfill.enabled && JSON.stringify(frozen).includes("<om-context-v2>")) return undefined;
        phase = "CATALOG";
        const scopes = await access.discoverScopes(); current();
        // Mapping is part of eligibility for assembly, unlike compact's baseline.
        let eligible: { item: Selected; indices: readonly number[] } | undefined;
        for (const s of scopes) {
          phase = "SELECTION"; const scope = access.forProjectionScope!(s), preparation = await scope.prepareSelectedProjection(); current();
          if (preparation.status !== "prepared") continue;
          charge(preparation);
          phase = "SOURCE"; const source = await scope.revalidateSelectedProjectionSource(preparation.memory); current();
          if (source.status !== "prepared") { release(preparation); continue; }
          charge(source.bundle);
          phase = "MAPPING"; const mapped = mapProjectionAssembly({ correspondence: source.bundle.correspondence, assembly: frozen });
          if (mapped.status !== "ok") {
            if (mapped.code !== "SOURCE_MISMATCH") return unavailable();
            release(preparation); release(source.bundle); continue;
          }
          phase = "CONTINUATION"; assertProjectionContinuation(frozen, mapped.value.selectedIndices);
          if (eligible) return unavailable();
          eligible = { item: { scope, preparation }, indices: mapped.value.selectedIndices };
          release(source.bundle);
        }
        if (!eligible) {
          // Only the callback's actual input budget is evidence. Soft memory and
          // recent-raw targets, or a model context window, are not available room.
          if (!options.config.backfill.enabled || !Number.isSafeInteger(tokenBudget) || (tokenBudget as number) <= 0) return undefined;
          // Unsupported content (for example media) has no pinned input-cost
          // interpretation here. Preserve it raw rather than infer room for OM.
          projectionContent(frozen);
          let owner: PreparedOwnerContext | undefined;
          for (const s of scopes) {
            current();
            const scope = access.forProjectionScope!(s);
            if (!scope.prepareOwnerContext) return undefined;
            const prepared = await scope.prepareOwnerContext(); current();
            if (!prepared) continue;
            // Multiple source generations may attach the same common owner.
            // Different owner cuts or conflicting positive proofs are ambiguous.
            // A proofless attachment adds no removal authority: when available,
            // retain the proof-bearing attachment AND its own exposure guard.
            if (owner && (!same(owner.identity, prepared.identity)
              || (owner.correspondence && prepared.correspondence && !same(owner.correspondence, prepared.correspondence)))) return unavailable();
            if (!owner || prepared.correspondence) owner = prepared;
          }
          if (!owner) return undefined;
          const mapped = owner.correspondence ? mapProjectionAssembly({ correspondence: owner.correspondence, assembly: frozen }) : undefined;
          // Positive correspondence authorizes removal only. Known absence of an
          // eligible prefix keeps ALL raw input alongside the authorized carrier.
          // Ambiguous/invalid mapping remains a refusal, never an additive bypass.
          if (mapped?.status === "refused" && mapped.code !== "SOURCE_MISMATCH") return unavailable();
          // Apply the soft recent target only AFTER validating the complete
          // correspondence. Count exact whole source turns, then narrow the
          // already-proven indices. Never rebuild a smaller correspondence: its
          // selected IDs and message digests remain bound to the full proof.
          const olderTurns = mapped?.status === "ok"
            ? recentProjectionTurnCount(owner.correspondence!, options.config.context.recentTokens) : 0;
          const olderMessages = owner.correspondence?.reconciled.slice(0, olderTurns).reduce((n, turn) => n + turn.entries.length, 0) ?? 0;
          // The last callback message is always current input, even if captured.
          const selected = mapped?.status === "ok" && !mapped.value.selectedIndices.includes(frozen.length - 1)
            ? mapped.value.selectedIndices.slice(0, olderMessages) : [];
          const indices = selected.length ? selected : undefined;
          assertProjectionContinuation(frozen, indices ?? []);
          phase = "EXPOSURE";
          const result = await owner.expose(text => {
            current();
            const messages = indices ? projectionMessageSnapshot(frozen!, indices, text) : additiveProjectionMessageSnapshot(frozen!, text);
            if (projectionAssemblyEstimate(messages, addition) > (tokenBudget as number)) return unavailable();
            return { messages };
          });
          current(); return result;
        }
        const { item, indices } = eligible;
        phase = "EXPOSURE"; const result = await item.scope.exposeSelectedProjection((item.preparation as { memory: PreparedSelectedProjection }).memory, text => {
          current(); return { messages: projectionMessageSnapshot(frozen!, indices, text) };
        });
        current(); return result;
      }
      async function fallbackAuthority() {
        current();
        if (!call.activation) return unavailable();
        const env = createSourceEnvironment({ ...options, assertLive: current });
        const cfg = env.configured(), active = call.activation;
        const storePath = env.configuredStore(cfg, active.agentId);
        // Exact configured locators may be logical aliases on SQLite hosts.
        // Every distinct caller path still needs physical inventory association.
        if (active.storePath !== undefined && active.storePath !== storePath) {
          const sdk = await options.loadSdk(); current();
          await env.associated(sdk, active.agentId, storePath, active.storePath); current(); env.configured();
        }
        const latest = await options.host.getSessionEntryAsync({ agentId: active.agentId, sessionKey: key, storePath, readConsistency: "latest" });
        current();
        if (env.configuredStore(env.configured(), active.agentId) !== storePath || own(latest, "sessionId") !== sessionId) return unavailable();
      }
      const operation = (async () => {
        let result: any, projected = false, addition: string | undefined;
        current();
        // Worker callbacks bypass source/guidance entirely. Native errors are not local preparation failures.
        if (key.startsWith(`agent:${options.config.worker!.agentId}:`)) {
          if (assemble) return { messages, estimatedTokens: projectionAssemblyEstimate(messages), promptAuthority: "assembled" };
          const sdk = await options.loadSdk(); current();
          localEffects.resolve();
          return await sdk.delegateCompactionToRuntime(params);
        }
        try {
          const active = await activation(); current();
          if (assemble) {
            try {
              const sdk = await (options.loadMemoryPromptSdk ?? publicMemoryPrompt)(); current();
              if (typeof sdk.buildMemorySystemPromptAddition !== "function") throw new Error();
              addition = sdk.buildMemorySystemPromptAddition(context); current();
              if (addition !== undefined) addition = text(addition, 1024 * 1024, false);
            } catch { diagnostic("OM_NATIVE_GUIDANCE_UNAVAILABLE"); return raw(); }
          }
          phase = "ATTACH"; const access = await attach(active);
          if (access) {
            if (assemble) result = await assembleProjection(access, addition);
            else projected = await compact(access);
          }
        } catch (error) {
          if (fenceClass && error instanceof fenceClass) throw error;
          noteProjection(note, phase);
          diagnostic("OM_PROJECTION_WITHHELD");
          diagnostic(firstFailure!);
        } finally {
          // Join already-issued local effects before native fallback or output.
          if (call.access) await call.access.dispose();
        }
        current();
        if (assemble) {
          if (!result) return raw();
          return { messages: result.messages, ...(addition === undefined ? {} : { systemPromptAddition: addition }),
            estimatedTokens: projectionAssemblyEstimate(result.messages, addition), promptAuthority: "assembled" };
        }
        if (projected) return { ok: true, compacted: true };
        await fallbackAuthority(); current();
        const sdk = await options.loadSdk(); current();
        // Forward the ORIGINAL object, never a reconstructed parameter subset.
        // A changed identity/abort object cannot borrow this callback's snapshot.
        if (own(params, "sessionKey") !== key || own(params, "sessionId") !== sessionId || own(params, "abortSignal") !== signal
          || own(params, "agentId") !== direct[0] || own(params, "runtimeContext") !== runtimeContext) return unavailable();
        const liveTargets = optionalTargets(params);
        if (liveTargets.length !== targets.length || liveTargets.some((target, i) => Object.keys(target).length !== Object.keys(targets[i]).length
          || Object.keys(target).some(k => target[k] !== targets[i][k]))) return unavailable();
        const runtime = own(params, "runtimeContext");
        if (runtime !== undefined) for (const [field, expected] of [["agentId", direct[1]], ["sessionKey", key], ["sessionId", sessionId]] as const) {
          const value = own(runtime, field);
          if (field === "agentId" ? value !== expected : value !== undefined && value !== expected) return unavailable();
        }
        // Local disposal AND final authority/SDK checks have settled. The host
        // owns native inference, while this call stays tracked for late revocation.
        localEffects.resolve();
        return await sdk.delegateCompactionToRuntime(params);
        function raw() { return { messages, estimatedTokens: projectionAssemblyEstimate(messages, addition),
          ...(addition === undefined ? {} : { systemPromptAddition: addition }), promptAuthority: "assembled" }; }
      })();
      // Nondelegating terminals settle only after all issued local work. Both
      // native fulfillment and rejection remain subject to callback currency.
      const delivered = operation.then(value => { localEffects.resolve(); current(); return value; },
        error => { localEffects.resolve(); current(); throw error; });
      void delivered.then(completion.resolve, completion.reject);
      void completion.promise.then(finished, finished);
      function finished() { signal?.removeEventListener("abort", abort); local.delete(call); calls.delete(call); }
      return completion.promise;
    }
    return Object.freeze({ assemble: (params: unknown) => run(params, true), compact: (params: unknown) => run(params, false),
      async dispose() { engine.close(); await Promise.allSettled([...local].map(c => c.localDone)); engines.delete(engine); } });
  }
  return Object.freeze({ createEngine, stop,
    async dispose() { stop(); await closeWhere(() => true); options.host.signal.removeEventListener("abort", stop); },
    invalidate(active: SessionActivation) { revoked.add(identity(active)); return closeWhere(c => c.key === active.sessionKey && c.sessionId === active.sessionId); },
    invalidateKey(key: string) { return closeWhere(c => c.key === key); },
  });
}
