import { randomUUID } from "node:crypto";
import { id, plainData, text } from "@efpiva/observational-memory/admission-wire";
import { createSessionAccess } from "./host/session-access.ts";
import type { SessionAccess, SessionAccessOptions, SessionActivation } from "./host/session-access.ts";
import { readRecallPage, recallToolResult, startRecall } from "./recall-reader.ts";
import type { RecallState } from "./recall-reader.ts";

const refused = (): never => { throw new Error("om_recall_refused"); };
const parameters = Object.freeze({ type: "object", additionalProperties: false, required: ["id"], properties: {
  id: { type: "string", minLength: 1, maxLength: 1024 }, cursor: { type: "string", minLength: 1, maxLength: 128 },
} });
function prepareArguments(input: unknown): { id: string; cursor?: string } {
  try {
    const args = plainData(input, ["id", "cursor"], ["cursor"]);
    return { id: id(args.id), ...(args.cursor === undefined ? {} : { cursor: text(args.cursor, 128) }) };
  } catch { return refused(); }
}
function feedback(status: "missing" | "ambiguous" | "unavailable") {
  return { content: [{ type: "text" as const, text: JSON.stringify({ status, complete: false }) }], details: { status, complete: false } };
}
/** Optional actor tool, separate from the dedicated stage worker's V1 factory. */
export function createActorRecall(options: SessionAccessOptions) {
  let stopped = false;
  type Owner = {
    readonly activation: Readonly<SessionActivation>; readonly cursors: Map<string, RecallState>;
    readonly reads: Set<SessionAccess>; readonly pending: Set<Promise<unknown>>;
    closed: boolean; assertInvocationCurrent(): void; close(): void;
  };
  const owners = new Set<Owner>(), revoked = new Set<string>();
  const identityKey = (activation: SessionActivation) => JSON.stringify([activation.agentId, activation.sessionKey, activation.sessionId]);
  function closeWhere(predicate: (owner: Owner) => boolean): Promise<void> {
    const matches = [...owners].filter(predicate);
    // Fence every affected output and cursor synchronously, before joining effects.
    for (const owner of matches) owner.close();
    return Promise.allSettled(matches.flatMap(owner => [...owner.pending])).then(() => {});
  }
  function stop() { stopped = true; void closeWhere(() => true); }
  options.host.signal.addEventListener("abort", stop, { once: true });
  async function dispose() { stop(); await closeWhere(() => true); options.host.signal.removeEventListener("abort", stop); }
  function create(context: unknown) {
    // Native invocation guards expire at turn completion. Reap expired executable
    // owners on subsequent factory activity, without a timer or detached worker.
    for (const owner of owners) {
      try { owner.assertInvocationCurrent(); } catch { owner.close(); }
    }
    let activation: Readonly<SessionActivation>, nativeCurrent: () => void, assertCompleteResult: (value: string) => void;
    try {
      if (!context || (typeof context !== "object" && typeof context !== "function")) return null;
      // Native context is trusted and may be a facade. Snapshot only documented
      // properties and bind capabilities to their actual host receiver.
      const ctx = context as { agentId?: unknown; sessionKey?: unknown; sessionId?: unknown; assertInvocationCurrent?: unknown; assertCompleteResult?: unknown };
      const agentId = id(ctx.agentId), sessionKey = id(ctx.sessionKey), sessionId = id(ctx.sessionId), guard = ctx.assertInvocationCurrent, completeGuard = ctx.assertCompleteResult;
      if (typeof guard !== "function" || typeof completeGuard !== "function" || !options.config.worker?.sourceAgentIds.includes(agentId) || agentId === options.config.worker.agentId) return null;
      if (!sessionKey.startsWith(`agent:${agentId}:`) || sessionKey === `agent:${agentId}:`) return null;
      activation = Object.freeze({ agentId, sessionKey, sessionId }); nativeCurrent = guard.bind(context);
      assertCompleteResult = completeGuard.bind(context);
      if (stopped || options.host.signal.aborted || revoked.has(identityKey(activation))) return null;
      nativeCurrent();
    } catch { return null; }
    const owner: Owner = { activation, cursors: new Map(), reads: new Set(), pending: new Set(), closed: false, assertInvocationCurrent: nativeCurrent,
      close() {
        owner.closed = true; owner.cursors.clear(); for (const read of owner.reads) read.close();
        if (!owner.pending.size) owners.delete(owner);
      } };
    function current() {
      if (stopped || owner.closed || revoked.has(identityKey(activation)) || options.host.signal.aborted || [...owner.reads].some(read => read.signal.aborted)) { owner.close(); return refused(); }
      try { nativeCurrent(); } catch { owner.close(); return refused(); }
    }
    // Idle descriptors still carry executable authority and must remain visible
    // to cleanup until explicitly closed or their native invocation expires.
    owners.add(owner);
    return [{ name: "om_recall", label: "Recall session memory", description: "Read exact observational memory and its accepted or retained historical evidence from this session by ID. Follow returned cursors within this invocation. Missing or incomplete evidence is explicit.", parameters,
      prepareArguments,
      execute(_callId: string, input: unknown, signal?: AbortSignal) {
        let args: ReturnType<typeof prepareArguments>, state: RecallState | undefined;
        try {
          current(); args = prepareArguments(input);
          if (signal?.aborted) { owner.close(); return Promise.reject(new Error("om_recall_refused")); }
          if (owner.pending.size >= 4) return Promise.reject(new Error("om_recall_refused"));
          if (args.cursor !== undefined) {
            state = owner.cursors.get(args.cursor);
            // Single-use even on wrong-root, cancellation or subsequent failure.
            owner.cursors.delete(args.cursor);
            if (!state || state.rootId !== args.id) return Promise.reject(new Error("om_recall_refused"));
          }
        } catch { return Promise.reject(new Error("om_recall_refused")); }
        const abort = () => owner.close(); signal?.addEventListener("abort", abort, { once: true });
        const operation = (async () => {
          let access: SessionAccess | undefined;
          try {
            current();
            const attachment = await createSessionAccess(activation, { ...options, assertActorInvocationCurrent: current });
            if (attachment.status !== "attached") { current(); return feedback("missing"); }
            access = attachment.binding; owner.reads.add(access); current();
            if (!state) {
              const start = await startRecall(access, args.id, current); current();
              if (start.status !== "found") return feedback(start.status);
              state = start.state;
            } else {
              const scopes = await access.discoverScopes(); current();
              if (!scopes.some(scope => JSON.stringify(scope) === JSON.stringify(state!.scope))) return refused();
            }
            const cursor = randomUUID();
            const page = await readRecallPage(access, state, cursor, current, undefined, page => {
              current();
              try { assertCompleteResult(JSON.stringify(page)); }
              catch { current(); return false; }
              current(); return true;
            }); current();
            if (page.cursor) {
              // Eviction closes only pagination, not a read or a storage scope.
              if (owner.cursors.size >= 4) owner.cursors.delete(owner.cursors.keys().next().value!);
              owner.cursors.set(cursor, state);
            }
            return recallToolResult(page);
          } catch { return refused(); }
          finally {
            if (access) { await access.dispose(); owner.reads.delete(access); }
            signal?.removeEventListener("abort", abort);
          }
        })();
        // Cleanup is part of the issued read. Check currency again after disposal
        // awaits, immediately before native delivery of this tool's result.
        const delivered = operation.then(result => {
          if (signal?.aborted) owner.close(); current();
          try { assertCompleteResult(result.content[0].text); } catch { current(); return refused(); }
          current(); return result;
        }, () => refused());
        owner.pending.add(delivered);
        void delivered.then(() => finished(), () => finished());
        function finished() { owner.pending.delete(delivered); if (owner.closed && !owner.pending.size) owners.delete(owner); }
        return delivered;
      },
    }];
  }
  return Object.freeze({ toolFactory: Object.freeze({ contextVersion: 2 as const, create }),
    toolOptions: Object.freeze({ optional: true, names: Object.freeze(["om_recall"]) }), stop, dispose,
    invalidate(activation: SessionActivation) {
      // Close exact-identity admission before the owner snapshot or any await.
      // Failed retirement cannot restore authority within this manager lifetime.
      revoked.add(identityKey(activation));
      return closeWhere(owner => identityKey(owner.activation) === identityKey(activation));
    },
    invalidateKey(key: string) { return closeWhere(owner => owner.activation.sessionKey === key); },
  });
}
