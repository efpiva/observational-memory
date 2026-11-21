import { id, plainData } from "@efpiva/observational-memory/admission-wire";
import { createSessionAccess } from "./host/session-access.ts";
import type { SessionAccess, SessionAccessOptions, SessionActivation } from "./host/session-access.ts";
import { createSourceEnvironment } from "./host/source-environment.ts";
import type { Inspection } from "@efpiva/observational-memory/inspection-wire";
import type { MemoryService } from "./service.ts";
import type { TelemetryStatus } from "./telemetry.ts";

interface Request {
  params: unknown; sessionAccessAuthority?: unknown; signal?: AbortSignal; client?: unknown;
  respond(ok: boolean, payload?: unknown, error?: { code: string; message: string }): void;
}
const refused = (): never => { throw new Error("OM_INSPECTION_REFUSED"); };
const key = (a: SessionActivation) => JSON.stringify([a.agentId, a.sessionKey, a.sessionId]);
/** Request-owned RPC reads only. No retained descriptors, work queue or model tool. */
export function createInspectionController(options: SessionAccessOptions & {
  serviceStatus(): ReturnType<MemoryService["status"]>; telemetryStatus(): TelemetryStatus;
}) {
  type Owner = { activation: Readonly<SessionActivation>; controller: AbortController; access?: SessionAccess; pending?: Promise<void> };
  const active = new Set<Owner>(), revoked = new Set<string>();
  const coverage = Object.freeze({ historicalBackfill: "not_implemented", fragments: "not_implemented", indexReadiness: "not_assessed",
    source: "delivered-messages-json-v1", ordering: "source-end-creation-v1" });
  let stopped = false;
  function close(owner: Owner) { owner.controller.abort(); owner.access?.close(); }
  function closeWhere(predicate: (o: Owner) => boolean): Promise<void> {
    const owners = [...active].filter(predicate);
    for (const owner of owners) close(owner);
    return Promise.allSettled(owners.flatMap(o => o.pending ? [o.pending] : [])).then(() => {});
  }
  function stop() { stopped = true; void closeWhere(() => true); }
  options.host.signal.addEventListener("abort", stop, { once: true });
  function handler(inspect: boolean) {
    return (request: Request): Promise<void> => {
      let owner: Owner, assertNative: () => void;
      // Capture the public trusted client facade, never a caller-supplied params field.
      // Its initial scope metadata is necessary but not sufficient: native currentness
      // also rechecks the captured original scopes against current host role policy.
      const client = request.client as { connect?: { scopes?: unknown } } | undefined;
      function admin() {
        const scopes = client?.connect?.scopes;
        if (!Array.isArray(scopes) || [...scopes].some(scope => typeof scope !== "string") || !scopes.includes("operator.admin")) return refused();
      }
      try {
        admin();
        const p = plainData(request.params, ["sessionKey", "agentId"], ["agentId"]);
        const sessionKey = id(p.sessionKey), suppliedAgent = p.agentId === undefined ? undefined : id(p.agentId);
        // Native host authority is a capability facade, not untrusted parameter JSON.
        const authority = request.sessionAccessAuthority as { target?: { agentId?: unknown; sessionKey?: unknown; sessionId?: unknown }; sandboxRequired?: unknown; assertCurrent?: unknown } | undefined;
        if (!authority || authority.sandboxRequired !== false || typeof authority.assertCurrent !== "function" || !authority.target) return refused();
        const activation = Object.freeze({ agentId: id(authority.target.agentId), sessionKey: id(authority.target.sessionKey), sessionId: id(authority.target.sessionId) });
        if (sessionKey !== activation.sessionKey || (suppliedAgent !== undefined && suppliedAgent !== activation.agentId)
          || !options.config.worker?.sourceAgentIds.includes(activation.agentId) || activation.agentId === options.config.worker.agentId
          || !sessionKey.startsWith(`agent:${activation.agentId}:`) || sessionKey === `agent:${activation.agentId}:`
          || stopped || options.host.signal.aborted || revoked.has(key(activation))
          || (request.signal !== undefined && !(request.signal instanceof AbortSignal)) || request.signal?.aborted) return refused();
        assertNative = authority.assertCurrent.bind(authority); assertNative();
        owner = { activation, controller: new AbortController() };
        active.add(owner); // Exact target is visible to cleanup before the first await.
      } catch {
        request.respond(false, undefined, { code: "INVALID_REQUEST", message: "Observational memory inspection refused" });
        return Promise.resolve();
      }
      const abort = () => close(owner);
      request.signal?.addEventListener("abort", abort, { once: true });
      function current() {
        if (stopped || options.host.signal.aborted || request.signal?.aborted || owner.controller.signal.aborted || revoked.has(key(owner.activation))) return refused();
        admin(); assertNative();
      }
      const env = createSourceEnvironment({ ...options, assertLive: current });
      const operation = (async () => {
        let payload: unknown;
        try {
          current(); env.configured();
          const local = Object.freeze({ version: 1 as const, telemetry: options.telemetryStatus(), service: options.serviceStatus() });
          if (!inspect) payload = Object.freeze({ version: 1, status: "ok", local });
          else {
            const attached = await createSessionAccess(owner.activation, { ...options, host: { ...options.host,
              signal: AbortSignal.any([options.host.signal, owner.controller.signal, ...(request.signal ? [request.signal] : [])]) }, assertActorInvocationCurrent: current });
            current(); env.configured();
            if (attached.status === "no_existing_memory") payload = Object.freeze({ version: 1, status: "no_existing_memory", local, coverage });
            else {
              owner.access = attached.binding; current();
              const scopes = await owner.access.discoverScopes(); current();
              const catalog: Inspection[] = [];
              for (const scope of scopes) {
                current(); const snapshot = await owner.access.forInspectionScope(scope).readInspection(); current();
                catalog.push(snapshot);
                if (Buffer.byteLength(JSON.stringify(catalog)) > 1024 * 1024) return refused();
              }
              const finalScopes = await owner.access.discoverScopes(); current();
              if (JSON.stringify(scopes) !== JSON.stringify(finalScopes)) return refused();
              payload = Object.freeze({ version: 1, status: scopes.length ? "ok" : "no_existing_memory", local,
                catalog: Object.freeze(catalog), coverage });
            }
          }
          await owner.access?.dispose(); current(); env.configured();
          if (Buffer.byteLength(JSON.stringify(payload)) > 1024 * 1024) return refused();
          current(); request.respond(true, payload);
        } catch {
          // Failure contains no partial catalog, arbitrary exception or protected content.
          request.respond(false, undefined, { code: "UNAVAILABLE", message: "Observational memory inspection unavailable" });
        } finally {
          close(owner); await owner.access?.dispose(); active.delete(owner);
          request.signal?.removeEventListener("abort", abort);
        }
      })();
      owner.pending = operation;
      return operation;
    };
  }
  return Object.freeze({ status: handler(false), inspect: handler(true), stop,
    async dispose() { stop(); await closeWhere(() => true); options.host.signal.removeEventListener("abort", stop); },
    invalidate(activation: SessionActivation) { revoked.add(key(activation)); return closeWhere(o => key(o.activation) === key(activation)); },
    invalidateKey(sessionKey: string) { return closeWhere(o => o.activation.sessionKey === sessionKey); },
  });
}
