import { id, text } from "@efpiva/observational-memory/admission-wire";
import type { OmConfig } from "../config.ts";
import { optionalTargets, own } from "./capture-data.ts";
import type { SessionActivation } from "./session-access.ts";

/** Turn-start context is identity only, not bootstrap targets or conversation data.
 * Canonical/current/store and policy checks remain in SessionAccess. */
export function turnStartActivation(context: unknown, worker: NonNullable<OmConfig["worker"]>): Readonly<SessionActivation> | undefined {
  if (context === undefined || context === null) return undefined;
  if (own(context, "trigger") === "memory") return undefined;
  const agent = own(context, "agentId");
  if (agent === undefined) return undefined;
  const agentId = id(agent);
  if (agentId === worker.agentId || !worker.sourceAgentIds.includes(agentId)) return undefined;
  const key = own(context, "sessionKey");
  if (key === undefined) return undefined;
  const sessionKey = id(key);
  if (sessionKey.startsWith(`agent:${worker.agentId}:`)) return undefined;
  const session = own(context, "sessionId");
  if (session === undefined) return undefined;
  const sessionId = id(session), path = own(context, "storePath");
  return Object.freeze({ agentId, sessionKey, sessionId,
    ...(path === undefined ? {} : { storePath: text(path, 4096) }) });
}

/** Snapshot operational identity only. SessionAccess still verifies canonical key,
 * configured store association and current host identity before any archive read. */
export function sourceActivation(params: unknown, worker: NonNullable<OmConfig["worker"]>): Readonly<SessionActivation> | undefined {
  const sessionKey = id(own(params, "sessionKey"));
  // Dedicated helper sessions must never enter source recovery or lookup.
  if (sessionKey.startsWith(`agent:${worker.agentId}:`)) return undefined;
  const sessionId = id(own(params, "sessionId")), targets = optionalTargets(params, "bootstrap");
  const agentIds = targets.filter(t => t.agentId !== undefined).map(t => id(t.agentId));
  if (!agentIds.length) return undefined; // No factory/default-main or session-key inference.
  const agentId = agentIds[0];
  if (!worker.sourceAgentIds.includes(agentId) || agentIds.some(value => value !== agentId)) throw new Error("OM_SOURCE_ACTIVATION_REFUSED");
  let storePath: string | undefined;
  for (const target of targets) {
    if ((target.sessionId !== undefined && id(target.sessionId) !== sessionId)
      || (target.sessionKey !== undefined && id(target.sessionKey) !== sessionKey)) throw new Error("OM_SOURCE_ACTIVATION_REFUSED");
    if (target.storePath !== undefined) {
      const path = text(target.storePath, 4096);
      if (storePath !== undefined && storePath !== path) throw new Error("OM_SOURCE_ACTIVATION_REFUSED");
      storePath = path;
    }
  }
  return Object.freeze({ agentId, sessionId, sessionKey, ...(storePath === undefined ? {} : { storePath }) });
}
