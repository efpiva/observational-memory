// Pure synthetic native candidates and initial-input reports. No host or dispatch.
import assert from "node:assert/strict";
import { fileURLToPath } from "node:url";
import { createHash } from "node:crypto";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { PolicyScope } from "@efpiva/observational-memory/policy/types";
import { ownerComparisonFixture } from "../../core/src/owner-maintenance-test-fixture.ts";
import { coreOwnerHeader } from "../../core/src/installed-stage-wire.ts";
import { coreRecordPayload } from "../../core/src/memory-record-wire.ts";
import { historicalCoreJson } from "../../core/src/historical-store-wire.ts";
import { coreOwnerPositioned, ownerHash } from "../../core/src/owner-memory-wire.ts";
import { correlatePreparedInput, observePreparedInput } from "./worker-input.ts";
import { clean } from "./stage-worker-test-fixture.ts";
import type { NativeStageParams, NativeStageTool } from "./workers.ts";

export const native = loadNativeBinding(fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url)));
export const worker = { agentId: "dedicated-maintenance-worker", provider: "synthetic", model: "synthetic" };
export async function candidate(kind: "observation" | "reflection") {
  const f = structuredClone(ownerComparisonFixture(false, 3)), b = f.bodies[0], p = f.snapshot.active[0];
  // Reuse the canonical mixed-origin fixture; one immutable original is a reflection.
  const reflection = { ...b, header: { ...b.header, kind: "reflection" as const, lineage: [{ kind: "memory" as const, id: "parent", recordKind: "observation" as const, createdRevision: "1", appendOrdinal: "0" }] },
    record: { ...b.record, derivation: { kind: "reflection" as const, observationIds: ["parent"] } } };
  reflection.header.payloadDigest = `om-record-payload-v1-sha256:${createHash("sha256").update("om-record-payload-v1\0").update(coreRecordPayload(reflection.record)).digest("hex")}`;
  reflection.header.integrityDigest = "";
  reflection.header.integrityDigest = createHash("sha256").update("om-owner-record-integrity-v1\0").update(historicalCoreJson(coreOwnerHeader(reflection.header))).digest("hex");
  const positioned = { ...p, header: reflection.header, origin: "reflector" as const, positionDigest: "" };
  positioned.positionDigest = ownerHash("om-owner-position-v1", coreOwnerPositioned(positioned));
  const r = await native.prepareInstalledMaintenanceCandidate({ stage: "installed_maintenance", snapshot: { ...f.snapshot, active: [positioned, ...f.snapshot.active.slice(1)] },
    bodies: [reflection, ...f.bodies.slice(1)], recordKind: kind, classificationMode: "not_configured", pressureTokens: "100", targetTokens: "50",
    maxCandidates: 1, maxCandidateTextBytes: 65536, maxOrientationRecords: 64, maxOrientationTextBytes: 65536, maxOutputBytes: 2 * 1024 * 1024 });
  assert.equal(r.status, "candidate", JSON.stringify(r)); if (r.status !== "candidate") assert.fail();
  const scope: PolicyScope = { ...r.recorderRequest.binding.identity.owner, nativeGeneration: "verified-source-generation" };
  return { c: r, scope };
}
export function preparedFixture(c: Parameters<typeof observePreparedInput>[1]) {
  const identity = { agentId: worker.agentId, runId: "synthetic-run", sessionId: "synthetic-session", sessionKey: "synthetic-worker-key", workspaceDir: "/synthetic/no-io" };
  const tools = c.tools.map(t => ({ name: t.name, description: t.description, parameters: t.inputSchema }));
  const event = { runId: identity.runId, sessionId: identity.sessionId, provider: worker.provider, model: worker.model,
    systemPrompt: c.systemPrompt, prompt: c.body, historyMessages: [], imagesCount: 0, tools };
  const observed = observePreparedInput(event, c, worker);
  const report = clean({ ...identity, provider: worker.provider, model: worker.model, prompt: c.body } as NativeStageParams, event, tools as NativeStageTool[]);
  report.meta.agentMeta.assistantTurns = 1;
  return { identity, event, observed, report, receipt: correlatePreparedInput(observed, report, c, identity) };
}
