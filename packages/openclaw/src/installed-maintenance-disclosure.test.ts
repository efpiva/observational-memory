// Pure synthetic candidates, in-memory policy spies and retrospective reports.
// No storage, host, provider, dispatch, dynamic tool result or model invocation.
import assert from "node:assert/strict";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { createHash } from "node:crypto";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { PolicyHost, PolicyFactory, PolicyScope } from "@efpiva/observational-memory/policy/types";
import { ownerComparisonFixture } from "../../core/src/owner-maintenance-test-fixture.ts";
import { coreOwnerHeader } from "../../core/src/installed-stage-wire.ts";
import { coreRecordPayload } from "../../core/src/memory-record-wire.ts";
import { historicalCoreJson } from "../../core/src/historical-store-wire.ts";
import { coreOwnerPositioned, ownerHash } from "../../core/src/owner-memory-wire.ts";
import { maintenanceDisclosureRequest } from "./policy/installed-maintenance-binding.ts";
import { createPolicyBoundary } from "./policy/boundary.ts";
import { standalonePolicyFactory } from "./policy/standalone.ts";
import { candidateManifestHash, canonical, correlatePreparedInput, inputHash, observePreparedInput } from "./worker-input.ts";
import { createResponsesEvidence, verifyResponsesReceipt } from "./responses-evidence.ts";
import { clean } from "./stage-worker-test-fixture.ts";
import type { NativeStageParams, NativeStageTool } from "./workers.ts";

const native = loadNativeBinding(fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url)));
const worker = { agentId: "dedicated-maintenance-worker", provider: "synthetic", model: "synthetic" };
async function candidate(kind: "observation" | "reflection") {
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
function boundary(scope: PolicyScope, expected: unknown, hostOptions: Partial<PolicyHost> = {}, factory: PolicyFactory = standalonePolicyFactory) {
  const host: PolicyHost = { apiVersion: 3, installedMaintenanceDisclosureVersion: 1,
    resolvePolicyContext: () => ({ scope, policyRevision: "synthetic", classificationMode: "not_configured", trustedCaller: "observational-memory" }),
    authorizeAccess: binding => ({ status: canonical(binding.request) === canonical(expected) ? "allowed" : "denied" }),
    attachExposure: () => ({ status: "denied" }), resolveStorage: () => ({ status: "denied" }), subscribeInvalidation: () => () => {}, ...hostOptions };
  const made = createPolicyBoundary(scope, host, factory); if (made.status !== "allowed") assert.fail(JSON.stringify(made)); return made.value;
}

test("initial maintenance disclosure: real API34 candidates bind exact bytes, identity, ordered roles and dedicated route", async () => {
  assert.equal(native.getBindingInfo().apiVersion, 34);
  for (const kind of ["observation", "reflection"] as const) {
    const { c, scope } = await candidate(kind);
    try {
      const request = maintenanceDisclosureRequest(c, scope, worker), b = boundary(scope, request); let effects = 0;
      try {
        assert.equal((await b.guard(request, () => { effects++; })).status, "allowed");
        assert.deepEqual(request.disclosure.inventory, c.inputInventory);
        assert.equal(request.disclosure.inventoryDigest, candidateManifestHash(c));
        assert.equal(request.manifest.length, 1); assert.equal(request.manifest[0].scope.nativeGeneration, "verified-source-generation");
        assert.ok(c.body.includes("9007199254740993"));
        assert.equal(JSON.stringify(request).includes(c.body), false); assert.equal("recorder" in request.disclosure, false);
        for (const mutate of [
          (r: any) => { r.disclosure.stage = kind === "observation" ? "reflection_maintenance" : "observation_maintenance"; },
          (r: any) => { r.disclosure.promptVersion = "om-observer-v5"; },
          (r: any) => { r.disclosure.identity.owner.sessionId = "foreign"; },
          (r: any) => { r.disclosure.identity.owner.nativeGeneration = "fabricated"; },
          (r: any) => { r.disclosure.identity.snapshotDigest = "0".repeat(64); },
          (r: any) => { r.disclosure.identity.cut = "01"; },
          (r: any) => { r.disclosure.identity.viewVersion = "9223372036854775808"; },
          (r: any) => { r.disclosure.inventory.reverse(); },
          (r: any) => { r.disclosure.inventory[1].citable = true; },
          (r: any) => { r.disclosure.inventory[1].positionDigest = "0".repeat(64); },
          (r: any) => { r.manifest[0].scope.nativeGeneration = "other"; },
          (r: any) => { r.manifest[0].scope.extra = true; },
          (r: any) => { r.manifest[0].kind = "observation"; },
          (r: any) => { r.disclosure.inventoryDigest = "0".repeat(64); },
          (r: any) => { r.disclosure.candidateDigest = "bad"; },
          (r: any) => { r.disclosure.worker.agentId = "other-worker"; },
          (r: any) => { r.disclosure.worker.provider = "other"; },
          (r: any) => { r.disclosure.worker.model = "other"; },
          (r: any) => { r.disclosure.worker.api = "openai-completions"; },
          (r: any) => { r.disclosure.toolResult = "not initial input"; },
          (r: any) => { r.disclosure.body = c.body; },
          (r: any) => { r.disclosure.recorder = {}; },
          (r: any) => { delete r.disclosure.identity; },
        ]) {
          const changed = structuredClone(request); mutate(changed);
          assert.notEqual((await b.guard(changed, () => { effects++; })).status, "allowed");
        }
        for (const action of ["model_request", "record_access", "owner_record_read", "installed_reflector_disclosure", "installed_observer_disclosure"])
          assert.notEqual((await b.guard({ ...request, action } as any, () => { effects++; })).status, "allowed");
        assert.equal(effects, 1);
        for (const patch of [{ body: c.body.replace("9007199254740993", "9007199254740992") }, { systemPrompt: c.systemPrompt + " " },
          { tools: [...c.tools].reverse() }, { requestBytes: c.requestBytes + 1 }, { recorderRequest: { ...c.recorderRequest, references: [] } }]) {
          const changed = maintenanceDisclosureRequest({ ...c, ...patch }, scope, worker);
          assert.notEqual(changed.disclosure.candidateDigest, request.disclosure.candidateDigest);
          assert.notEqual((await b.guard(changed, () => { effects++; })).status, "allowed");
        }
        assert.throws(() => maintenanceDisclosureRequest(c, { ...scope, nativeGeneration: undefined }, worker));
        assert.throws(() => maintenanceDisclosureRequest(c, scope, { ...worker, agentId: scope.agentId }));
      } finally { b.dispose(); }
    } finally { c.recorder.abandon(); }
  }
});

test("initial maintenance disclosure: bilateral opt-in and independent exact host approval, never generic approval", async () => {
  const { c, scope } = await candidate("observation"), request = maintenanceDisclosureRequest(c, scope, worker);
  const old = standalonePolicyFactory.create();
  const { installedMaintenanceDisclosureVersion: _version, ...legacy } = old;
  const oldFactory: PolicyFactory = { apiVersion: 3, create: () => legacy };
  let effects = 0;
  try {
    for (const [options, factory] of [
      [{ installedMaintenanceDisclosureVersion: undefined }, standalonePolicyFactory], [{}, oldFactory],
      [{ installedMaintenanceDisclosureVersion: undefined }, oldFactory],
      [{ authorizeAccess: () => ({ status: "denied" }) }, standalonePolicyFactory],
      [{ resolvePolicyContext: () => ({ scope, policyRevision: "synthetic", classificationMode: "required", trustedCaller: "observational-memory" }) }, standalonePolicyFactory],
      [{ resolvePolicyContext: () => ({ scope, policyRevision: "synthetic", classificationMode: "not_configured", trustedCaller: "other" }) }, standalonePolicyFactory],
    ] as const) {
      const b = boundary(scope, request, options, factory);
      try { assert.notEqual((await b.guard(request, () => { effects++; })).status, "allowed"); } finally { b.dispose(); }
    }
    assert.equal(effects, 0);
  } finally { c.recorder.abandon(); }
});

function preparedFixture(c: Parameters<typeof observePreparedInput>[1]) {
  const identity = { agentId: worker.agentId, runId: "synthetic-run", sessionId: "synthetic-session", sessionKey: "synthetic-worker-key", workspaceDir: "/synthetic/no-io" };
  const tools = c.tools.map(t => ({ name: t.name, description: t.description, parameters: t.inputSchema }));
  const event = { runId: identity.runId, sessionId: identity.sessionId, provider: worker.provider, model: worker.model,
    systemPrompt: c.systemPrompt, prompt: c.body, historyMessages: [], imagesCount: 0, tools };
  const observed = observePreparedInput(event, c, worker);
  const report = clean({ ...identity, provider: worker.provider, model: worker.model, prompt: c.body } as NativeStageParams, event, tools as NativeStageTool[]);
  report.meta.agentMeta.assistantTurns = 1;
  return { identity, event, observed, report, receipt: correlatePreparedInput(observed, report, c, identity) };
}

test("installed maintenance prepared input: profile-distinct retrospective exact strings and owner/ordered inventory correspondence", async () => {
  for (const kind of ["observation", "reflection"] as const) {
    const { c } = await candidate(kind);
    try {
      const f = preparedFixture(c), receipt = f.receipt;
      assert.equal(receipt.profile, "openclaw-2026.11.5-installed-maintenance-input-v1");
      assert.equal(receipt.bodyHash, inputHash(c.body)); assert.equal(receipt.manifestHash, candidateManifestHash(c));
      const evidence = createResponsesEvidence(f.identity, worker, 1), event = { callId: "synthetic-call", ...worker, api: "openai-responses", contextTokenBudget: 32768 };
      evidence.model(event, false); evidence.model({ ...event, outcome: "completed" }, true);
      const responses = evidence.finish(f.report, receipt, 1);
      assert.equal(verifyResponsesReceipt(responses, receipt), false, "fixed legacy expectation refuses installed receipt");
      assert.equal(verifyResponsesReceipt(responses, receipt, "openclaw-2026.11.5-installed-maintenance-input-v1"), true);
      assert.equal(verifyResponsesReceipt(responses, { ...receipt, profile: "openclaw-2026.11.5-llm-input-v1" }, "openclaw-2026.11.5-installed-maintenance-input-v1"), false);
      const binding = c.recorderRequest.binding;
      for (const changed of [
        { ...c, inputInventory: [...c.inputInventory].reverse() },
        { ...c, inputInventory: c.inputInventory.map((v, i) => i === 1 ? { ...v, citable: true } : v) },
        { ...c, recorderRequest: { ...c.recorderRequest, binding: { ...binding, identity: { ...binding.identity, owner: { ...binding.identity.owner, sessionId: "foreign" } } } } },
      ]) {
        assert.notEqual(candidateManifestHash(changed), receipt.manifestHash);
        assert.throws(() => correlatePreparedInput(f.observed, f.report, changed, f.identity));
      }
      for (const changed of [{ ...c, stage: kind === "observation" ? "reflection_maintenance" as const : "observation_maintenance" as const },
        { ...c, recorderRequest: { ...c.recorderRequest, binding: { ...binding, recordKind: kind === "observation" ? "reflection" as const : "observation" as const } } },
        { ...c, promptVersion: "om-observer-v5" }]) assert.throws(() => correlatePreparedInput(f.observed, f.report, changed, f.identity));
      assert.throws(() => observePreparedInput({ ...f.event, prompt: c.body.replace("9007199254740993", "9007199254740992") }, c, worker));
      assert.throws(() => observePreparedInput({ ...f.event, model: "other" }, c, worker));
      const legacy = { systemPrompt: c.systemPrompt, body: c.body, tools: c.tools, inputInventory: [], promptVersion: c.promptVersion, stage: c.stage };
      assert.equal(preparedFixture(legacy).receipt.profile, "openclaw-2026.11.5-llm-input-v1", "stage name alone never selects installed profile");
      assert.notEqual(candidateManifestHash(legacy), receipt.manifestHash);
    } finally { c.recorder.abandon(); }
  }
});
