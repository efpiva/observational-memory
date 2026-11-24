import assert from "node:assert/strict";
import { test } from "node:test";
import type { PolicyBoundary } from "@efpiva/observational-memory/policy/types";
import type { StageCandidateRequest } from "@efpiva/observational-memory/stage-candidate";
import type { ServiceDriveContext } from "./service.ts";
import { canonicalScope, publishStage, reportStageFailure, StageRefusal } from "./stage-publication.ts";
import { inputHash } from "./worker-input.ts";
import type { PreparedInputReceipt } from "./worker-input.ts";
import type { NativeStageResult } from "./workers.ts";
import { RESPONSES_PROFILE } from "./responses-evidence.ts";

const scope = { hostNamespace: "private-host", persistenceDomain: "private-domain", agentId: "private-agent", nativeStoreId: "private-store",
  sessionKey: "private-key", sessionId: "private-session", lineageId: "private-lineage", nativeGeneration: null, pluginScopeEpoch: "private-epoch" };
function fixture(stage: "observer" | "reflector" = "observer") {
  const controller = new AbortController();
  const context = { signal: controller.signal, dispatch: { scope, attempt: "private-attempt", wake: "1" }, binding: { identity: { databasePath: "/private/database" } } } as ServiceDriveContext;
  const bound = canonicalScope(scope);
  const common = { scope: bound, classificationMode: "not_configured" as const, orientation: [], maxOutputBytes: 1024 };
  const request: StageCandidateRequest = stage === "observer" ? { ...common, stage, sources: [] } : { ...common, stage, observations: [] };
  const result: NativeStageResult = { status: "finished", result: { wireVersion: 1, status: "draft", scope: bound, stage, records: [] },
    inputAccounting: "host_reported_prepared_input", tokenFit: "native_pre_prompt_estimate", preparedInput: { version: 1, profile: "openclaw-2026.11.5-llm-input-v1", manifestHash: inputHash("[]"),
      agentId: "worker", runId: "run", requestedSessionId: "requested", sessionKey: "worker-key", provider: "synthetic", model: "synthetic", budget: { contextTokenBudget: 32768 } } as unknown as PreparedInputReceipt,
    responses: { version: 1, profile: RESPONSES_PROFILE, correspondence: "retrospective-model-events", agentId: "worker", runId: "run", requestedSessionId: "requested", sessionKey: "worker-key", provider: "synthetic", model: "synthetic", contextTokenBudget: 32768, calls: 2, evidenceDigest: inputHash("synthetic") } };
  let writes = 0, disposed = 0;
  const policy = { async admitClassification() { return { status: "allowed", value: { proposed: { kind: "not_configured" }, admitted: { kind: "not_configured" } } }; },
    async resolveStorage() { return { status: "allowed", value: { mode: "local_database", databasePath: "/private/database" } }; },
    async guard(_request: unknown, effect: any) { return { status: "allowed", value: await effect({ context: { scope, policyRevision: "1" } }) }; },
    dispose() { disposed++; } } as unknown as PolicyBoundary;
  return { controller, context, request, result, get writes() { return writes; }, get disposed() { return disposed; },
    async run(output: NativeStageResult = result, beforeReturn?: () => void) { return publishStage({ context, request, runStage: async () => { beforeReturn?.(); return output; }, createPolicy: () => policy,
      async commit() { writes++; return { wireVersion: 3, status: "ok", scope, result: {} }; }, confirmed: () => true }); } };
}
async function refusal(h: ReturnType<typeof fixture>, result: NativeStageResult, beforeReturn?: () => void) {
  let error: unknown;
  try { await h.run(result, beforeReturn); } catch (caught) { error = caught; }
  assert.ok(error instanceof StageRefusal); assert.equal(error.code, "OM_STAGE_WORKER_REFUSED");
  assert.equal(h.writes, 0); assert.equal(h.disposed, 1);
  let detail: any;
  const codes: string[] = [];
  reportStageFailure(error, h.controller.signal, (code, ...rest: any[]) => { codes.push(code); detail = rest[0]; });
  assert.deepEqual(codes, ["OM_STAGE_WORKER_REFUSED"]);
  if (detail) assert.equal(Object.getOwnPropertyDescriptor(error, "detail")?.writable, false);
  const ignored: string[] = [];
  reportStageFailure(error, h.controller.signal, code => { ignored.push(code); });
  assert.deepEqual(ignored, codes);
  return { error, detail };
}

test("worker refusal retains known code and exact branch without exposing dispatch", async () => {
  for (const stage of ["observer", "reflector"] as const) for (const code of ["UNCLEAN_TERMINAL", "TIMEOUT"] as const) {
    const h = fixture(stage), { detail } = await refusal(h, { status: "error", code });
    assert.equal(detail?.workerCode, code); assert.equal(detail.branch, "error_result"); assert.equal(detail.stage, stage); assert.equal(detail.resultStatus, "error");
    assert.match(detail.dispatchCorrelation, /^om-stage-dispatch-v1-sha256:[a-f0-9]{64}$/);
    assert.equal(Object.isFrozen(detail), true); assert.ok(!JSON.stringify(detail).includes("private-"));
  }
});

test("finished non-draft and incompatible stage/scope/derivation retain separate branches", async () => {
  for (const kind of ["non_draft", "stage_mismatch", "scope_mismatch", "incompatible_derivation"] as const) {
    const h = fixture(), result = h.result;
    assert.equal(result.status, "finished"); if (result.status !== "finished" || result.result.status !== "draft") assert.fail();
    const draft = kind === "non_draft" ? { wireVersion: 1, status: "no_submission" }
      : { ...result.result, ...(kind === "stage_mismatch" ? { stage: "reflector" }
        : kind === "scope_mismatch" ? { scope: { ...scope, sessionId: "other-private-session" } }
          : { records: [{ text: "SECRET", importance: "high", proposedClassification: { kind: "not_configured" }, observations: [] }] }) };
    const { detail } = await refusal(h, { ...result, result: draft } as NativeStageResult);
    assert.equal(detail.branch, kind); assert.equal(detail.resultStatus, "finished");
    assert.equal(detail.draftStatus, kind === "non_draft" ? "no_submission" : "draft"); assert.equal(detail.workerCode, undefined);
    assert.ok(!JSON.stringify(detail).includes("SECRET"));
  }
});

test("unknown worker values never copy arbitrary payloads; malformed diagnostic context is omitted", async () => {
  const h = fixture();
  const { detail } = await refusal(h, { status: "error", code: "SECRET-CODE", payload: { text: "SECRET-PAYLOAD" }, toJSON() { throw Error("SECRET"); } } as unknown as NativeStageResult);
  assert.equal(detail.workerCode, "unrecognized"); assert.ok(!JSON.stringify(detail).includes("SECRET"));
  const payload = { toString() { assert.fail("diagnostics coerce code"); }, toJSON() { assert.fail("diagnostics serialize code"); }, secret: "SECRET" };
  assert.equal((await refusal(fixture(), { status: "error", code: payload } as unknown as NativeStageResult)).detail.workerCode, "unrecognized");
  const unknown = await refusal(fixture(), { status: "SECRET-STATUS", code: "SECRET-CODE" } as unknown as NativeStageResult);
  assert.equal(unknown.detail.resultStatus, "unrecognized"); assert.equal(unknown.detail.workerCode, undefined);
  const nonDraft = fixture(); assert.equal(nonDraft.result.status, "finished"); if (nonDraft.result.status !== "finished") assert.fail();
  assert.equal((await refusal(nonDraft, { ...nonDraft.result, result: { status: "SECRET-DRAFT", payload } } as unknown as NativeStageResult)).detail.draftStatus, "unrecognized");
  const malformed = fixture();
  Object.defineProperty(malformed.context.dispatch, "attempt", { get() { assert.fail("diagnostics invoke getter"); } });
  assert.equal((await refusal(malformed, { status: "error", code: "TIMEOUT" })).detail, undefined);
  const tooLarge = fixture();
  assert.equal((await refusal(tooLarge, { status: "error", code: "TIMEOUT" }, () => {
    Object.defineProperty(tooLarge.context.dispatch, "scope", { value: { ...scope, sessionKey: "SECRET".repeat(1024) } });
  })).detail, undefined);
  const badCode = fixture();
  assert.equal((await refusal(badCode, { status: "error", get code() { return assert.fail("diagnostics invoke code getter"); } } as unknown as NativeStageResult)).detail, undefined);
});

test("dispatch digest is deterministic and binds scope plus attempt, not requested stage or host run", async () => {
  const error = { status: "error", code: "TIMEOUT" } as const;
  const first = (await refusal(fixture(), error)).detail.dispatchCorrelation;
  assert.equal((await refusal(fixture("reflector"), error)).detail.dispatchCorrelation, first);
  const attempt = fixture(); Object.defineProperty(attempt.context.dispatch, "attempt", { value: "other-attempt" });
  assert.notEqual((await refusal(attempt, error)).detail.dispatchCorrelation, first);
  const changed = fixture();
  assert.notEqual((await refusal(changed, error, () => {
    Object.defineProperty(changed.context.dispatch, "scope", { value: { ...scope, sessionId: "other-session" } });
  })).detail.dispatchCorrelation, first);
});

test("throwing diagnostic preserves original refusal and performs no write", async () => {
  const h = fixture(), { error } = await refusal(h, { status: "error", code: "UNCLEAN_TERMINAL" });
  assert.doesNotThrow(() => reportStageFailure(error, h.controller.signal, () => { throw Error("SECRET-SINK"); }));
  assert.equal(h.writes, 0);
});

test("publication independently refuses absent, old-profile and mismatched Responses evidence before any write", async () => {
  for (const patch of [undefined, { profile: "openclaw-2026.11.5-standard-http-strict40-v1" }, { runId: "foreign" }, { provider: "other" }, { calls: 0 }]) {
    const h = fixture(); if (h.result.status !== "finished") assert.fail();
    const output = { ...h.result, responses: patch === undefined ? undefined : { ...h.result.responses,...patch } } as unknown as NativeStageResult;
    await assert.rejects(h.run(output),(error: any) => error.code === "OM_STAGE_RECEIPT_REFUSED");
    assert.equal(h.writes,0);
  }
});
test("cancellation still precedes worker refusal; success and clean-empty publish without diagnostics", async () => {
  const cancelled = fixture(); cancelled.controller.abort();
  await assert.rejects(cancelled.run({ status: "error", code: "CANCELLED" }), (error: any) => error.code === "OM_STAGE_CANCELLED" && error.detail === undefined);
  assert.equal(cancelled.writes, 0);
  const afterResult = fixture();
  await assert.rejects(afterResult.run({ status: "error", code: "CANCELLED" }, () => afterResult.controller.abort()),
    (error: any) => error.code === "OM_STAGE_CANCELLED" && error.detail === undefined);
  assert.equal(afterResult.writes, 0); assert.equal(afterResult.disposed, 1);
  for (const stage of ["observer", "reflector"] as const) {
    const h = fixture(stage); await h.run(); assert.equal(h.writes, 1); assert.equal(h.disposed, 1);
  }
});
