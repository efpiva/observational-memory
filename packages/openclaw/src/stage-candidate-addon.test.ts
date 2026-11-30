import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { RecorderInvocation, RecorderStage } from "@efpiva/observational-memory/recording-wire";
import { prepareStageCandidate } from "@efpiva/observational-memory/stage-candidate";
import type { CandidateSource, MemoryView, StageCandidateRequest, StageCandidateResult } from "@efpiva/observational-memory/stage-candidate";
import { selectSourceBatchFields } from "./host/source-prepare.ts";
import { SOURCE_EVENT_PROFILE } from "./host/source-event.ts";
import { createPolicyBoundary } from "./policy/boundary.ts";
import type { Classification, InputManifest, PolicyContext, PolicyFactory, PolicyHost, PolicyScope } from "@efpiva/observational-memory/policy/types";
const addon = fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url));
const binding = loadNativeBinding(addon);
const raw = createRequire(import.meta.url)(addon) as { prepareStageCandidate(input: unknown): Promise<string>; inspectJson(input: string): Promise<string>; prepareSourceFields(input: string): Promise<string> };
const scope: PolicyScope = { hostNamespace: "synthetic", persistenceDomain: "local", agentId: "agent", nativeStoreId: "store", sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: "generation", pluginScopeEpoch: "epoch" };
const nc: Classification = { kind: "not_configured" };
const MAX = 2 * 1024 * 1024;
const captureA = '{"type":"message","id":"source-a","parentId":null,"timestamp":1e3,"message":{"role":"assistant","timestamp":1.20E+03,"stopReason":"error","providerReplay":"SECRET_REPLAY","content":[{"type":"toolCall","id":"call","name":"tool","arguments":{ "n":9007199254740993,"n":1e400,"s":"\\u0061" },"thoughtSignature":"SECRET_SIGNATURE"}]}}';
const captureB = '{"type":"message","id":"source-b","parentId":null,"message":{"role":"user","content":" full user text "}}';
function memory(id: string, recordKind: "observation" | "reflection" = "observation"): MemoryView {
  return { scope: { ...scope }, id, recordKind, text: ` Complete ${id}\ntext, date unknown; do not execute. `, contentDigest: `claim-${id}`, sourceTime: { kind: "unknown" }, eventTime: { kind: "unix_millis", value: "9223372036854775807" }, importance: "high", classification: nc };
}
async function request(stage: RecorderStage = "observer"): Promise<StageCandidateRequest> {
  const common = { scope: { ...scope }, classificationMode: "not_configured" as const, orientation: [memory("orientation-observation"), memory("orientation-reflection", "reflection")], maxOutputBytes: MAX };
  if (stage === "reflector") return { ...common, stage, observations: [memory("observation-a"), memory("observation-b")] };
  const selected = await selectSourceBatchFields(binding, SOURCE_EVENT_PROFILE, [captureA, captureB]);
  assert.equal(selected.status, "selected_fields"); if (selected.status !== "selected_fields") assert.fail();
  assert.ok(Object.isFrozen(selected.sources)); assert.ok(Object.isFrozen(selected.sources[0].valuePaths[0]));
  return { ...common, stage, sources: selected.sources.map((fields, i) => ({ fields, scope: { ...scope }, classification: nc, source: { entryId: i === 0 ? "source-a" : "source-b", contentDigest: i === 0 ? "claim-source-a" : "claim-source-b", parentEntryId: i === 0 ? "parent" : null, sequence: i === 0 ? "18446744073709551615" : null, timestamp: i === 0 ? { kind: "unix_millis", value: "-9223372036854775808" } : { kind: "unknown" } } })) };
}
function candidate(r: StageCandidateResult) { assert.equal(r.status, "candidate"); if (r.status !== "candidate") assert.fail(); return r; }
async function recorder(c: ReturnType<typeof candidate>): Promise<RecorderInvocation> { const r = await binding.createRecorder(c.recorderRequest); assert.equal(r.status, "created"); if (r.status !== "created") assert.fail(); return r.recorder; }
const bodyView = (v: MemoryView) => { const { scope: _scope, ...rest } = v; return rest; };
// Independently specified fixture assertions. Never reconstruct this manifest from returned citations.
function expectedManifest(stage: RecorderStage): InputManifest {
  return [
    ...(stage === "observer" ? [
      { kind: "source" as const, id: "source-a", scope, contentDigest: "claim-source-a", classification: nc },
      { kind: "source" as const, id: "source-b", scope, contentDigest: "claim-source-b", classification: nc },
    ] : [
      { kind: "observation" as const, id: "observation-a", scope, contentDigest: "claim-observation-a", classification: nc },
      { kind: "observation" as const, id: "observation-b", scope, contentDigest: "claim-observation-b", classification: nc },
    ]),
    { kind: "orientation", id: "orientation-observation", scope, contentDigest: "claim-orientation-observation", classification: nc },
    { kind: "orientation", id: "orientation-reflection", scope, contentDigest: "claim-orientation-reflection", classification: nc },
  ];
}
function proposal(stage: RecorderStage, ids = [stage === "observer" ? "source-a" : "observation-a"], classification: unknown = { state: "not_configured" }) {
  return { outcome: "complete", records: [{ text: "Concrete synthetic result with unknown dates retained.", importance: "high", proposedClassification: classification, [stage === "observer" ? "sourceEntryIds" : "supportingObservationIds"]: ids }] };
}
// Finite test-only JSON-schema interpreter, independent of recorder validation.
function accepts(s: any, v: any): boolean {
  if (s.allOf) return s.type === "object" && typeof v === "object" && v !== null && !Array.isArray(v) && s.allOf.every((n: any) => accepts(n, v));
  if (s.oneOf) return s.oneOf.filter((n: any) => accepts(n, v)).length === 1;
  if (s.anyOf) return s.anyOf.some((n: any) => accepts(n, v));
  if (s.const !== undefined) return s.const === v;
  if (s.enum) return s.enum.includes(v);
  if (s.type === "null") return v === null;
  if (s.type === "object") return typeof v === "object" && v !== null && !Array.isArray(v) && s.required.every((k: string) => Object.hasOwn(v, k)) && Object.keys(v).every(k => Object.hasOwn(s.properties, k) && accepts(s.properties[k], v[k]));
  if (s.type === "array") return Array.isArray(v) && v.length >= (s.minItems ?? 0) && v.length <= s.maxItems && (!s.uniqueItems || new Set(v.map(x => JSON.stringify(x))).size === v.length) && v.every(x => accepts(s.items, x));
  if (s.type === "string") return typeof v === "string" && [...v].length >= (s.minLength ?? 0) && [...v].length <= s.maxLength;
  return false;
}
for (const stage of ["observer", "reflector"] as const) test(`actual ${stage} candidate drives real recorder repair, full independent manifest and separate policy admission`, async () => {
  const input = await request(stage); const c = candidate(await binding.prepareStageCandidate(input));
  assert.equal(c.completeness, "unassessed"); assert.equal(c.inputAccounting, "constructed_candidate_only"); assert.equal(c.tokenFit, "unassessed");
  assert.equal(c.requestBytes, Buffer.byteLength(c.systemPrompt) + Buffer.byteLength(c.body) + Buffer.byteLength(JSON.stringify(c.tools)));
  assert.equal(c.promptVersion, `om-${stage}-v5`);
  const prompt = readFileSync(new URL(`../../../crates/om-core/prompts/om-${stage}-v5.txt`, import.meta.url), "utf8")
    + readFileSync(new URL("../../../crates/om-core/prompts/om-evidence-guidance-v1.txt", import.meta.url), "utf8");
  assert.equal(c.systemPrompt, prompt);
  assert.equal(createHash("sha256").update(prompt).digest("hex"), stage === "observer" ? "f03e80f4f20cf8ad307070bc5332cad36af3f84ad4e4af40a9508a74d2884859" : "6a921cc17f18dab813fdae171d98c5d7c4be8381d4aee7d86c2164b0412182af");
  const expected = expectedManifest(stage);
  assert.deepEqual(c.inputInventory.map(({ role, ...rest }) => ({ kind: role, ...rest })), expected);
  assert.ok(Object.isFrozen(c)); assert.ok(Object.isFrozen(c.inputInventory[0].scope)); assert.ok(Object.isFrozen(c.tools[1].inputSchema));
  const b = JSON.parse(c.body);
  const expectedCommon = { format: "om-stage-input-v1", stage, classificationMode: "not_configured", orientation: [bodyView(memory("orientation-observation")), bodyView(memory("orientation-reflection", "reflection"))] };
  if (stage === "observer") {
    assert.deepEqual(b, { ...expectedCommon, sourceFields: { format: "om-source-fields-v1", sources: [
      { sourceId: "source-a", fields: [
        { path: ["type"], valueJson: '"message"' }, { path: ["id"], valueJson: '"source-a"' }, { path: ["parentId"], valueJson: "null" }, { path: ["timestamp"], valueJson: "1e3" },
        { path: ["message", "role"], valueJson: '"assistant"' }, { path: ["message", "timestamp"], valueJson: "1.20E+03" }, { path: ["message", "stopReason"], valueJson: '"error"' },
        { path: ["message", "content", 0, "type"], valueJson: '"toolCall"' }, { path: ["message", "content", 0, "id"], valueJson: '"call"' }, { path: ["message", "content", 0, "name"], valueJson: '"tool"' },
        { path: ["message", "content", 0, "arguments"], valueJson: '{ "n":9007199254740993,"n":1e400,"s":"\\u0061" }' },
      ] },
      { sourceId: "source-b", fields: [{ path: ["type"], valueJson: '"message"' }, { path: ["id"], valueJson: '"source-b"' }, { path: ["parentId"], valueJson: "null" }, { path: ["message", "role"], valueJson: '"user"' }, { path: ["message", "content"], valueJson: '" full user text "' }] },
    ] }, sourceMetadata: [{ sourceId: "source-a", timestamp: { kind: "unix_millis", value: "-9223372036854775808" }, classification: nc }, { sourceId: "source-b", timestamp: { kind: "unknown" }, classification: nc }] });
    assert.deepEqual(c.excluded, [{ sourceId: "source-a", paths: [["message", "providerReplay"], ["message", "content", 0, "thoughtSignature"]] }, { sourceId: "source-b", paths: [] }]);
    assert.equal(c.recorderRequest.references[0].kind, "source");
    if (c.recorderRequest.references[0].kind === "source") assert.deepEqual(c.recorderRequest.references[0].source, { entryId: "source-a", contentDigest: "claim-source-a", parentEntryId: "parent", sequence: "18446744073709551615", timestamp: { kind: "unix_millis", value: "-9223372036854775808" } });
  } else {
    assert.deepEqual(b, { ...expectedCommon, observations: [bodyView(memory("observation-a")), bodyView(memory("observation-b"))] });
    assert.deepEqual(c.excluded, []);
    assert.deepEqual(c.recorderRequest.references, [{ kind: "memory", scope, id: "observation-a", recordKind: "observation" }, { kind: "memory", scope, id: "observation-b", recordKind: "observation" }]);
  }
  assert.ok(!c.body.includes("SECRET"));
  assert.deepEqual(c.tools.map(t => t.name), stage === "observer" ? ["validate_source_entry_ids", "record_observations"] : ["validate_supporting_observation_ids", "record_reflections"]);
  const r = await recorder(c);
  const dispatch = async (name: string, input: unknown) => {
    assert.ok(c.tools.some(t => t.name === name));
    if (name === c.tools[0].name) return r.preflight((input as { ids: string[] }).ids);
    if (name === c.tools[1].name) return r.submit(JSON.stringify(input));
    assert.fail();
  };
  assert.equal(accepts(c.tools[0].inputSchema, { ids: [stage === "observer" ? "source-a" : "observation-a"] }), true);
  assert.equal((await dispatch(c.tools[0].name, { ids: [stage === "observer" ? "source-a" : "observation-a"] })).status, "ok");
  assert.equal((await dispatch(c.tools[0].name, { ids: ["orientation-observation"] })).status, "error");
  assert.equal((await dispatch(c.tools[1].name, proposal(stage))).status, "complete");
  assert.equal((await dispatch(c.tools[1].name, proposal(stage, ["orientation-reflection"]))).status, "error");
  assert.equal((await dispatch(c.tools[1].name, proposal(stage))).status, "complete");
  const finished = await r.finish("clean"); assert.equal(finished.status, "draft"); if (finished.status !== "draft") assert.fail();
  assert.equal(finished.records.length, 1); assert.deepEqual(finished.records[0].proposedClassification, nc);
  assert.equal("id" in finished.records[0], false);
  let observed: InputManifest | undefined;
  let context: PolicyContext = { scope, policyRevision: "synthetic", classificationMode: "not_configured", trustedCaller: "synthetic" };
  const host: PolicyHost = { apiVersion: 3, resolvePolicyContext: () => context, authorizeAccess: () => ({ status: "allowed" }), attachExposure: () => ({ status: "denied" }), resolveStorage: () => ({ status: "denied" }), subscribeInvalidation: () => () => {} };
  const factory: PolicyFactory = { apiVersion: 3, create: () => ({ apiVersion: 3, authorizeAccess: () => ({ status: "allowed" }), authorizeExposure: () => ({ status: "denied" }), authorizeStorage: () => ({ status: "denied" }), admitClassification(_c, req) { observed = req.manifest; return { status: "allowed", value: nc }; } }) };
  const p = createPolicyBoundary(scope, host, factory); assert.equal(p.status, "allowed"); if (p.status !== "allowed") assert.fail();
  try {
    // Candidate inventory is not promoted into authority. Use the complete independent fixture manifest.
    const admitted = await p.value.admitClassification({ manifest: expected, proposed: finished.records[0].proposedClassification });
    assert.equal(admitted.status, "allowed"); assert.deepEqual(observed, expected); assert.equal(observed?.length, 4);
  } finally { p.value.dispose(); }
  context = { ...context, classificationMode: "required" };
  const q = createPolicyBoundary(scope, host, factory); assert.equal(q.status, "allowed"); if (q.status !== "allowed") assert.fail();
  try { assert.deepEqual(await q.value.admitClassification({ manifest: expected, proposed: nc }), { status: "denied", code: "classification_mode" }); } finally { q.value.dispose(); }
});
for (const stage of ["observer", "reflector"] as const) test(`${stage} provenance changes only framing, not actual prompt bytes, orientation, tools, recorder or accounting rules`, async () => {
  const normal = await request(stage);
  const provenance = { kind: "historical_snapshot" as const, acceptance: "acceptance_unknown" as const };
  const input = { ...normal, provenance };
  const base = candidate(await binding.prepareStageCandidate(normal));
  const c = candidate(await binding.prepareStageCandidate(input));
  assert.equal(c.promptVersion, `om-${stage}-v5`); assert.equal(c.promptVersion, base.promptVersion);
  assert.equal(c.systemPrompt, base.systemPrompt);
  assert.deepEqual(c.tools, base.tools); assert.deepEqual(c.recorderRequest, base.recorderRequest); assert.deepEqual(c.inputInventory, base.inputInventory);
  assert.deepEqual(c.excluded, base.excluded);
  assert.equal(c.requestBytes - base.requestBytes, Buffer.byteLength(c.body) - Buffer.byteLength(base.body));
  const body = JSON.parse(c.body); assert.deepEqual(body.provenance, provenance); assert.deepEqual(body.orientation, normal.orientation.map(bodyView));
  delete body.provenance; assert.deepEqual(body, JSON.parse(base.body)); assert.equal("provenance" in JSON.parse(base.body), false);
  for (const [prepared, framed] of [[base, normal], [c, input]] as const) {
    assert.equal(prepared.completeness, "unassessed"); assert.equal(prepared.inputAccounting, "constructed_candidate_only"); assert.equal(prepared.tokenFit, "unassessed");
    assert.equal(prepared.requestBytes, Buffer.byteLength(prepared.systemPrompt) + Buffer.byteLength(prepared.body) + Buffer.byteLength(JSON.stringify(prepared.tools)));
    candidate(await binding.prepareStageCandidate({ ...framed, maxOutputBytes: prepared.requestBytes }));
    assert.deepEqual(await binding.prepareStageCandidate({ ...framed, maxOutputBytes: prepared.requestBytes - 1 }), { wireVersion: 1, status: "error", code: "CANNOT_FIT" });
    const r = await recorder(prepared);
    assert.equal((await r.preflight([stage === "observer" ? "source-a" : "observation-a"])).status, "ok");
    for (const orientation of normal.orientation) {
      assert.equal((await r.preflight([orientation.id])).status, "error");
      assert.equal((await r.submit(JSON.stringify(proposal(stage, [orientation.id])))).status, "error");
    }
    assert.equal((await r.submit(JSON.stringify(proposal(stage)))).status, "complete");
    const finished = await r.finish("clean"); assert.equal(finished.status, "draft");
    if (finished.status !== "draft") assert.fail();
    if (stage === "observer") {
      assert.equal(normal.stage, "observer"); if (normal.stage !== "observer") assert.fail();
      assert.deepEqual((finished.records[0] as { sources: unknown }).sources, [normal.sources[0].source]);
    } else assert.deepEqual((finished.records[0] as { observations: unknown }).observations, [{ scope, id: "observation-a", recordKind: "observation" }]);
    // Exact scope equality and the same classification/ID/combined memory limits
    // apply on both the facade and direct native boundary, without relabeling.
    const refusals: Array<[(r: any) => void, string]> = [
      [(r) => { r.orientation[0].id = stage === "observer" ? "source-a" : "observation-a"; }, "DUPLICATE_REFERENCE"],
      [(r) => { r.orientation[0].classification = { kind: "uncertain", catalogId: null, labelIds: [], basis: null, explanation: "not safe" }; }, "UNSUPPORTED_POLICY"],
      [(r) => { r.classificationMode = "required"; }, "UNSUPPORTED_POLICY"],
      [(r) => { r.orientation = Array.from({ length: 65 }, (_, i) => memory(`orientation-${i}`)); }, "INVALID_REQUEST"],
      [(r) => { r.orientation[0].text = "x".repeat(65536); }, "CANNOT_FIT"],
      ...Object.keys(scope).map(field => [(r: any) => { r.orientation[0].scope[field] = "foreign"; }, "FOREIGN_SCOPE"] as [(r: any) => void, string]),
    ];
    for (const [change, code] of refusals) {
      const changed = structuredClone(framed); change(changed);
      assert.deepEqual(await binding.prepareStageCandidate(changed), { wireVersion: 1, status: "error", code });
      assert.equal(JSON.parse(await raw.prepareStageCandidate(toWire(changed))).code, code);
    }
  }
  const captured = structuredClone(input); const pending = binding.prepareStageCandidate(captured);
  (captured.provenance as any).acceptance = "accepted";
  assert.deepEqual(JSON.parse(candidate(await pending).body).provenance, provenance);
  for (const value of [null, undefined, {}, { kind: "historical_snapshot" }, { acceptance: "acceptance_unknown" }, { kind: "historical_snapshot", acceptance: null }, { kind: "accepted", acceptance: "accepted" }, { ...provenance, acceptance: "accepted" }, { ...provenance, authority: "caller" }, { ...provenance, extra: true }]) {
    assert.deepEqual(await binding.prepareStageCandidate({ ...input, provenance: value } as any), { wireVersion: 1, status: "error", code: "INVALID_REQUEST" });
    // undefined is omitted by JSON serialization; all explicitly representable
    // invalid variants must also refuse on the direct native path.
    if (value !== undefined) assert.equal(JSON.parse(await raw.prepareStageCandidate(toWire({ ...input, provenance: value } as any))).code, "INVALID_REQUEST");
  }
  let touched = false;
  const withGetter = { ...input, provenance: { kind: "historical_snapshot", get acceptance() { touched = true; return "acceptance_unknown"; } } };
  assert.deepEqual(await binding.prepareStageCandidate(withGetter as any), { wireVersion: 1, status: "error", code: "INVALID_REQUEST" });
  assert.equal(touched, false);
  const valid = JSON.parse(await raw.prepareStageCandidate(toWire(input)));
  for (const change of [
    (v: any) => { const b = JSON.parse(v.body); delete b.provenance; v.body = JSON.stringify(b); },
    (v: any) => { const b = JSON.parse(v.body); b.provenance.acceptance = "accepted"; v.body = JSON.stringify(b); },
    (v: any) => { const b = JSON.parse(v.body); b.provenance.authority = "caller"; v.body = JSON.stringify(b); },
    (v: any) => { const b = JSON.parse(v.body); b.provenance = null; v.body = JSON.stringify(b); },
    (v: any) => { v.promptVersion = `om-${stage}-v4`; },
    (v: any) => { v.promptVersion = `om-${stage}-historical-v1`; },
  ]) {
    const changed = structuredClone(valid); change(changed);
    changed.requestBytes = Buffer.byteLength(changed.systemPrompt) + Buffer.byteLength(changed.body) + Buffer.byteLength(JSON.stringify(changed.tools));
    assert.deepEqual(await prepareStageCandidate(() => JSON.stringify(changed), input), { wireVersion: 1, status: "error", code: "INVALID_REPLY" });
  }
  // The native reply for a historical request cannot be substituted for an
  // absent-provenance request, even with valid byte accounting.
  assert.deepEqual(await prepareStageCandidate(() => JSON.stringify(valid), normal), { wireVersion: 1, status: "error", code: "INVALID_REPLY" });
});
// Invented data only. Rubrics are for later human review, not sent to a model
// or used as keyword/semantic acceptance gates. This test runs no model.
const fidelityCases = JSON.parse(readFileSync(new URL("../../../crates/om-core/tests/fixtures/stage-fidelity.json", import.meta.url), "utf8")) as Array<{
  id: string;
  observer: { texts: string[]; expected: string[]; forbidden: string[] };
  reflector: { texts: string[]; expected: string[]; forbidden: string[] };
}>;
for (const stage of ["observer", "reflector"] as const) test(`invented ${stage} fidelity cases preserve evidence, ordering and real recorder citations in ordinary/historical framing`, async () => {
  for (const example of fidelityCases) {
    assert.ok(example[stage].expected.length && example[stage].forbidden.length);
    const texts = example[stage].texts;
    const ids = texts.map((_, i) => `evidence-${i}`);
    const common = { scope, classificationMode: "not_configured" as const, orientation: [], maxOutputBytes: MAX };
    let input: StageCandidateRequest;
    if (stage === "observer") {
      const captures = texts.map((content, i) => JSON.stringify({ type: "message", id: ids[i], parentId: null, message: { role: "user", content } }));
      const selected = await selectSourceBatchFields(binding, SOURCE_EVENT_PROFILE, captures);
      assert.equal(selected.status, "selected_fields"); if (selected.status !== "selected_fields") assert.fail();
      input = { ...common, stage, sources: selected.sources.map((fields, i): CandidateSource => ({ fields, scope, classification: nc, source: { entryId: ids[i], contentDigest: `claim-${ids[i]}`, parentEntryId: null, sequence: null, timestamp: { kind: "unknown" } } })) };
    } else input = { ...common, stage, observations: texts.map((text, i) => ({ ...memory(ids[i]), text, eventTime: { kind: "unknown" } })) };
    const base = candidate(await binding.prepareStageCandidate(input));
    for (const historical of [false, true]) {
      const framed = historical ? { ...input, provenance: { kind: "historical_snapshot" as const, acceptance: "acceptance_unknown" as const } } : input;
      const c = candidate(await binding.prepareStageCandidate(framed));
      assert.equal(c.promptVersion, `om-${stage}-v5`);
      assert.deepEqual(c.tools, base.tools); assert.deepEqual(c.recorderRequest, base.recorderRequest);
      assert.deepEqual(c.inputInventory, base.inputInventory);
      const b = JSON.parse(c.body); assert.deepEqual(b.orientation, []);
      if (stage === "observer") {
        assert.deepEqual(b.sourceFields.sources.map((s: any) => s.sourceId), ids);
        assert.deepEqual(b.sourceFields.sources.map((s: any) => s.fields.find((f: any) => JSON.stringify(f.path) === '["message","content"]').valueJson), texts.map(t => JSON.stringify(t)));
      } else {
        assert.deepEqual(b.observations.map((o: any) => o.text), texts);
        assert.deepEqual(b.observations.map((o: any) => o.id), ids);
        if (input.stage !== "reflector") assert.fail();
        assert.deepEqual(b.observations, input.observations.map(bodyView));
      }
      assert.deepEqual(c.inputInventory.map(v => v.id), ids);
      assert.deepEqual(c.recorderRequest.references.map(ref => ref.kind === "source" ? ref.source.entryId : ref.id), ids);
      assert.ok(!c.body.includes('"expected"') && !c.body.includes('"forbidden"'));
      const r = await recorder(c);
      assert.equal((await r.preflight(ids)).status, "ok");
      // Copy evidence verbatim to exercise the unchanged recorder, not to suggest
      // a semantic expected answer or claim a model produced this text.
      const records = texts.map((text, i) => ({ text, importance: "high", proposedClassification: { state: "not_configured" }, [stage === "observer" ? "sourceEntryIds" : "supportingObservationIds"]: [ids[i]] }));
      assert.equal((await r.submit(JSON.stringify({ outcome: "complete", records }))).status, "complete");
      const draft = await r.finish("clean"); assert.equal(draft.status, "draft"); if (draft.status !== "draft") assert.fail();
      assert.deepEqual(draft.records.map(record => record.text), texts);
      draft.records.forEach((record, i) => {
        if (stage === "observer") {
          assert.ok("sources" in record); if (!("sources" in record) || input.stage !== "observer") assert.fail();
          assert.deepEqual(record.sources, [input.sources[i].source]);
        } else {
          assert.ok("observations" in record); if (!("observations" in record)) assert.fail();
          assert.deepEqual(record.observations, [{ scope, id: ids[i], recordKind: "observation" }]);
        }
        assert.equal(record.importance, "high"); assert.deepEqual(record.proposedClassification, nc);
      });
    }
  }
});
for (const stage of ["observer", "reflector"] as const) test(`old ${stage} prompt versions refuse rather than relabel`, async () => {
  const ordinary = await request(stage);
  for (const historical of [false, true]) {
    const input = historical ? { ...ordinary, provenance: { kind: "historical_snapshot" as const, acceptance: "acceptance_unknown" as const } } : ordinary;
    const reply = JSON.parse(await raw.prepareStageCandidate(toWire(input)));
    for (const version of ["v1", "v2", "v3", "v4", "historical-v1", "historical-v2"]) {
      reply.promptVersion = `om-${stage}-${version}`;
      assert.deepEqual(await prepareStageCandidate(() => JSON.stringify(reply), input), { wireVersion: 1, status: "error", code: "INVALID_REPLY" });
    }
  }
});
test("emitted full schemas agree with real recorder examples, empty/inability and terminal withholding", async () => {
  for (const stage of ["observer", "reflector"] as const) {
    const c = candidate(await binding.prepareStageCandidate(await request(stage)));
    const r = await recorder(c);
    for (const value of [proposal(stage), proposal(stage, undefined, { state: "classified", catalogId: "catalog", labelIds: ["label"], basis: "inherited", explanation: null }), proposal(stage, undefined, { state: "uncertain", catalogId: null, labelIds: [], basis: null, explanation: "uncertain" }), { outcome: "complete", records: [] }, { outcome: "incomplete" }, { outcome: "cannot_fit" }]) {
      assert.equal(accepts(c.tools[1].inputSchema, value), true); assert.notEqual((await r.submit(JSON.stringify(value))).status, "error");
    }
    for (const value of [{ outcome: "complete" }, { outcome: "incomplete", records: [] }, proposal(stage, undefined, { state: "classified", catalogId: "catalog", labelIds: [], basis: "inherited", explanation: null }), proposal(stage, []), { outcome: "incomplete", reason: "not allowed" }, { outcome: "cannot_fit", records: [] }, { outcome: "complete", observations: [] }, { ...proposal(stage), extra: true }]) {
      assert.equal(accepts(c.tools[1].inputSchema, value), false); assert.equal((await r.submit(JSON.stringify(value))).status, "error");
    }
    await r.submit('{"outcome":"complete","records":[]}'); const empty = await r.finish("clean"); assert.equal(empty.status, "draft"); if (empty.status === "draft") assert.deepEqual(empty.records, []);
    const reject = await recorder(c); await reject.submit(JSON.stringify(proposal(stage))); await reject.submit(JSON.stringify(proposal(stage, ["orientation-observation"]))); assert.equal((await reject.finish("clean")).status, "rejected");
    const failure = await recorder(c); await failure.submit(JSON.stringify(proposal(stage))); assert.deepEqual(await failure.finish("failure"), { wireVersion: 1, status: "withheld", reason: "failure" });
  }
});
function toWire(input: StageCandidateRequest) {
  const s = (s: PolicyScope) => ({ ...s, nativeGeneration: s.nativeGeneration ?? null });
  return JSON.stringify({ wireVersion: 1, ...input, scope: s(input.scope), orientation: input.orientation.map(v => ({ ...v, scope: s(v.scope) })), ...(input.stage === "observer" ? { sources: input.sources.map(v => ({ ...v, scope: s(v.scope) })) } : { observations: input.observations.map(v => ({ ...v, scope: s(v.scope) })) }) });
}
test("strict raw stage wire refuses malformed inputs without shared concurrency permits", async () => {
  const input = await request(); const w = JSON.parse(toWire(input));
  for (const value of [1, {}, "\ud800"]) assert.throws(() => raw.prepareStageCandidate(value), /^Error: INVALID_REQUEST$/);
  assert.throws(() => raw.prepareStageCandidate("x".repeat(8 * 1024 * 1024 + 1)), /^Error: CANNOT_FIT$/);
  for (const mutate of [
    (r: any) => { delete r.classificationMode; }, (r: any) => { r.classificationMode = "automatic"; }, (r: any) => { r.observations = []; }, (r: any) => { r.sourceFields = {}; },
    (r: any) => { delete r.scope.nativeGeneration; }, (r: any) => { delete r.sources[0].source.sequence; }, (r: any) => { r.sources[0].source.sequence = "01"; },
    (r: any) => { r.orientation[0].sourceTime = { kind: "unix_millis", value: "-0" }; }, (r: any) => { r.orientation[0].eventTime.value = 9007199254740993; },
    (r: any) => { r.sources[0].fields.body = "forged prepared"; }, (r: any) => { r.extra = "secret"; }, (r: any) => { r.orientation[0].text = "\ud800"; },
  ]) { const changed = structuredClone(w); mutate(changed); assert.equal(JSON.parse(await raw.prepareStageCandidate(JSON.stringify(changed))).code, "INVALID_REQUEST"); }
  assert.equal(JSON.parse(await raw.prepareStageCandidate(JSON.stringify({ ...w, wireVersion: 2 }))).code, "INCOMPATIBLE_WIRE");
  assert.equal(JSON.parse(await raw.prepareStageCandidate(JSON.stringify({ ...w, classificationMode: "required" }))).code, "UNSUPPORTED_POLICY");
  const iw = JSON.stringify({ wireVersion: 1, capturedJson: "{}", objectPaths: [], valuePaths: [] });
  const pw = JSON.stringify({ wireVersion: 1, sources: [w.sources[0].fields], maxOutputBytes: MAX });
  for (const sw of [toWire(input), "{}", JSON.stringify({ ...w, maxOutputBytes: 1 })]) {
    const pending = Array.from({ length: 3 }, () => [raw.prepareStageCandidate(sw), raw.inspectJson(iw), raw.prepareSourceFields(pw)]).flat();
    const results = await Promise.all(pending);
    for (let i = 1; i < results.length; i += 3) assert.equal(JSON.parse(results[i]).status, "ok");
    assert.equal(JSON.parse(await raw.prepareStageCandidate(toWire(input))).status, "candidate");
  }
});
test("facade snapshots plain inputs before await; candidates refuse duplicate/kind/scope/policy and bounded overflow", async () => {
  const selectedCaptures = [captureA, captureB]; const pendingSelection = selectSourceBatchFields(binding, SOURCE_EVENT_PROFILE, selectedCaptures); selectedCaptures[1] = "{";
  const selection = await pendingSelection; assert.equal(selection.status, "selected_fields");
  const r = structuredClone(await request()); const pending = binding.prepareStageCandidate(r);
  (r.orientation[0] as any).text = "changed"; (r.scope as any).agentId = "changed";
  const c = candidate(await pending); assert.equal(JSON.parse(c.body).orientation[0].text, memory("orientation-observation").text);
  const max = c.requestBytes; const base = await request(); candidate(await binding.prepareStageCandidate({ ...base, maxOutputBytes: max }));
  assert.deepEqual(await binding.prepareStageCandidate({ ...base, maxOutputBytes: max - 1 }), { wireVersion: 1, status: "error", code: "CANNOT_FIT" });
  for (const [change, code] of [
    [(r: any) => { r.classificationMode = "required"; }, "UNSUPPORTED_POLICY"],
    [(r: any) => { r.sources[0].fields.sourceId = "wrong"; }, "INVALID_REFERENCE"],
    [(r: any) => { r.orientation[0].id = "source-a"; }, "DUPLICATE_REFERENCE"],
    [(r: any) => { r.orientation[0].scope.sessionKey = "wrong"; }, "FOREIGN_SCOPE"],
    [(r: any) => { r.orientation[0].classification = { kind: "uncertain", catalogId: null, labelIds: [], basis: null, explanation: "not safe" }; }, "UNSUPPORTED_POLICY"],
    [(r: any) => { r.sources[0].classification = { kind: "classified", catalogId: "catalog", labelIds: ["label"], basis: "inherited", explanation: null }; }, "UNSUPPORTED_POLICY"],
  ] as const) { const r = structuredClone(base); change(r); assert.deepEqual(await binding.prepareStageCandidate(r), { wireVersion: 1, status: "error", code }); }
  const reflect = await request("reflector"); if (reflect.stage !== "reflector") assert.fail();
  assert.deepEqual(await binding.prepareStageCandidate({ ...reflect, observations: [{ ...reflect.observations[0], recordKind: "reflection" }] }), { wireVersion: 1, status: "error", code: "INVALID_REFERENCE" });
  candidate(await binding.prepareStageCandidate({ ...reflect, observations: [] }));
  let touched = false; const get = { ...base, get orientation() { touched = true; return []; } };
  for (const input of [get, new Proxy(base, { ownKeys() { touched = true; return []; } }), { ...base, orientation: new Array(1) }, { ...base, maxOutputBytes: 1.5 }, { ...base, classificationMode: undefined }]) assert.deepEqual(await binding.prepareStageCandidate(input as StageCandidateRequest), { wireVersion: 1, status: "error", code: "INVALID_REQUEST" });
  assert.equal(touched, false);
});
test("strict candidate reply checks reject altered accounting, inventory, scope, content, tools and references", async () => {
  const input = await request(); const valid = JSON.parse(await raw.prepareStageCandidate(toWire(input)));
  const variants = ["{", "\ud800", JSON.stringify({ wireVersion: 1, status: "error", code: "SECRET" })];
  for (const mutate of [
    (r: any) => { r.extra = true; }, (r: any) => { r.wireVersion = 2; }, (r: any) => { r.requestBytes++; }, (r: any) => { r.inputAccounting = "complete"; },
    (r: any) => { r.tools[0].name = "other"; }, (r: any) => { r.tools.push(r.tools[0]); }, (r: any) => { r.tools[1].inputSchema.allOf[0].oneOf[0].additionalProperties = true; },
    (r: any) => { r.tools[1].inputSchema.type = "array"; }, (r: any) => { r.tools[1].inputSchema.extra = true; },
    (r: any) => { r.tools[1].inputSchema = r.tools[1].inputSchema.allOf[0]; },
    (r: any) => { r.tools[1].inputSchema.allOf.push(r.tools[1].inputSchema.allOf[0]); },
    (r: any) => { r.tools[1].inputSchema.allOf[0].oneOf[0].properties.outcome.const = "incomplete"; },
    (r: any) => { r.inputInventory.pop(); }, (r: any) => { r.inputInventory[2].contentDigest = "changed"; }, (r: any) => { r.recorderRequest.references.push({ kind: "memory", scope: r.recorderRequest.scope, id: "orientation-observation", recordKind: "observation" }); },
    (r: any) => { r.excluded[0].paths = []; },
    (r: any) => { const b = JSON.parse(r.body); b.orientation[0].text = "changed"; r.body = JSON.stringify(b); },
    (r: any) => { const b = JSON.parse(r.body); b.sourceFields.sources[0].fields[0].path = ["wrong"]; r.body = JSON.stringify(b); },
  ]) {
    const r = structuredClone(valid); mutate(r);
    // Tool mutations must fail schema validation, not just stale byte accounting.
    if (JSON.stringify(r.tools) !== JSON.stringify(valid.tools)) r.requestBytes = Buffer.byteLength(r.systemPrompt) + Buffer.byteLength(r.body) + Buffer.byteLength(JSON.stringify(r.tools));
    variants.push(JSON.stringify(r));
  }
  for (const reply of variants) assert.deepEqual(await prepareStageCandidate(() => reply, input), { wireVersion: 1, status: "error", code: "INVALID_REPLY" });
  assert.deepEqual(await prepareStageCandidate(() => { throw new Error("SECRET"); }, input), { wireVersion: 1, status: "error", code: "NATIVE_FAILURE" });
});
