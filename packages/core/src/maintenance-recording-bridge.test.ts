import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "./bridge.ts";
import { createMaintenanceRecorder } from "./recording-bridge.ts";
import type { CreateMaintenanceRecorderResult, FullReadReference, MaintenanceRecorderRequest, MaintenanceRecorderStage } from "./bridge.ts";
import type { PolicyScope } from "./policy/types.ts";

const addon = fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url));
const binding = loadNativeBinding(addon);
interface Raw { registerFullReads(input: unknown): Promise<Envelope>; submit(input: unknown): Promise<Envelope>; preflight(input: unknown): Promise<Envelope>; finish(input: unknown): Promise<Envelope>; abandon(): void }
interface Envelope { reply: string; recorder: Raw | null }
const raw = createRequire(import.meta.url)(addon) as { createRecorder(input: unknown): Promise<Raw> };
const scope: PolicyScope = { hostNamespace: "maintenance-host", persistenceDomain: "local", agentId: "agent", nativeStoreId: "store", sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: "generation", pluginScopeEpoch: "epoch" };
const error = (code: string, index?: number) => ({ wireVersion: 1, status: "error", code, ...(index === undefined ? {} : { index }) });
function request(stage: MaintenanceRecorderStage = "observation_maintenance"): MaintenanceRecorderRequest {
  const recordKind = stage === "observation_maintenance" ? "observation" : "reflection";
  return { scope: { ...scope }, stage, references: [
    { scope: { ...scope }, id: "a", recordKind, state: "active" },
    { scope: { ...scope }, id: "b", recordKind, state: "active" },
    { scope: { ...scope }, id: "removed", recordKind, state: "removed" },
    { scope: { ...scope }, id: "reset", recordKind, state: "archived_by_reset" },
  ] };
}
function wire(r = request()): string { return JSON.stringify({ wireVersion: 1, ...r, scope: { ...r.scope, nativeGeneration: r.scope.nativeGeneration ?? null }, references: r.references.map(ref => ({ kind: "full_read", ...ref, scope: { ...ref.scope, nativeGeneration: ref.scope.nativeGeneration ?? null } })) }); }
function registration(references: readonly FullReadReference[]) { return JSON.stringify({ wireVersion: 1, references: references.map(r => ({ kind: "full_read", ...r, scope: { ...r.scope, nativeGeneration: r.scope.nativeGeneration ?? null } })) }); }
function proposal(classification: any = { state: "not_configured" }) {
  return { outcome: "complete", additions: [{ localKey: "b", text: "Consolidated deployment context.", importance: "high", proposedClassification: classification, parentIds: ["b", "a"] }], changes: [
    { recordId: "a", action: { action: "remove", reason: "superseded", rationale: "Retained in the consolidation.", replacements: [{ kind: "addition", localKey: "b" }, { kind: "existing", id: "b" }] } },
    { recordId: "removed", action: { action: "restore", rationale: "Relevant again." } },
    { recordId: "reset", action: { action: "restore", rationale: "Retained archive is needed." } },
  ] };
}
const model = () => JSON.stringify(proposal());
function created(r: CreateMaintenanceRecorderResult) { assert.equal(r.status, "created"); if (r.status !== "created") assert.fail(); return r.recorder; }
function continued(e: Envelope) { assert.ok(e.recorder); return e.recorder; }
async function owner(r = request()) { return created(await binding.createMaintenanceRecorder(r)); }

test("actual addon maintenance variants round-trip captured reads, classification states and typed local-key namespaces", async () => {
  const classifications = [
    { state: "not_configured" },
    ...["inherited", "inferred", "mixed"].map(basis => ({ state: "classified", catalogId: "catalog", labelIds: ["b", "a"], basis, explanation: null })),
    { state: "classified", catalogId: "catalog", labelIds: ["a"], basis: "mixed", explanation: "" },
    { state: "uncertain", catalogId: null, labelIds: [], basis: null, explanation: "Needs review." },
    ...["inherited", "inferred", "mixed"].map(basis => ({ state: "uncertain", catalogId: "catalog", labelIds: ["b", "a"], basis, explanation: "Needs review." })),
  ];
  for (const stage of ["observation_maintenance", "reflection_maintenance"] as const) {
    for (const c of classifications) {
      const r = await owner(request(stage));
      assert.deepEqual(await r.submit(JSON.stringify(proposal(c))), { wireVersion: 1, status: "complete", additions: 1, changes: 3 });
      const result = await r.finish("clean"); assert.equal(result.status, "draft"); if (result.status !== "draft") assert.fail();
      assert.equal(result.stage, stage); assert.deepEqual(result.scope, scope);
      assert.deepEqual(result.additions[0].parents, [request(stage).references[1], request(stage).references[0]]);
      const { state, ...fields } = c;
      assert.deepEqual(result.additions[0].proposedClassification, { kind: state, ...fields });
      const action = result.changes[0].action; assert.equal(action.action, "remove"); if (action.action !== "remove") assert.fail();
      assert.deepEqual(action.replacements, [{ kind: "addition", localKey: "b" }, { kind: "existing", reference: request(stage).references[1] }]);
      assert.deepEqual(result.changes.map(c => c.target.state), ["active", "removed", "archived_by_reset"]);
      assert.ok(Object.isFrozen(result.additions[0].parents)); assert.ok(Object.isFrozen(action.replacements));
      assert.equal("id" in result.additions[0], false); assert.equal("admittedClassification" in result.additions[0], false);
      assert.deepEqual(await r.finish("clean"), error("CLOSED"));
    }
  }
  const req = request(); (req.scope as any).nativeGeneration = undefined;
  req.references.forEach(r => { (r.scope as any).nativeGeneration = undefined; });
  const r = await owner(req); await r.submit(model()); const result = await r.finish("clean");
  assert.equal(result.status, "draft"); if (result.status === "draft") assert.equal(result.scope.nativeGeneration, undefined);
});

test("registration snapshots inputs, preserves proposal on identical/dynamic success and rejects atomically without losing old inventory", async () => {
  const input = request(); const creating = binding.createMaintenanceRecorder(input);
  (input.scope as any).agentId = "mutated"; (input.references[0].scope as any).agentId = "mutated";
  const r = created(await creating);
  await r.submit(model());
  assert.deepEqual(await r.registerFullReads([request().references[0]]), { wireVersion: 1, status: "ok" });
  const added: FullReadReference = { ...request().references[0], id: "dynamic", scope: { ...scope } };
  const registering = r.registerFullReads([added]);
  (added as any).id = "mutated"; (added.scope as any).agentId = "mutated";
  assert.deepEqual(await registering, { wireVersion: 1, status: "ok" });
  assert.deepEqual(await r.preflight(["dynamic", "a"]), { wireVersion: 1, status: "ok" });
  let result = await r.finish("clean"); assert.equal(result.status, "draft"); if (result.status === "draft") assert.deepEqual(result.scope, scope);
  for (const [refs, code, index] of [
    [[{ ...request().references[0], state: "removed" }], "INVALID_REFERENCE", 0],
    [[request().references[0], request().references[0]], "DUPLICATE_REFERENCE", 1],
    [[{ ...request().references[0], scope: { ...scope, sessionId: "foreign" } }], "FOREIGN_SCOPE", 0],
    [[{ ...request().references[0], recordKind: "reflection" }], "WRONG_KIND", 0],
  ] as const) {
    const r = await owner(); await r.submit(model());
    assert.deepEqual(await r.registerFullReads(refs as readonly FullReadReference[]), error(code, index));
    assert.deepEqual(await r.preflight(["a", "b"]), { wireVersion: 1, status: "ok" });
    assert.deepEqual(await r.finish("clean"), { wireVersion: 1, status: "rejected" });
  }
  const repair = await owner(); await repair.submit(model());
  await repair.registerFullReads([{ ...request().references[0], state: "removed" }]);
  await repair.registerFullReads([{ ...request().references[0], id: "later" }]);
  const p = proposal(); p.additions[0].parentIds = ["a", "later"];
  assert.equal((await repair.submit(JSON.stringify(p))).status, "complete"); result = await repair.finish("clean");
  assert.equal(result.status, "draft"); if (result.status === "draft") assert.deepEqual(result.additions[0].parents.map(p => p.id), ["a", "later"]);
  const atomic = await owner();
  assert.deepEqual(await atomic.registerFullReads([{ ...request().references[0], id: "not-admitted" }, { ...request().references[0], state: "removed" }]), error("INVALID_REFERENCE", 1));
  assert.deepEqual(await atomic.preflight(["not-admitted"]), error("UNKNOWN_CITATION", 0)); atomic.abandon();
});

test("raw stage/reference boundaries and registration transport failures consume ownership, unlike read-only preflight refusal", async () => {
  const req = JSON.parse(wire());
  for (const change of [
    (r: any) => { r.stage = "observer"; },
    (r: any) => { r.references[0] = { kind: "memory", scope: r.scope, id: "a", recordKind: "observation" }; },
    (r: any) => { r.references[0].state = "not_yet_in_window"; },
    (r: any) => { r.references[0].kind = "source"; },
    (r: any) => { r.references[0].recordKind = "reflection"; },
    (r: any) => { r.references[0].scope.sessionKey = "foreign"; },
  ]) {
    const altered = structuredClone(req); change(altered);
    await assert.rejects(raw.createRecorder(JSON.stringify(altered)), e => e instanceof Error && ["INVALID_REQUEST", "WRONG_KIND", "FOREIGN_SCOPE"].includes(e.message));
  }
  for (const bad of [42, {}, "\ud800", "x".repeat(524289), "{", '{"wireVersion":2,"references":[]}', '{"wireVersion":1,"references":[{"kind":"memory"}]}']) {
    let r = await raw.createRecorder(wire()); r = continued(await r.submit(model()));
    await assert.rejects(async () => r.registerFullReads(bad));
    assert.throws(() => r.finish("clean"), e => e instanceof Error && e.message === "CLOSED");
  }
  const extraction = await raw.createRecorder(JSON.stringify({ wireVersion: 1, scope, stage: "observer", references: [] }));
  await assert.rejects(extraction.registerFullReads(registration([])), e => e instanceof Error && e.message === "INVALID_REQUEST");
  assert.throws(() => extraction.finish("clean"), e => e instanceof Error && e.message === "CLOSED");
  for (const bad of [new Proxy([], {}), new Array(1), [{ ...request().references[0], extra: true }], [{ ...request().references[0], state: "invalid" }]]) {
    const r = await owner(); await r.submit(model());
    assert.deepEqual(await r.registerFullReads(bad as any), error("INVALID_REQUEST"));
    assert.deepEqual(await r.finish("clean"), error("CLOSED"));
  }
  const r = await owner(); await r.submit(model());
  assert.deepEqual(await r.preflight(new Array(1)), error("INVALID_REQUEST"));
  assert.deepEqual(await r.preflight(["absent"]), error("UNKNOWN_CITATION", 0));
  assert.equal((await r.finish("clean")).status, "draft");
});

test("whole proposals clear on semantic/JSON refusal, repair, and distinguish empty, absent, inability and non-clean endings", async () => {
  for (const mutate of [
    (p: any) => { p.additions[0].parentIds = ["b", "unknown"]; },
    (p: any) => { p.additions[0].localKey = "only-local"; p.additions[0].parentIds = ["a", "only-local"]; },
    (p: any) => { p.changes[0].action.replacements = []; },
    (p: any) => { p.changes[0].recordId = "removed"; },
    (p: any) => { p.changes[1].recordId = "a"; },
    (p: any) => { p.additions[0].proposedClassification = { state: "classified", catalogId: null }; },
  ]) {
    const r = await owner(); await r.submit(model()); const p = proposal(); mutate(p);
    assert.equal((await r.submit(JSON.stringify(p))).status, "error");
    assert.deepEqual(await r.finish("clean"), { wireVersion: 1, status: "rejected" });
  }
  const repair = await owner(); await repair.submit(model()); assert.equal((await repair.submit("{")).status, "error");
  assert.equal((await repair.submit(model())).status, "complete"); assert.equal((await repair.finish("clean")).status, "draft");
  for (const state of ["incomplete", "cannot_fit"] as const) {
    const r = await owner(); await r.submit(model()); await r.submit(JSON.stringify({ outcome: state }));
    assert.deepEqual(await r.finish("clean"), { wireVersion: 1, status: state });
  }
  const empty = await owner(); assert.deepEqual(await empty.submit('{"outcome":"complete","additions":[],"changes":[]}'), { wireVersion: 1, status: "complete", additions: 0, changes: 0 });
  assert.equal((await empty.finish("clean")).status, "draft");
  assert.deepEqual(await (await owner()).finish("clean"), { wireVersion: 1, status: "no_submission" });
  for (const ending of ["failure", "cancelled", "length", "nonterminal"] as const) {
    const r = await owner(); await r.submit(model()); assert.deepEqual(await r.finish(ending), { wireVersion: 1, status: "withheld", reason: ending });
  }
});

test("maintenance byte/count/reference bounds refuse without partial draft or inventory", async () => {
  for (const mutate of [
    (p: any) => { p.additions = Array.from({ length: 65 }, (_, i) => ({ ...p.additions[0], localKey: `k${i}` })); },
    (p: any) => { p.changes = Array.from({ length: 65 }, () => p.changes[0]); },
    (p: any) => { p.additions[0].text = "é".repeat(32769); },
    (p: any) => { p.changes[0].action.rationale = "é".repeat(2049); },
  ]) {
    const r = await owner(); await r.submit(model()); const p = proposal(); mutate(p);
    assert.equal((await r.submit(JSON.stringify(p))).status, "error"); assert.deepEqual(await r.finish("clean"), { wireVersion: 1, status: "rejected" });
  }
  const references = Array.from({ length: 128 }, (_, i): FullReadReference => ({ ...request().references[0], id: `m${i}` }));
  const r = await owner({ ...request(), references });
  assert.deepEqual(await r.registerFullReads([{ ...references[0], id: "overflow" }]), error("TOO_LARGE"));
  assert.deepEqual(await r.preflight(["m127"]), { wireVersion: 1, status: "ok" });
  assert.deepEqual(await r.preflight(["overflow"]), error("UNKNOWN_CITATION", 0));
  const p = proposal(); p.changes = []; p.additions = Array.from({ length: 64 }, (_, i) => ({ ...p.additions[0], localKey: `k${i}`, parentIds: references.map(r => r.id) }));
  assert.deepEqual(await r.submit(JSON.stringify(p)), error("TOO_LARGE")); assert.deepEqual(await r.finish("clean"), { wireVersion: 1, status: "rejected" });
  for (const operation of ["registerFullReads", "submit", "finish"] as const) {
    const r = await owner(); await r.submit(model());
    const result = operation === "registerFullReads" ? await r.registerFullReads(Array(129).fill(references[0])) : operation === "submit" ? await r.submit("x".repeat(524289)) : await r.finish("invalid" as any);
    assert.deepEqual(result, error("INVALID_REQUEST")); assert.deepEqual(await r.finish("clean"), error("CLOSED"));
  }
});

test("moved maintenance ownership refuses overlap and abandonment suppresses late continuations", async () => {
  for (const operation of ["registerFullReads", "preflight", "submit", "finish"] as const) {
    const r = await owner(); await r.submit(model());
    const pending = operation === "registerFullReads" ? r.registerFullReads([]) : operation === "preflight" ? r.preflight([]) : operation === "submit" ? r.submit(model()) : r.finish("clean");
    assert.deepEqual(await r.registerFullReads(null as any), error("BUSY"));
    r.abandon(); assert.deepEqual(await pending, error("CLOSED")); assert.deepEqual(await r.finish("clean"), error("CLOSED"));
  }
  let r = await raw.createRecorder(wire()); const pending = r.registerFullReads(registration([]));
  assert.throws(() => r.submit(model()), e => e instanceof Error && e.message === "CLOSED");
  r = continued(await pending); assert.equal(JSON.parse((await r.finish("clean")).reply).status, "no_submission");
});

test("narrow synthetic hostile replies close maintenance facade, including forged registration success and late-owner disposal", async () => {
  // Invalid-reply fixture only. All successful product proposals above use the compiled addon.
  const captured = request();
  const read = (ref: FullReadReference) => ({ ...ref, scope: { ...ref.scope, nativeGeneration: ref.scope.nativeGeneration ?? null } });
  const draft = { wireVersion: 1, status: "draft", scope: { ...scope, nativeGeneration: scope.nativeGeneration ?? null }, stage: captured.stage,
    additions: [{ localKey: "new", text: "Proposed text.", importance: "high", proposedClassification: { kind: "not_configured" }, parents: captured.references.slice(0, 2).map(read) }],
    changes: [{ target: read(captured.references[0]), action: { action: "remove", reason: "duplicate", rationale: "Retained elsewhere.", replacements: [{ kind: "addition", localKey: "new" }] } }],
  };
  const mutations: ((r: any) => void)[] = [
    r => { r.scope.sessionId = "foreign"; }, r => { r.stage = "reflection_maintenance"; },
    r => { r.additions[0].parents[0].state = "removed"; }, r => { r.additions[0].parents[0].id = "unknown"; },
    r => { r.additions[0].parents[0].scope.agentId = "foreign"; }, r => { r.additions[0].parents[0].recordKind = "reflection"; },
    r => { r.additions[0].parents = [r.additions[0].parents[0]]; }, r => { r.additions[0].parents[1] = r.additions[0].parents[0]; },
    r => { r.additions[0].localKey = ""; }, r => { r.additions[0].proposedClassification = { state: "not_configured" }; },
    r => { r.changes[0].target.state = "removed"; }, r => { r.changes[0].action.replacements = []; },
    r => { r.changes[0].action.replacements[0].localKey = "a"; },
    r => { r.changes[0].action.replacements = [{ kind: "existing", reference: read(captured.references[0]) }]; },
    r => { r.changes[0].action.replacements.push(r.changes[0].action.replacements[0]); },
    r => { r.changes[0].action = { action: "restore", rationale: "Inactive required." }; },
    r => { r.additions[0].text = "x".repeat(65537); }, r => { r.changes[0].action.rationale = "x".repeat(4097); },
  ];
  for (const mutate of mutations) {
    const result = structuredClone(draft); mutate(result);
    const holder = () => ({ abandon() {}, preflight() {}, registerFullReads() {}, submit() {}, finish: async () => ({ reply: JSON.stringify(result), recorder: null }) });
    const r = created(await createMaintenanceRecorder(async () => holder(), request()));
    assert.deepEqual(await r.finish("clean"), error("INVALID_REPLY")); assert.deepEqual(await r.finish("clean"), error("CLOSED"));
  }
  for (const refs of [[{ ...captured.references[0], state: "removed" }], [{ ...captured.references[0], recordKind: "reflection" }], [captured.references[0], captured.references[0]], [{ ...captured.references[0], scope: { ...scope, agentId: "foreign" } }]]) {
    let disposed = 0;
    const holder = (): any => ({ abandon() { disposed++; }, preflight() {}, submit() {}, finish() {}, registerFullReads: async () => ({ reply: '{"wireVersion":1,"status":"ok"}', recorder: holder() }) });
    const r = created(await createMaintenanceRecorder(async () => holder(), request()));
    assert.deepEqual(await r.registerFullReads(refs as FullReadReference[]), error("INVALID_REPLY")); assert.ok(disposed >= 1);
    assert.deepEqual(await r.finish("clean"), error("CLOSED"));
  }
  let deliver!: (value: unknown) => void; let disposed = 0; let last: unknown;
  const holder = (): any => ({ abandon() { disposed++; }, preflight() {}, finish() {}, registerFullReads() { return new Promise(resolve => { deliver = resolve; }); }, submit(input: unknown) { last = input; return new Promise(resolve => { deliver = resolve; }); } });
  for (const operation of ["registerFullReads", "submit"] as const) {
    const r = created(await createMaintenanceRecorder(async () => holder(), request()));
    const json = '  {"outcome":"incomplete"}  \n';
    const pending = operation === "registerFullReads" ? r.registerFullReads([]) : r.submit(json);
    if (operation === "submit") assert.equal(last, json);
    r.abandon(); deliver({ reply: '{"wireVersion":1,"status":"ok"}', recorder: holder() });
    assert.deepEqual(await pending, error("CLOSED"));
  }
  assert.equal(disposed, 2);
});
