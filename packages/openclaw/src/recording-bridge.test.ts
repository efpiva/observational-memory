import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { CreateRecorderResult, FinishResult, RecorderInvocation, RecorderRequest, RecorderStage } from "@efpiva/observational-memory/bridge";
import { createPolicyBoundary } from "./policy/boundary.ts";
import type { Classification, InputManifest, PolicyContext, PolicyFactory, PolicyHost, PolicyScope } from "@efpiva/observational-memory/policy/types";

const addonPath = fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url));
const require = createRequire(import.meta.url);
interface Continuation { reply: string; recorder: RawRecorder | null }
interface RawRecorder { preflight(input: unknown): Promise<Continuation>; submit(input: unknown): Promise<Continuation>; finish(input: unknown): Promise<Continuation>; abandon(): void }
function continued(result: Continuation): RawRecorder { assert.ok(result.recorder); return result.recorder; }
const raw = require(addonPath) as { createRecorder(input: unknown): Promise<RawRecorder>; NativeRecorder: new () => RawRecorder };
const binding = loadNativeBinding(addonPath);
const scope: PolicyScope = { hostNamespace: "recorder-host", persistenceDomain: "local", agentId: "agent", nativeStoreId: "store", sessionKey: "session-key", sessionId: "session-id", lineageId: "lineage", nativeGeneration: "generation", pluginScopeEpoch: "epoch" };
function request(stage: RecorderStage = "observer"): RecorderRequest {
  return { scope: { ...scope }, stage, references: [
    { kind: "source", scope: { ...scope }, source: { entryId: "shared", contentDigest: "caller-digest", parentEntryId: "parent", sequence: "18446744073709551615", timestamp: { kind: "unix_millis", value: "-9223372036854775808" } } },
    { kind: "source", scope: { ...scope }, source: { entryId: "other", contentDigest: "other-digest", parentEntryId: null, sequence: null, timestamp: { kind: "unknown" } } },
    { kind: "source", scope: { ...scope }, source: { entryId: "zero", contentDigest: "zero-digest", parentEntryId: null, sequence: "0", timestamp: { kind: "unix_millis", value: "0" } } },
    { kind: "source", scope: { ...scope }, source: { entryId: "positive", contentDigest: "positive-digest", parentEntryId: null, sequence: "9007199254740993", timestamp: { kind: "unix_millis", value: "9223372036854775807" } } },
    { kind: "memory", scope: { ...scope }, id: "shared", recordKind: "observation" },
    { kind: "memory", scope: { ...scope }, id: "reflection", recordKind: "reflection" },
  ] };
}
function wire(r: RecorderRequest): string { return JSON.stringify({ wireVersion: 1, ...r, scope: { ...r.scope, nativeGeneration: r.scope.nativeGeneration ?? null }, references: r.references.map(ref => ({ ...ref, scope: { ...ref.scope, nativeGeneration: ref.scope.nativeGeneration ?? null } })) }); }
function model(stage: RecorderStage = "observer", classification: any = { state: "not_configured" }, text = "The deployment failed after the endpoint changed."): string {
  return JSON.stringify({ outcome: "complete", records: [{ text, importance: "high", proposedClassification: classification, [stage === "observer" ? "sourceEntryIds" : "supportingObservationIds"]: ["shared"] }] });
}
function created(result: CreateRecorderResult): RecorderInvocation {
  assert.equal(result.status, "created"); if (result.status !== "created") throw new Error("creation refused"); return result.recorder;
}
function draft(result: FinishResult) { assert.equal(result.status, "draft"); if (result.status !== "draft") throw new Error("draft withheld"); return result; }
const error = (code: string) => ({ wireVersion: 1, status: "error", code });
const fixed = (code: string) => (e: unknown) => e instanceof Error && e.message === code;

// Synthetic invalid-reply/control fixture only. Successful drafts below come from the addon.
const fakeInfo = "prepareInstalledMaintenanceCandidate(){},prepareInstalledReflectorCandidate(){},historicalFragmentCommand(){},prepareMemoryView(){},createWorkCoordinator(){},runtimeStoreCommand(){},prepareStageCandidate(){},prepareSourceFields(){},inspectJson(){},getBindingInfo:()=>({apiVersion:36,historicalFragmentWireVersion:1,memoryViewWireVersion:1,workWireVersion:1,runtimeStoreWireVersion:3,stageWireVersion:3,sourceWireVersion:1,coreVersion:'0.1.0',storeSchemaVersion:23,admissionWireVersion:1,recordingWireVersion:1,jsonWireVersion:1}),readAdmission(){}";

test("real async recorder round-trips both stages, complete classification metadata and lossless source integers", async () => {
  assert.throws(() => new raw.NativeRecorder());
  const classifications = [
    { state: "not_configured" },
    ...["inherited", "inferred", "mixed"].map(basis => ({ state: "classified", catalogId: "catalog", labelIds: ["b", "a"], basis, explanation: null })),
    { state: "classified", catalogId: "catalog", labelIds: ["a"], basis: "mixed", explanation: "" },
    { state: "uncertain", catalogId: null, labelIds: [], basis: null, explanation: "Needs verification" },
    ...["inherited", "inferred", "mixed"].map(basis => ({ state: "uncertain", catalogId: "catalog", labelIds: ["b", "a"], basis, explanation: "Untrusted explanation" })),
  ];
  for (const stage of ["observer", "reflector"] as const) {
    const r = created(await binding.createRecorder(request(stage)));
    try {
      const records = classifications.map((c, i) => JSON.parse(model(stage, c, `Substantive draft ${i}: service endpoint configuration changed.`)).records[0]);
      if (stage === "observer") records[0].sourceEntryIds = ["other", "shared", "zero", "positive"];
      assert.deepEqual(await r.submit(JSON.stringify({ outcome: "complete", records })), { wireVersion: 1, status: "complete", count: records.length });
      const result = draft(await r.finish("clean"));
      assert.deepEqual(result.scope, scope); assert.equal(result.stage, stage);
      assert.ok(Object.isFrozen(result.records));
      for (const [index, record] of result.records.entries()) {
        const { state, ...fields } = classifications[index];
        assert.deepEqual(record.proposedClassification, { kind: state, ...fields });
        assert.ok(Object.isFrozen(record.proposedClassification));
        assert.equal(record.text, records[index].text); assert.equal(record.importance, "high");
        assert.equal("admittedClassification" in record, false); assert.equal("id" in record, false);
        if ("observations" in record) assert.deepEqual(record.observations, [{ scope, id: "shared", recordKind: "observation" }]);
      }
      if ("sources" in result.records[0]) assert.deepEqual(result.records[0].sources, [1, 0, 2, 3].map(index => { const r = request().references[index]; return r.kind === "source" ? r.source : assert.fail(); }));
      assert.deepEqual(await r.finish("clean"), error("CLOSED"));
    } finally { r.abandon(); }
  }
  const nullable = request(); (nullable.scope as any).nativeGeneration = undefined;
  for (const ref of nullable.references) (ref.scope as any).nativeGeneration = undefined;
  const r = created(await binding.createRecorder(nullable));
  try { await r.submit(model()); assert.equal(draft(await r.finish("clean")).scope.nativeGeneration, undefined); }
  finally { r.abandon(); }
});

test("Rust owns replacement, invalid clearing, repair, read-only preflight and clean terminal consumption", async () => {
  const r = created(await binding.createRecorder(request()));
  try {
    await r.submit(model());
    assert.deepEqual(await r.preflight(["unknown"]), { ...error("UNKNOWN_CITATION"), index: 0 });
    assert.deepEqual(await r.preflight([]), { wireVersion: 1, status: "ok" });
    assert.deepEqual(await r.preflight(["other"]), { wireVersion: 1, status: "ok" });
    // Duplicate JSON fields must reach Rust, not be normalized through JSON.parse/stringify.
    const duplicate = model().replace('"importance":"high"', '"importance":"high","importance":"low"');
    assert.deepEqual(await r.submit(duplicate), error("INVALID_JSON"));
    await r.submit(model("observer", undefined, "Replacement after a rejected draft."));
    assert.equal(draft(await r.finish("clean")).records[0].text, "Replacement after a rejected draft.");
  } finally { r.abandon(); }
  const rejected = created(await binding.createRecorder(request()));
  await rejected.submit(model()); await rejected.submit("{"); assert.deepEqual(await rejected.finish("clean"), { wireVersion: 1, status: "rejected" });
  for (const state of ["incomplete", "cannot_fit"] as const) {
    const r = created(await binding.createRecorder(request())); await r.submit(model());
    assert.deepEqual(await r.submit(JSON.stringify({ outcome: state })), { wireVersion: 1, status: state });
    assert.deepEqual(await r.finish("clean"), { wireVersion: 1, status: state });
    const repair = created(await binding.createRecorder(request())); await repair.submit(JSON.stringify({ outcome: state })); await repair.submit(model()); assert.equal(draft(await repair.finish("clean")).records.length, 1);
  }
  const absent = created(await binding.createRecorder(request())); assert.deepEqual(await absent.finish("clean"), { wireVersion: 1, status: "no_submission" });
  const empty = created(await binding.createRecorder(request())); await empty.submit('{"outcome":"complete","records":[]}'); assert.equal(draft(await empty.finish("clean")).records.length, 0);
  for (const ending of ["failure", "cancelled", "length", "nonterminal"] as const) {
    const r = created(await binding.createRecorder(request())); await r.submit(model());
    assert.deepEqual(await r.finish(ending), { wireVersion: 1, status: "withheld", reason: ending });
    assert.deepEqual(await r.submit(model()), error("CLOSED"));
  }
});

test("raw native wire rejects malformed versions, nullability, noncanonical numbers and Unicode without leaked values", async () => {
  const input = JSON.parse(wire(request()));
  const altered = (change: (r: any) => void) => { const r = structuredClone(input); change(r); return JSON.stringify(r); };
  const cases = ["{", JSON.stringify({ ...input, extra: true }),
    altered(r => { delete r.scope.nativeGeneration; }), altered(r => { r.references[0].scope.hostNamespace = "foreign"; }),
    altered(r => { delete r.references[0].source.parentEntryId; }), altered(r => { delete r.references[0].source.sequence; }),
    ...["01", "-0", "-1", "+1", "18446744073709551616", 1].map(n => altered(r => { r.references[0].source.sequence = n; })),
    ...["-0", "01", "+1", "9223372036854775808", "-9223372036854775809", 1].map(n => altered(r => { r.references[0].source.timestamp.value = n; })),
    altered(r => { r.references[1].source.timestamp.extra = true; }), altered(r => { r.scope.agentId = "\ud800"; }),
    altered(r => { r.references[0].source.timestamp = { kind: "unknown", value: "0" }; }),
    altered(r => { r.references.push(r.references[0]); }),
    '{"wireVersion":1,"wireVersion":1,"scope":{}}',
  ];
  for (const input of cases) {
    await assert.rejects(raw.createRecorder(input), e => e instanceof Error && ["INVALID_REQUEST", "FOREIGN_SCOPE", "DUPLICATE_REFERENCE"].includes(e.message));
  }
  await assert.rejects(raw.createRecorder(JSON.stringify({ ...input, wireVersion: 2 })), fixed("INCOMPATIBLE_WIRE"));
  for (const bad of [42, {}, "\ud800", "x".repeat(512 * 1024 + 1), "é".repeat(262145)]) assert.throws(() => raw.createRecorder(bad), e => e instanceof Error && ["INVALID_REQUEST", "TOO_LARGE"].includes(e.message));
  let r = await raw.createRecorder(wire(request()));
  try {
    r = continued(await r.submit(model()));
    const result = await r.preflight("{");
    assert.equal(JSON.parse(result.reply).code, "INVALID_REQUEST"); r = continued(result);
    for (const bad of [42, {}, "\ud800", "x".repeat(512 * 1024 + 1)]) {
      assert.throws(() => r.preflight(bad), e => e instanceof Error && ["INVALID_REQUEST", "TOO_LARGE"].includes(e.message));
    }
    const finished = await r.finish("clean");
    assert.equal(JSON.parse(finished.reply).status, "draft"); assert.equal(finished.recorder, null);
  } finally { r.abandon(); }
});

test("early submit/terminal rejection discards owned work; absent facade ownership returns BUSY before validation", async () => {
  for (const bad of [42, {}, "\ud800", "x".repeat(512 * 1024 + 1)]) {
    let r = await raw.createRecorder(wire(request())); r = continued(await r.submit(model()));
    assert.throws(() => r.submit(bad), e => e instanceof Error && ["INVALID_REQUEST", "TOO_LARGE"].includes(e.message));
    assert.throws(() => r.finish("clean"), fixed("CLOSED")); r.abandon();
    const typed = created(await binding.createRecorder(request())); await typed.submit(model());
    assert.deepEqual(await typed.submit(bad as string), error("INVALID_REQUEST"));
    assert.deepEqual(await typed.finish("clean"), error("CLOSED"));
  }
  for (const typed of [false, true]) {
    if (typed) {
      const r = created(await binding.createRecorder(request())); await r.submit(model()); assert.deepEqual(await r.finish("invalid" as any), error("INVALID_REQUEST")); assert.deepEqual(await r.finish("clean"), error("CLOSED"));
    } else {
      let r = await raw.createRecorder(wire(request())); r = continued(await r.submit(model())); assert.throws(() => r.finish("invalid"), fixed("INVALID_REQUEST")); assert.throws(() => r.finish("clean"), fixed("CLOSED"));
    }
  }
  const rawRecorder = await raw.createRecorder(wire(request()));
  const pending = rawRecorder.submit(model());
  assert.throws(() => rawRecorder.submit(42), fixed("CLOSED"));
  assert.throws(() => rawRecorder.finish("invalid"), fixed("CLOSED"));
  const next = continued(await pending);
  assert.notEqual(next, rawRecorder);
  assert.equal(JSON.parse((await next.finish("clean")).reply).status, "draft");
  const typed = created(await binding.createRecorder(request()));
  const typedPending = typed.submit(model());
  assert.deepEqual(await typed.submit(42 as any), error("BUSY"));
  await typedPending;
  const finishing = typed.finish("clean"); assert.deepEqual(await typed.finish("invalid" as any), error("BUSY"));
  assert.equal(draft(await finishing).records.length, 1);
});

test("more than four independent owning holders need no permits, including after failed creation", async () => {
  const creating = Array.from({ length: 8 }, () => raw.createRecorder(wire(request())));
  const invalid = Array.from({ length: 8 }, () => raw.createRecorder("{}"));
  assert.ok((await Promise.allSettled(invalid)).every(r => r.status === "rejected"));
  const live = await Promise.all(creating);
  try {
    const results = await Promise.all(live.map((r, i) => r.submit(model("observer", undefined, `Independent draft ${i}.`))));
    for (const [i, result] of results.entries()) {
      const next = continued(result); assert.notEqual(next, live[i]);
      assert.throws(() => live[i].preflight(42), fixed("CLOSED"));
      const finished = await next.finish("clean"); assert.equal(finished.recorder, null);
      assert.equal(JSON.parse(finished.reply).records[0].text, `Independent draft ${i}.`);
      assert.throws(() => next.finish("clean"), fixed("CLOSED"));
    }
    const extra = await raw.createRecorder(wire(request())); extra.abandon(); extra.abandon();
    assert.throws(() => extra.submit(model()), fixed("CLOSED"));
  } finally { live.forEach(r => r.abandon()); }
  const typed = await Promise.all(Array.from({ length: 8 }, () => binding.createRecorder(request())));
  typed.map(created).forEach(r => r.abandon());
});

test("raw abandon only drops locally owned state; facade abandon suppresses transferred submit/finish output", async () => {
  for (const operation of ["preflight", "submit", "finish"] as const) {
    let r = await raw.createRecorder(wire(request()));
    if (operation === "finish") r = continued(await r.submit(model()));
    const pending = operation === "preflight" ? r.preflight('{"wireVersion":1,"ids":[]}') : operation === "submit" ? r.submit(model()) : r.finish("clean");
    r.abandon(); r.abandon();
    assert.throws(() => r.preflight('{"wireVersion":1,"ids":[]}'), fixed("CLOSED"));
    const result = await pending;
    assert.equal(JSON.parse(result.reply).status, operation === "preflight" ? "ok" : operation === "submit" ? "complete" : "draft");
    if (operation === "finish") assert.equal(result.recorder, null);
    else { const next = continued(result); next.abandon(); assert.throws(() => next.finish("clean"), fixed("CLOSED")); }
    const typed = created(await binding.createRecorder(request())); if (operation === "finish") await typed.submit(model());
    const typedPending = operation === "preflight" ? typed.preflight([]) : operation === "submit" ? typed.submit(model()) : typed.finish("clean"); typed.abandon();
    assert.deepEqual(await typedPending, error("CLOSED")); assert.deepEqual(await typed.finish("clean"), error("CLOSED"));
  }
});

test("facade snapshots plain inventories and preflight; getters, proxies and bounds never become native input", async () => {
  const input = request(); const expected = structuredClone(input.scope);
  const pending = binding.createRecorder(input);
  (input.scope as any).agentId = "changed"; (input.references[0].scope as any).agentId = "changed";
  if (input.references[0].kind === "source") (input.references[0].source as any).contentDigest = "changed";
  const r = created(await pending);
  try {
    await r.submit(model());
    for (const ids of [new Array(1), ["unknown", ...Array.from({ length: 128 }, () => "a")], ["\ud800"]]) assert.deepEqual(await r.preflight(ids), error("INVALID_REQUEST"));
    assert.deepEqual(draft(await r.finish("clean")).scope, expected);
  } finally { r.abandon(); }
  let touched = false;
  const getter = { ...request(), get stage() { touched = true; return "observer"; } };
  const proxy = new Proxy(request(), { ownKeys() { touched = true; return []; } });
  const s = request(); Object.defineProperty((s.references[0] as any).source, "entryId", { get() { touched = true; return "shared"; } });
  const a = request(); Object.defineProperty(a.references, "0", { get() { touched = true; return {}; } });
  const tooBig = request(); (tooBig as any).references = Array.from({ length: 128 }, (_, i) => ({ kind: "memory", id: `m${i}`, recordKind: "observation", scope: Object.fromEntries(Object.keys(scope).map(k => [k, "x".repeat(1024)])) }));
  for (const bad of [getter, proxy, s, a, tooBig, { ...request(), stage: "maintenance" }, { ...request(), unknown: true }]) assert.deepEqual(await binding.createRecorder(bad as RecorderRequest), error("INVALID_REQUEST"));
  assert.equal(touched, false);
});

test("core count/text/expanded output limits survive the real bridge without partial drafts", async () => {
  const input = request();
  (input as any).references = Array.from({ length: 128 }, (_, i) => ({ kind: "source", scope, source: { entryId: `s${i}`, contentDigest: "x".repeat(1024), parentEntryId: null, sequence: null, timestamp: { kind: "unknown" } } }));
  const r = created(await binding.createRecorder(input));
  try {
    const record = JSON.parse(model()).records[0]; record.sourceEntryIds = Array.from({ length: 128 }, (_, i) => `s${i}`);
    const smallJson = JSON.stringify({ outcome: "complete", records: Array.from({ length: 8 }, () => record) });
    assert.ok(Buffer.byteLength(smallJson) < 16 * 1024);
    assert.deepEqual(await r.submit(smallJson), error("TOO_LARGE"));
    assert.deepEqual(await r.finish("clean"), { wireVersion: 1, status: "rejected" });
  } finally { r.abandon(); }
  for (const kind of ["count", "text"] as const) {
    const r = created(await binding.createRecorder(request())); await r.submit(model());
    const record = JSON.parse(model()).records[0];
    const json = kind === "count" ? JSON.stringify({ outcome: "complete", records: Array.from({ length: 65 }, () => record) }) : model("observer", undefined, "é".repeat(32769));
    assert.deepEqual(await r.submit(json), error("TOO_LARGE")); assert.deepEqual(await r.finish("clean"), { wireVersion: 1, status: "rejected" });
  }
});

test("malformed native replies and unexpected exceptions close the facade with fixed errors", async () => {
  let actual = await raw.createRecorder(wire(request())); actual = continued(await actual.submit(model("observer", { state: "classified", catalogId: "catalog", labelIds: ["b", "a"], basis: "inherited", explanation: null })));
  const real = JSON.parse((await actual.finish("clean")).reply);
  const mutate = (change: (r: any) => void) => { const r = structuredClone(real); change(r); return JSON.stringify(r); };
  const dir = mkdtempSync(join(tmpdir(), "om-recorder-reply-"));
  const replies: unknown[] = ["not JSON", "x".repeat(524289), JSON.stringify({ ...real, wireVersion: 2 }),
    mutate(r => { r.scope.hostNamespace = "foreign"; }), mutate(r => { r.stage = "reflector"; }),
    mutate(r => { r.records[0].sources[0].contentDigest = "forged"; }), mutate(r => { r.records[0].sources[0].sequence = "01"; }),
    mutate(r => { r.records[0].sources[0].sequence = 1; }), mutate(r => { r.records[0].text = "\ud800"; }),
    mutate(r => { delete r.records[0].proposedClassification.basis; }), mutate(r => { delete r.records[0].proposedClassification.explanation; }),
    mutate(r => { r.records[0].proposedClassification.rationale = "SECRET"; }), mutate(r => { r.records[0].proposedClassification.basis = "trusted"; }),
    mutate(r => { r.records[0].sources.push(r.records[0].sources[0]); }),
    JSON.stringify({ wireVersion: 1, status: "error", code: "SECRET" }),
    JSON.stringify({ wireVersion: 1, status: "error", code: "INVALID_CITATION", index: 128 }),
  ];
  try {
    for (const [index, reply] of replies.entries()) {
      const path = join(dir, `${index}.cjs`);
      writeFileSync(path, `module.exports={${fakeInfo},createRecorder:async()=>({abandon(){},preflight(){},submit(){},finish:async()=>({reply:${JSON.stringify(reply)},recorder:null})})}`);
      const r = created(await loadNativeBinding(path).createRecorder(request()));
      assert.deepEqual(await r.finish("clean"), error("INVALID_REPLY")); assert.deepEqual(await r.finish("clean"), error("CLOSED"));
    }
    const path = join(dir, "throws.cjs");
    writeFileSync(path, `module.exports={${fakeInfo},createRecorder:async()=>({abandon(){},preflight(){},finish(){},submit(){throw new Error('SECRET/path')}})}`);
    const r = created(await loadNativeBinding(path).createRecorder(request()));
    assert.deepEqual(await r.submit(model()), error("NATIVE_FAILURE")); assert.deepEqual(await r.finish("clean"), error("CLOSED"));
    const malformed = join(dir, "capability.cjs"); writeFileSync(malformed, `module.exports={${fakeInfo},createRecorder:async()=>({abandon(){}})}`);
    assert.deepEqual(await loadNativeBinding(malformed).createRecorder(request()), error("INVALID_REPLY"));
    // Transport envelopes are not the recording JSON wire. Reject legacy,
    // missing, accessor/proxy and wrong-lifecycle holders without reading data.
    const envelopes: [string, "preflight" | "submit" | "finish", number][] = [
      [JSON.stringify('{"wireVersion":1,"status":"ok"}'), "preflight", 0],
      ["null", "submit", 0],
      ['({reply:\'{"wireVersion":1,"status":"ok"}\'})', "preflight", 0],
      ['({reply:\'{"wireVersion":1,"status":"ok"}\',recorder:null})', "preflight", 0],
      ['({reply:\'{"wireVersion":1,"status":"ok"}\',get recorder(){module.exports.touched++;throw new Error("SECRET")}})', "preflight", 0],
      ['new Proxy({}, {ownKeys(){module.exports.touched++;throw new Error("SECRET")}})', "submit", 0],
      ['({reply:\'{"wireVersion":1,"status":"ok"}\',recorder:next(),extra:true})', "preflight", 1],
      ['({reply:"not JSON",recorder:next()})', "submit", 1],
      ['({reply:\'{"wireVersion":1,"status":"no_submission"}\',recorder:next()})', "finish", 1],
      ['({reply:\'{"wireVersion":1,"status":"ok"}\',recorder:{abandon(){module.exports.disposed++}}})', "preflight", 1],
      ['({reply:\'{"wireVersion":1,"status":"ok"}\',recorder:original})', "preflight", 0],
    ];
    for (const [i, [expression, operation, disposed]] of envelopes.entries()) {
      const path = join(dir, `envelope-${i}.cjs`);
      writeFileSync(path, `function next(){return {abandon(){module.exports.disposed++},preflight(){},submit(){},finish(){}}} let original; module.exports={${fakeInfo},touched:0,disposed:0,createRecorder:async()=>original={abandon(){},preflight:async()=>${expression},submit:async()=>${expression},finish:async()=>${expression}}}`);
      const control = require(path);
      const r = created(await loadNativeBinding(path).createRecorder(request()));
      const pending = operation === "preflight" ? r.preflight([]) : operation === "submit" ? r.submit(model()) : r.finish("clean");
      assert.deepEqual(await pending, error("INVALID_REPLY"), `envelope ${i}`);
      assert.deepEqual(await r.finish("clean"), error("CLOSED"));
      assert.equal(control.touched, 0); assert.equal(control.disposed, disposed);
    }
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test("TS post-await fence disposes late continuation holders and forwards raw model JSON unchanged", async () => {
  const dir = mkdtempSync(join(tmpdir(), "om-recorder-delivery-")); const path = join(dir, "control.cjs");
  writeFileSync(path, `let deliver; function holder(){return {abandon(){module.exports.abandoned++},preflight(){return new Promise(r=>deliver=r)},submit(input){module.exports.last=input;return new Promise(r=>deliver=r)},finish(){return new Promise(r=>deliver=r)}}} module.exports={${fakeInfo},last:null,abandoned:0,holder,deliver(value){deliver(value)},createRecorder:async()=>holder()}`);
  const control = require(path);
  try {
    for (const operation of ["preflight", "submit", "finish"] as const) {
      const r = created(await loadNativeBinding(path).createRecorder(request()));
      const unchanged = '  {"outcome":"incomplete"}  \n';
      const pending = operation === "preflight" ? r.preflight([]) : operation === "submit" ? r.submit(unchanged) : r.finish("clean");
      if (operation === "submit") assert.equal(control.last, unchanged);
      const reply = JSON.stringify(operation === "preflight" ? { wireVersion: 1, status: "ok" } : operation === "submit" ? { wireVersion: 1, status: "incomplete" } : { wireVersion: 1, status: "no_submission" });
      control.deliver({ reply, recorder: operation === "finish" ? null : control.holder() });
      r.abandon(); r.abandon(); assert.deepEqual(await pending, error("CLOSED"));
      assert.deepEqual(await r.finish("clean"), error("CLOSED"));
    }
    // Only the two late owning continuations are disposed. Consumed holders
    // have no locally retained recorder, and finish has no continuation.
    assert.equal(control.abandoned, 2);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test("actual addon drafts enter policy admission with an independent complete synthetic manifest including uncited orientation", async () => {
  const context: PolicyContext = { scope, policyRevision: "synthetic-revision", classificationMode: "required", trustedCaller: "synthetic-caller" };
  const nc: Classification = { kind: "not_configured" };
  const low: Classification = { kind: "classified", catalogId: "fixture", labelIds: ["low"], basis: "inherited", explanation: "Model claim, not authority" };
  const high: Classification = { kind: "classified", catalogId: "fixture", labelIds: ["high"], basis: "mixed", explanation: "Trusted synthetic conservative result" };
  let observed: InputManifest | undefined;
  const host: PolicyHost = { apiVersion: 3, resolvePolicyContext: () => context, authorizeAccess: () => ({ status: "allowed" }), attachExposure: () => ({ status: "denied" }), resolveStorage: () => ({ status: "denied" }), subscribeInvalidation: () => () => {} };
  const factory: PolicyFactory = { apiVersion: 3, create: () => ({ apiVersion: 3, authorizeAccess: () => ({ status: "allowed" }), authorizeExposure: () => ({ status: "denied" }), authorizeStorage: () => ({ status: "denied" }), admitClassification(_c, request) {
    observed = request.manifest;
    const hasHigh = request.manifest.some(item => item.classification.kind === "classified" && item.classification.labelIds.includes("high"));
    return { status: "allowed", value: request.proposed.kind === "not_configured" ? nc : hasHigh ? high : low };
  } }) };
  const result = createPolicyBoundary(scope, host, factory); assert.equal(result.status, "allowed"); if (result.status !== "allowed") assert.fail(); const policy = result.value;
  try {
    // This manifest is an independent fixture assertion, NOT derived from citations.
    for (const stage of ["observer", "reflector"] as const) {
      const manifest: InputManifest = [
        { kind: stage === "observer" ? "source" : "observation", id: "shared", scope, contentDigest: "synthetic-full-input", classification: low },
        { kind: "orientation", id: "uncited-orientation", scope, contentDigest: "synthetic-orientation", classification: high },
      ];
      const r = created(await binding.createRecorder(request(stage)));
      const { kind: _kind, ...fields } = low;
      await r.submit(model(stage, { state: "classified", ...fields }));
      const proposed = draft(await r.finish("clean")).records[0].proposedClassification;
      const admission = await policy.admitClassification({ manifest, proposed });
      assert.equal(admission.status, "allowed"); if (admission.status !== "allowed") assert.fail();
      assert.deepEqual(observed, manifest); assert.equal(observed?.length, 2);
      assert.deepEqual(admission.value.proposed, low); assert.deepEqual(admission.value.admitted, high);
      assert.notEqual(admission.value.proposed, admission.value.admitted); assert.deepEqual(proposed, low);
    }
    const r = created(await binding.createRecorder(request())); await r.submit(model()); const proposed = draft(await r.finish("clean")).records[0].proposedClassification;
    assert.deepEqual(await policy.admitClassification({ manifest: [], proposed }), { status: "denied", code: "classification_mode" });
  } finally { policy.dispose(); }
});
