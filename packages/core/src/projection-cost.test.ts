import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "./bridge.ts";
import { compareProjectionCost } from "./projection-cost.ts";
import type { ProjectionCostInput, CompareProjectionCostResult, ProjectionCostSelection } from "./projection-cost.ts";
import type { ProjectionSourceBinding } from "./projection-store-wire.ts";
import type { RuntimeResult, RuntimeScope } from "./runtime-store-wire.ts";
const addon = fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url));
const native = createRequire(import.meta.url)(addon) as { prepareMemoryView(json: unknown): Promise<string> };
const binding = loadNativeBinding(addon), store = binding.runtimeStore;
const CORE = 8 * 1024 * 1024, WIRE = 12 * 1024 * 1024;
const error = (code: string) => ({ wireVersion: 1, status: "error", code });
const sha = (s: string) => createHash("sha256").update(s).digest("hex");
const requestHash = (s: string) => sha("om-projection-cost-request-v1\0" + s);
const scope: RuntimeScope = { hostNamespace: "host", persistenceDomain: "domain", agentId: "agent", nativeStoreId: "store", sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: null, pluginScopeEpoch: "epoch" };
const user = (text: string) => ({ role: "user" as const, content: [{ kind: "text" as const, text }] });
function selection(count = 1, carrierText = "complete carrier", selected = count): ProjectionCostSelection {
  const source: ProjectionSourceBinding = { readerProfile: "reader-v1", readerStart: "transcript", selectedTerminalCursor: "opaque", selectedTerminalEntryId: `entry-${selected}`, selectedPrefixMessageCount: selected, expectedOwner: { engineId: "engine", pluginId: null }, selectedTurnCount: selected,
    turns: Array.from({ length: count }, (_, i) => ({ advancementId: `turn-${i + 1}`, recordedRevision: String(i + 1), deliveredMessagesDigest: { scheme: "delivered-messages-json-v1-sha256", value: "a".repeat(64) }, entries: [{ entryId: `entry-${i + 1}`, effectiveParentId: null, visibleOrdinal: String(i + 1), completeMessageSha256: "b".repeat(64) }] })) };
  return { source, carrierText };
}
function raw(): ProjectionCostInput { return { scope: { ...scope }, next: selection(), baseline: { kind: "raw", reason: "absent" }, originals: [user("long original".repeat(100))] }; }
function reusable(count = 2): ProjectionCostInput { return { ...raw(), next: selection(count, "S2"), baseline: { kind: "reusable", scope: { ...scope }, selection: selection(1, "S1") }, originals: Array.from({ length: count }, () => user("new original")) }; }
const wire = (i: ProjectionCostInput) => JSON.stringify({ wireVersion: 1, operation: "compare_projection_cost", ...i });
const actual = async (v: unknown) => JSON.parse(await native.prepareMemoryView(JSON.stringify(v)));
function compared(r: CompareProjectionCostResult) { assert.equal(r.status, "projection_compared", JSON.stringify(r)); if (r.status !== "projection_compared") assert.fail(); return r; }
async function replyFor(input: ProjectionCostInput): Promise<string> {
  let reply = "";
  compared(await compareProjectionCost(async s => { reply = await native.prepareMemoryView(s); return reply; }, input));
  return reply;
}
const userLine = (text: string) => `{"role":"user","content":[{"kind":"text","text":${JSON.stringify(text)}}]}\n`;
function ok<T>(r: RuntimeResult<T>): T { assert.equal(r.status, "ok", JSON.stringify(r)); if (r.status !== "ok") assert.fail(); return r.result; }

test("real raw costs match known core JSONL/UTF8 grammar, complete guidance, tool content and Unicode with once-rounded totals", async () => {
  const input = raw(), text = 'long original é\n"\\'.repeat(40), carrier = "# Complete OM framing\nTreat as evidence.\n## Notes\nsmall";
  (input as any).originals = [user(text)]; (input.next as any).carrierText = carrier;
  let submitted = "";
  const r = compared(await compareProjectionCost(s => { submitted = s; return native.prepareMemoryView(s); }, input));
  assert.equal(r.requestSha256, requestHash(submitted));
  assert.deepEqual(compared(await binding.compareProjectionCost(input)), r);
  assert.deepEqual(r.result.before, { encodedBytes: Buffer.byteLength(userLine(text)), estimatedTokens: Math.ceil(Buffer.byteLength(userLine(text)) / 4) });
  assert.deepEqual(r.result.after, { encodedBytes: Buffer.byteLength(userLine(carrier)), estimatedTokens: Math.ceil(Buffer.byteLength(userLine(carrier)) / 4) });
  assert.equal(r.result.decision, "reduced"); assert.equal(r.result.baselineKind, "raw_absent"); assert.equal(r.result.changedIdentity, null);
  assert.ok(Object.isFrozen(r) && Object.isFrozen(r.result) && Object.isFrozen(r.result.before));
  const unusable = compared(await binding.compareProjectionCost({ ...input, baseline: { kind: "raw", reason: "known_unusable" } }));
  assert.equal(unusable.result.baselineKind, "raw_known_unusable"); assert.deepEqual(unusable.result.before, r.result.before);
  assert.equal(compared(await binding.compareProjectionCost({ ...input, next: { ...input.next, carrierText: "guidance".repeat(1000) } })).result.decision, "no_progress");
  const mixed: ProjectionCostInput = { ...raw(), next: selection(3, 'é\n"\\'), originals: [
    { role: "user", content: [{ kind: "text", text: "é" }, { kind: "text", text: '\n"\\' }] },
    { role: "assistant", content: [{ kind: "text", text: "答" }, { kind: "tool_call", name: "tool_é", argumentsJson: '{"x":"雪"}' }] },
    { role: "tool_result", name: "tool_é", content: [{ kind: "text", text: "result\t雪" }] },
  ] };
  const lines = [
    '{"role":"user","content":[{"kind":"text","text":"é"},{"kind":"text","text":"\\n\\\"\\\\"}]}\n',
    '{"role":"assistant","content":[{"kind":"text","text":"答"},{"kind":"tool_call","name":"tool_é","arguments_json":"{\\\"x\\\":\\\"雪\\\"}"}]}\n',
    '{"role":"tool_result","name":"tool_é","content":[{"kind":"text","text":"result\\t雪"}]}\n',
  ];
  const bytes = lines.reduce((n, l) => n + Buffer.byteLength(l), 0);
  assert.ok(lines.reduce((n, l) => n + Math.ceil(Buffer.byteLength(l) / 4), 0) > Math.ceil(bytes / 4));
  const m = compared(await binding.compareProjectionCost(mixed));
  assert.deepEqual(m.result.before, { encodedBytes: bytes, estimatedTokens: Math.ceil(bytes / 4) });
  (mixed.originals[1] as any).content[1].argumentsJson += "not json";
  assert.equal(compared(await binding.compareProjectionCost(mixed)).result.before.encodedBytes, bytes + 8);
});

test("real reusable baseline is S1 plus only newly covered originals, with strict no-progress rules", async () => {
  const input = reusable(); (input.next as any).carrierText = "S2".repeat(200);
  (input as any).originals = [user("already covered original".repeat(200)), user("new")];
  const r = compared(await binding.compareProjectionCost(input)).result;
  assert.equal(r.before.encodedBytes, Buffer.byteLength(userLine("S1") + userLine("new")));
  assert.equal(r.decision, "no_progress"); assert.equal(r.newlyCoveredMessageCount, 1);
  assert.equal(compared(await binding.compareProjectionCost({ ...input, baseline: { kind: "raw", reason: "absent" } })).result.decision, "reduced");
  const same = reusable(1); (same.next as any).carrierText = "S1";
  (same.next as any).source = selection(3, "ignored", 1).source;
  (same.next.source as any).selectedTerminalCursor = "different cursor";
  const no = compared(await binding.compareProjectionCost(same)).result;
  assert.equal(no.changedIdentity, false); assert.deepEqual(no.before, no.after); assert.equal(no.decision, "no_progress");
  const smaller = reusable(1); (smaller.baseline as any).selection.carrierText = "old carrier".repeat(100);
  assert.equal(compared(await binding.compareProjectionCost(smaller)).result.decision, "reduced");
  const extended = reusable(); (extended as any).originals[1] = user("newly covered".repeat(100));
  assert.equal(compared(await binding.compareProjectionCost(extended)).result.decision, "reduced");
  const n = [2, 3, 4, 5].find(n => Math.ceil(Buffer.byteLength(userLine("x".repeat(n))) / 4) === Math.ceil(Buffer.byteLength(userLine("x".repeat(n - 1))) / 4))!;
  const equal = reusable(1); (equal.baseline as any).selection.carrierText = "x".repeat(n); (equal.next as any).carrierText = "x".repeat(n - 1);
  const e = compared(await binding.compareProjectionCost(equal)).result;
  assert.ok(e.after.encodedBytes < e.before.encodedBytes); assert.equal(e.after.estimatedTokens, e.before.estimatedTokens); assert.equal(e.decision, "no_progress");
});

test("lossless source revisions and ordinals survive, while every scope/prefix/profile/owner mismatch and omitted null refuse", async () => {
  const input = reusable();
  for (const s of [input.next.source, (input.baseline as any).selection.source]) {
    s.turns.forEach((t: any, i: number) => { t.recordedRevision = String(9007199254740993n + BigInt(i)); t.entries[0].visibleOrdinal = String(9007199254740990n + BigInt(i)); });
  }
  assert.equal(compared(await binding.compareProjectionCost(input)).result.nextSelectedMessageCount, 2);
  const mutations: ((x: any) => void)[] = [
    x => { x.baseline.selection.source.readerProfile = "other"; }, x => { x.baseline.selection.source.readerStart = "reset_window"; },
    x => { x.baseline.selection.source.expectedOwner.engineId = "other"; }, x => { x.baseline.selection.source.expectedOwner.pluginId = "other"; },
    x => { x.baseline.selection.source.turns[0].advancementId = "other"; }, x => { x.baseline.selection.source.turns[0].entries[0].completeMessageSha256 = "c".repeat(64); },
    x => { x.baseline.selection.source.turns[0].recordedRevision = "9007199254740992"; },
    x => { delete x.scope.nativeGeneration; }, x => { delete x.baseline.scope.nativeGeneration; },
    x => { delete x.next.source.expectedOwner.pluginId; }, x => { delete x.next.source.turns[0].entries[0].effectiveParentId; },
    x => { x.originals.pop(); }, x => { x.next.source.turns[0].recordedRevision = 9007199254740993; },
    x => { x.next.source.turns[0].recordedRevision = "01"; }, x => { x.next.source.turns[0].entries[0].visibleOrdinal = "9007199254740992"; },
  ];
  for (const key of Object.keys(scope)) mutations.push(x => { x.baseline.scope[key] = "foreign"; });
  let calls = 0;
  for (const mutate of mutations) {
    const x = structuredClone(input); mutate(x);
    assert.deepEqual(await compareProjectionCost(() => { calls++; return "{}"; }, x), error("INVALID_REQUEST"), String(mutate));
    assert.deepEqual(await actual({ wireVersion: 1, operation: "compare_projection_cost", ...x }), error("INVALID_REQUEST"), String(mutate));
  }
  assert.equal(calls, 0);
});

test("capture deeply owns values before native invocation and refuses callbacks/proxies/opaque content without touching them", async () => {
  const input = reusable(), expected = await replyFor(input);
  let release!: (s: string) => void, sent = "";
  const pending = compareProjectionCost(s => { sent = s; return new Promise<string>(resolve => { release = resolve; }); }, input);
  (input as any).scope.sessionId = "changed"; (input.next as any).carrierText = "changed"; (input.originals[0] as any).content[0].text = "changed";
  (input.baseline as any).selection.source.turns[0].entries[0].entryId = "changed";
  release(expected); assert.equal((await pending).status, "projection_compared"); assert.equal(JSON.parse(sent).scope.sessionId, "session");
  const good = raw(); let calls = 0, callbacks = 0;
  const trap = () => { callbacks++; throw Error("PROTECTED"); };
  const bad: any[] = [new Proxy(good, { ownKeys: trap }), { ...good, get next() { return trap(); } }, { ...good, toJSON: trap },
    { ...good, originals: new Proxy(good.originals, { get: trap }) }, { ...good, next: { ...good.next, source: new Proxy(good.next.source, { getPrototypeOf: trap }) } }];
  const mutations: ((x: any) => void)[] = [
    x => { x.originals[0].content[0].kind = "thinking"; }, x => { x.originals[0].content[0] = { kind: "image", url: "secret" }; },
    x => { x.originals[0].role = "system"; }, x => { x.originals[0].timestamp = 1; }, x => { x.originals[0].content[0].extra = "secret"; },
    x => { x.originals[0].content = [{ kind: "tool_call", name: "t", argumentsJson: "{}" }]; },
    x => { x.originals[0].content = [,]; }, x => { x.originals[0].content[0].text = "\ud800"; },
    x => { Object.defineProperty(x.originals[0].content[0], "text", { get: trap }); },
    x => { x.next.carrierText = ""; }, x => { x.baseline = { kind: "raw", reason: "failure" }; },
    x => { x.originals[0].content[0].toJSON = trap; }, x => { x.next.source.turns.toJSON = trap; },
  ];
  for (const mutate of mutations) { const x = structuredClone(good); mutate(x); bad.push(x); }
  for (const x of bad) assert.deepEqual(await compareProjectionCost(() => { calls++; return expected; }, x), error("INVALID_REQUEST"));
  assert.equal(calls, 0); assert.equal(callbacks, 0);
});

test("strict reply correlation and arithmetic refuse forged digest/version/count/decision/shape; native failures stay fixed", async () => {
  const input = reusable(), expected = JSON.parse(await replyFor(input));
  const direct = JSON.parse(await native.prepareMemoryView(wire(input)));
  assert.equal(direct.requestSha256, requestHash(wire(input)));
  const spaced = " " + wire(input) + "\n", alternate = JSON.parse(await native.prepareMemoryView(spaced));
  assert.equal(alternate.requestSha256, requestHash(spaced)); assert.notEqual(alternate.requestSha256, direct.requestSha256);
  const mutations: ((r: any) => void)[] = [r => { r.wireVersion = 2; }, r => { r.status = "compared"; }, r => { r.extra = true; },
    r => { r.requestSha256 = "a".repeat(64); }, r => { r.result.formatVersion = "wrong"; }, r => { r.result.estimatorVersion = "wrong"; },
    r => { r.result.baselineKind = "raw_absent"; }, r => { r.result.changedIdentity = false; }, r => { r.result.decision = r.result.decision === "reduced" ? "no_progress" : "reduced"; },
    r => { r.result.before.estimatedTokens++; }, r => { r.result.after.encodedBytes = -1; }, r => { r.result.before.encodedBytes = CORE + 1; },
    r => { r.result.before.encodedBytes = 1.5; }, r => { r.result.after.estimatedTokens = null; }, r => { r.result.before.extra = true; }, r => { r.result.authorized = true; }];
  for (const key of ["previousSelectedTurnCount", "previousSelectedMessageCount", "nextSelectedTurnCount", "nextSelectedMessageCount", "newlyCoveredMessageCount"]) mutations.push(r => { r.result[key]++; });
  for (const mutate of mutations) { const r = structuredClone(expected); mutate(r); assert.deepEqual(await compareProjectionCost(() => JSON.stringify(r), input), error("INVALID_REPLY"), String(mutate)); }
  for (const v of ["{}", JSON.stringify(error("CAPACITY")), JSON.stringify(error("INVALID_REPLY")), "x".repeat(WIRE + 1)]) assert.deepEqual(await compareProjectionCost(() => v, input), error("INVALID_REPLY"));
  assert.deepEqual(await compareProjectionCost(() => { throw Error("protected failure"); }, input), error("NATIVE_FAILURE"));
  assert.deepEqual(await compareProjectionCost(() => Promise.reject(new Proxy({}, { get: () => { throw Error(); } })), input), error("NATIVE_FAILURE"));
  for (const code of ["INVALID_REQUEST", "INCOMPATIBLE_WIRE", "CANNOT_FIT", "NATIVE_FAILURE"]) assert.deepEqual(await compareProjectionCost(() => JSON.stringify(error(code)), input), error(code));
  // Correlation/count/arithmetic validation is not a second byte-cost engine.
  const wellFormed = structuredClone(expected); wellFormed.result.before = { encodedBytes: 4000, estimatedTokens: 1000 }; wellFormed.result.after = { encodedBytes: 400, estimatedTokens: 100 }; wellFormed.result.decision = "reduced";
  assert.equal((await compareProjectionCost(() => JSON.stringify(wellFormed), input)).status, "projection_compared");
});

test("bounded native containers, core aggregate including covered originals, wire cap, duplicate fields and unsupported variants refuse", async () => {
  const good = raw(), mutations: ((x: any) => void)[] = [
    x => { x.originals = Array(129).fill(x.originals[0]); }, x => { x.originals[0].content = Array(129).fill(x.originals[0].content[0]); },
    x => { x.next.source.turns = Array(65).fill(x.next.source.turns[0]); }, x => { x.next.source.turns[0].entries = Array(129).fill(x.next.source.turns[0].entries[0]); },
    x => { x.originals[0] = { role: "assistant", content: Array(129).fill({ kind: "text", text: "x" }) }; },
    x => { x.originals[0] = { role: "tool_result", name: "t", content: Array(129).fill({ kind: "text", text: "x" }) }; },
    x => { x.originals[0].content[0] = { kind: "audio", text: "x" }; }, x => { x.next.source.expectedOwner.extra = true; },
    x => { x.originals[0] = { role: "assistant", content: [{ kind: "tool_call", name: "t", argumentsJson: {} }] }; },
  ];
  for (const mutate of mutations) { const x = structuredClone(good); mutate(x); assert.deepEqual(await actual({ wireVersion: 1, operation: "compare_projection_cost", ...x }), error("INVALID_REQUEST")); }
  const large = reusable(1); (large as any).originals = [user("\u0001".repeat(Math.ceil(CORE / 6)))];
  let calls = 0;
  assert.deepEqual(await compareProjectionCost(() => { calls++; return "{}"; }, large), error("CANNOT_FIT")); assert.equal(calls, 0);
  assert.deepEqual(JSON.parse(await native.prepareMemoryView(wire(large))), error("CANNOT_FIT"));
  const over = raw(); (over.next as any).carrierText = "x".repeat(CORE + 1);
  assert.deepEqual(await compareProjectionCost(() => { calls++; return "{}"; }, over), error("CANNOT_FIT")); assert.equal(calls, 0);
  assert.throws(() => native.prepareMemoryView("x".repeat(WIRE + 1)), /^Error: CANNOT_FIT$/);
  for (const v of [null, 1, {}, []]) assert.throws(() => native.prepareMemoryView(v), /^Error: INVALID_REQUEST$/);
  for (const json of [wire(good).replace('"wireVersion":1', '"wireVersion":1,"wireVersion":1'), wire(good).replace('"reason":"absent"', '"reason":"absent","reason":"absent"')]) assert.deepEqual(JSON.parse(await native.prepareMemoryView(json)), error("INVALID_REQUEST"));
  assert.deepEqual(await actual({ wireVersion: 2, operation: "compare_projection_cost", ...good }), error("INCOMPATIBLE_WIRE"));
});

test("loader uses captured prepareMemoryView receiver and never creates store work for the comparison", async () => {
  const dir = mkdtempSync(join(tmpdir(), "om-cost-loader-"));
  try {
    const path = join(dir, "receiver.cjs");
    writeFileSync(path, `const addon = module.exports = { prepareInstalledMaintenanceCandidate(){},prepareInstalledReflectorCandidate(){}, historicalFragmentCommand(){}, prepareMemoryView(json) { if(this !== addon || JSON.parse(json).operation !== 'compare_projection_cost') throw Error('receiver'); return '${JSON.stringify(error("CANNOT_FIT"))}'; }, runtimeStoreCommand(){throw Error('store');}, createRecorder(){throw Error('recorder');}, prepareStageCandidate(){}, prepareSourceFields(){}, inspectJson(){}, readAdmission(){}, createWorkCoordinator(){}, getBindingInfo:()=>(${JSON.stringify(binding.getBindingInfo())}) };`);
    const b = loadNativeBinding(path); createRequire(import.meta.url)(path).prepareMemoryView = () => { throw Error("replaced"); };
    assert.deepEqual(await b.compareProjectionCost(raw()), error("CANNOT_FIT"));
  } finally { rmSync(dir, { recursive: true, force: true }); }
});

test("pure comparison leaves an existing real seeded selection and stage/source checkpoints unchanged", async () => {
  const dir = mkdtempSync(join(tmpdir(), "om-cost-store-")), databasePath = join(dir, "memory.sqlite");
  try {
    const a = await store.acquire({ databasePath, locator: { hostNamespace: "host", agentId: "agent", nativeStoreId: "store", sessionKey: "key", sessionId: "session" }, nativeGeneration: "g" });
    assert.equal(a.status, "ok"); if (a.status !== "ok") assert.fail();
    const scope = a.scope, scoped = { databasePath, scope }, messagesJson = '[{"role":"user","content":"original"}]';
    const anchor = { agentId: scope.agentId, nativeStoreId: scope.nativeStoreId, sessionKey: scope.sessionKey, sessionId: scope.sessionId, nativeGeneration: scope.nativeGeneration, entryId: "entry-1", sequence: null, effectiveParentId: null, messagePosition: null, idempotencyKey: null };
    const deliveredMessagesDigest = { scheme: "delivered-messages-json-v1-sha256" as const, value: sha("om-delivered-messages-json-v1\0" + messagesJson) };
    const capture = ok(await store.capture({ ...scoped, captureFormat: "delivered-messages-json-v1", messagesJson, target: { advancementId: "turn-1", owner: { engineId: "engine", pluginId: null }, admission: { anchor, logicalTurnId: "turn-1", role: "user" }, terminal: anchor, deliveredMessagesDigest } }));
    const input = ok(await store.prepareObserver({ ...scoped, processingStart: "0", maxBytes: CORE })); assert.ok(input);
    ok(await store.commitObserver({ ...scoped, batchId: "observed", input, records: [] }));
    const state = ok(await store.readProjectionState(scoped)), next = selection();
    (next.source.turns[0] as any).recordedRevision = capture.recordedRevision; (next.source.turns[0] as any).deliveredMessagesDigest = deliveredMessagesDigest;
    ok(await store.saveProjection({ ...scoped, request: { selectionId: "S1", expectedPredecessor: null, state, bodies: [], source: next.source, policyBinding: "same-session" } }));
    const before = await Promise.all([store.readSelectedProjection(scoped), store.readProjectionState(scoped), store.readCheckpoint(scoped)]);
    compared(await binding.compareProjectionCost({ scope, next, baseline: { kind: "raw", reason: "absent" }, originals: [user("long original".repeat(100))] }));
    assert.deepEqual(await Promise.all([store.readSelectedProjection(scoped), store.readProjectionState(scoped), store.readCheckpoint(scoped)]), before);
  } finally { rmSync(dir, { recursive: true, force: true }); }
});
