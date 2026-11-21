import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import { prepareSourceFields } from "@efpiva/observational-memory/source-prepare";
import type { SourcePrepareRequest } from "@efpiva/observational-memory/source-prepare";
import { prepareSourceBatch, SOURCE_SELECTION_PROFILE } from "./host/source-prepare.ts";
import { SOURCE_EVENT_PROFILE } from "./host/source-event.ts";
const addon = fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url));
const binding = loadNativeBinding(addon);
const native = createRequire(import.meta.url)(addon) as { prepareSourceFields(input: unknown): Promise<string>; inspectJson(input: string): Promise<string> };
const MAX = 2 * 1024 * 1024;
const capture = (id: string, message: unknown, fields = {}) => JSON.stringify({ type: "message", id, parentId: null, timestamp: "envelope-time", message, ...fields });
const source = () => ({ sourceId: "claim", capturedJson: '{"v":null,"secret":"DO_NOT_EXPOSE"}', objectPaths: [[]], valuePaths: [["v"]], excludedPaths: [["secret"]] });
const request = (): SourcePrepareRequest => ({ sources: [source()], maxOutputBytes: MAX });
const wire = (r = request()) => JSON.stringify({ wireVersion: 1, ...r });
const prepare = (captures: readonly string[], max = MAX) => prepareSourceBatch(binding, SOURCE_EVENT_PROFILE, captures, max);
async function ok(captures: string[]) {
  const r = await prepare(captures); assert.equal(r.status, "prepared_candidate"); if (r.status !== "prepared_candidate") assert.fail();
  assert.equal(r.completeness, "unassessed"); assert.equal(r.selectionProfile, SOURCE_SELECTION_PROFILE);
  assert.equal(r.bodyBytes, Buffer.byteLength(r.body));
  assert.ok(Object.isFrozen(r)); assert.ok(Object.isFrozen(r.excluded));
  for (const e of r.excluded) { assert.ok(Object.isFrozen(e)); assert.ok(Object.isFrozen(e.paths)); for (const p of e.paths) assert.ok(Object.isFrozen(p)); }
  return r;
}
type BodySource = { sourceId: string; fields: { path: (string | number)[]; valueJson: string }[] };
const bodySources = (body: string): BodySource[] => JSON.parse(body).sources;
const field = (s: BodySource, path: (string | number)[]) => s.fields.find(f => JSON.stringify(f.path) === JSON.stringify(path))?.valueJson;

test("actual addon connects pinned normalization to full ordered protected fields and exact arbitrary payloads", async () => {
  const raw = '{ "n":9007199254740993,"n":1e400,"e":1.20E+03,"s":"\\u0061" }';
  const assistant = `{"type":"message","id":"z","parentId":null,"timestamp":1e3,"appendMode":"side","supersedesEntryId":"prior","message":{"role":"assistant","timestamp":1.20E+03,"stopReason":"error","endTurn":false,"turnId":"t","errorMessage":"full failure","errorCode":null,"errorType":"kind","errorBody":${raw},"retryAfterMs":0,"diagnostics":${raw},"api":"SECRET_API","provider":"SECRET_PROVIDER","model":"SECRET_MODEL","responseModel":"SECRET_RESPONSE_MODEL","responseAccessProgram":"SECRET_PROGRAM","responseId":"SECRET_RESPONSE_ID","providerReplay":{"opaque":"SECRET_REPLAY"},"usage":{"secret":"SECRET_USAGE"},"content":[{"type":"text","text":" full\\ntext ","textSignature":"SECRET_TEXT"},{"type":"thinking","thinking":" plain thinking ","redacted":false,"thinkingSignature":"SECRET_THINKING","openclawReasoningReplay":{"v":1,"source":"openai-responses","provider":"SECRET_REPLAY_PROVIDER","api":"SECRET_REPLAY_API","model":"SECRET_REPLAY_MODEL"}},{"type":"toolCall","id":"call","name":"tool","arguments":${raw},"async":true,"executionMode":"parallel","thoughtSignature":"SECRET_CALL"}]}}`;
  const tool = `{"type":"message","id":"a","parentId":"z","message":{"role":"toolResult","toolCallId":"call","toolName":"tool","isError":true,"details":${raw},"content":[{"type":"text","text":"full outcome"}]}}`;
  const r = await ok([assistant, tool]);
  const [a, t] = bodySources(r.body);
  assert.deepEqual([a.sourceId, t.sourceId], ["z", "a"]);
  assert.deepEqual(a.fields.slice(0, 8).map(f => f.path), [["type"], ["id"], ["parentId"], ["timestamp"], ["appendMode"], ["supersedesEntryId"], ["message", "role"], ["message", "timestamp"]]);
  assert.equal(field(a, ["timestamp"]), "1e3"); assert.equal(field(a, ["message", "timestamp"]), "1.20E+03");
  assert.equal(field(a, ["message", "errorBody"]), raw); assert.equal(field(a, ["message", "diagnostics"]), raw);
  assert.equal(field(a, ["message", "errorCode"]), "null");
  assert.equal(field(a, ["message", "content", 0, "text"]), '" full\\ntext "');
  assert.equal(field(a, ["message", "content", 1, "thinking"]), '" plain thinking "');
  assert.equal(field(a, ["message", "content", 1, "redacted"]), "false");
  assert.equal(field(a, ["message", "content", 2, "arguments"]), raw);
  assert.equal(field(a, ["message", "content", 2, "async"]), "true");
  assert.equal(field(a, ["message", "content", 2, "executionMode"]), '"parallel"');
  assert.equal(field(t, ["message", "details"]), raw); assert.equal(field(t, ["message", "isError"]), "true");
  assert.equal(field(t, ["message", "content", 0, "text"]), '"full outcome"');
  assert.ok(!r.body.includes("SECRET")); assert.ok(!JSON.stringify(r.excluded).includes("SECRET"));
  assert.deepEqual(r.excluded, [{ sourceId: "z", paths: [
    ...["api", "provider", "model", "responseModel", "responseAccessProgram", "responseId", "providerReplay", "usage"].map(k => ["message", k]),
    ["message", "content", 0, "textSignature"], ["message", "content", 1, "thinkingSignature"], ["message", "content", 1, "openclawReasoningReplay"], ["message", "content", 2, "thoughtSignature"],
  ] }, { sourceId: "a", paths: [] }]);
});
test("source order, empty assistants, absent/null metadata, user markers and timestamp spelling survive", async () => {
  const r = await ok([
    capture("later", { role: "assistant", content: [], stopReason: null, timestamp: "unsupported" }, { timestamp: "later" }),
    capture("earlier", { role: "user", content: "", synthetic: false, runtimeContext: null, runtimeContextCarrier: {}, runtimeContextCarrierRetained: true, operatorMessage: null }, { timestamp: "earlier" }),
    capture("tool", { role: "toolResult", content: [], toolCallId: "c", toolName: "t", isError: false, details: null }),
    capture("toolAbsent", { role: "toolResult", content: [], toolCallId: "c", toolName: "t", isError: false }),
  ]);
  const [a, u, t, absent] = bodySources(r.body);
  assert.deepEqual(bodySources(r.body).map(s => s.sourceId), ["later", "earlier", "tool", "toolAbsent"]);
  assert.equal(field(a, ["message", "content"]), "[]"); assert.equal(field(a, ["message", "stopReason"]), "null");
  assert.equal(field(a, ["message", "timestamp"]), '"unsupported"'); assert.equal(field(u, ["message", "timestamp"]), undefined);
  assert.equal(field(u, ["message", "content"]), '""'); assert.equal(field(u, ["message", "runtimeContext"]), "null");
  assert.deepEqual(u.fields.slice(5, 10).map(f => f.path), ["synthetic", "runtimeContext", "runtimeContextCarrier", "runtimeContextCarrierRetained", "operatorMessage"].map(k => ["message", k]));
  assert.equal(field(t, ["message", "details"]), "null"); assert.equal(field(absent, ["message", "details"]), undefined);
});
test("unknown/wrong-container/media/redacted evidence refuses whole batch without leaking evidence", async () => {
  const good = capture("good", { role: "user", content: "complete prefix" });
  for (const json of [
    capture("bad", { role: "assistant", content: [], unknown: "SECRET" }),
    capture("bad", { role: "assistant", content: [] }, { unknown: "SECRET" }),
    ...["__openclaw", "openclawDelivery", "provider", "usage"].map(k => capture("bad", { role: "user", content: "x", [k]: "SECRET" })),
    capture("bad", { role: "user", content: [{ type: "image", data: "SECRET", mimeType: "image/png" }] }),
    capture("bad", { role: "assistant", content: [{ type: "thinking", thinking: "SECRET", redacted: true, thinkingSignature: "SECRET" }] }),
    ...["signature", "partialJson", "thinkingSignature"].map(k => capture("bad", { role: "assistant", content: [{ type: "toolCall", id: "c", name: "t", arguments: {}, [k]: "SECRET" }] })),
    capture("bad", { role: "user", content: [{ type: "text", text: "x", unknown: "SECRET" }] }),
  ]) assert.deepEqual(await prepare([good, json]), { status: "refused", code: "UNRESOLVED_SOURCE" });
  for (const json of ["{", capture("bad", { role: "assistant", content: "legacy" }), '{"type":"session","version":3,"id":"s"}',
    capture("bad", { role: "user", content: "x" }).replace('"role":"user"', '"role":"user","ro\\u006ce":"user"'),
  ]) { const r = await prepare([good, json]); assert.equal(r.status, "refused"); assert.ok(!JSON.stringify(r).includes("SECRET")); }
});
test("actual preparation wire is strict and bounded without shared pure-JSON permits", async () => {
  for (const v of [42, {}, "\ud800"]) assert.throws(() => native.prepareSourceFields(v), /^Error: INVALID_REQUEST$/);
  assert.throws(() => native.prepareSourceFields("x".repeat(5 * 1024 * 1024 + 1)), /^Error: CANNOT_FIT$/);
  for (const v of ["{}", JSON.stringify({ wireVersion: 1, ...request(), extra: true }), JSON.stringify({ wireVersion: 1, sources: [{ ...source(), extra: 1 }], maxOutputBytes: MAX }),
    JSON.stringify({ wireVersion: 1, ...request(), maxOutputBytes: 1.5 }), JSON.stringify({ wireVersion: 1, sources: Array(17).fill(source()), maxOutputBytes: MAX }),
    JSON.stringify({ wireVersion: 1, sources: [{ ...source(), valuePaths: [[-1]] }], maxOutputBytes: MAX })]) {
    assert.equal(JSON.parse(await native.prepareSourceFields(v)).code, "INVALID_REQUEST");
  }
  assert.equal(JSON.parse(await native.prepareSourceFields(JSON.stringify({ wireVersion: 2, ...request() }))).code, "INCOMPATIBLE_WIRE");
  const iw = JSON.stringify({ wireVersion: 1, capturedJson: "{}", objectPaths: [], valuePaths: [] });
  for (const pw of [wire(), "{}", wire({ ...request(), maxOutputBytes: 1 })]) {
    const pending = Array.from({ length: 4 }, () => [native.prepareSourceFields(pw), native.inspectJson(iw)]).flat();
    const results = await Promise.all(pending);
    for (let i = 1; i < results.length; i += 2) assert.equal(JSON.parse(results[i]).status, "ok");
    assert.equal(JSON.parse(await native.prepareSourceFields(wire())).status, "ok");
  }
});
test("facade and pinned adapter snapshot plain dense inputs before awaiting, and own immutable replies", async () => {
  const s = source(); const pending = binding.prepareSourceFields({ sources: [s], maxOutputBytes: MAX });
  s.sourceId = "mutated"; s.valuePaths[0][0] = "mutated"; s.excludedPaths[0][0] = "mutated";
  const r = await pending; assert.equal(r.status, "ok"); if (r.status !== "ok") assert.fail();
  assert.equal(bodySources(r.body)[0].sourceId, "claim"); assert.ok(Object.isFrozen(r)); assert.ok(Object.isFrozen(r.excluded[0].paths[0]));
  const captures = [capture("a", { role: "user", content: "first" }), capture("b", { role: "user", content: "second" })];
  const batch = prepare(captures); captures[1] = "{";
  const result = await batch; assert.equal(result.status, "prepared_candidate");
  let touched = false;
  const getter = { ...source(), get capturedJson() { touched = true; return "{}"; } };
  for (const value of [{ ...request(), sources: [getter] }, { ...request(), sources: new Array(1) }, Object.create(request()),
    new Proxy(request(), { ownKeys() { touched = true; return []; } }), { ...request(), sources: [{ ...source(), capturedJson: "\ud800" }] }]) {
    assert.deepEqual(await binding.prepareSourceFields(value as SourcePrepareRequest), { wireVersion: 1, status: "error", code: "INVALID_REQUEST" });
  }
  const badArray = ["{}"]; Object.defineProperty(badArray, "0", { get() { touched = true; return "{}"; } });
  assert.deepEqual(await prepare(badArray), { status: "refused", code: "INVALID_REQUEST" });
  assert.equal(touched, false);
});
test("facade refuses malformed/mismatched bodies, audits and exception replies with fixed codes", async () => {
  const valid = JSON.parse(await native.prepareSourceFields(wire()));
  const variants = ["{", "\ud800", JSON.stringify({ ...valid, extra: true }), JSON.stringify({ ...valid, wireVersion: 2 }),
    JSON.stringify({ ...valid, bodyBytes: valid.bodyBytes + 1 }), JSON.stringify({ ...valid, excluded: [] }),
    JSON.stringify({ ...valid, excluded: [{ sourceId: "wrong", paths: [["secret"]] }] }),
    JSON.stringify({ ...valid, excluded: [{ sourceId: "claim", paths: [["wrong"]] }] }),
    JSON.stringify({ wireVersion: 1, status: "error", code: "SECRET" }), JSON.stringify({ wireVersion: 1, status: "error", code: "INVALID_REPLY" }),
  ];
  for (const change of [
    (b: any) => { b.format = "wrong"; }, (b: any) => { b.sources[0].sourceId = "wrong"; },
    (b: any) => { b.sources[0].fields = []; }, (b: any) => { b.sources[0].fields[0].path = ["wrong"]; },
    (b: any) => { b.sources[0].fields[0].valueJson = "{"; }, (b: any) => { b.sources[0].fields[0].extra = "SECRET"; },
  ]) { const b = JSON.parse(valid.body); change(b); const body = JSON.stringify(b); variants.push(JSON.stringify({ ...valid, body, bodyBytes: Buffer.byteLength(body) })); }
  for (const reply of variants) assert.deepEqual(await prepareSourceFields(() => reply, request()), { wireVersion: 1, status: "error", code: "INVALID_REPLY" });
  assert.deepEqual(await prepareSourceFields(() => { throw new Error("SECRET"); }, request()), { wireVersion: 1, status: "error", code: "NATIVE_FAILURE" });
  assert.deepEqual(await prepareSourceFields(() => { throw new Error("CAPACITY"); }, request()), { wireVersion: 1, status: "error", code: "CAPACITY" });
});
test("batch, path, capture, partition and exact encoded output ceilings refuse without truncation", async () => {
  const json = capture("a", { role: "user", content: "é\\\"".repeat(100) });
  const full = await ok([json]); assert.equal((await prepare([json], full.bodyBytes)).status, "prepared_candidate");
  assert.deepEqual(await prepare([json], full.bodyBytes - 1), { status: "refused", code: "CANNOT_FIT" });
  for (const captures of [[], Array(17).fill(json), [json, json], [capture("a", { role: "user", content: "x".repeat(1100000) }), capture("b", { role: "user", content: "x".repeat(1100000) })]]) assert.equal((await prepare(captures)).status, "refused");
  for (const sources of [
    [{ ...source(), valuePaths: [["v"], ["v"]] }], [{ ...source(), excludedPaths: [["v"]] }],
    [{ ...source(), valuePaths: [["v"]], excludedPaths: [["v", "child"]] }],
    [{ ...source(), valuePaths: [[]] }], [{ ...source(), excludedPaths: [[]] }],
    [{ ...source(), objectPaths: Array(512).fill([]) }],
  ]) assert.equal((await binding.prepareSourceFields({ sources, maxOutputBytes: MAX })).status, "error");
});
