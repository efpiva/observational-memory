import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import { inspectJson } from "@efpiva/observational-memory/source-json";
import type { JsonInspectRequest } from "@efpiva/observational-memory/source-json";
import { normalizeSourceContent } from "./host/source-content.ts";
import { SOURCE_EVENT_PROFILE } from "./host/source-event.ts";
const addon = fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url));
const binding = loadNativeBinding(addon);
const native = createRequire(import.meta.url)(addon) as { inspectJson(input: unknown): Promise<string> };
const wire = (capturedJson: string, objectPaths: unknown[] = [], valuePaths: unknown[] = []) => JSON.stringify({ wireVersion: 1, capturedJson, objectPaths, valuePaths });
const capture = (message: unknown, fields = {}) => JSON.stringify({ type: "message", id: "e", parentId: null, timestamp: "envelope-time", message, ...fields });
const normalize = (json: string) => normalizeSourceContent(binding, SOURCE_EVENT_PROFILE, json);
async function ok(json: string) {
  const r = await normalize(json); assert.equal(r.status, "normalized_subset"); if (r.status !== "normalized_subset") assert.fail();
  assert.equal(r.completeness, "unassessed"); assert.equal(r.protectedCapture.capturedJson, json);
  assert.ok(Object.isFrozen(r)); assert.ok(Object.isFrozen(r.envelope)); assert.ok(Object.isFrozen(r.content));
  for (const b of r.content) assert.ok(Object.isFrozen(b));
  return r;
}
test("real addon preserves opaque numeric/duplicate/escape spelling, null and ordered extraction", async () => {
  const payload = '{ "n":9007199254740993,"n":1e400,"e":1.20E+03,"s":"\\u0061","a":[1, 2] }';
  const r = await binding.inspectJson({ capturedJson: ` {"p":${payload},"a":[null]} `, objectPaths: [[]], valuePaths: [["p"], ["a", 0]] });
  assert.deepEqual(r, { wireVersion: 1, status: "ok", values: [payload, "null"] });
  assert.ok(r.status === "ok" && Object.isFrozen(r.values));
  for (const [source, objects, values, code] of [
    ['{"a":0,"\\u0061":1}', [[]], [], "AMBIGUOUS_OBJECT"],
    ['{"a":null}', [], [["missing"]], "INVALID_PATH"],
    ['{"a":null}', [["a"]], [], "INVALID_PATH"],
    ['[0]', [], [[1]], "INVALID_PATH"],
    ['[0]', [], [["0"]], "INVALID_PATH"],
    ['{} trailing', [], [], "INVALID_JSON"],
  ] as const) assert.deepEqual(JSON.parse(await native.inspectJson(wire(source, [...objects], [...values]))), { wireVersion: 1, status: "error", code });
});
test("native transport is strict and byte-bounded without shared concurrency permits", async () => {
  for (const value of [42, {}, "\ud800"]) assert.throws(() => native.inspectJson(value), /^Error: INVALID_REQUEST$/);
  assert.throws(() => native.inspectJson("x".repeat(5 * 1024 * 1024 + 1)), /^Error: CANNOT_FIT$/);
  for (const input of ['{}', '{"wireVersion":1,"wireVersion":1}', JSON.stringify({ wireVersion: 1, capturedJson: "{}", objectPaths: [], valuePaths: [], extra: true }),
    wire("{}", [], [[-1]]), wire("{}", [], [[4294967296]]), wire("{}", [], [[true]]), wire("{}", [], [["\ud800"]]), wire("{}", [], [Array(17).fill("a")])]) {
    assert.equal(JSON.parse(await native.inspectJson(input)).code, "INVALID_REQUEST");
  }
  assert.equal(JSON.parse(await native.inspectJson(wire("{}", Array(513).fill([])))).code, "INVALID_REQUEST");
  const wrongVersion = JSON.parse(wire("{}")); wrongVersion.wireVersion = 2;
  assert.equal(JSON.parse(await native.inspectJson(JSON.stringify(wrongVersion))).code, "INCOMPATIBLE_WIRE");
  for (const input of [wire("{}"), "{}"]) {
    const results = await Promise.all(Array.from({ length: 8 }, () => native.inspectJson(input)));
    for (const result of results) assert.equal(JSON.parse(result).status, input === "{}" ? "error" : "ok");
    assert.equal(JSON.parse(await native.inspectJson(wire("{}"))).status, "ok");
  }
});
test("facade captures owned paths and refuses getters, inheritance, proxies, malformed replies", async () => {
  const request = { capturedJson: '{"a":null}', objectPaths: [[]], valuePaths: [["a"]] };
  const pending = binding.inspectJson(request); request.valuePaths[0][0] = "changed";
  assert.deepEqual(await pending, { wireVersion: 1, status: "ok", values: ["null"] });
  let touched = false;
  for (const input of [{ ...request, get capturedJson() { touched = true; return "{}"; } }, new Proxy(request, { ownKeys() { touched = true; return []; } }),
    Object.create(request), { ...request, valuePaths: new Array(1) }, { ...request, capturedJson: "\ud800" }, { ...request, extra: true }]) {
    assert.equal((await binding.inspectJson(input as JsonInspectRequest)).status, "error");
  }
  assert.equal(touched, false);
  const good = { capturedJson: "null", objectPaths: [], valuePaths: [[]] };
  for (const reply of ["{", "\ud800", JSON.stringify({ wireVersion: 1, status: "ok", values: [] }), JSON.stringify({ wireVersion: 1, status: "ok", values: ["{"] }),
    JSON.stringify({ wireVersion: 1, status: "ok", values: ["null"], extra: true }), JSON.stringify({ wireVersion: 2, status: "ok", values: ["null"] }),
    JSON.stringify({ wireVersion: 1, status: "error", code: "SECRET" }), "x".repeat(5*1024*1024+1)]) {
    assert.deepEqual(await inspectJson(() => reply, good), { wireVersion: 1, status: "error", code: "INVALID_REPLY" });
  }
  assert.deepEqual(await inspectJson(() => { throw new Error("SECRET"); }, good), { wireVersion: 1, status: "error", code: "NATIVE_FAILURE" });
});
test("all roles retain ordered content, raw payloads, opaque inventories and empty assistant", async () => {
  const user = await ok(capture({ role: "user", content: [{ type: "text", text: " full\ntext ", textSignature: "opaque" }, { type: "image", data: "not-decoded", mimeType: "image/png", unknown: 1 }],
    timestamp: -123, synthetic: false, runtimeContext: null, isRuntimeContext: 1, isRuntimeContextMessage: false, operatorMessage: {}, __openclaw: { media: { path: "/never/read", url: "https://never.fetch" } } }, { extraEntry: true }));
  assert.deepEqual(user.content, [{ kind: "text", text: " full\ntext " }, { kind: "image", data: "not-decoded", mimeType: "image/png", examination: "unexamined" }]);
  assert.deepEqual(user.bodyTimestamp, { kind: "unix_millis", value: "-123" });
  assert.equal(user.envelope.timestamp, "envelope-time");
  assert.deepEqual(user.uninterpretedFields.entry, ["extraEntry"]);
  assert.deepEqual(user.uninterpretedFields.blocks, [["textSignature"], ["unknown"]]);
  assert.equal(user.markerPresence.openclawMetadata, true); assert.ok(["synthetic", "runtimeContext", "isRuntimeContext", "isRuntimeContextMessage", "operatorMessage"].every(k => user.markerPresence.userFields.includes(k)));
  assert.ok(user.uninterpretedFields.message.includes("__openclaw"));
  assert.deepEqual((await ok(capture({ role: "user", content: "" }))).content, [{ kind: "text", text: "" }]);
  assert.deepEqual((await ok(capture({ role: "assistant", content: [], stopReason: "error" }))).content, []);
  const args = '{ "n":9007199254740993,"n":1e400,"e":1.20E+03,"s":"\\u0061" }';
  const assistantJson = `{"type":"message","id":"e","parentId":null,"message":{"role":"assistant","content":[{"type":"thinking","thinking":" reasoning ","redacted":false,"thinkingSignature":"opaque"},{"type":"toolCall","id":"call","name":"tool","arguments":${args},"async":true,"signature":"opaque"},{"type":"text","text":"end"}],"providerReplay":{"opaque":1e400},"usage":{},"timestamp":0}}`;
  const assistant = await ok(assistantJson);
  assert.deepEqual(assistant.content, [{ kind: "thinking", thinking: " reasoning ", redacted: false }, { kind: "tool_call", id: "call", name: "tool", argumentsJson: args }, { kind: "text", text: "end" }]);
  assert.deepEqual(assistant.uninterpretedFields.message, ["providerReplay", "usage"]);
  assert.deepEqual(assistant.uninterpretedFields.blocks, [["thinkingSignature"], ["async", "signature"], []]);
  for (const details of [undefined, "null", args]) {
    const json = `{"type":"message","id":"e","parentId":null,"message":{"role":"toolResult","toolCallId":"call","toolName":"tool","isError":true,"content":[{"type":"text","text":"result"},{"type":"image","data":"", "mimeType":"image/png"}]${details === undefined ? "" : `,"details":${details}`}}}`;
    const r = await ok(json);
    assert.deepEqual(r.toolResult, { toolCallId: "call", toolName: "tool", isError: true, details: details === undefined ? { presence: "absent" } : { presence: "present", rawJson: details } });
    assert.ok(Object.isFrozen(r.toolResult?.details));
  }
});
test("body time uncertainty stays distinct, marker presence never becomes authority", async () => {
  for (const timestamp of [undefined, null, "1000", 0.1, {}, Number.MAX_SAFE_INTEGER+1]) {
    const r = await ok(capture({ role: "user", content: "x", ...(timestamp === undefined ? {} : { timestamp }) }));
    assert.deepEqual(r.bodyTimestamp, { kind: "unknown", reason: timestamp === undefined ? "absent" : "unsupported" });
  }
  for (const timestamp of [Number.MIN_SAFE_INTEGER, Number.MAX_SAFE_INTEGER, -0]) {
    assert.deepEqual((await ok(capture({ role: "user", content: "x", timestamp }))).bodyTimestamp, { kind: "unix_millis", value: String(timestamp) });
  }
});
test("invalid, unknown, role-mismatched, legacy and nonmessage content refuses all", async () => {
  for (const message of [
    { role: "assistant", content: "legacy" }, { role: "toolResult", content: "legacy" }, { role: "toolResult", content: {} },
    ...["user", "toolResult"].map(role => ({ role, content: [{ type: "thinking", thinking: "x" }] })),
    { role: "assistant", content: [{ type: "image", data: "", mimeType: "image/png" }] },
    { role: "user", content: [{ type: "unknown" }] }, { role: "user", content: [null] },
    { role: "user", content: [{ type: "text", text: "\ud800" }] }, { role: "user", content: [{ type: "image", data: "\ud800", mimeType: "image/png" }] },
    { role: "assistant", content: [{ type: "thinking", thinking: "x", redacted: null }] },
    ...[[], null, 2].map(argumentsValue => ({ role: "assistant", content: [{ type: "toolCall", id: "c", name: "t", arguments: argumentsValue }] })),
    { role: "assistant", content: [{ type: "toolCall", id: " ", name: "t", arguments: {} }] },
    { role: "toolResult", toolCallId: "c", toolName: "t", isError: 1, content: [] },
    { role: "toolResult", toolCallId: "c", isError: false, content: [] },
  ]) assert.equal((await normalize(capture(message))).status, "refused");
  assert.deepEqual(await normalize(JSON.stringify({ type: "session", version: 3, id: "s" })), { status: "refused", code: "NON_MESSAGE" });
  for (const json of [
    '{"type":"message","type":"message","id":"e","parentId":null,"message":{"role":"user","content":"x"}}',
    '{"type":"message","id":"e","parentId":null,"message":{"role":"assistant","role":"user","content":"x"}}',
    capture({ role: "user", content: [{ type: "text", text: "x" }] }).replace('"text":"x"', '"text":"x","te\\u0078t":"y"'),
  ]) assert.deepEqual(await normalize(json), { status: "refused", code: "AMBIGUOUS_OBJECT" });
});
test("content and inventory bounds refuse rather than truncate", async () => {
  for (const message of [
    { role: "user", content: Array.from({ length: 129 }, () => ({ type: "text", text: "" })) },
    { role: "user", content: [{ type: "image", data: "", mimeType: "x".repeat(1025) }] },
    { role: "assistant", content: [{ type: "toolCall", id: "é".repeat(513), name: "t", arguments: {} }] },
    { role: "user", content: "", ["x".repeat(1025)]: 1 },
    { role: "user", content: "", ...Object.fromEntries(Array.from({ length: 4097 }, (_, i) => [`x${i}`, 0])) },
    // JSON escape expansion makes the returned capture+subset exceed the final cap.
    { role: "user", content: "\\".repeat(900000) },
  ]) assert.equal((await normalize(capture(message))).status, "refused");
  assert.equal((await normalize(capture({ role: "user", content: "x".repeat(2*1024*1024) }))).status, "refused");
  const exact = await ok(capture({ role: "assistant", content: Array.from({ length: 128 }, () => ({ type: "text", text: "" })) }));
  assert.equal(exact.content.length, 128);
});
