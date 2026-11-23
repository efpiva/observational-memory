import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { inspectJson } from "@efpiva/observational-memory/source-json";
import { prepareSourceFields } from "@efpiva/observational-memory/source-prepare";
import { ACCEPTED_MESSAGE_PROFILE, normalizeAcceptedMessage } from "./host/source-content.ts";
import { ACCEPTED_SELECTION_PROFILE, prepareAcceptedBatch, selectAcceptedBatchFields } from "./host/source-prepare.ts";
import { prepareSourceBatch, selectSourceBatchFields, SOURCE_SELECTION_PROFILE } from "./host/source-prepare.ts";
import { SOURCE_EVENT_PROFILE } from "./host/source-event.ts";

// Exercise the real, unchanged JSON/source wire v1 without coupling this input
// adapter's evidence to a concurrently changing store-schema loader assertion.
const addon = fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url));
const native = createRequire(import.meta.url)(addon);
assert.equal(native.getBindingInfo().jsonWireVersion, 1);
assert.equal(native.getBindingInfo().sourceWireVersion, 1);
const binding = {
  inspectJson: (input: Parameters<typeof inspectJson>[1]) => inspectJson(native.inspectJson.bind(native), input),
  prepareSourceFields: (input: Parameters<typeof prepareSourceFields>[1]) => prepareSourceFields(native.prepareSourceFields.bind(native), input),
};
const id = (n: number) => `accepted:${n.toString(16).padStart(64, "0")}`;
const capture = (n: number, rawJson: string) => ({ sourceId: id(n), rawJson });
const MAX = 2 * 1024 * 1024;
const prepare = (captures: ReturnType<typeof capture>[], max = MAX) => prepareAcceptedBatch(binding, ACCEPTED_MESSAGE_PROFILE, captures, max);
type BodySource = { sourceId: string; fields: { path: (string | number)[]; valueJson: string }[] };
const sources = (body: string): BodySource[] => JSON.parse(body).sources;
const field = (source: BodySource, path: (string | number)[]) => source.fields.find(f => JSON.stringify(f.path) === JSON.stringify(path))?.valueJson;

test("accepted messages preserve root payloads and plugin identity without native event wrappers", async () => {
  const opaque = '{ "n":9007199254740993,"n":1e400,"x":"\\u0061" }';
  const user = '{"role":"user","content":"original","timestamp":9007199254740993,"synthetic":false}';
  const assistant = `{"role":"assistant","content":[{"type":"toolCall","id":"call","name":"lookup","arguments":${opaque},"async":false}],"stopReason":"toolUse","providerReplay":{"secret":"TRANSPORT_ONLY"}}`;
  const tool = `{"role":"toolResult","toolCallId":"call","toolName":"lookup","isError":true,"content":[],"details":${opaque}}`;
  const captures = [capture(1, user), capture(2, assistant), capture(3, tool), capture(4, '{"role":"assistant","content":[]}')];
  const normalized = await normalizeAcceptedMessage(binding, ACCEPTED_MESSAGE_PROFILE, id(1), user);
  assert.equal(normalized.status, "normalized_subset"); if (normalized.status !== "normalized_subset") assert.fail();
  assert.deepEqual(normalized.envelope, { category: "accepted_delivery", sourceId: id(1), role: "user" });
  assert.deepEqual(normalized.uninterpretedFields.entry, []);
  assert.equal(normalized.protectedCapture.capturedJson, user); assert.equal(normalized.completeness, "unassessed");
  assert.deepEqual(normalized.bodyTimestamp, { kind: "unknown", reason: "unsupported" });
  const selection = await selectAcceptedBatchFields(binding, ACCEPTED_MESSAGE_PROFILE, captures);
  assert.equal(selection.status, "selected_fields"); if (selection.status !== "selected_fields") assert.fail();
  assert.equal(selection.selectionProfile, ACCEPTED_SELECTION_PROFILE);
  assert.deepEqual(selection.sources.map(s => s.capturedJson), captures.map(c => c.rawJson));
  assert.deepEqual(selection.sources[0].objectPaths, [[]]);
  const result = await prepare(captures);
  assert.equal(result.status, "prepared_candidate"); if (result.status !== "prepared_candidate") assert.fail();
  assert.equal(result.selectionProfile, ACCEPTED_SELECTION_PROFILE); assert.equal(result.completeness, "unassessed");
  const body = sources(result.body); assert.deepEqual(body.map(s => s.sourceId), captures.map(c => c.sourceId));
  assert.equal(field(body[0], ["timestamp"]), "9007199254740993");
  assert.equal(field(body[1], ["content", 0, "arguments"]), opaque);
  assert.equal(field(body[2], ["details"]), opaque); assert.equal(field(body[2], ["isError"]), "true");
  assert.equal(field(body[3], ["content"]), "[]");
  assert.ok(body.every(s => s.fields.every(f => f.path[0] !== "message" && f.path[0] !== "parentId")));
  assert.ok(!result.body.includes("TRANSPORT_ONLY"));
  assert.deepEqual(result.excluded[1], { sourceId: id(2), paths: [["providerReplay"]] });
});
test("idempotency keys retain exact spelling at accepted and native roots without changing no-key fields", async () => {
  const raws = [
    '{"role":"user","content":"original","timestamp":1,"synthetic":false,"operatorMessage":null,"display":false}',
    '{"role":"assistant","content":[{"type":"toolCall","id":"call","name":"lookup","arguments":{}}],"stopReason":"toolUse"}',
    '{"role":"toolResult","toolCallId":"call","toolName":"lookup","isError":false,"content":[{"type":"text","text":"reported result"}]}',
  ];
  for (const valueJson of ['" native-\\u006bey "', JSON.stringify("é".repeat(512))]) {
    const keyed = raws.map(raw => `${raw.slice(0, -1)},"idempotency\\u004bey":${valueJson}}`);
    for (const nativeRoot of [false, true]) {
      const wrap = (raw: string, i: number) => nativeRoot ? `{"type":"message","id":"native-${i}","parentId":null,"message":${raw}}` : raw;
      const captures = keyed.map(wrap);
      const selected = nativeRoot ? await selectSourceBatchFields(binding, SOURCE_EVENT_PROFILE, captures)
        : await selectAcceptedBatchFields(binding, ACCEPTED_MESSAGE_PROFILE, captures.map((raw, i) => capture(i, raw)));
      assert.equal(selected.status, "selected_fields"); if (selected.status !== "selected_fields") assert.fail();
      assert.deepEqual(selected.sources.map(s => s.capturedJson), captures);
      const path = nativeRoot ? ["message", "idempotencyKey"] : ["idempotencyKey"];
      assert.ok(selected.sources.every(s => s.valuePaths.some(p => JSON.stringify(p) === JSON.stringify(path))));
      assert.ok(selected.sources.every(s => s.excludedPaths.length === 0));
      const prepared = nativeRoot ? await prepareSourceBatch(binding, SOURCE_EVENT_PROFILE, captures, MAX)
        : await prepare(captures.map((raw, i) => capture(i, raw)));
      const noKeyCaptures = raws.map(wrap);
      const noKey = nativeRoot ? await prepareSourceBatch(binding, SOURCE_EVENT_PROFILE, noKeyCaptures, MAX)
        : await prepare(noKeyCaptures.map((raw, i) => capture(i, raw)));
      assert.equal(prepared.status, "prepared_candidate"); assert.equal(noKey.status, "prepared_candidate");
      if (prepared.status !== "prepared_candidate" || noKey.status !== "prepared_candidate") assert.fail();
      assert.equal(prepared.selectionProfile, nativeRoot ? SOURCE_SELECTION_PROFILE : ACCEPTED_SELECTION_PROFILE);
      assert.equal(prepared.completeness, "unassessed");
      const baseline = sources(noKey.body);
      for (const [i, source] of sources(prepared.body).entries()) {
        assert.equal(field(source, path), valueJson);
        assert.deepEqual(source.fields.filter(f => f.path.at(-1) !== "idempotencyKey"), baseline[i].fields);
      }
      assert.deepEqual(sources(prepared.body)[0].fields.filter(f => nativeRoot ? f.path.length === 2 && f.path[0] === "message" : f.path.length === 1).map(f => f.path.at(-1)),
        ["role", "timestamp", "synthetic", "operatorMessage", "idempotencyKey", "display", "content"]);
    }
  }
});
test("malformed and duplicate decoded idempotency keys refuse whole accepted and native batches", async () => {
  for (const role of ["user", "assistant", "toolResult"]) {
    const raw = JSON.stringify({ role, content: role === "user" ? "original" : [], ...(role === "toolResult" ? { toolCallId: "call", toolName: "lookup", isError: false } : {}) });
    const invalid = [null, false, 1, {}, [], "", " ", "x".repeat(1025), "é".repeat(513)].map(value =>
      ({ raw: `${raw.slice(0, -1)},"idempotencyKey":${JSON.stringify(value)}}`, code: "UNRESOLVED_SOURCE" }));
    invalid.push(...[
      '"idempotencyKey":"first","idempotencyKey":"second"',
      '"idempotencyKey":"first","idempotency\\u004bey":"second"',
    ].map(members => ({ raw: `${raw.slice(0, -1)},${members}}`, code: "AMBIGUOUS_OBJECT" })));
    for (const bad of invalid) {
      const accepted = [capture(1, '{"role":"user","content":"complete prefix"}'), capture(2, bad.raw)];
      const events = ['{"type":"message","id":"good","parentId":null,"message":{"role":"user","content":"complete prefix"}}',
        `{"type":"message","id":"bad","parentId":null,"message":${bad.raw}}`];
      const expected = { status: "refused", code: bad.code };
      assert.deepEqual(await selectAcceptedBatchFields(binding, ACCEPTED_MESSAGE_PROFILE, accepted), expected);
      assert.deepEqual(await prepare(accepted), expected);
      assert.deepEqual(await selectSourceBatchFields(binding, SOURCE_EVENT_PROFILE, events), expected);
      assert.deepEqual(await prepareSourceBatch(binding, SOURCE_EVENT_PROFILE, events, MAX), expected);
    }
  }
});
test("reasoning replay metadata is excluded at accepted and native roots without changing captures or readable content", async () => {
  const minimal = { v: 1, source: "openai-responses", provider: "REPLAY_ONLY_PROVIDER", api: "REPLAY_ONLY_API", model: "REPLAY_ONLY_MODEL" };
  for (const metadata of [minimal, { ...minimal, provider: "p".repeat(1024), api: "a".repeat(1024), model: "é".repeat(512),
    baseUrlHash: "", sessionHash: "not-a-hash", authProfileHash: "h".repeat(1024) }]) {
    const raw = JSON.stringify({ role: "assistant", content: [
      { type: "thinking", thinking: " readable thinking ", redacted: false, thinkingSignature: "REPLAY_ONLY_SIGNATURE", openclawReasoningReplay: metadata },
      { type: "text", text: " readable answer " },
    ] });
    const normalized = await normalizeAcceptedMessage(binding, ACCEPTED_MESSAGE_PROFILE, id(1), raw);
    assert.equal(normalized.status, "normalized_subset"); if (normalized.status !== "normalized_subset") assert.fail();
    assert.equal(normalized.protectedCapture.capturedJson, raw);
    assert.deepEqual(normalized.content, [{ kind: "thinking", thinking: " readable thinking ", redacted: false }, { kind: "text", text: " readable answer " }]);
    for (const nativeRoot of [false, true]) {
      const captured = nativeRoot ? `{"type":"message","id":"native-replay","parentId":null,"message":${raw}}` : raw;
      const selected = nativeRoot ? await selectSourceBatchFields(binding, SOURCE_EVENT_PROFILE, [captured])
        : await selectAcceptedBatchFields(binding, ACCEPTED_MESSAGE_PROFILE, [capture(1, captured)]);
      assert.equal(selected.status, "selected_fields"); if (selected.status !== "selected_fields") assert.fail();
      assert.equal(selected.sources[0].capturedJson, captured);
      const base = nativeRoot ? ["message"] : [];
      const replayPath = [...base, "content", 0, "openclawReasoningReplay"];
      assert.ok(selected.sources[0].excludedPaths.some(p => JSON.stringify(p) === JSON.stringify(replayPath)));
      assert.ok(!selected.sources[0].valuePaths.some(p => p.includes("openclawReasoningReplay")));
      const prepared = nativeRoot ? await prepareSourceBatch(binding, SOURCE_EVENT_PROFILE, [captured], MAX) : await prepare([capture(1, captured)]);
      assert.equal(prepared.status, "prepared_candidate"); if (prepared.status !== "prepared_candidate") assert.fail();
      assert.equal(prepared.selectionProfile, nativeRoot ? "openclaw-2026.11.5/source-fields-v5" : "openclaw-2026.11.5/accepted-fields-v5");
      assert.deepEqual(prepared.excluded[0].paths, [[...base, "content", 0, "thinkingSignature"], replayPath]);
      const [source] = sources(prepared.body);
      assert.equal(field(source, [...base, "content", 0, "thinking"]), '" readable thinking "');
      assert.equal(field(source, [...base, "content", 0, "redacted"]), "false");
      assert.equal(field(source, [...base, "content", 1, "text"]), '" readable answer "');
      assert.ok(!prepared.body.includes("REPLAY_ONLY"));
      assert.ok(!prepared.body.includes("openclawReasoningReplay"));
    }
  }
});
test("malformed or misplaced reasoning replay metadata and redacted thinking refuse both whole batches", async () => {
  const valid = { v: 1, source: "openai-responses", provider: "provider", api: "api", model: "model" };
  const thinking = (metadata: unknown) => ({ role: "assistant", content: [{ type: "thinking", thinking: "private", openclawReasoningReplay: metadata }] });
  const invalid = [
    ...[null, [], false, "opaque", {}, { ...valid, v: 2 }, { ...valid, v: "1" }, { ...valid, source: "other" }, { ...valid, extra: true }].map(thinking),
    ...["provider", "api", "model"].flatMap(key => {
      const { [key as keyof typeof valid]: omitted, ...missing } = valid;
      return [missing, ...[null, [], "", " ", "x".repeat(1025), "é".repeat(513), "\ud800"].map(value => ({ ...valid, [key]: value }))].map(thinking);
    }),
    ...["baseUrlHash", "sessionHash", "authProfileHash"].flatMap(key => [null, {}, "x".repeat(1025), "\ud800"].map(value => thinking({ ...valid, [key]: value }))),
    { role: "assistant", content: [{ type: "text", text: "answer", openclawReasoningReplay: valid }] },
    { role: "assistant", content: [{ type: "toolCall", id: "call", name: "lookup", arguments: {}, openclawReasoningReplay: valid }] },
    { role: "user", content: [{ type: "text", text: "user", openclawReasoningReplay: valid }] },
    { role: "assistant", content: [], openclawReasoningReplay: valid },
    { role: "assistant", content: [{ type: "thinking", thinking: "private", redacted: true, openclawReasoningReplay: valid }] },
  ];
  for (const message of invalid) {
    const raw = JSON.stringify(message), expected = { status: "refused", code: "UNRESOLVED_SOURCE" };
    assert.deepEqual(await prepare([capture(1, '{"role":"user","content":"first"}'), capture(2, raw)]), expected);
    assert.deepEqual(await prepareSourceBatch(binding, SOURCE_EVENT_PROFILE, [
      '{"type":"message","id":"good","parentId":null,"message":{"role":"user","content":"first"}}',
      `{"type":"message","id":"bad","parentId":null,"message":${raw}}`,
    ], MAX), expected);
  }
});
test("duplicate decoded reasoning replay keys refuse normalization, selection and preparation at both roots", async () => {
  for (const metadata of [
    '"v":1,"v":1,"source":"openai-responses","provider":"p","api":"a","model":"m"',
    '"v":1,"source":"openai-responses","provider":"p","pro\\u0076ider":"q","api":"a","model":"m"',
    '"v":1,"source":"openai-responses","provider":"p","api":"a","model":"m","sessionHash":"s","session\\u0048ash":"t"',
  ]) {
    const raw = `{"role":"assistant","content":[{"type":"thinking","thinking":"readable","openclawReasoningReplay":{${metadata}}}]}`;
    const nativeCaptures = [`{"type":"message","id":"native-replay","parentId":null,"message":${raw}}`];
    const accepted = [capture(1, '{"role":"user","content":"first"}'), capture(2, raw)];
    const expected = { status: "refused", code: "AMBIGUOUS_OBJECT" };
    assert.deepEqual(await normalizeAcceptedMessage(binding, ACCEPTED_MESSAGE_PROFILE, id(2), raw), expected);
    assert.deepEqual(await selectAcceptedBatchFields(binding, ACCEPTED_MESSAGE_PROFILE, accepted), expected);
    assert.deepEqual(await prepare(accepted), expected);
    assert.deepEqual(await selectSourceBatchFields(binding, SOURCE_EVENT_PROFILE, nativeCaptures), expected);
    assert.deepEqual(await prepareSourceBatch(binding, SOURCE_EVENT_PROFILE, nativeCaptures, MAX), expected);
  }
});
test("Gateway user attribution metadata preserves exact values without granting authority", async () => {
  const raw = '{"role":"user","content":"source A","idempotencyKey":"native-user-key","__openclaw":{"senderIsOwner":false,"senderId":" gateway-\\u006fwner ","senderName":"Synthetic User","senderIdentity":{"type":"profile","id":"different-profile"},"requesterOrigin":{"sessionKey":"agent:main:synthetic","operatorProfileId":"gateway-\\u006fwner"},"modelPromptProjection":{"version":1,"text":"source A"}}}';
  const selected = await selectAcceptedBatchFields(binding, ACCEPTED_MESSAGE_PROFILE, [capture(1, raw)]);
  assert.equal(selected.status, "selected_fields"); if (selected.status !== "selected_fields") assert.fail();
  assert.equal(selected.selectionProfile, "openclaw-2026.11.5/accepted-fields-v5");
  assert.equal(selected.sources[0].capturedJson, raw);
  for (const key of ["senderIdentity", "requesterOrigin"]) {
    assert.ok(selected.sources[0].objectPaths.some(p => JSON.stringify(p) === JSON.stringify(["__openclaw", key])));
  }
  const result = await prepare([capture(1, raw)]);
  assert.equal(result.status, "prepared_candidate"); if (result.status !== "prepared_candidate") assert.fail();
  const [user] = sources(result.body);
  for (const [path, value] of [
    [["content"], '"source A"'],
    [["idempotencyKey"], '"native-user-key"'],
    [["__openclaw", "senderIsOwner"], "false"],
    [["__openclaw", "senderId"], '" gateway-\\u006fwner "'],
    [["__openclaw", "senderName"], '"Synthetic User"'],
    [["__openclaw", "senderIdentity", "type"], '"profile"'],
    [["__openclaw", "senderIdentity", "id"], '"different-profile"'],
    [["__openclaw", "requesterOrigin", "sessionKey"], '"agent:main:synthetic"'],
    [["__openclaw", "requesterOrigin", "operatorProfileId"], '"gateway-\\u006fwner"'],
    [["__openclaw", "modelPromptProjection", "text"], '"source A"'],
  ] as const) assert.equal(field(user, [...path]), value);
  assert.deepEqual(result.excluded, [{ sourceId: id(1), paths: [] }]);
});
test("internal continuation metadata preserves exact values and order at accepted and native roots without authority", async () => {
  const raws = [
    '{"role":"user","content":"first"}',
    '{"role":"user","content":"continue recovery","provenance":{"kind":"internal_\\u0073ystem"},"display":false}',
    '{"role":"user","content":"visible","display":true}',
    '{"role":"user","content":"tag only","provenance":{"kind":"internal_system"}}',
    '{"role":"user","content":"hidden only","display":false}',
  ];
  for (const nativeRoot of [false, true]) {
    const captures = raws.map((raw, i) => nativeRoot ? `{"type":"message","id":"native-${i}","parentId":null,"message":${raw}}` : raw);
    const selected = nativeRoot ? await selectSourceBatchFields(binding, SOURCE_EVENT_PROFILE, captures)
      : await selectAcceptedBatchFields(binding, ACCEPTED_MESSAGE_PROFILE, captures.map((raw, i) => capture(i, raw)));
    assert.equal(selected.status, "selected_fields"); if (selected.status !== "selected_fields") assert.fail();
    assert.deepEqual(selected.sources.map(s => s.capturedJson), captures);
    const base = nativeRoot ? ["message"] : [];
    assert.ok(selected.sources[1].objectPaths.some(p => JSON.stringify(p) === JSON.stringify([...base, "provenance"])));
    const result = nativeRoot ? await prepareSourceBatch(binding, SOURCE_EVENT_PROFILE, captures, MAX)
      : await prepare(captures.map((raw, i) => capture(i, raw)));
    assert.equal(result.status, "prepared_candidate"); if (result.status !== "prepared_candidate") assert.fail();
    assert.equal(result.completeness, "unassessed");
    const body = sources(result.body);
    assert.deepEqual(body.map(s => s.sourceId), raws.map((_, i) => nativeRoot ? `native-${i}` : id(i)));
    assert.equal(field(body[1], [...base, "content"]), '"continue recovery"');
    assert.equal(field(body[1], [...base, "provenance", "kind"]), '"internal_\\u0073ystem"');
    assert.equal(field(body[1], [...base, "display"]), "false");
    assert.equal(field(body[2], [...base, "display"]), "true");
    assert.equal(field(body[3], [...base, "display"]), undefined);
    assert.equal(field(body[4], [...base, "provenance", "kind"]), undefined);
    assert.ok(result.excluded.every(s => s.paths.length === 0));
  }
  const normalized = await normalizeAcceptedMessage(binding, ACCEPTED_MESSAGE_PROFILE, id(1), raws[1]);
  assert.equal(normalized.status, "normalized_subset"); if (normalized.status !== "normalized_subset") assert.fail();
  assert.deepEqual(normalized.envelope, { category: "accepted_delivery", sourceId: id(1), role: "user" });
  assert.equal(normalized.protectedCapture.capturedJson, raws[1]);
  assert.deepEqual(normalized.content, [{ kind: "text", text: "continue recovery" }]);
});
test("malformed, unknown and wrong-role continuation metadata refuses both whole batches", async () => {
  const invalid = [
    ...[null, [], false, 1, "internal_system", {}, { kind: null }, { kind: "human" }, { kind: "internal_system", sourceTool: "tool" }, { kind: "internal_system", extra: true }].map(provenance => ({ role: "user", content: "x", provenance })),
    ...[null, [], {}, 0, "false"].map(display => ({ role: "user", content: "x", display })),
    { role: "user", content: "x", provenance: { kind: "internal_system" }, sourceTool: "tool" },
    ...["assistant", "toolResult"].flatMap(role => {
      const message = { role, content: [], ...(role === "toolResult" ? { toolCallId: "call", toolName: "lookup", isError: false } : {}) };
      return [{ ...message, display: false }, { ...message, provenance: { kind: "internal_system" } }];
    }),
  ];
  for (const message of invalid) {
    const raw = JSON.stringify(message), expected = { status: "refused", code: "UNRESOLVED_SOURCE" };
    assert.deepEqual(await selectAcceptedBatchFields(binding, ACCEPTED_MESSAGE_PROFILE, [capture(1, '{"role":"user","content":"first"}'), capture(2, raw)]), expected);
    assert.deepEqual(await selectSourceBatchFields(binding, SOURCE_EVENT_PROFILE, [
      '{"type":"message","id":"good","parentId":null,"message":{"role":"user","content":"first"}}',
      `{"type":"message","id":"bad","parentId":null,"message":${raw}}`,
    ]), expected);
  }
});
test("duplicate decoded continuation keys refuse selection and extraction at both roots", async () => {
  for (const members of [
    '"provenance":{"kind":"internal_system","kind":"internal_system"}',
    '"provenance":{"kind":"internal_system","k\\u0069nd":"internal_system"}',
    '"provenance":{"kind":"internal_system"},"proven\\u0061nce":{"kind":"internal_system"}',
    '"display":false,"displ\\u0061y":true',
  ]) {
    const raw = `{"role":"user","content":"x",${members}}`;
    const accepted = [capture(1, '{"role":"user","content":"first"}'), capture(2, raw)];
    const nativeCaptures = [`{"type":"message","id":"native-id","parentId":null,"message":${raw}}`];
    const expected = { status: "refused", code: "AMBIGUOUS_OBJECT" };
    assert.deepEqual(await selectAcceptedBatchFields(binding, ACCEPTED_MESSAGE_PROFILE, accepted), expected);
    assert.deepEqual(await prepare(accepted), expected);
    assert.deepEqual(await selectSourceBatchFields(binding, SOURCE_EVENT_PROFILE, nativeCaptures), expected);
    assert.deepEqual(await prepareSourceBatch(binding, SOURCE_EVENT_PROFILE, nativeCaptures, MAX), expected);
  }
});
test("observed native delivery metadata is preserved without replacing authored content or granting authority", async () => {
  // These shapes occur in the two real accepted callbacks in 7vkw6A. Values
  // remain synthetic; senderIsOwner and runId are not policy capabilities.
  const captures = [
    capture(1, '{"role":"user","content":"original authored text","timestamp":123,"idempotencyKey":"native-user-key","__openclaw":{"senderIsOwner":true,"modelPromptProjection":{"version":1,"text":"different model projection"}}}'),
    capture(2, '{"role":"assistant","content":[{"type":"text","text":"done"}],"stopReason":"stop","__openclaw":{"runId":"native-run"}}'),
    capture(3, '{"role":"toolResult","toolCallId":"call","toolName":"lookup","isError":false,"content":[],"__openclaw":{"runId":"native-run"}}'),
    capture(4, '{"role":"user","content":"","__openclaw":{}}'),
  ];
  const result = await prepare(captures);
  assert.equal(result.status, "prepared_candidate"); if (result.status !== "prepared_candidate") assert.fail();
  assert.equal(result.selectionProfile, "openclaw-2026.11.5/accepted-fields-v5");
  assert.equal(result.completeness, "unassessed");
  const [user, assistant, tool, empty] = sources(result.body);
  assert.equal(field(user, ["content"]), '"original authored text"');
  assert.equal(field(user, ["idempotencyKey"]), '"native-user-key"');
  assert.equal(field(user, ["__openclaw", "senderIsOwner"]), "true");
  assert.equal(field(user, ["__openclaw", "modelPromptProjection", "text"]), '"different model projection"');
  assert.equal(field(user, ["__openclaw", "modelPromptProjection", "version"]), "1");
  assert.equal(field(assistant, ["__openclaw", "runId"]), '"native-run"');
  assert.equal(field(tool, ["__openclaw", "runId"]), '"native-run"');
  assert.equal(field(empty, ["__openclaw"]), "{}");
  const selected = await selectAcceptedBatchFields(binding, ACCEPTED_MESSAGE_PROFILE, captures);
  assert.equal(selected.status, "selected_fields"); if (selected.status !== "selected_fields") assert.fail();
  assert.deepEqual(selected.sources.map(s => s.capturedJson), captures.map(c => c.rawJson));
  assert.ok(selected.sources[0].objectPaths.some(p => JSON.stringify(p) === '["__openclaw","modelPromptProjection"]'));
  for (const raw of [
    '{"role":"user","content":"x","idempotencyKey":null}',
    '{"role":"assistant","content":[],"__openclaw":{"idempotencyKey":"wrong-container"}}',
    '{"role":"user","content":"x","__openclaw":{"runId":"wrong-container"}}',
    '{"role":"assistant","content":[],"__openclaw":{"senderIsOwner":true}}',
    '{"role":"user","content":"x","__openclaw":{"senderIsOwner":"true"}}',
    '{"role":"assistant","content":[],"__openclaw":{"runId":" "}}',
    '{"role":"user","content":"x","__openclaw":{"modelPromptProjection":{"version":2,"text":"x"}}}',
    '{"role":"user","content":"x","__openclaw":{"modelPromptProjection":{"version":1}}}',
    '{"role":"user","content":"x","__openclaw":{"modelPromptProjection":{"version":1,"text":"x","extra":"unresolved"}}}',
    '{"role":"user","content":"x","__openclaw":{"senderIsOwner":true,"media":[]}}',
  ]) assert.deepEqual(await prepare([capture(1, raw)]), { status: "refused", code: "UNRESOLVED_SOURCE" });
  for (const raw of [
    '{"role":"user","content":"x","__openclaw":{"senderIsOwner":true,"senderIsOwner":false}}',
    '{"role":"user","content":"x","__openclaw":{"modelPromptProjection":{"version":1,"version":1,"text":"x"}}}',
  ]) assert.deepEqual(await prepare([capture(1, raw)]), { status: "refused", code: "AMBIGUOUS_OBJECT" });
});
test("Gateway attribution bounds and closed nested shapes refuse the whole batch", async () => {
  const raw = (metadata: unknown) => JSON.stringify({ role: "user", content: "x", __openclaw: metadata });
  const good = capture(1, '{"role":"user","content":"first"}');
  for (const metadata of [
    { senderId: "s".repeat(1024), senderName: "é".repeat(512) },
    { senderIdentity: { type: "profile", id: "界".repeat(512) } },
    { senderIdentity: { type: "profile", id: "😀".repeat(256) } },
    { requesterOrigin: { sessionKey: "s".repeat(1024) } },
    { requesterOrigin: { sessionKey: "s", operatorProfileId: "é".repeat(512) } },
  ]) assert.equal((await prepare([capture(1, raw(metadata))])).status, "prepared_candidate");
  const invalid: unknown[] = [];
  for (const key of ["senderId", "senderName"]) {
    for (const value of [null, false, 1, {}, [], "", " ", "x".repeat(1025), "é".repeat(513), "\ud800"]) invalid.push({ [key]: value });
  }
  for (const identity of [null, false, [], {}, { type: "profile" }, { id: "p" },
    { type: "profile", id: "p", extra: true },
    ...[null, 1, [], "", " ", "x".repeat(513), "界".repeat(513), "😀".repeat(257), "\ud800"].map(id => ({ type: "profile", id })),
    ...["remote", "observation", "agent", "legacy"].map(type => ({ type, id: "p" })),
  ]) invalid.push({ senderIdentity: identity });
  for (const origin of [null, false, [], {}, { operatorProfileId: "p" },
    { sessionKey: "s", extra: true }, { sessionKey: "s", messageProvider: "synthetic" },
    ...[null, 1, {}, "", " ", "x".repeat(1025), "é".repeat(513), "\ud800"].map(sessionKey => ({ sessionKey })),
    ...[null, 1, [], "", " ", "x".repeat(1025), "é".repeat(513), "\ud800"].map(operatorProfileId => ({ sessionKey: "s", operatorProfileId })),
  ]) invalid.push({ requesterOrigin: origin });
  invalid.push({ senderUsername: "synthetic" }, { media: [] });
  for (const metadata of invalid) {
    assert.deepEqual(await prepare([good, capture(2, raw(metadata))]), { status: "refused", code: "UNRESOLVED_SOURCE" });
  }
  for (const role of ["assistant", "toolResult"]) {
    const message = { role, content: [], ...(role === "toolResult" ? { toolCallId: "call", toolName: "lookup", isError: false } : {}) };
    for (const metadata of [{ senderId: "s" }, { senderName: "Synthetic" }, { senderIdentity: { type: "profile", id: "p" } }, { requesterOrigin: { sessionKey: "s" } }]) {
      assert.deepEqual(await prepare([capture(1, JSON.stringify({ ...message, __openclaw: metadata }))]), { status: "refused", code: "UNRESOLVED_SOURCE" });
    }
  }
});
test("native preparation rejects duplicate decoded attribution keys in both representations", async () => {
  for (const metadata of [
    '"senderIdentity":{"type":"profile","ty\\u0070e":"profile","id":"p"}',
    '"senderIdentity":{"type":"profile","id":"p","\\u0069d":"q"}',
    '"requesterOrigin":{"sessionKey":"s","session\\u004bey":"other"}',
    '"requesterOrigin":{"sessionKey":"s","operatorProfileId":"p","operatorProfile\\u0049d":"q"}',
  ]) {
    const raw = `{"role":"user","content":"x","__openclaw":{${metadata}}}`;
    assert.deepEqual(await prepare([capture(1, '{"role":"user","content":"first"}'), capture(2, raw)]), { status: "refused", code: "AMBIGUOUS_OBJECT" });
    assert.deepEqual(await prepareSourceBatch(binding, SOURCE_EVENT_PROFILE, [`{"type":"message","id":"native-id","parentId":null,"message":${raw}}`], MAX), { status: "refused", code: "AMBIGUOUS_OBJECT" });
  }
});
test("native and accepted representations share field rules without conflating identities or root paths", async () => {
  for (const raw of [
    '{"role":"assistant","content":[{"type":"text","text":"unchanged","textSignature":"SECRET"}],"timestamp":1.20E+03,"stopReason":null,"__openclaw":{"runId":"native-run"}}',
    '{"role":"user","content":"source A","idempotencyKey":"native-user-key","__openclaw":{"senderIsOwner":false,"senderId":"gateway-owner","senderName":"Synthetic User","senderIdentity":{"type":"profile","id":"gateway-owner"},"requesterOrigin":{"sessionKey":"agent:main:synthetic","operatorProfileId":"gateway-owner"},"modelPromptProjection":{"version":1,"text":"source A"}}}',
  ]) {
    const accepted = await prepare([capture(1, raw)]);
    const original = await prepareSourceBatch(binding, SOURCE_EVENT_PROFILE, [`{"type":"message","id":"native-id","parentId":null,"message":${raw}}`], MAX);
    assert.equal(accepted.status, "prepared_candidate"); assert.equal(original.status, "prepared_candidate");
    if (accepted.status !== "prepared_candidate" || original.status !== "prepared_candidate") assert.fail();
    assert.equal(original.selectionProfile, "openclaw-2026.11.5/source-fields-v5");
    assert.equal(original.selectionProfile, SOURCE_SELECTION_PROFILE);
    const a = sources(accepted.body)[0], n = sources(original.body)[0];
    assert.equal(n.sourceId, "native-id"); assert.equal(a.sourceId, id(1));
    assert.deepEqual(n.fields.filter(f => f.path[0] === "message").map(f => ({ ...f, path: f.path.slice(1) })), a.fields);
    assert.deepEqual(n.fields.slice(0, 3).map(f => f.path), [["type"], ["id"], ["parentId"]]);
    assert.deepEqual(accepted.excluded[0].paths, JSON.parse(raw).role === "assistant" ? [["content", 0, "textSignature"]] : []);
  }
  for (const metadata of [{ senderIdentity: { type: "agent", id: "p" } }, { requesterOrigin: { sessionKey: "s", extra: true } }]) {
    const raw = JSON.stringify({ role: "user", content: "x", __openclaw: metadata });
    assert.deepEqual(await prepareSourceBatch(binding, SOURCE_EVENT_PROFILE, [`{"type":"message","id":"native-id","parentId":null,"message":${raw}}`], MAX), { status: "refused", code: "UNRESOLVED_SOURCE" });
  }
});
test("ambiguous, unknown, media and incomplete evidence refuse the whole accepted batch", async () => {
  const good = capture(1, '{"role":"user","content":"first"}');
  for (const raw of [
    '{"role":"user","content":"x","unknown":"SECRET"}',
    '{"role":"user","content":"x","__openclaw":{"media":[{"url":"https://never.fetch"}]}}',
    '{"role":"assistant","content":[{"type":"thinking","thinking":"x","redacted":true}]}',
    '{"role":"user","content":[{"type":"image","data":"SECRET","mimeType":"image/png"}]}',
  ]) assert.deepEqual(await prepare([good, capture(2, raw)]), { status: "refused", code: "UNRESOLVED_SOURCE" });
  for (const raw of [
    '{"role":"user","ro\\u006ce":"user","content":"x"}',
    '{"role":"user","content":[{"type":"text","text":"x","te\\u0078t":"y"}]}',
  ]) assert.deepEqual(await prepare([good, capture(2, raw)]), { status: "refused", code: "AMBIGUOUS_OBJECT" });
  for (const raw of ["{", "[]", '{"role":"system","content":"x"}', '{"role":"assistant","content":"legacy"}', '{"role":"user"}']) {
    assert.equal((await prepare([good, capture(2, raw)])).status, "refused");
  }
  for (const [profile, sourceId] of [[SOURCE_EVENT_PROFILE, id(1)], [ACCEPTED_MESSAGE_PROFILE, "native-id"], [ACCEPTED_MESSAGE_PROFILE, `${id(1)}\n`]]) {
    assert.deepEqual(await normalizeAcceptedMessage(binding, profile, sourceId, good.rawJson), { status: "refused", code: "INVALID_REQUEST" });
  }
});
test("accepted selection snapshots all caller input before awaits and never invokes accessors", async () => {
  const values = [capture(1, '{"role":"user","content":"first"}'), capture(2, '{"role":"assistant","content":[]}')];
  const pending = selectAcceptedBatchFields(binding, ACCEPTED_MESSAGE_PROFILE, values);
  values[1].sourceId = "mutated"; values[1].rawJson = "{";
  const selected = await pending; assert.equal(selected.status, "selected_fields"); if (selected.status !== "selected_fields") assert.fail();
  assert.equal(selected.sources[1].sourceId, id(2)); assert.equal(selected.sources[1].capturedJson, '{"role":"assistant","content":[]}');
  assert.ok(Object.isFrozen(selected.sources)); assert.ok(Object.isFrozen(selected.sources[0].valuePaths[0]));
  let touched = false;
  const safe = capture(1, '{"role":"user","content":""}');
  const getter = { sourceId: id(1), get rawJson() { touched = true; return "{}"; } };
  for (const input of [[getter], new Array(1), [new Proxy(safe, { ownKeys() { touched = true; return []; } })], [{ ...safe, extra: true }], [capture(1, "\ud800")]]) {
    assert.deepEqual(await selectAcceptedBatchFields(binding, ACCEPTED_MESSAGE_PROFILE, input as typeof values), { status: "refused", code: "INVALID_REQUEST" });
  }
  assert.equal(touched, false);
});
test("whole accepted batch and encoded output bounds refuse without silently skipping input", async () => {
  const good = capture(1, '{"role":"user","content":"full"}');
  const complete = await prepare([good]); assert.equal(complete.status, "prepared_candidate"); if (complete.status !== "prepared_candidate") assert.fail();
  assert.equal((await prepare([good], complete.bodyBytes)).status, "prepared_candidate");
  assert.deepEqual(await prepare([good], complete.bodyBytes - 1), { status: "refused", code: "CANNOT_FIT" });
  for (const batch of [[], [good, good], Array.from({ length: 17 }, (_, n) => capture(n, good.rawJson)),
    [capture(1, JSON.stringify({ role: "user", content: "x".repeat(1_100_000) })), capture(2, JSON.stringify({ role: "user", content: "x".repeat(1_100_000) }))]]) {
    assert.equal((await prepare(batch)).status, "refused");
  }
});
