import assert from "node:assert/strict";
import { test } from "node:test";
import { readFile } from "node:fs/promises";
import { additiveProjectionMessageSnapshot, projectionContent, projectionCarrier, projectionMessageSnapshot, projectionAssemblyEstimate, OM_CONTEXT_V2, assertProjectionContinuation } from "./projection-content.ts";

test("full approved carrier is deterministic and contains the unchanged actor contract", async () => {
  const design = await readFile(new URL("../../../../docs/context-carrier.md", import.meta.url), "utf8");
  assert.ok(design.includes(`\n${OM_CONTEXT_V2}\n`));
  assert.equal(projectionCarrier("canonical 雪"), projectionCarrier("canonical 雪"));
  assert.ok(projectionCarrier("canonical 雪").endsWith("canonical 雪\n</om-context-v2>"));
});
test("atomic message snapshot inserts exact carrier at first selected index and estimates it once", () => {
  const input = [{ role: "user", content: "leading" }, { role: "user", content: "A" }, { role: "assistant", content: "unmatched" },
    { role: "assistant", content: "A answer" }, { role: "user", content: "B/C" }];
  const before = structuredClone(input), result = projectionMessageSnapshot(input, [1, 3], "saved S1 雪");
  assert.deepEqual(result, [input[0], { role: "user", content: [{ type: "text", text: projectionCarrier("saved S1 雪") }], timestamp: (result[1] as any).timestamp }, input[2], input[4]]);
  assert.deepEqual(input, before);
  assert.equal(projectionAssemblyEstimate(result, "native guidance"), Math.ceil((Buffer.byteLength(JSON.stringify(result)) + Buffer.byteLength("native guidance")) / 4));
});
test("complete replacement refuses message, encoded escaping, suffix, node and depth overflow without partial output", () => {
  const raw = { role: "user", content: "selected" }, retained = (content: unknown) => ({ role: "user", content });
  assert.equal(projectionMessageSnapshot(Array.from({ length: 128 }, () => raw), [0], "S1").length, 128);
  const deep: any = {}; let end = deep; for (let i = 0; i < 65; i++) end = end.next = {};
  const cases: [unknown[], string][] = [
    [Array.from({ length: 129 }, () => raw), "S1"],
    [[raw], "x".repeat(1024 * 1024)],
    [[raw], '"'.repeat(600_000)],
    [[raw, retained("b".repeat(900_000))], "s".repeat(200_000)],
    [[raw, retained(Array.from({ length: 50_000 }, () => null))], "S1"],
    [[raw, retained(deep)], "S1"],
  ];
  for (const [messages, rendering] of cases) {
    const before = structuredClone(messages);
    assert.throws(() => projectionMessageSnapshot(messages, [0], rendering));
    assert.deepEqual(messages, before);
  }
});
test("complete additive snapshot preserves every original and applies the same atomic representation limits", () => {
  const messages = [{ role: "user", content: "unmatched" }, { role: "assistant", content: [{ type: "toolCall", id: "pending", name: "raw", arguments: {} }] },
    { role: "user", content: "current" }];
  const result = additiveProjectionMessageSnapshot(messages, "complete owner memory 雪");
  assert.equal((result[0] as any).content[0].text, projectionCarrier("complete owner memory 雪"));
  for (const [i, message] of messages.entries()) assert.equal(result[i + 1], message);
  assert.equal(additiveProjectionMessageSnapshot(Array.from({ length: 127 }, () => messages[0]), "all").length, 128);
  const deep: any = {}; let end = deep; for (let i = 0; i < 65; i++) end = end.next = {};
  for (const [input, rendering] of [
    [Array.from({ length: 128 }, () => messages[0]), "all"],
    [messages, "x".repeat(1024 * 1024)],
    [messages, '"'.repeat(600_000)],
    [[{ role: "user", content: "b".repeat(900_000) }], "s".repeat(200_000)],
    [[{ role: "user", content: Array.from({ length: 50_000 }, () => null) }], "all"],
    [[{ role: "user", content: deep }], "all"],
  ] as const) {
    const before = structuredClone(input);
    assert.throws(() => additiveProjectionMessageSnapshot(input, rendering));
    assert.deepEqual(input, before);
  }
});
test("pinned content retains Unicode, names and opaque JSON argument text, not transport metadata", () => {
  const args = { snow: "雪", nested: { n: 1 } };
  assert.deepEqual(projectionContent([
    { role: "user", content: "question é", timestamp: 123 },
    { role: "assistant", provider: "transport", usage: { output: 1 }, content: [{ type: "toolCall", id: "original", name: "read", arguments: args, async: false }] },
    { role: "toolResult", toolName: "read", toolCallId: "original", details: { transport: true }, content: [{ type: "text", text: "result 雪", textSignature: "excluded" }] },
  ]), [
    { role: "user", content: [{ kind: "text", text: "question é" }] },
    { role: "assistant", content: [{ kind: "tool_call", name: "read", argumentsJson: JSON.stringify(args) }] },
    { role: "tool_result", name: "read", content: [{ kind: "text", text: "result 雪" }] },
  ]);
});
test("modelPromptProjection v1 replaces only first text or prepends, invalid metadata refuses", () => {
  for (const content of ["original", [{ type: "text", text: "original" }, { type: "text", text: "second" }], []]) {
    const source = { role: "user", content, __openclaw: { modelPromptProjection: { version: 1, text: "prompt" } } };
    const before = structuredClone(source), result = projectionContent([source]);
    assert.deepEqual(result[0].content, [{ kind: "text", text: "prompt" }, ...(Array.isArray(content) && content.length ? [{ kind: "text", text: "second" }] : [])]);
    assert.deepEqual(source, before);
  }
  for (const projection of [{ version: 2, text: "x" }, { version: 1 }, { version: 1, text: "x", extra: true }, null])
    assert.throws(() => projectionContent([{ role: "user", content: "raw", __openclaw: { modelPromptProjection: projection } }]));
});
test("unsupported media, thinking, unresolved fields and executable input are never silently counted", () => {
  for (const content of [[{ type: "image", data: "x" }], [{ type: "thinking", thinking: "x" }], [{ type: "toolCall", id: "x", name: "f", arguments: {}, async: true }]])
    assert.throws(() => projectionContent([{ role: "assistant", content }]));
  assert.throws(() => projectionContent([{ role: "user", content: "x", unknown: true }]));
  assert.throws(() => projectionContent([{ role: "user", get content() { return assert.fail("getter invoked"); } }]));
  assert.throws(() => projectionContent([new Proxy({}, {})]));
});
test("original tool IDs preserve pairs and retained pending calls; crossings, orphans and duplicates refuse", () => {
  const call = (id = "one") => ({ role: "assistant", content: [{ type: "toolCall", id, name: "read", arguments: {} }] });
  const result = { role: "toolResult", toolCallId: "one", toolName: "read", content: "ok" };
  assert.doesNotThrow(() => assertProjectionContinuation([call(), result, call("pending")], [0, 1]));
  assert.doesNotThrow(() => assertProjectionContinuation([call(), result, call("pending")], []));
  for (const [messages, indices] of [[[call(), result], [0]], [[call(), result], [1]], [[call()], [0]], [[result], []], [[call(), call()], []]] as const)
    assert.throws(() => assertProjectionContinuation(messages, indices));
});
