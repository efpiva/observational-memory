import assert from "node:assert/strict";
import { Buffer } from "node:buffer";
import { test } from "node:test";
import {
  decodeSourceEvent,
  MAX_CAPTURED_EVENT_BYTES,
  MAX_CONTROL_IDENTIFIER_BYTES,
  SOURCE_EVENT_PROFILE,
} from "./source-event.ts";
import type { SourceEventEnvelope } from "./source-event.ts";

function tree(fields: Record<string, unknown> = {}) {
  return { type: "message", id: "entry-1", parentId: null,
    message: { role: "user", content: "hello" }, ...fields };
}

function decoded(event: unknown, expected: SourceEventEnvelope) {
  const capturedJson = JSON.stringify(event);
  assert.deepEqual(decodeSourceEvent(SOURCE_EVENT_PROFILE, capturedJson), {
    status: "decoded", envelope: expected, protectedCapture: { capturedJson },
  });
}

const base = { id: "entry-1", parentId: null, timestamp: undefined };

test("decodes every pinned envelope category without source-admission or coverage fields", () => {
  decoded({ type: "session", version: 3, id: "session-1", cwd: "/synthetic" },
    { category: "header", type: "session", version: 3, id: "session-1", timestamp: undefined });
  for (const role of ["user", "assistant", "toolResult"] as const) {
    decoded(tree({ message: { role, content: [] } }), { ...base, category: "message", type: "message", role });
  }
  decoded(tree({ type: "compaction", summary: "generated", firstKeptEntryId: "kept", tokensBefore: 12 }),
    { ...base, category: "generated_summary", type: "compaction", firstKeptEntryId: "kept" });
  decoded(tree({ type: "branch_summary", summary: "generated", fromId: "branch" }),
    { ...base, category: "generated_summary", type: "branch_summary", fromId: "branch" });
  for (const reason of ["new", "reset", "idle", "daily", "cron-stale"] as const) {
    decoded(tree({ type: "reset", reason }), { ...base, category: "navigation", type: "reset", reason });
  }
  decoded(tree({ type: "leaf", targetId: null }), { ...base, category: "navigation", type: "leaf", targetId: null });
  decoded(tree({ type: "custom", customType: "opaque-helper", data: { anything: true } }),
    { ...base, category: "custom", type: "custom", customType: "opaque-helper" });
  decoded(tree({ type: "custom_message", customType: "carrier", content: [], display: false, excludeFromContext: true }),
    { ...base, category: "custom", type: "custom_message", customType: "carrier" });
  decoded(tree({ type: "thinking_level_change", thinkingLevel: "high" }),
    { ...base, category: "metadata", type: "thinking_level_change", thinkingLevel: "high" });
  decoded(tree({ type: "model_change", provider: "provider", modelId: "model" }),
    { ...base, category: "metadata", type: "model_change", provider: "provider", modelId: "model" });
  for (const label of [undefined, "", "named"]) {
    decoded(tree({ type: "label", targetId: "target", label }),
      { ...base, category: "metadata", type: "label", targetId: "target" });
  }
  for (const name of [undefined, "", "session name"]) {
    decoded(tree({ type: "session_info", name }), { ...base, category: "metadata", type: "session_info" });
  }
  // Exact result comparisons above also forbid invented sequences, generations,
  // coverage receipts and accepted/admitted/source-success flags in every kind.
});

test("protects exact captured JSON, empty content, tool data and unknown metadata without reserialization", () => {
  const capturedJson = `  { "type":"message", "id":"e", "parentId":null,
    "message":{"role":"assistant","content":[],"stopReason":"error","errorMessage":"private",
      "arguments":{"token":"secret"},"result":{"nested":[1,null]},"unknown":{"label":"restricted"}},
    "classification":{"audience":["actor"]},"extra":1e2,"escaped":"\\u0061" }\n`;
  assert.deepEqual(decodeSourceEvent(SOURCE_EVENT_PROFILE, capturedJson), {
    status: "decoded",
    envelope: { category: "message", type: "message", id: "e", parentId: null, timestamp: undefined, role: "assistant" },
    protectedCapture: { capturedJson },
  });
  for (const content of ["", [], [{ type: "unrecognized-block", tool: { arguments: {}, result: [] } }]]) {
    decoded(tree({ message: { role: "assistant", content } }),
      { ...base, category: "message", type: "message", role: "assistant" });
  }
});

test("preserves side/rewrite references and navigation absence versus explicit null", () => {
  decoded(tree({ parentId: "parent", appendMode: "side", supersedesEntryId: "old" }),
    { ...base, parentId: "parent", appendMode: "side", category: "message", type: "message", role: "user", supersedesEntryId: "old" });
  decoded(tree({ type: "reset", reason: "reset", firstKeptEntryId: "kept" }),
    { ...base, category: "navigation", type: "reset", reason: "reset", firstKeptEntryId: "kept" });
  for (const appendParentId of [undefined, null, "append-parent"]) {
    decoded(tree({ type: "leaf", targetId: "target", appendParentId }),
      { ...base, category: "navigation", type: "leaf", targetId: "target",
        ...(appendParentId !== undefined ? { appendParentId } : {}) });
  }
  const missingParent = tree();
  delete (missingParent as Partial<typeof missingParent>).parentId;
  for (const event of [missingParent, tree({ parentId: 1 }), tree({ type: "leaf" }),
    tree({ type: "leaf", targetId: null, appendParentId: false }),
    tree({ type: "reset", reason: "reset", firstKeptEntryId: null }), tree({ supersedesEntryId: null })]) {
    assert.deepEqual(decodeSourceEvent(SOURCE_EVENT_PROFILE, JSON.stringify(event)),
      { status: "malformed", code: "invalid_envelope" });
  }
});

test("keeps timestamps raw or explicitly absent without inferring dates or units", () => {
  for (const timestamp of [undefined, "", "not-a-date", "yesterday", "2026-11-18T00:00:00Z", 0, -1, Number.MAX_SAFE_INTEGER]) {
    decoded(tree({ timestamp }), { ...base, timestamp, category: "message", type: "message", role: "user" });
  }
  for (const timestamp of [null, true, [], {}, 0.5, Number.MAX_SAFE_INTEGER + 1]) {
    assert.deepEqual(decodeSourceEvent(SOURCE_EVENT_PROFILE, JSON.stringify(tree({ timestamp }))),
      { status: "malformed", code: "invalid_envelope" });
  }
  assert.deepEqual(decodeSourceEvent(SOURCE_EVENT_PROFILE, '{"type":"session","version":3,"id":"s","timestamp":1e400}'),
    { status: "malformed", code: "invalid_envelope" });
});

test("refuses unsupported profiles, versions, kinds, roles, append modes and reset reasons", () => {
  for (const profile of ["", "openclaw-2026.8.35/session-v3", `${SOURCE_EVENT_PROFILE}-future`]) {
    assert.deepEqual(decodeSourceEvent(profile, JSON.stringify(tree())), { status: "unsupported", code: "profile" });
  }
  for (const version of [undefined, null, "3", 2, 4]) {
    assert.deepEqual(decodeSourceEvent(SOURCE_EVENT_PROFILE, JSON.stringify({ type: "session", id: "s", version })),
      { status: "unsupported", code: "header_version" });
  }
  for (const role of ["system", "tool", "generated", "custom", ""]) {
    assert.deepEqual(decodeSourceEvent(SOURCE_EVENT_PROFILE, JSON.stringify(tree({ message: { role, content: "" } }))),
      { status: "unsupported", code: "role" });
  }
  assert.deepEqual(decodeSourceEvent(SOURCE_EVENT_PROFILE, JSON.stringify(tree({ type: "future-kind" }))),
    { status: "unsupported", code: "kind" });
  for (const appendMode of ["active", null, 1]) {
    assert.deepEqual(decodeSourceEvent(SOURCE_EVENT_PROFILE, JSON.stringify(tree({ appendMode }))),
      { status: "unsupported", code: "append_mode" });
  }
  assert.deepEqual(decodeSourceEvent(SOURCE_EVENT_PROFILE, JSON.stringify(tree({ type: "reset", reason: "future-reason" }))),
    { status: "unsupported", code: "shape" });
  for (const event of [null, [], 1, "text"]) {
    assert.deepEqual(decodeSourceEvent(SOURCE_EVENT_PROFILE, JSON.stringify(event)), { status: "unsupported", code: "shape" });
  }
});

test("rejects malformed known fields instead of skipping or coercing them", () => {
  const malformed = [
    {}, tree({ type: null }), tree({ id: "" }), tree({ id: 1 }), tree({ parentId: "" }),
    tree({ message: null }), tree({ message: [] }), tree({ message: { role: 1, content: "" } }),
    tree({ message: { role: "user" } }), tree({ message: { role: "user", content: {} } }),
    tree({ type: "compaction", firstKeptEntryId: "kept", tokensBefore: 0 }),
    tree({ type: "compaction", firstKeptEntryId: null, tokensBefore: 0, summary: "" }),
    tree({ type: "compaction", firstKeptEntryId: "kept", tokensBefore: "0", summary: "" }),
    tree({ type: "branch_summary", fromId: "", summary: "" }),
    tree({ type: "branch_summary", fromId: "from", summary: [] }),
    tree({ type: "reset", reason: null }), tree({ type: "leaf", targetId: "" }),
    tree({ type: "custom", customType: "" }), tree({ type: "custom_message", customType: "c", content: "" }),
    tree({ type: "custom_message", customType: "c", content: {}, display: true }),
    tree({ type: "custom_message", customType: "c", content: "", display: true, excludeFromContext: "true" }),
    tree({ type: "thinking_level_change", thinkingLevel: null }),
    tree({ type: "model_change", provider: "p", modelId: null }),
    tree({ type: "label", targetId: null }), tree({ type: "label", targetId: "t", label: null }),
    tree({ type: "session_info", name: null }),
  ];
  for (const event of malformed) {
    assert.deepEqual(decodeSourceEvent(SOURCE_EVENT_PROFILE, JSON.stringify(event)),
      { status: "malformed", code: "invalid_envelope" });
  }
  assert.deepEqual(decodeSourceEvent(SOURCE_EVENT_PROFILE, "{private input"), { status: "malformed", code: "invalid_json" });
});

test("enforces event UTF-8 bytes before parsing, exact boundaries and caller-lowerable ceilings", () => {
  const capturedJson = JSON.stringify(tree({ extra: "界" }));
  const bytes = Buffer.byteLength(capturedJson, "utf8");
  assert.equal(decodeSourceEvent(SOURCE_EVENT_PROFILE, capturedJson, bytes).status, "decoded");
  assert.deepEqual(decodeSourceEvent(SOURCE_EVENT_PROFILE, capturedJson, bytes - 1), { status: "cannot_fit", code: "event_bytes" });
  assert.deepEqual(decodeSourceEvent(SOURCE_EVENT_PROFILE, "not json", 1), { status: "cannot_fit", code: "event_bytes" });
  const header = '{"type":"session","version":3,"id":"s","extra":"';
  const atCeiling = header + "x".repeat(MAX_CAPTURED_EVENT_BYTES - Buffer.byteLength(header) - 2) + '"}';
  assert.equal(Buffer.byteLength(atCeiling), MAX_CAPTURED_EVENT_BYTES);
  assert.equal(decodeSourceEvent(SOURCE_EVENT_PROFILE, atCeiling).status, "decoded");
  assert.deepEqual(decodeSourceEvent(SOURCE_EVENT_PROFILE, atCeiling + " "), { status: "cannot_fit", code: "event_bytes" });
  for (const ceiling of [0, -1, 0.5, NaN, Infinity, MAX_CAPTURED_EVENT_BYTES + 1]) {
    assert.deepEqual(decodeSourceEvent(SOURCE_EVENT_PROFILE, capturedJson, ceiling), { status: "malformed", code: "invalid_byte_limit" });
  }
});

test("bounds every interpreted identifier in UTF-8, including multibyte and navigation controls", () => {
  const exact = "é".repeat(MAX_CONTROL_IDENTIFIER_BYTES / 2);
  const over = exact + "é";
  assert.equal(decodeSourceEvent(SOURCE_EVENT_PROFILE, JSON.stringify(tree({ id: exact }))).status, "decoded");
  const events = [
    { type: "session", version: 3, id: over }, tree({ id: over }), tree({ parentId: over }),
    tree({ supersedesEntryId: over }), tree({ type: "compaction", firstKeptEntryId: over, summary: "", tokensBefore: 0 }),
    tree({ type: "branch_summary", fromId: over, summary: "" }), tree({ type: "reset", reason: "new", firstKeptEntryId: over }),
    tree({ type: "leaf", targetId: over }), tree({ type: "leaf", targetId: null, appendParentId: over }),
    tree({ type: "custom", customType: over }), tree({ type: "custom_message", customType: over, content: "", display: false }),
    tree({ type: "thinking_level_change", thinkingLevel: over }),
    tree({ type: "model_change", provider: over, modelId: "m" }), tree({ type: "model_change", provider: "p", modelId: over }),
    tree({ type: "label", targetId: over }),
  ];
  for (const event of events) {
    assert.deepEqual(decodeSourceEvent(SOURCE_EVENT_PROFILE, JSON.stringify(event)), { status: "cannot_fit", code: "identifier_bytes" });
  }
});

test("failure outcomes contain only fixed codes, never capture values or parser excerpts", () => {
  const privateValue = "SECRET_CAPTURE_NOT_FOR_DIAGNOSTICS";
  const results = [
    decodeSourceEvent(privateValue, "{}"), decodeSourceEvent(SOURCE_EVENT_PROFILE, `{${privateValue}`),
    decodeSourceEvent(SOURCE_EVENT_PROFILE, JSON.stringify(tree({ type: privateValue }))),
    decodeSourceEvent(SOURCE_EVENT_PROFILE, JSON.stringify(tree({ message: { role: privateValue, content: "" } }))),
    decodeSourceEvent(SOURCE_EVENT_PROFILE, JSON.stringify(tree({ parentId: { secret: privateValue } }))),
    decodeSourceEvent(SOURCE_EVENT_PROFILE, privateValue, 1),
    decodeSourceEvent(SOURCE_EVENT_PROFILE, null as unknown as string),
  ];
  for (const result of results) {
    assert.notEqual(result.status, "decoded");
    assert.deepEqual(Object.keys(result).sort(), ["code", "status"]);
    assert.equal(JSON.stringify(result).includes(privateValue), false);
  }
});
