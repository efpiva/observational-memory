import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { HistoricalObserverInput } from "@efpiva/observational-memory/historical-source-input";
import { coreScope } from "@efpiva/observational-memory/runtime-store-wire";
import type { RuntimeScope } from "@efpiva/observational-memory/runtime-store-wire";
import { HISTORICAL_SELECTION_PROFILE, selectHistoricalBatchFields, selectAcceptedBatchFields, selectSourceBatchFields } from "./source-prepare.ts";
import { ACCEPTED_MESSAGE_PROFILE } from "./source-content.ts";
import { SOURCE_EVENT_PROFILE } from "./source-event.ts";
const binding = loadNativeBinding(fileURLToPath(new URL("../../../../.native/om-node.node", import.meta.url)));
const MAX = 2 * 1024 * 1024;
const scope: RuntimeScope = { hostNamespace: "synthetic", persistenceDomain: "local", agentId: "agent", nativeStoreId: "store", sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: null, pluginScopeEpoch: "epoch" };
const hash = (domain: string, value: string) => createHash("sha256").update(`${domain}\0`).update(value).digest("hex");
const event = (id: string, message: unknown, extra = {}) => JSON.stringify({ type: "message", id, parentId: null, timestamp: "original-date", message, ...extra });
const raw = '{ "n":9007199254740993,"n":1e400,"s":"\\u0061" }';
const assistant = ` {"type":"message","id":"a","parentId":null,"timestamp":1e3,"message":{"role":"assistant","timestamp":1.20E+03,"stopReason":"error","providerReplay":"SECRET","content":[{"type":"toolCall","id":"call","name":"tool","arguments":${raw}}]}} `;
// Synthetic immutable intake assertions, not a live import or acceptance witness.
function input(captures = [assistant, event("b", { role: "user", content: " retained statement " })]): HistoricalObserverInput {
  const descriptor = { scope: { ...scope }, importId: "synthetic-import", sourceFormat: SOURCE_EVENT_PROFILE, snapshotDigest: "a".repeat(64), expectedEventCount: String(captures.length), expectedEncodedBytes: String(captures.reduce((n, s) => n + Buffer.byteLength(s), 0)) };
  return { descriptor, expectedStageRevision: "0", startOrdinal: "0", endOrdinal: String(captures.length), limit: 16, maxBytes: MAX,
    entries: captures.map((rawJson, i) => {
      const contentDigest = hash("om-historical-event-json-v1", rawJson);
      const entryId = `historical:${hash("om-historical-source-id-v1", JSON.stringify([coreScope(scope), descriptor.importId, descriptor.snapshotDigest, i, contentDigest]))}`;
      const decoded = JSON.parse(rawJson);
      const timestamp = { kind: "unknown" as const };
      return { ordinal: String(i), rawJson, native: { entryId: decoded.id, parentEntryId: decoded.parentId ?? null, timestamp },
        source: { entryId, contentDigest, parentEntryId: null, sequence: null, timestamp }, origin: { kind: "historical_snapshot", acceptance: "acceptance_unknown" } };
    }) };
}
const select = (i = input(), s = scope, profile = HISTORICAL_SELECTION_PROFILE) => selectHistoricalBatchFields(binding, { profile, scope: s, input: i });
const message = (role: string, metadata: unknown) => ({ role, content: role === "user" ? "original" : [],
  ...(role === "toolResult" ? { toolCallId: "call", toolName: "tool", isError: false } : {}), __openclaw: metadata });
async function metadataSelected(role: string, metadata: unknown) { return select(input([event("metadata", message(role, metadata))])); }
async function preparedSources(captures: string[]) {
  const selected = await select(input(captures)); assert.equal(selected.status, "selected_fields");
  if (selected.status !== "selected_fields") assert.fail();
  const prepared = await binding.prepareSourceFields({ sources: selected.sources, maxOutputBytes: MAX });
  assert.equal(prepared.status, "ok"); if (prepared.status !== "ok") assert.fail();
  return { selected, prepared, sources: JSON.parse(prepared.body).sources as { sourceId: string; fields: { path: (string | number)[]; valueJson: string }[] }[] };
}
test("historical selector retains exact raw bytes, derived IDs, selected timestamp spellings and attempt/result evidence", async () => {
  const i = input([assistant, event("t", { role: "toolResult", toolCallId: "call", toolName: "tool", isError: true, details: { result: "reported failure" }, content: [{ type: "text", text: "failure" }] }), event("u", { role: "user", content: "statement" })]);
  const selected = await select(i); assert.equal(selected.status, "selected_fields"); if (selected.status !== "selected_fields") assert.fail();
  assert.equal(selected.selectionProfile, HISTORICAL_SELECTION_PROFILE);
  assert.deepEqual(selected.sources.map(s => s.sourceId), i.entries.map(e => e.source.entryId));
  assert.deepEqual(selected.sources.map(s => s.capturedJson), i.entries.map(e => e.rawJson));
  assert.ok(Object.isFrozen(selected.sources[0].valuePaths[0]));
  const prepared = await binding.prepareSourceFields({ sources: selected.sources, maxOutputBytes: MAX });
  assert.equal(prepared.status, "ok"); if (prepared.status !== "ok") assert.fail();
  const body = JSON.parse(prepared.body);
  const field = (path: string[]) => body.sources[0].fields.find((f: any) => JSON.stringify(f.path) === JSON.stringify(path))?.valueJson;
  assert.equal(field(["id"]), '"a"'); assert.equal(field(["timestamp"]), "1e3");
  assert.equal(field(["message", "timestamp"]), "1.20E+03"); assert.equal(field(["message", "stopReason"]), '"error"');
  assert.equal(body.sources[0].fields.find((f: any) => f.path.at(-1) === "arguments").valueJson, raw);
  assert.ok(!prepared.body.includes("SECRET")); assert.ok(!prepared.body.includes("accepted:"));
  assert.equal("acceptance" in selected, false); assert.equal("dispositions" in selected, false);
});
test("descriptor-bound historical idempotency keys preserve raw spelling and no-key evidence for every message role", async () => {
  const raws = [
    event("u", { role: "user", content: "statement" }),
    assistant,
    event("t", { role: "toolResult", toolCallId: "call", toolName: "tool", isError: true, content: [{ type: "text", text: "reported failure" }] }),
  ];
  for (const valueJson of ['" historical-\\u006bey "', JSON.stringify("é".repeat(512))]) {
    const keyed = raws.map(rawJson => rawJson.replace('"role":', `"idempotency\\u004bey":${valueJson},"role":`));
    const i = input(keyed), selected = await select(i), noKey = await select(input(raws));
    assert.equal(selected.status, "selected_fields"); assert.equal(noKey.status, "selected_fields");
    if (selected.status !== "selected_fields" || noKey.status !== "selected_fields") assert.fail();
    assert.equal(selected.selectionProfile, HISTORICAL_SELECTION_PROFILE);
    assert.deepEqual(selected.sources.map(s => s.sourceId), i.entries.map(e => e.source.entryId));
    assert.deepEqual(selected.sources.map(s => s.capturedJson), keyed);
    for (const [index, source] of selected.sources.entries()) {
      assert.ok(source.valuePaths.some(p => JSON.stringify(p) === '["message","idempotencyKey"]'));
      assert.deepEqual(source.valuePaths.filter(p => p.at(-1) !== "idempotencyKey"), noKey.sources[index].valuePaths);
      assert.deepEqual(source.excludedPaths, noKey.sources[index].excludedPaths);
    }
    const prepared = await binding.prepareSourceFields({ sources: selected.sources, maxOutputBytes: MAX });
    const baseline = await binding.prepareSourceFields({ sources: noKey.sources, maxOutputBytes: MAX });
    assert.equal(prepared.status, "ok"); assert.equal(baseline.status, "ok");
    if (prepared.status !== "ok" || baseline.status !== "ok") assert.fail();
    const body = JSON.parse(prepared.body), before = JSON.parse(baseline.body);
    for (const [index, source] of body.sources.entries()) {
      assert.equal(source.fields.find((f: any) => JSON.stringify(f.path) === '["message","idempotencyKey"]').valueJson, valueJson);
      assert.deepEqual(source.fields.filter((f: any) => f.path.at(-1) !== "idempotencyKey"), before.sources[index].fields);
    }
    assert.equal("acceptance" in selected, false); assert.equal("dispositions" in selected, false);
  }
});
test("malformed, duplicate or misplaced historical idempotency keys refuse without partial selection", async () => {
  for (const role of ["user", "assistant", "toolResult"]) {
    const rawJson = event("bad", { role, content: role === "user" ? "statement" : [], ...(role === "toolResult" ? { toolCallId: "call", toolName: "tool", isError: false } : {}) });
    const invalid = [null, false, 1, {}, [], "", " ", "x".repeat(1025), "é".repeat(513)].map(value =>
      ({ rawJson: rawJson.replace('"role":', `"idempotencyKey":${JSON.stringify(value)},"role":`), code: "UNRESOLVED_SOURCE" }));
    invalid.push(...[
      '"idempotencyKey":"first","idempotencyKey":"second"',
      '"idempotencyKey":"first","idempotency\\u004bey":"second"',
    ].map(members => ({ rawJson: rawJson.replace('"role":', `${members},"role":`), code: "AMBIGUOUS_OBJECT" })));
    invalid.push({ rawJson: rawJson.replace('"type":"message"', '"type":"message","idempotencyKey":"wrong-container"'), code: "UNRESOLVED_SOURCE" });
    for (const bad of invalid) assert.deepEqual(await select(input([assistant, bad.rawJson])), { status: "refused", code: bad.code });
  }
});
test("historical descriptor, scope, ordinal, native timestamp, raw digest and derived identity mismatches refuse before native parsing", async () => {
  let calls = 0;
  const counted = { ...binding, inspectJson: async (...args: Parameters<typeof binding.inspectJson>) => { calls++; return binding.inspectJson(...args); } };
  const mutations = [
    (i: any) => { i.descriptor.scope.agentId = "foreign"; },
    (i: any) => { i.descriptor.importId = "foreign"; }, (i: any) => { i.descriptor.snapshotDigest = "b".repeat(64); },
    (i: any) => { i.descriptor.sourceFormat = "custom"; }, (i: any) => { i.entries[0].source.entryId = `accepted:${"a".repeat(64)}`; },
    (i: any) => { i.entries[0].rawJson += " "; }, (i: any) => { i.entries[0].source.contentDigest = "b".repeat(64); },
    (i: any) => { i.entries[0].ordinal = "1"; }, (i: any) => { i.endOrdinal = "1"; },
    (i: any) => { i.entries[0].native.timestamp = { kind: "unix_millis", value: "1" }; },
    (i: any) => { i.entries[0].origin.acceptance = "accepted"; }, (i: any) => { i.maxBytes = 1; },
  ];
  for (const mutate of mutations) {
    const changed = structuredClone(input()); mutate(changed);
    assert.deepEqual(await selectHistoricalBatchFields(counted, { profile: HISTORICAL_SELECTION_PROFILE, scope, input: changed }), { status: "refused", code: "INVALID_REQUEST" });
  }
  assert.equal(calls, 0); assert.equal((await select(input(), { ...scope, sessionId: "foreign" })).status, "refused");
  assert.equal((await select(input(), scope, SOURCE_EVENT_PROFILE)).status, "refused");
});
test("native envelope mismatches and unsupported/non-message/media/navigation evidence refuse the whole batch without partial selection", async () => {
  for (const mutate of [(i: any) => { i.entries[1].native.entryId = "wrong"; }, (i: any) => { i.entries[1].native.parentEntryId = "wrong"; }]) {
    const i = structuredClone(input()); mutate(i); assert.deepEqual(await select(i), { status: "refused", code: "UNRESOLVED_SOURCE" });
  }
  for (const bad of [
    event("bad", { role: "user", content: "side" }, { appendMode: "side" }),
    event("bad", { role: "user", content: "replacement" }, { supersedesEntryId: "old" }),
    event("bad", { role: "user", content: "unknown", __openclaw: { mystery: true } }),
    event("bad", { role: "user", content: [{ type: "image", data: "SECRET", mimeType: "image/png" }] }),
    event("bad", { role: "user", content: [{ type: "unknown", text: "SECRET" }] }),
    JSON.stringify({ type: "session", version: 3, id: "bad" }),
    JSON.stringify({ type: "compaction", id: "bad", parentId: null, firstKeptEntryId: "a", summary: "generated", tokensBefore: 10 }),
    JSON.stringify({ type: "leaf", id: "bad", parentId: null, targetId: "a" }),
    JSON.stringify({ type: "custom", id: "bad", parentId: null, customType: "private" }),
    event("bad", { role: "user", content: "duplicate" }).replace('"role":"user"', '"role":"user","ro\\u006ce":"user"'),
  ]) {
    const r = await select(input([assistant, bad])); assert.equal(r.status, "refused");
    assert.equal("sources" in r, false); assert.equal("dispositions" in r, false); assert.ok(!JSON.stringify(r).includes("SECRET"));
  }
  const huge = input([event("a", { role: "user", content: "x".repeat(1100000) }), event("b", { role: "user", content: "x".repeat(1100000) })]);
  assert.equal((await select(huge)).status, "refused");
});
test("historical metadata preserves exact raw leaves, null attribution and recorded qualifiers without authority", async () => {
  const common = '"runId":" run-\\u0069d ","mirrorIdentity":"mirror","mirrorOrigin":"origin","mirrorSourceFingerprint":"not-revalidated"';
  const raws = [
    `{"type":"message","id":"u","parentId":null,"message":{"role":"user","content":"original","__openclaw":{${common},"senderIsOwner":false,"senderId":"sender","senderName":"name","senderIdentity":{"type":"observation","pluginId":null,"accountId":null,"senderKind":"unknown","id":"different"},"requesterOrigin":{"sessionKey":"key","operatorProfileId":"operator"},"modelPromptProjection":{"version":1,"text":"projection"},"upstreamUserTe\\u0078t":" upstream-\\u0061 ","steerTargetRunId":" steer ","transport":{"channel":"channel","conversationRef":"conversation","messageId":"message","replyToId":"reply","threadId":"thread"}}}}`,
    event("a", message("assistant", { runId: "run", mirrorIdentity: "mirror", mirrorOrigin: "origin", mirrorSourceFingerprint: "fingerprint", turnTainted: false, runTerminal: false, resultContentSource: "network" })),
    event("t", message("toolResult", { runId: "run", mirrorIdentity: "mirror", mirrorOrigin: "origin", mirrorSourceFingerprint: "fingerprint", resultContentSource: "other-recorded-value", toolOutput: { source: "recorded-source", modelInput: "recorded-input", outcome: "unknown", captureTruncated: true } })),
  ];
  const { selected, prepared, sources } = await preparedSources(raws);
  assert.deepEqual(selected.sources.map(s => s.capturedJson), raws);
  assert.ok(selected.sources.every(s => s.excludedPaths.length === 0));
  const field = (index: number, path: string[]) => sources[index].fields.find(f => JSON.stringify(f.path) === JSON.stringify(path))?.valueJson;
  for (const [path, valueJson] of [
    [["content"], '"original"'], [["__openclaw", "runId"], '" run-\\u0069d "'],
    [["__openclaw", "mirrorIdentity"], '"mirror"'], [["__openclaw", "mirrorOrigin"], '"origin"'],
    [["__openclaw", "mirrorSourceFingerprint"], '"not-revalidated"'],
    [["__openclaw", "senderIsOwner"], "false"], [["__openclaw", "senderId"], '"sender"'], [["__openclaw", "senderName"], '"name"'],
    [["__openclaw", "senderIdentity", "type"], '"observation"'], [["__openclaw", "senderIdentity", "pluginId"], "null"],
    [["__openclaw", "senderIdentity", "accountId"], "null"], [["__openclaw", "senderIdentity", "senderKind"], '"unknown"'], [["__openclaw", "senderIdentity", "id"], '"different"'],
    [["__openclaw", "requesterOrigin", "sessionKey"], '"key"'], [["__openclaw", "requesterOrigin", "operatorProfileId"], '"operator"'],
    [["__openclaw", "modelPromptProjection", "version"], "1"], [["__openclaw", "modelPromptProjection", "text"], '"projection"'],
    [["__openclaw", "upstreamUserText"], '" upstream-\\u0061 "'], [["__openclaw", "steerTargetRunId"], '" steer "'],
    ...["channel", "conversationRef", "messageId", "replyToId", "threadId"].map((k, i) => [["__openclaw", "transport", k], JSON.stringify(["channel", "conversation", "message", "reply", "thread"][i])]),
  ] as [string[], string][]) assert.equal(field(0, ["message", ...path]), valueJson);
  assert.equal(field(1, ["message", "__openclaw", "turnTainted"]), "false");
  assert.equal(field(1, ["message", "__openclaw", "runTerminal"]), "false");
  assert.equal(field(1, ["message", "__openclaw", "resultContentSource"]), '"network"');
  assert.equal(field(2, ["message", "__openclaw", "resultContentSource"]), '"other-recorded-value"');
  for (const [key, value] of Object.entries({ source: '"recorded-source"', modelInput: '"recorded-input"', outcome: '"unknown"', captureTruncated: "true" })) {
    assert.equal(field(2, ["message", "__openclaw", "toolOutput", key]), value);
  }
  for (const key of ["acceptance", "coverage", "dispositions", "origin"]) assert.equal(key in selected, false);
  assert.ok(!prepared.body.includes("accepted:"));
});
test("historical metadata retains baseline ordering, empty containers and all closed identity shapes", async () => {
  const minimal = [event("u", message("user", { senderIsOwner: false, senderId: "sender", senderName: "name", senderIdentity: { type: "profile", id: "profile" }, requesterOrigin: { sessionKey: "key" }, modelPromptProjection: { version: 1, text: "" } })),
    event("a", message("assistant", { runId: "run" })), event("t", message("toolResult", { runId: "run" })), event("e", message("user", {}))];
  const { selected, prepared } = await preparedSources(minimal);
  const ordinary = await selectSourceBatchFields(binding, SOURCE_EVENT_PROFILE, minimal);
  assert.equal(ordinary.status, "selected_fields"); if (ordinary.status !== "selected_fields") assert.fail();
  assert.deepEqual(selected.sources.map(({ sourceId, ...s }) => s), ordinary.sources.map(({ sourceId, ...s }) => s));
  const before = await binding.prepareSourceFields({ sources: ordinary.sources, maxOutputBytes: MAX });
  assert.equal(before.status, "ok"); if (before.status !== "ok") assert.fail();
  assert.deepEqual(JSON.parse(prepared.body).sources.map(({ sourceId, ...s }: any) => s), JSON.parse(before.body).sources.map(({ sourceId, ...s }: any) => s));
  for (const identity of [{ type: "profile", id: "profile" }, { type: "remote", pluginId: "plugin", domain: "domain", idKind: "kind", id: "remote" },
    ...["human", "bot", "unknown"].map(senderKind => ({ type: "observation", pluginId: "plugin", accountId: "account", senderKind, id: "observation" }))]) {
    assert.equal((await metadataSelected("user", { senderIdentity: identity })).status, "selected_fields");
  }
  for (const role of ["user", "assistant", "toolResult"]) assert.equal((await metadataSelected(role, {})).status, "selected_fields");
  const empty = await preparedSources([event("u", message("user", { transport: {}, upstreamUserText: "" }))]);
  assert.equal(empty.sources[0].fields.find(f => f.path.at(-1) === "transport")?.valueJson, "{}");
  assert.equal(empty.sources[0].fields.find(f => f.path.at(-1) === "upstreamUserText")?.valueJson, '""');
  assert.equal((await metadataSelected("toolResult", { toolOutput: { source: "source", modelInput: "input" } })).status, "selected_fields");
  assert.equal((await metadataSelected("assistant", { turnTainted: true, runTerminal: true })).status, "selected_fields");
});
test("historical metadata rejects unknown, wrong-role and malformed closed fields without partial selection", async () => {
  const bad: [string, unknown][] = [];
  for (const role of ["user", "assistant", "toolResult"]) {
    for (const metadata of [null, [], false, "opaque", { unknown: true }, { acceptance: "accepted" }]) bad.push([role, metadata]);
    for (const key of ["runId", "mirrorIdentity", "mirrorOrigin", "mirrorSourceFingerprint", ...(role !== "user" ? ["resultContentSource"] : ["senderId", "senderName"])]) {
      for (const value of [null, false, 1, {}, [], "", " ", "x".repeat(1025), "é".repeat(513), "\ud800"]) bad.push([role, { [key]: value }]);
    }
    const wrong = role === "user" ? ["turnTainted", "runTerminal", "resultContentSource", "toolOutput"] : ["senderIsOwner", "senderId", "senderName", "senderIdentity", "requesterOrigin", "modelPromptProjection", "upstreamUserText", "steerTargetRunId", "transport", ...(role === "assistant" ? ["toolOutput"] : ["turnTainted", "runTerminal"])];
    for (const key of wrong) bad.push([role, { [key]: "wrong-role" }]);
  }
  for (const key of ["senderIsOwner", "turnTainted", "runTerminal"]) for (const value of [null, 0, "false", {}, []]) bad.push([key === "senderIsOwner" ? "user" : "assistant", { [key]: value }]);
  const identities = [{ type: "profile", id: "id" }, { type: "remote", pluginId: "plugin", domain: "domain", idKind: "kind", id: "id" }, { type: "observation", pluginId: null, accountId: null, senderKind: "human", id: "id" }];
  for (const identity of identities) {
    bad.push(["user", { senderIdentity: { ...identity, extra: true } }]);
    for (const key of Object.keys(identity)) {
      const missing = { ...identity } as Record<string, unknown>; delete missing[key]; bad.push(["user", { senderIdentity: missing }]);
      for (const value of [false, 1, {}, [], "", " ", "x".repeat(513), "😀".repeat(257), "\ud800", ...(identity.type === "observation" && ["pluginId", "accountId"].includes(key) ? [] : [null])]) {
        bad.push(["user", { senderIdentity: { ...identity, [key]: value } }]);
      }
    }
  }
  for (const senderIdentity of [null, [], "profile", { type: "agent", id: "id" }, { type: "legacy", id: "id" }, { type: "observation", pluginId: null, accountId: null, senderKind: "other", id: "id" }]) bad.push(["user", { senderIdentity }]);
  for (const key of ["steerTargetRunId", "upstreamUserText"]) for (const value of [null, false, {}, [], 1, "\ud800", ...(key === "steerTargetRunId" ? ["", " ", "x".repeat(513), "😀".repeat(257)] : [])]) bad.push(["user", { [key]: value }]);
  for (const transport of [null, [], "transport", { extra: "x" }, ...["channel", "conversationRef", "messageId", "replyToId", "threadId"].flatMap(key => [null, 0, {}, [], "", " ", "é".repeat(513)].map(value => ({ [key]: value })))]) bad.push(["user", { transport }]);
  for (const toolOutput of [null, [], "output", {}, { source: "s" }, { modelInput: "i" }, { source: "s", modelInput: "i", extra: true },
    ...["source", "modelInput"].flatMap(key => [null, false, {}, [], "", " ", "x".repeat(1025)].map(value => ({ source: "s", modelInput: "i", [key]: value }))),
    ...[null, "success", true, 1].map(outcome => ({ source: "s", modelInput: "i", outcome })),
    ...[null, false, "true", 1].map(captureTruncated => ({ source: "s", modelInput: "i", captureTruncated }))]) bad.push(["toolResult", { toolOutput }]);
  for (const [role, metadata] of bad) assert.deepEqual(await select(input([assistant, event("bad", message(role, metadata))])), { status: "refused", code: "UNRESOLVED_SOURCE" });
});
test("historical metadata exact identifier and UTF-16 boundaries are enforced with overall source/prepared limits", async () => {
  for (const role of ["user", "assistant", "toolResult"]) for (const value of ["x".repeat(1024), "é".repeat(512)]) {
    assert.equal((await metadataSelected(role, { runId: value, mirrorIdentity: value, mirrorOrigin: value, mirrorSourceFingerprint: value })).status, "selected_fields");
  }
  for (const value of ["x".repeat(512), "界".repeat(512), "😀".repeat(256)]) {
    for (const identity of [{ type: "profile", id: value }, { type: "remote", pluginId: value, domain: value, idKind: value, id: value }, { type: "observation", pluginId: value, accountId: value, senderKind: "bot", id: value }]) {
      assert.equal((await metadataSelected("user", { senderIdentity: identity, steerTargetRunId: value })).status, "selected_fields");
    }
  }
  assert.equal((await metadataSelected("user", { transport: { channel: "é".repeat(512) } })).status, "selected_fields");
  assert.equal((await metadataSelected("toolResult", { toolOutput: { source: "x".repeat(1024), modelInput: "é".repeat(512) }, resultContentSource: "é".repeat(512) })).status, "selected_fields");
  const captures = [event("large", message("user", { upstreamUserText: "x".repeat(100000), modelPromptProjection: { version: 1, text: "projection" } }))];
  const { selected, prepared } = await preparedSources(captures);
  assert.equal((await binding.prepareSourceFields({ sources: selected.sources, maxOutputBytes: prepared.bodyBytes })).status, "ok");
  const tooSmall = await binding.prepareSourceFields({ sources: selected.sources, maxOutputBytes: prepared.bodyBytes - 1 });
  assert.equal(tooSmall.status, "error"); if (tooSmall.status === "error") assert.equal(tooSmall.code, "CANNOT_FIT");
  // A 2MiB leaf cannot fit together with its envelope in the existing 2MiB capture limit.
  for (const size of [MAX, MAX + 1]) assert.deepEqual(await metadataSelected("user", { upstreamUserText: "x".repeat(size) }), { status: "refused", code: "INVALID_REQUEST" });
});
test("native inspector rejects duplicate decoded keys in newly traversed historical metadata containers", async () => {
  for (const [role, metadataJson] of [
    ["user", '{"runId":"one","run\\u0049d":"two"}'],
    ["user", '{"senderIdentity":{"type":"profile","id":"one","\\u0069d":"two"}}'],
    ["user", '{"senderIdentity":{"type":"remote","pluginId":"one","plugin\\u0049d":"two","domain":"d","idKind":"k","id":"id"}}'],
    ["user", '{"senderIdentity":{"type":"observation","pluginId":null,"accountId":null,"account\\u0049d":null,"senderKind":"human","id":"id"}}'],
    ["user", '{"requesterOrigin":{"sessionKey":"one","session\\u004bey":"two"}}'],
    ["user", '{"modelPromptProjection":{"version":1,"text":"one","te\\u0078t":"two"}}'],
    ["user", '{"transport":{"channel":"one","channe\\u006c":"two"}}'],
    ["toolResult", '{"toolOutput":{"source":"one","sou\\u0072ce":"two","modelInput":"input"}}'],
    ["assistant", '{"turnTainted":true,"turn\\u0054ainted":false}'],
  ]) {
    const rawJson = event("bad", message(role, {})).replace('"__openclaw":{}', `"__openclaw":${metadataJson}`);
    assert.deepEqual(await select(input([assistant, rawJson])), { status: "refused", code: "AMBIGUOUS_OBJECT" });
  }
});
test("historical-only metadata remains refused by ordinary accepted and native selection", async () => {
  for (const [role, metadata] of [
    ["user", { runId: "run" }], ["user", { upstreamUserText: "" }], ["user", { steerTargetRunId: "run" }], ["user", { transport: {} }],
    ["user", { senderIdentity: { type: "remote", pluginId: "p", domain: "d", idKind: "k", id: "id" } }],
    ["user", { senderIdentity: { type: "observation", pluginId: null, accountId: null, senderKind: "unknown", id: "id" } }],
    ["assistant", { turnTainted: false }], ["assistant", { runTerminal: false }], ["assistant", { resultContentSource: "network" }],
    ["toolResult", { resultContentSource: "network" }], ["toolResult", { toolOutput: { source: "source", modelInput: "input" } }],
    ...["user", "assistant", "toolResult"].flatMap(role => ["mirrorIdentity", "mirrorOrigin", "mirrorSourceFingerprint"].map(key => [role, { [key]: "recorded" }])),
  ] as [string, unknown][]) {
    const rawJson = JSON.stringify(message(role, metadata));
    assert.deepEqual(await selectAcceptedBatchFields(binding, ACCEPTED_MESSAGE_PROFILE, [{ sourceId: `accepted:${"a".repeat(64)}`, rawJson }]), { status: "refused", code: "UNRESOLVED_SOURCE" });
    assert.deepEqual(await selectSourceBatchFields(binding, SOURCE_EVENT_PROFILE, [event("ordinary", message(role, metadata))]), { status: "refused", code: "UNRESOLVED_SOURCE" });
    assert.equal((await metadataSelected(role, metadata)).status, "selected_fields");
  }
});
test("historical selector snapshots the complete input before await and refuses accessor authority without invoking it", async () => {
  const i = structuredClone(input()); const pending = select(i);
  (i.descriptor as any).importId = "changed"; (i.entries[1] as any).rawJson = "{";
  const result = await pending; assert.equal(result.status, "selected_fields");
  if (result.status === "selected_fields") assert.equal(result.sources[1].capturedJson, input().entries[1].rawJson);
  let touched = false;
  const bad = { ...scope, get agentId() { touched = true; return "agent"; } };
  assert.equal((await select(input(), bad)).status, "refused");
  const withGetter = { ...input(), get entries() { touched = true; return []; } };
  assert.equal((await select(withGetter)).status, "refused"); assert.equal(touched, false);
});
