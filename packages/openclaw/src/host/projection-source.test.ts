import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import type { CapturedTurn, RuntimeScope } from "@efpiva/observational-memory/runtime-store-wire";
import { descriptor, ownTurn } from "./capture-data.ts";
import { mapProjectionAssembly, PROJECTION_SOURCE_PROFILE, reconcileProjectionSource } from "./projection-source.ts";
import type { ProjectionCorrespondence, ProjectionSourceCode, ProjectionSourceResult, ProjectionVisiblePage, ReconcileProjectionSourceRequest } from "./projection-source.ts";

// Synthetic messages, real production capture descriptor construction and delivered-byte digest.
const scope: RuntimeScope = { hostNamespace: "host-arbitrary", persistenceDomain: "private-domain", agentId: "researcher",
  nativeStoreId: "native-store", sessionKey: "agent:researcher:thread:separate", sessionId: "session-arbitrary",
  lineageId: "lineage-arbitrary", nativeGeneration: "known-generation", pluginScopeEpoch: "epoch-arbitrary" };
const start = "9007199254740993";
const user = (value: string) => ({ role: "user", content: [{ type: "text", text: value }], metadata: { retained: true, nested: [1, null, "é"] } });
const assistant = (value: string) => ({ role: "assistant", content: value, usage: { cost: 0.125, tokens: 10 } });
function capture(messages: unknown[], n: number): CapturedTurn {
  const anchor = { agentId: scope.agentId, sessionId: scope.sessionId, sessionKey: scope.sessionKey, generation: scope.nativeGeneration!,
    storePath: "not-used-as-authority", entryId: `user-${n}`, rawSeq: 100 + n * 100, effectiveParentId: `nonmessage-before-${n}`, activeMessagePosition: 60 + n * 20 };
  const turn = ownTurn({ advancementKey: `advancement-${n}`, sessionId: scope.sessionId, sessionKey: scope.sessionKey,
    admission: { ...anchor, logicalTurnId: `logical-${n}`, role: "user" },
    terminal: { ...anchor, entryId: `assistant-${n}`, rawSeq: anchor.rawSeq + 40,
      effectiveParentId: `nonmessage-before-terminal-${n}`, activeMessagePosition: anchor.activeMessagePosition + 10 }, messages });
  return { recordedRevision: String(BigInt(start) + BigInt(n)), target: descriptor(turn, scope.nativeStoreId),
    captureFormat: "delivered-messages-json-v1", messagesJson: turn.messagesJson };
}
function fixture(toolRoundtrip = false) {
  const messages = [user("question one"), ...(toolRoundtrip ? [
    { role: "assistant", content: [{ type: "toolCall", id: "call-one", name: "lookup", arguments: { term: "example" } }] },
    { role: "toolResult", toolCallId: "call-one", toolName: "lookup", content: [{ type: "text", text: "result" }], isError: false },
  ] : []), assistant("answer one"), user("question two"), assistant("answer two")];
  const firstLength = messages.length - 2;
  const captures = [capture(messages.slice(0, firstLength), 1), capture(messages.slice(firstLength), 2)];
  const entries = messages.map((message, i) => ({ entryId: i === 0 ? "user-1" : i === firstLength - 1 ? "assistant-1" : i === firstLength ? "user-2" : i === messages.length - 1 ? "assistant-2" : `intermediate-${i}`,
    parentId: i === 0 ? "nonmessage-before-1" : i === firstLength - 1 ? "nonmessage-before-terminal-1" : i === firstLength ? "nonmessage-before-2" : i === messages.length - 1 ? "nonmessage-before-terminal-2" : `nonmessage-${i}`,
    seq: (i + 1) * 2, message, role: message.role, createdAt: "2026-01-01T00:00:00Z" }));
  const sourcePage: ProjectionVisiblePage = { kind: "page", cursor: "opaque-source-cursor", entries, hasMore: false, serializedBytes: 1234 };
  const request: ReconcileProjectionSourceRequest = { scope: { ...scope }, processingStart: start, processedThrough: String(BigInt(start) + 10n), captures,
    selectedAdvancementIds: [captures[0].target.advancementId], sourcePage, validationRequestedCursor: sourcePage.cursor,
    validationPage: { kind: "page", cursor: sourcePage.cursor, entries: [], hasMore: false, serializedBytes: 0 } };
  const assembly = [messages[0], { role: "system", content: "unmatched context" }, messages[1], messages[2], { role: "assistant", content: "unmatched retained context" }, messages[3]];
  return { request, messages, assembly };
}
function ok<T>(r: ProjectionSourceResult<T>): T { assert.equal(r.status, "ok", JSON.stringify(r)); if (r.status !== "ok") assert.fail(); return r.value; }
function refused(r: ProjectionSourceResult<unknown>, code?: ProjectionSourceCode) {
  assert.equal(r.status, "refused"); if (r.status !== "refused") assert.fail();
  if (code) assert.equal(r.code, code);
  assert.deepEqual(Object.keys(r).sort(), ["code", "status"]);
  assert.match(r.code, /^(INVALID_DATA|LIMIT_EXCEEDED|NO_CAPTURE_PREFIX|SOURCE_MISMATCH|AMBIGUOUS_MAPPING)$/);
}
function correspondence(): ProjectionCorrespondence { return ok(reconcileProjectionSource(fixture().request)); }
function rehash(c: CapturedTurn, raw: string) {
  c.messagesJson = raw;
  c.target.deliveredMessagesDigest.value = createHash("sha256").update("om-delivered-messages-json-v1\0").update(raw).digest("hex");
}

test("projection source reconciles arbitrary exact scope and maps [0,2,3,5], selecting only the first whole capture", () => {
  const f = fixture(), before = JSON.stringify(f);
  const c = ok(reconcileProjectionSource(f.request));
  assert.equal(c.profile, PROJECTION_SOURCE_PROFILE);
  assert.deepEqual({ ...c.source.scope }, scope);
  assert.equal(c.source.processingStart, start);
  assert.equal(c.source.processedThrough, f.request.processedThrough);
  assert.deepEqual(c.reconciled.map(c => c.advancementId), ["advancement-1", "advancement-2"]);
  assert.deepEqual(c.reconciled[0].entries.map(e => e.entryId), ["user-1", "assistant-1"]);
  assert.match(c.reconciled[0].entries[0].messageDigest, /^[a-f0-9]{64}$/);
  const mapped = ok(mapProjectionAssembly({ correspondence: c, assembly: f.assembly }));
  assert.deepEqual(mapped, { profile: PROJECTION_SOURCE_PROFILE, mappedIndices: [0, 2, 3, 5], selectedIndices: [0, 2],
    selectedAdvancementIds: ["advancement-1"], selectedEntryIds: ["user-1", "assistant-1"] });
  assert.equal(JSON.stringify(f), before, "no input object changes");
  assert.notEqual(c.source, f.request);
  assert.notEqual(c.source.captures[0].target, f.request.captures[0].target);
  assert.ok(Object.isFrozen(c.source.sourcePage.entries[0].message));
  assert.ok(Object.isFrozen(c.reconciled[0].deliveredMessagesDigest));
  assert.ok(Object.isFrozen(mapped.selectedIndices));
  f.request.captures[0].target.admission.anchor.entryId = "caller-mutated";
  (f.messages[0] as any).content[0].text = "caller-mutated";
  assert.equal(c.source.captures[0].target.admission.anchor.entryId, "user-1");
  assert.deepEqual({ ...(c.source.sourcePage.entries[0].message.content as any)[0] }, { type: "text", text: "question one" });
  assert.throws(() => { (mapped.selectedIndices as number[]).push(5); });
});

test("projection source supports intermediate assistant/tool messages and many whole selected captures", () => {
  const f = fixture(true), request = { ...f.request, selectedAdvancementIds: f.request.captures.map(c => c.target.advancementId) };
  const c = ok(reconcileProjectionSource(request));
  assert.equal(c.reconciled[0].entries.length, 4);
  const assembly = [f.messages[0], { role: "system", content: "other" }, ...f.messages.slice(1)];
  // Object key order alone is irrelevant, but complete nested content remains significant.
  assembly[0] = { metadata: { nested: [1, null, "é"], retained: true }, content: [{ text: "question one", type: "text" }], role: "user" } as any;
  const mapped = ok(mapProjectionAssembly({ correspondence: c, assembly }));
  assert.deepEqual(mapped.mappedIndices, [0, 2, 3, 4, 5, 6]);
  assert.deepEqual(mapped.selectedIndices, mapped.mappedIndices);
  assert.deepEqual(mapped.selectedAdvancementIds, ["advancement-1", "advancement-2"]);
});

test("projection source allows a trailing pending page without selecting, mapping or removing it", () => {
  const f = fixture(), pending = { entryId: "pending-entry", parentId: "nonmessage-tail", seq: 1000, role: "user", message: user("pending") };
  const request = { ...f.request, sourcePage: { ...f.request.sourcePage, entries: [...f.request.sourcePage.entries, pending] } };
  const c = ok(reconcileProjectionSource(request));
  const mapped = ok(mapProjectionAssembly({ correspondence: c, assembly: [...f.assembly, pending.message] }));
  assert.deepEqual(mapped.mappedIndices, [0, 2, 3, 5]);
  assert.deepEqual(mapped.selectedIndices, [0, 2]);
  assert.equal(c.reconciled.flatMap(c => c.entries).length, 4);
  // The second, unselected capture must still correspond, but cannot become removable.
  refused(mapProjectionAssembly({ correspondence: c, assembly: [...f.assembly.slice(0, 5), { role: "assistant", content: "changed later capture" }] }));
});

test("projection source explicitly refuses no usable captures or a non-prefix selection", () => {
  for (const change of [
    (r: any) => { r.captures = []; }, (r: any) => { r.selectedAdvancementIds = []; },
    (r: any) => { r.selectedAdvancementIds = ["advancement-2"]; },
    (r: any) => { r.selectedAdvancementIds = ["advancement-1", "advancement-1"]; },
    (r: any) => { r.selectedAdvancementIds = ["advancement-1", "advancement-2", "extra"]; },
  ]) {
    const request = fixture().request; change(request); refused(reconcileProjectionSource(request), "NO_CAPTURE_PREFIX");
  }
});

test("projection source validates all nine scope dimensions and refuses foreign native scope, either anchor, unknown generation and owners", () => {
  for (const key of Object.keys(scope)) {
    const request: any = fixture().request; request.scope[key] = "";
    refused(reconcileProjectionSource(request));
    delete request.scope[key]; refused(reconcileProjectionSource(request));
  }
  for (const key of ["agentId", "nativeStoreId", "sessionKey", "sessionId", "nativeGeneration"]) {
    const request: any = fixture().request; request.scope[key] = "foreign"; refused(reconcileProjectionSource(request));
  }
  for (const which of ["admission", "terminal"] as const) for (const key of ["agentId", "nativeStoreId", "sessionKey", "sessionId", "nativeGeneration"] as const) {
    const request = fixture().request;
    const anchor = which === "admission" ? request.captures[0].target.admission.anchor : request.captures[0].target.terminal;
    anchor[key] = "foreign"; refused(reconcileProjectionSource(request));
  }
  for (const change of [
    (r: any) => { r.scope.nativeGeneration = null; }, (r: any) => { r.captures[0].target.admission.anchor.nativeGeneration = null; },
    (r: any) => { r.captures[0].target.terminal.nativeGeneration = null; },
    (r: any) => { delete r.scope.lineageId; }, (r: any) => { r.scope.extra = "unrecognized"; },
    (r: any) => { r.captures[0].target.owner.engineId = "foreign"; },
    (r: any) => { r.captures[0].target.owner.pluginId = null; },
  ]) { const request = fixture().request; change(request); refused(reconcileProjectionSource(request)); }
});

test("projection source refuses wrong revisions, digest, body, IDs, parents, role mirrors and incomplete public pages", () => {
  const mutations: ((r: any) => void)[] = [
    r => { r.processingStart = r.processedThrough; }, r => { r.processingStart = "00"; },
    r => { r.processedThrough = "9223372036854775808"; }, r => { r.processedThrough = start; },
    r => { r.captures[0].recordedRevision = start; }, r => { r.captures[1].recordedRevision = r.captures[0].recordedRevision; },
    r => { r.captures[1].target.advancementId = r.captures[0].target.advancementId; },
    r => { r.captures.reverse(); }, r => { r.captures[0].target.deliveredMessagesDigest.value = "0".repeat(64); },
    r => { r.captures[0].messagesJson += " "; }, r => { r.captures[0].captureFormat = "other"; },
    r => { r.sourcePage.entries[0].entryId = "wrong"; }, r => { r.sourcePage.entries[1].entryId = "wrong"; },
    r => { r.sourcePage.entries[0].parentId = null; }, r => { r.sourcePage.entries[1].parentId = "wrong"; },
    r => { r.sourcePage.entries[0].idempotencyKey = "unexpected"; },
    r => { r.sourcePage.entries[0].role = "assistant"; },
    r => { r.sourcePage.entries[0].message.metadata.nested.reverse(); },
    r => { r.sourcePage.entries[0].message.metadata.extra = true; },
    r => { r.sourcePage.entries[0].message.content[0].text = "changed"; },
    r => { r.sourcePage.entries[0].message = r.sourcePage.entries[1].message; r.sourcePage.entries[0].role = "assistant"; },
    r => { r.sourcePage.entries[1].entryId = r.sourcePage.entries[0].entryId; },
    r => { r.sourcePage.entries[1].seq = r.sourcePage.entries[0].seq; },
    r => { r.sourcePage.entries[0].seq = 0; }, r => { r.sourcePage.entries.reverse(); },
    r => { r.sourcePage.entries.shift(); }, r => { r.sourcePage.entries.pop(); },
    r => { r.sourcePage.entries = [{ entryId: "preceding-visible", parentId: null, seq: 1, role: "user", message: user("preceding") }, ...r.sourcePage.entries]; },
    r => { r.sourcePage.hasMore = true; }, r => { r.sourcePage.requiredBytes = 1; },
    r => { r.sourcePage.entries[0].supersedesEntryId = "old"; },
    r => { r.sourcePage.extra = true; }, r => { r.sourcePage.entries[0].extra = true; },
    r => { r.sourcePage = { kind: "reset", cursor: "reset", reason: "session_reset" }; },
    r => { r.sourcePage = { kind: "unavailable", reason: "projection_rebuilding" }; },
    r => { r.sourcePage = { kind: "missing" }; }, r => { r.sourcePage.cursor = ""; },
    r => { r.sourcePage.cursor = 12; }, r => { r.validationRequestedCursor = "different"; },
    r => { r.validationPage.cursor = "changed"; }, r => { r.validationPage.entries = [r.sourcePage.entries[0]]; },
    r => { r.validationPage.hasMore = true; }, r => { r.validationPage.serializedBytes = 1; },
    r => { r.validationPage.requiredBytes = 0; }, r => { r.validationPage.kind = "reset"; },
  ];
  for (const mutate of mutations) {
    // Clone separates source messages from capture factory input and other test cases.
    const request = structuredClone(fixture().request); mutate(request);
    const r = reconcileProjectionSource(request); assert.equal(r.status, "refused", String(mutate)); refused(r);
  }
});

test("projection assembly revalidates correspondence and refuses repeated complete values, missing, reordered or changed messages", () => {
  const f = fixture(), c = ok(reconcileProjectionSource(f.request));
  for (const mutate of [
    (c: any) => { c.profile = "other"; }, (c: any) => { c.authorized = true; },
    (c: any) => { c.reconciled[0].entries[0].entryId = "changed"; },
    (c: any) => { c.reconciled[0].entries[0].messageDigest = "0".repeat(64); },
    (c: any) => { c.reconciled[0].recordedRevision = "3"; }, (c: any) => { c.reconciled.pop(); },
    (c: any) => { c.source.selectedAdvancementIds = ["advancement-2"]; },
    (c: any) => { c.source.captures[0].messagesJson = "[]"; },
  ]) { const changed = structuredClone(c); mutate(changed); refused(mapProjectionAssembly({ correspondence: changed, assembly: f.assembly })); }
  for (const assembly of [
    [...f.assembly, f.messages[0]], f.assembly.slice(1), [...f.assembly].reverse(),
    f.assembly.map((m, i) => i === 3 ? { ...(m as any), extra: true } : m),
  ]) refused(mapProjectionAssembly({ correspondence: c, assembly }));
  const duplicate = fixture().request;
  (duplicate.sourcePage.entries as any[]).push({ entryId: "pending-duplicate", parentId: null, seq: 100, role: "user", message: user("question one") });
  refused(reconcileProjectionSource(duplicate), "AMBIGUOUS_MAPPING");
  const wrongBody = fixture().request;
  const raw = JSON.parse(wrongBody.captures[0].messagesJson); raw.reverse();
  rehash(wrongBody.captures[0], JSON.stringify(raw));
  refused(reconcileProjectionSource(wrongBody));
  // No exposure of assembly contents, rewritten messages or a carrier in success.
  assert.deepEqual(Object.keys(ok(mapProjectionAssembly({ correspondence: c, assembly: f.assembly }))).sort(),
    ["mappedIndices", "profile", "selectedAdvancementIds", "selectedEntryIds", "selectedIndices"]);
});

test("projection source rejects unsafe object data without invoking getters, proxy traps or serialization callbacks", () => {
  let invoked = false;
  const cycle: any = {}; cycle.self = cycle;
  const extended: any[] = ["value"]; (extended as any).extra = true;
  const symbol = { [Symbol("hidden")]: "value" };
  const arrayGetter = ["value"]; Object.defineProperty(arrayGetter, "0", { get() { invoked = true; return "value"; } });
  for (const unsafe of [
    { get hidden() { invoked = true; return "secret"; } }, { toJSON() { invoked = true; return {}; } },
    new Proxy({}, { ownKeys() { invoked = true; return []; } }), cycle, new Array(2), extended, arrayGetter, symbol,
    new Date(), { x: undefined }, { x: NaN }, { x: Infinity }, { x: -0 }, { x: Number.MAX_SAFE_INTEGER + 1 },
    { x: 1n }, { x: "\ud800" }, Object.create({ inherited: true }),
  ]) {
    const request: any = fixture().request; request.sourcePage.entries[0].message.unsafe = unsafe;
    refused(reconcileProjectionSource(request));
    refused(mapProjectionAssembly({ correspondence: correspondence(), assembly: [unsafe] }));
  }
  assert.equal(invoked, false);
});

test("projection source rejects ambiguous or lossy captured JSON after verifying its exact delivered digest", () => {
  const malformed = fixture().request; malformed.captures[0].messagesJson = "not JSON";
  refused(reconcileProjectionSource(malformed), "SOURCE_MISMATCH"); // Digest check precedes parsing.
  for (const raw of [
    '[{"role":"user","role":"user"},{"role":"assistant"}]',
    '[{"role":"user","metadata":{"x":1,"\\u0078":2}},{"role":"assistant"}]',
    '[{"role":"user","x":-0},{"role":"assistant"}]',
    '[{"role":"user","x":9007199254740993},{"role":"assistant"}]',
    '[{"role":"user","x":1.0000000000000001},{"role":"assistant"}]',
    '[{"role":"user","x":1e999},{"role":"assistant"}]',
    '[{"role":"user","x":"\\ud800"},{"role":"assistant"}]',
    '[{"role":"user"},]', 'not JSON', '{}', '[]',
  ]) {
    const request = fixture().request; rehash(request.captures[0], raw); refused(reconcileProjectionSource(request));
  }
});

test("projection source enforces complete representation, aggregate, depth, node and item bounds without truncation", () => {
  const mutations: ((r: any) => void)[] = [
    r => { r.sourcePage.entries[0].message.large = "x".repeat(1024 * 1024); },
    r => { r.captures[0].messagesJson = " ".repeat(1024 * 1024 + 1); },
    r => { r.sourcePage.serializedBytes = 1024 * 1024 + 1; },
    r => { r.sourcePage.entries = Array.from({ length: 129 }, (_, i) => ({ ...r.sourcePage.entries[0], entryId: `entry-${i}`, seq: i + 1 })); },
    r => { r.captures = Array(65).fill(r.captures[0]); },
    r => { r.sourcePage.entries[0].message.deep = Array.from({ length: 65 }).reduce(value => [value], null as any); },
    r => { r.sourcePage.entries[0].message.wide = Array(50_001).fill(null); },
    r => { r.sourcePage.entries[0].message.wide = [Array(18_000).fill(null), Array(18_000).fill(null), Array(18_000).fill(null)]; },
  ];
  for (const mutate of mutations) { const request = fixture().request; mutate(request); refused(reconcileProjectionSource(request)); }
  const aggregate = fixture().request;
  (aggregate as any).captures = Array.from({ length: 7 }, (_, i) => ({ ...aggregate.captures[0], messagesJson: String(i).repeat(600_000) }));
  refused(reconcileProjectionSource(aggregate), "LIMIT_EXCEEDED");
  const c = correspondence();
  refused(mapProjectionAssembly({ correspondence: c, assembly: Array(129).fill({ role: "system", content: "extra" }) }), "LIMIT_EXCEEDED");
  refused(mapProjectionAssembly({ correspondence: c, assembly: [{ role: "system", content: "x".repeat(1024 * 1024) }] }));
});
