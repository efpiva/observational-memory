import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { createRequire } from "node:module";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "./bridge.ts";
import { MAINTENANCE_FINGERPRINTS, prepareMaintenanceCandidate } from "./maintenance-candidate.ts";
import type { MaintenanceCandidateRequest, MaintenanceCandidateResult } from "./maintenance-candidate.ts";
import type { BoundRecord, MemoryRecord, RuntimeScope } from "./runtime-store.ts";
import { coreRecordPayload } from "./memory-record-wire.ts";

const path = fileURLToPath(new URL("../../../.native/om-node.node", import.meta.url));
const binding = loadNativeBinding(path);
const raw = createRequire(import.meta.url)(path) as { prepareMemoryView(wire: unknown): Promise<string> };
const scope: RuntimeScope = { hostNamespace: "host", persistenceDomain: "domain", agentId: "agent", nativeStoreId: "store", sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: null, pluginScopeEpoch: "epoch" };
const error = (code: string) => ({ wireVersion: 1, status: "error", code });
const sha = (s: string) => createHash("sha256").update(s).digest("hex");
function request(recordKind: "observation" | "reflection" = "observation"): MaintenanceCandidateRequest {
  return { snapshot: { scope: { ...scope }, processingStart: "0", cut: "9223372036854775807", viewVersion: "9007199254740993", active: [] }, bodies: [], recordKind, classificationMode: "not_configured", pressureTokens: "9223372036854775807", targetTokens: "9007199254740993", maxCandidates: 64, maxCandidateTextBytes: 65536, maxOrientationRecords: 64, maxOrientationTextBytes: 65536, maxOutputBytes: 2097152 };
}
function add(c: MaintenanceCandidateRequest, id: string, value: string, source: string, created: string, kind = c.recordKind) {
  const record: MemoryRecord = { id, text: value, metadata: { sourceTime: { kind: "unix_millis", value: "-9223372036854775808" }, eventTime: { kind: "unix_millis", value: "9223372036854775807" }, importance: "high", proposedClassification: { kind: "not_configured" }, admittedClassification: { kind: "not_configured" }, policyRevision: "retained policy", explanation: 'complete metadata "雪"' }, derivation: kind === "observation" ? { kind: "observation", sources: [{ entryId: "source", contentDigest: "digest", parentEntryId: "parent", sequence: "18446744073709551615", timestamp: { kind: "unix_millis", value: "9007199254740993" } }] } : { kind: "reflection", observationIds: ["parent"] } };
  const header = { scope: { ...scope }, id, kind, createdRevision: created, appendOrdinal: "0", admittedClassification: record.metadata.admittedClassification, payloadDigest: "om-record-payload-v1-sha256:" + createHash("sha256").update("om-record-payload-v1\0").update(coreRecordPayload(record)).digest("hex") };
  const position = { segment: "1", item: source, message: "0", fragment: "0" };
  (c.snapshot.active as any[]).push({ header, birthWindow: "0", bounds: { start: position, end: position }, origin: kind === "observation" ? "observer" : "reflector" });
  (c.bodies as BoundRecord[]).push({ header: structuredClone(header), record });
}
function mixed(kind: "observation" | "reflection" = "observation") {
  const c = request(kind); add(c, "a", "one", "9", "20"); add(c, 'b"雪', "two", "1", "21"); add(c, "omitted", "later", "2", "22"); add(c, "other", "orientation", "3", "23", kind === "observation" ? "reflection" : "observation");
  return c;
}
function candidate(r: MaintenanceCandidateResult) { assert.equal(r.status, "candidate", JSON.stringify(r)); if (r.status !== "candidate") assert.fail(); return r; }
function wire(c: MaintenanceCandidateRequest) { return JSON.stringify({ wireVersion: 1, operation: "maintenance_candidate", scope: c.snapshot.scope, ...c }); }
function updateBytes(r: any) { r.requestBytes = Buffer.byteLength(r.systemPrompt) + Buffer.byteLength(r.body) + Buffer.byteLength(JSON.stringify(r.tools)); }

test("actual addon both kinds preserve exact complete payloads, unsafe integer spelling, order, fingerprints and immutable separate recorder assertions", async () => {
  for (const kind of ["observation", "reflection"] as const) {
    const c = { ...mixed(kind), maxCandidates: 2 };
    const r = candidate(await binding.prepareMaintenanceCandidate(c));
    const b = JSON.parse(r.body);
    assert.deepEqual(b.records.map((r: any) => r.id), ['b"雪', "a"]);
    const orientationIds = kind === "observation" ? ["omitted", "other"] : ["other", "omitted"];
    assert.deepEqual(b.orientation.map((r: any) => r.id), orientationIds);
    assert.ok(r.body.includes('"UnixMillis":-9223372036854775808') && r.body.includes('"UnixMillis":9223372036854775807'));
    if (kind === "observation") assert.ok(r.body.includes('"sequence":18446744073709551615') && r.body.includes('"UnixMillis":9007199254740993'));
    for (const bound of c.bodies.slice(0, 2)) assert.ok(r.body.includes(coreRecordPayload(bound.record)));
    assert.equal(b.records[0].record.metadata.explanation, 'complete metadata "雪"');
    assert.equal(b.orientation[0].scope, undefined); assert.equal(b.orientation[0].record, undefined);
    assert.deepEqual(r.inputInventory.map(i => [i.role, i.id]), [[kind, 'b"雪'], [kind, "a"], ...orientationIds.map(id => ["orientation", id])]);
    assert.deepEqual(r.recorderRequest.references.map(r => [r.id, r.recordKind, r.state]), [['b"雪', kind, "active"], ["a", kind, "active"]]);
    assert.equal(r.recorderRequest.scope.nativeGeneration, undefined);
    assert.equal(sha(r.systemPrompt), MAINTENANCE_FINGERPRINTS[kind].prompt); assert.equal(sha(JSON.stringify(r.tools)), MAINTENANCE_FINGERPRINTS[kind].tools);
    assert.equal(r.requestBytes, Buffer.byteLength(r.systemPrompt) + Buffer.byteLength(r.body) + Buffer.byteLength(JSON.stringify(r.tools)));
    assert.ok(Object.isFrozen(r) && Object.isFrozen(r.tools[3].inputSchema) && Object.isFrozen(r.recorderRequest.references[0].scope) && Object.isFrozen(r.inputInventory[0].classification));
    assert.equal("recorder" in r, false);
    (c.bodies as BoundRecord[]).reverse(); assert.deepEqual(await binding.prepareMaintenanceCandidate(c), r);
    for (const ending of ["clean", "failure", "cancelled", "length"] as const) {
      const created = await binding.createMaintenanceRecorder(r.recorderRequest); assert.equal(created.status, "created"); if (created.status !== "created") assert.fail();
      assert.deepEqual(await created.recorder.preflight(["other"]), { wireVersion: 1, status: "error", code: "UNKNOWN_CITATION", index: 0 });
      const proposal = { outcome: "complete", additions: [{ localKey: "combined", text: "preserved", importance: "high", proposedClassification: { state: "not_configured" }, parentIds: ["a", 'b"雪'] }], changes: [{ recordId: "a", action: { action: "remove", reason: "superseded", rationale: "retained", replacements: [{ kind: "addition", localKey: "combined" }] } }] };
      assert.equal((await created.recorder.submit(JSON.stringify(proposal))).status, "complete");
      assert.equal((await created.recorder.finish(ending)).status, ending === "clean" ? "draft" : "withheld");
    }
  }
});

test("whole-record bounded skip, creation/presentation order, overlap without refill, zero/empty and combined raw-text bound", async () => {
  const c = { ...mixed(), maxCandidates: 2, maxOrientationRecords: 1 };
  let r = candidate(await binding.prepareMaintenanceCandidate(c)); assert.deepEqual(JSON.parse(r.body).orientation, []);
  assert.deepEqual(JSON.parse(r.body).selection, { eligibleCandidateCount: 3, omittedCandidateCount: 1, selectedCandidateCount: 2, selectedOrientationCount: 0, unshownActiveCount: 2 });
  const s = request(); add(s, "unfit", "éé", "1", "2"); add(s, "fits", "雪", "1", "3"); add(s, "later", "x", "1", "4");
  r = candidate(await binding.prepareMaintenanceCandidate({ ...s, maxCandidateTextBytes: 3, maxOrientationRecords: 0 })); assert.deepEqual(JSON.parse(r.body).records.map((r: any) => r.id), ["fits"]);
  for (const options of [{ maxCandidates: 0 }, { maxCandidateTextBytes: 0 }]) assert.deepEqual(JSON.parse(candidate(await binding.prepareMaintenanceCandidate({ ...s, ...options })).body).records, []);
  r = candidate(await binding.prepareMaintenanceCandidate(request())); assert.deepEqual(JSON.parse(r.body).records, []); assert.deepEqual(r.recorderRequest.references, []);
  const full = request(); add(full, "full", "é".repeat(32768), "1", "2"); add(full, "other", "x", "1", "3", "reflection");
  assert.deepEqual(JSON.parse(candidate(await binding.prepareMaintenanceCandidate(full)).body).orientation, []);
  const exact = candidate(await binding.prepareMaintenanceCandidate(c)); assert.equal((await binding.prepareMaintenanceCandidate({ ...c, maxOutputBytes: exact.requestBytes })).status, "candidate");
  assert.deepEqual(await binding.prepareMaintenanceCandidate({ ...c, maxOutputBytes: exact.requestBytes - 1 }), error("CANNOT_FIT"));
});

test("complete input and metadata-expanded request bounds refuse whole candidates even with tiny selected sets", async () => {
  const large = request();
  for (let i = 0; i < 22; i++) add(large, `e${i}`, "\u0001".repeat(65536), "1", String(i + 2));
  const none = { ...large, maxCandidates: 0, maxOrientationRecords: 0 };
  let calls = 0;
  assert.deepEqual(await prepareMaintenanceCandidate(() => { calls++; return "{}"; }, none), error("CANNOT_FIT"));
  assert.equal(calls, 0);
  assert.deepEqual(JSON.parse(await raw.prepareMemoryView(wire(none))), error("CANNOT_FIT"));
  const expanded = request();
  for (let i = 0; i < 5; i++) {
    add(expanded, `m${i}`, "x", "1", String(i + 2));
    (expanded.bodies[i].record.metadata as any).explanation = "x".repeat(450000);
    const digest = "om-record-payload-v1-sha256:" + createHash("sha256").update("om-record-payload-v1\0").update(coreRecordPayload(expanded.bodies[i].record)).digest("hex");
    (expanded.bodies[i].header as any).payloadDigest = digest; (expanded.snapshot.active[i].header as any).payloadDigest = digest;
  }
  assert.deepEqual(await binding.prepareMaintenanceCandidate(expanded), error("CANNOT_FIT"));
});

test("capture precedes await, refuses malformed own data before native and preserves recognized required mode", async () => {
  const c = mixed(), reply = await raw.prepareMemoryView(wire(c)); let release!: (v: string) => void; let received = "";
  const pending = prepareMaintenanceCandidate(json => { received = json; return new Promise<string>(resolve => { release = resolve; }); }, c);
  (c.bodies[0].record as any).text = "caller mutation"; (c.snapshot.scope as any).sessionId = "foreign";
  release(reply); assert.equal((await pending).status, "candidate"); assert.equal(JSON.parse(received).bodies[0].record.text, "one");
  let calls = 0; const native = () => { calls++; throw Error(); };
  const clean = mixed();
  for (const mutate of [
    (c: any) => { c.extra = true; }, (c: any) => { c.recordKind = "observer"; }, (c: any) => { c.classificationMode = "unknown"; },
    (c: any) => { c.pressureTokens = "9223372036854775808"; }, (c: any) => { c.targetTokens = "0"; }, (c: any) => { c.targetTokens = "00"; },
    (c: any) => { c.pressureTokens = 10; }, (c: any) => { c.maxCandidates = 65; }, (c: any) => { c.maxOutputBytes = 2097153; },
    (c: any) => { c.snapshot.active.reverse(); }, (c: any) => { c.bodies.pop(); }, (c: any) => { c.bodies[0].record.text = "forged"; },
    (c: any) => { c.bodies[1] = c.bodies[0]; }, (c: any) => { c.bodies[0].header.scope.sessionId = "foreign"; },
    (c: any) => { delete c.snapshot.scope.nativeGeneration; }, (c: any) => { c.snapshot = new Proxy(c.snapshot, {}); },
    (c: any) => { Object.defineProperty(c, "bodies", { get() { throw Error("getter"); } }); },
  ]) { const bad = structuredClone(clean); mutate(bad); assert.deepEqual(await prepareMaintenanceCandidate(native, bad), error("INVALID_REQUEST")); }
  assert.equal(calls, 0);
  assert.deepEqual(await binding.prepareMaintenanceCandidate({ ...clean, classificationMode: "required" }), error("UNSUPPORTED_POLICY"));
  const classified = structuredClone(clean); (classified.bodies[0].record.metadata as any).proposedClassification = { kind: "uncertain", catalogId: null, labelIds: [], basis: null, explanation: "unknown" };
  const digest = "om-record-payload-v1-sha256:" + createHash("sha256").update("om-record-payload-v1\0").update(coreRecordPayload(classified.bodies[0].record)).digest("hex");
  (classified.bodies[0].header as any).payloadDigest = digest; (classified.snapshot.active[0].header as any).payloadDigest = digest;
  assert.deepEqual(await binding.prepareMaintenanceCandidate({ ...classified, maxCandidates: 0, maxOrientationRecords: 0 }), error("UNSUPPORTED_POLICY"));
});

test("raw existing AsyncTask operation refuses duplicate/unknown fields, scope, malformed limits and policy without changing other shapes", async () => {
  const c = mixed(), w = JSON.parse(wire(c));
  assert.deepEqual(JSON.parse(await raw.prepareMemoryView(JSON.stringify({ ...w, wireVersion: 2 }))), error("INCOMPATIBLE_WIRE"));
  for (const mutate of [
    (w: any) => { w.extra = true; }, (w: any) => { w.scope.lineageId = "foreign"; }, (w: any) => { w.targetTokens = 1; },
    (w: any) => { w.recordKind = "observer"; }, (w: any) => { w.classificationMode = "unknown"; }, (w: any) => { w.maxCandidates = 65; },
    (w: any) => { w.maxOrientationTextBytes = 65537; }, (w: any) => { w.pressureTokens = "9223372036854775808"; },
    (w: any) => { w.bodies[0].record.metadata.policyRevision = undefined; }, (w: any) => { w.bodies[0].record.text = "\ud800"; },
  ]) { const bad = structuredClone(w); mutate(bad); assert.deepEqual(JSON.parse(await raw.prepareMemoryView(JSON.stringify(bad))), error("INVALID_REQUEST")); }
  const json = wire(c);
  for (const duplicate of [json.replace('"wireVersion":1', '"wireVersion":1,"wire\\u0056ersion":1'), json.replace('"maxCandidates":64', '"maxCandidates":64,"maxCandidates":64'), json.replace('"birthWindow":"0"', '"birthWindow":"0","birthWindow":"0"')]) assert.deepEqual(JSON.parse(await raw.prepareMemoryView(duplicate)), error("INVALID_REQUEST"));
  assert.throws(() => raw.prepareMemoryView("x".repeat(12 * 1024 * 1024 + 1)), /^Error: CANNOT_FIT$/);
  for (const v of [null, 1, {}]) assert.throws(() => raw.prepareMemoryView(v), /^Error: INVALID_REQUEST$/);
});

test("response substitution refuses canonical bodies, hidden fields, unsafe integers, inventories, refs, counts, flags, assets and byte lies", async () => {
  const c = { ...mixed(), maxCandidates: 2 }, reply = await raw.prepareMemoryView(wire(c));
  for (const mutate of [
    (r: any) => { r.body = r.body.replace('"text":"one"', '"text":"forged"'); },
    (r: any) => { r.body = r.body.replace('"text":"one"', '"text":"hidden","text":"one"'); },
    (r: any) => { r.body = r.body.replace('18446744073709551615', '18446744073709551614'); },
    (r: any) => { r.body = r.body.replace('9223372036854775807}', '9223372036854775806}'); },
    (r: any) => { r.body = r.body.replace('"policy_revision":"retained policy"', '"policy_revision":null'); },
    (r: any) => { r.body = r.body.replace('"explanation":"complete metadata', '"explanation":"forged metadata'); },
    (r: any) => { r.body = r.body.replace('"selectedCandidateCount":2', '"selectedCandidateCount":1'); },
    (r: any) => { r.body = r.body.replace('"unshownActiveCount":0', '"unshownActiveCount":1'); },
    (r: any) => { r.body = r.body.replace('"processingStart":"0"', '"processingStart":"1"'); },
    (r: any) => { r.body = r.body.replace('"targetTokens":"9007199254740993"', '"targetTokens":"9007199254740992"'); },
    (r: any) => { r.body = r.body.replace('"rendererVersion":"om-memory-jsonl-v1"', '"rendererVersion":"other"'); },
    (r: any) => { r.body = r.body.replace('"text":"orientation"', '"text":"wrong orientation"'); },
    (r: any) => { r.body = r.body.replace('"recordKind":"reflection"', '"recordKind":"observation"'); },
    (r: any) => { r.body = r.body.replace('"estimatedTokens":', '"unknown":0,"estimatedTokens":'); },
    (r: any) => { r.body += " "; }, (r: any) => { r.inputInventory.reverse(); }, (r: any) => { r.inputInventory.pop(); },
    (r: any) => { r.inputInventory[0].role = "orientation"; }, (r: any) => { r.inputInventory[0].scope.sessionKey = "other"; },
    (r: any) => { r.inputInventory[0].contentDigest += "x"; }, (r: any) => { r.recorderRequest.references.reverse(); },
    (r: any) => { r.recorderRequest.references[0].state = "removed"; }, (r: any) => { r.recorderRequest.references[0].scope.lineageId = "foreign"; },
    (r: any) => { r.completeness = "complete"; }, (r: any) => { r.inputAccounting = "delivered"; }, (r: any) => { r.tokenFit = "fits"; },
    (r: any) => { r.stage = "observer"; }, (r: any) => { r.promptVersion += "x"; }, (r: any) => { r.excluded.push({}); },
    (r: any) => { r.systemPrompt += "forged"; }, (r: any) => { r.tools[0].inputSchema.properties.limit.maximum = 9; },
    (r: any) => { r.tools[3].inputSchema.allOf[0].oneOf[0].properties.additions.items.properties.parentIds.minItems = 1; },
    (r: any) => { r.tools[3].inputSchema.extra = true; }, (r: any) => { r.tools.reverse(); }, (r: any) => { r.tools[0].extra = true; },
    (r: any) => { r.extra = true; },
  ]) {
    const r = JSON.parse(reply); mutate(r); updateBytes(r);
    assert.deepEqual(await prepareMaintenanceCandidate(() => JSON.stringify(r), c), error("INVALID_REPLY"));
  }
  const r = JSON.parse(reply); r.requestBytes++; assert.deepEqual(await prepareMaintenanceCandidate(() => JSON.stringify(r), c), error("INVALID_REPLY"));
  const required = { ...c, classificationMode: "required" as const }; assert.deepEqual(await prepareMaintenanceCandidate(() => reply, required), error("INVALID_REPLY"));
  for (const invalid of ["{}", "x".repeat(8 * 1024 * 1024 + 1), '{"wireVersion":1,"status":"error","code":"INVALID_REPLY"}', '{"wireVersion":1,"status":"error","code":"CANNOT_FIT","extra":true}', '{"wireVersion":1,"status":"error","code":"NATIVE_FAILURE","code":"CANNOT_FIT"}']) assert.deepEqual(await prepareMaintenanceCandidate(() => invalid, c), error("INVALID_REPLY"));
  assert.deepEqual(await prepareMaintenanceCandidate(() => { throw Error("protected text"); }, c), error("NATIVE_FAILURE"));
  assert.deepEqual(await prepareMaintenanceCandidate(() => { throw Error("CAPACITY"); }, c), error("CAPACITY"));
});
