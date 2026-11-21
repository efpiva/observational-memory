import assert from "node:assert/strict";
import { test } from "node:test";
import { readRecallPage, RECALL_LIMITS, startRecall, recallToolResult } from "./recall-reader.ts";
import type { SessionAccess, SessionScopeAccess } from "./host/session-access.ts";
import type { MemoryRecord, RecordHeader, RuntimeScope } from "@efpiva/observational-memory/runtime-store";
const scope: RuntimeScope = { hostNamespace: "host", persistenceDomain: "domain", agentId: "main", nativeStoreId: "store", sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: null, pluginScopeEpoch: "epoch" };
const metadata: MemoryRecord["metadata"] = { sourceTime: { kind: "unknown" }, eventTime: { kind: "unknown" }, importance: "high", proposedClassification: { kind: "not_configured" }, admittedClassification: { kind: "not_configured" }, policyRevision: null, explanation: null };
function record(id: string, parents: string[], text = id): MemoryRecord { return { id, metadata, text, derivation: { kind: "reflection", observationIds: parents } }; }
function reader(records: MemoryRecord[], scopes = [scope]) {
  const map = new Map(records.map(r => [r.id, r])), reads: string[] = [], headers: string[] = [];
  const ok = <T>(result: T) => ({ wireVersion: 2 as const, status: "ok" as const, result });
  function header(id: string): RecordHeader | null { return map.has(id) ? { scope, id, kind: "reflection", createdRevision: "1", appendOrdinal: "0", admittedClassification: { kind: "not_configured" }, payloadDigest: "om-record-payload-v1-sha256:" + "a".repeat(64) } : null; }
  const scoped = {
    scope,
    async readRecordHeader(id: string) { headers.push(id); return ok({ upperRevision: "9", header: header(id) }); },
    async readSourceHeader() { return ok({ upperRevision: "9", header: null }); },
    async readRecordBound(h: RecordHeader) { reads.push(h.id); return ok({ header: h, record: map.get(h.id)! }); },
    async exposeRecall(_manifest: unknown, _digest: string, consume: () => unknown) { return consume(); },
  } as unknown as SessionScopeAccess;
  const access = { async discoverScopes() { return scopes; }, forScope() { return scoped; } } as unknown as SessionAccess;
  return { access, reads, headers, scoped };
}
const current = () => {};

test("metadata root resolution refuses multiple generation matches before reading any body", async () => {
  const f = reader([record("root", [])], [scope, { ...scope, nativeGeneration: "other" }]);
  assert.deepEqual(await startRecall(f.access, "root", current), { status: "ambiguous" }); assert.deepEqual(f.reads, []);
  assert.deepEqual(await startRecall(f.access, "missing", current), { status: "missing" }); assert.deepEqual(f.reads, []);
});
test("shared ancestry deduplicates reads and retains immediate links; denied and missing branches remain incomplete", async () => {
  const f = reader([record("root", ["left", "right"]), record("left", ["shared", "missing"]), record("right", ["shared", "denied"]), record("shared", []), record("denied", [])]);
  const base = f.scoped.readRecordBound.bind(f.scoped);
  f.scoped.readRecordBound = async (header, cut) => { if (header.id === "denied") throw new Error("OM_RECALL_DENIED"); return base(header, cut); };
  const start = await startRecall(f.access, "root", current); assert.equal(start.status, "found"); if (start.status !== "found") assert.fail();
  const page = await readRecallPage(f.access, start.state, "cursor", current);
  assert.deepEqual(f.reads, ["root", "left", "right", "shared"]);
  assert.deepEqual(page.nodes.map(n => [n.id, n.status]), [["root", "ok"], ["left", "ok"], ["right", "ok"], ["shared", "ok"], ["missing", "missing"], ["denied", "denied"]]);
  assert.deepEqual(page.nodes[2].parents, ["shared", "denied"]); assert.equal(page.complete, false); assert.equal(page.traversalExhausted, true);
});
test("encoded pages are bounded; continuation retains no bodies and oversized single nodes are explicit", async () => {
  const f = reader([record("root", ["large", "huge"], "r".repeat(65536)), record("large", [], "l".repeat(65536)), record("huge", [], '"'.repeat(65536))]);
  const start = await startRecall(f.access, "root", current); assert.equal(start.status, "found"); if (start.status !== "found") assert.fail();
  const first = await readRecallPage(f.access, start.state, "cursor", current);
  assert.equal(first.cursor, "cursor"); assert.equal(first.complete, false);
  assert.ok(Buffer.byteLength(JSON.stringify(recallToolResult(first))) <= RECALL_LIMITS.pageBytes);
  assert.equal(JSON.stringify([...start.state.pending]).includes("llll"), false); assert.equal("nodes" in start.state, false);
  const second = await readRecallPage(f.access, start.state, "next", current);
  assert.equal(second.traversalExhausted, true); assert.equal(second.complete, false);
  assert.deepEqual(second.nodes.map(n => [n.id, n.status]), [["large", "ok"], ["huge", "too_large"]]);
  assert.ok(Buffer.byteLength(JSON.stringify(recallToolResult(second))) <= RECALL_LIMITS.pageBytes);
});
test("oversized record nodes consume the distinct-record ceiling before remaining children are limited", async () => {
  const children = Array.from({ length: 70 }, (_, i) => `child:${i}`);
  const f = reader([record("root", children), ...children.map(id => record(id, [], '"'.repeat(65536)))]);
  const start = await startRecall(f.access, "root", current); if (start.status !== "found") assert.fail();
  const page = await readRecallPage(f.access, start.state, "cursor", current);
  assert.equal(f.reads.length, RECALL_LIMITS.records);
  assert.equal(start.state.records, RECALL_LIMITS.records);
  assert.equal(page.nodes.filter(n => n.status === "too_large").length, RECALL_LIMITS.records - 1);
  assert.deepEqual(page.nodes.filter(n => n.status === "record_limit").map(n => n.id), children.slice(RECALL_LIMITS.records - 1));
  assert.equal(page.nodes.length, 71); assert.equal(page.complete, false); assert.equal(page.traversalExhausted, true);
});
test("depth and aggregate delivery ceilings report explicit incompleteness", async () => {
  const records = Array.from({ length: 35 }, (_, i) => record(String(i), i === 34 ? [] : [String(i + 1)]));
  const f = reader(records), start = await startRecall(f.access, "0", current); if (start.status !== "found") assert.fail();
  const page = await readRecallPage(f.access, start.state, "cursor", current);
  assert.equal(page.nodes.at(-1)?.status, "depth_limit"); assert.equal(f.reads.length, 33); assert.equal(page.complete, false);
  const aggregate = reader([record("root", [], "data")]), a = await startRecall(aggregate.access, "root", current); if (a.status !== "found") assert.fail();
  a.state.deliveredBytes = RECALL_LIMITS.deliveredBytes;
  const limited = await readRecallPage(aggregate.access, a.state, "cursor", current);
  assert.equal(limited.nodes[0].status, "too_large"); assert.equal(limited.complete, false);
});
test("caller page fit paginates exact escaped Unicode nodes without empty progress", async () => {
  const records = [record("root", ["a", "b"], 'é🙂"\\\n'.repeat(60)), record("a", [], '"'.repeat(180)), record("b", [], '🙂'.repeat(100))];
  const f = reader(records), start = await startRecall(f.access, "root", current); if (start.status !== "found") assert.fail();
  const nodes: any[] = [], encoded: string[] = [];
  const fits = (p: any) => { const text = JSON.stringify(p); encoded.push(text); return [...text].length <= 1350; };
  let done = false;
  for (let i = 0; i < 6 && !done; i++) {
    const p = await readRecallPage(f.access, start.state, "cursor", current, undefined, fits);
    assert.ok(p.nodes.length); assert.ok([...JSON.stringify(p)].length <= 1350); nodes.push(...p.nodes);
    done = !p.cursor; if (done) assert.equal(p.complete, true);
  }
  assert.equal(done, true); assert.deepEqual(nodes.map(n => n.record), records);
  assert.ok(encoded.some(s => s.includes(JSON.stringify(records[0].text).slice(1, -1))));
  assert.ok(encoded.some(s => s.includes("🙂")));
});
test("tiny or unknown page budgets refuse rather than emit nonprogress cursors", async () => {
  for (const fits of [() => false, (p: any) => JSON.stringify(p).length < 20]) {
    const f = reader([record("root", [])]), start = await startRecall(f.access, "root", current); if (start.status !== "found") assert.fail();
    await assert.rejects(readRecallPage(f.access, start.state, "cursor", current, undefined, fits), /OM_RECALL_UNAVAILABLE/);
    assert.equal(start.state.visited.size, 0); assert.equal(start.state.pending.length, 1);
  }
});
test("caller page fit conjoins maintenance exposure fit and final envelope", async () => {
  const f = reader([record("root", [])]), start = await startRecall(f.access, "root", current); if (start.status !== "found") assert.fail();
  await assert.rejects(readRecallPage(f.access, start.state, "cursor", current,
    { async expose(_m, _d, node) { return node; }, fits: () => false }, () => true), /OM_RECALL_UNAVAILABLE/);
  assert.equal(start.state.visited.size, 0);
  const s = await startRecall(f.access, "root", current); if (s.status !== "found") assert.fail();
  await assert.rejects(readRecallPage(f.access, s.state, "cursor", current, undefined, p => !p.traversalExhausted), /OM_RECALL_UNAVAILABLE/);
});

test("record, reference and pending ceilings stop expansion explicitly", async () => {
  for (const limit of ["records", "references", "pending"] as const) {
    const f = reader([record("root", ["child"]), record("child", [])]), start = await startRecall(f.access, "root", current); if (start.status !== "found") assert.fail();
    if (limit === "records") start.state.records = RECALL_LIMITS.records;
    if (limit === "references") start.state.references = RECALL_LIMITS.references;
    if (limit === "pending") for (let i = 0; i < RECALL_LIMITS.pending; i++) start.state.pending.push({ id: `missing:${i}`, kind: "source", depth: 1 });
    const result = await readRecallPage(f.access, start.state, "cursor", current);
    assert.equal(result.complete, false);
    assert.equal(limit === "records" ? result.nodes[0].status : result.nodes[0].expansion, limit === "records" ? "record_limit" : limit === "references" ? "reference_limit" : "pending_limit");
    assert.ok(!f.reads.includes("child"));
  }
});
