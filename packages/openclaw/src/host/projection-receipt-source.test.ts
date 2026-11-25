import assert from "node:assert/strict";
import { test } from "node:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { AcceptedReceiptSource, CapturedTurn, RuntimeResult } from "@efpiva/observational-memory/runtime-store";
import { descriptor, ownTurn } from "./capture-data.ts";
import { prepareCommonProjectionSource } from "./projection-receipt-source.ts";
import { mapProjectionAssembly } from "./projection-source.ts";

const addon = process.env.OM_TEST_ADDON ?? fileURLToPath(new URL("../../../../.native/om-node.node", import.meta.url));
function ok<T>(r: RuntimeResult<T>): T { assert.equal(r.status, "ok", JSON.stringify(r)); if (r.status !== "ok") assert.fail(); return r.result; }

test("persisted A,C,B arrivals reconcile only committed A,B,C examinations, including reopened incomplete frontier", async () => {
  const dir = mkdtempSync(join(tmpdir(), "om-receipt-source-"));
  try {
    const databasePath = join(dir, "memory.sqlite"), store = loadNativeBinding(addon).runtimeStore;
    const locator = { hostNamespace: "synthetic", agentId: "agent", nativeStoreId: "native", sessionKey: "key", sessionId: "session" };
    const acquired = await store.acquire({ databasePath, locator, nativeGeneration: "generation" });
    assert.equal(acquired.status, "ok"); if (acquired.status !== "ok") assert.fail();
    const scope = acquired.scope, scoped = { databasePath, scope }, expected = ok(await store.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
    const setup = { setupId: "installed", profileId: "synthetic", configId: "config", sourceFormat: "openclaw-2026.11.5/retained-events-v1" as const, lookbackCutoffMs: "5" };
    const captures = [0, 1, 2].map(n => {
      const anchor = { agentId: scope.agentId, sessionId: scope.sessionId, sessionKey: scope.sessionKey, generation: scope.nativeGeneration!, storePath: "/synthetic/logical.sqlite",
        entryId: `user-${n}`, rawSeq: 10 + n * 2, effectiveParentId: n ? `end-${n - 1}` : "previous", activeMessagePosition: 10 + n * 2 };
      const turn = ownTurn({ advancementKey: `turn-${n}`, admission: { ...anchor, logicalTurnId: `turn-${n}`, role: "user" },
        terminal: { ...anchor, entryId: `end-${n}`, rawSeq: anchor.rawSeq + 1, activeMessagePosition: anchor.activeMessagePosition + 1, effectiveParentId: anchor.entryId },
        sessionId: scope.sessionId, sessionKey: scope.sessionKey, messages: [{ role: "user", content: `question-${n}` }, { role: "assistant", content: `answer-${n}` }] });
      return { target: descriptor(turn, scope.nativeStoreId), captureFormat: "delivered-messages-json-v1" as const, messagesJson: turn.messagesJson };
    });
    const a = ok(await store.captureTurnInstalledLive({ ...owned, setup, ...captures[0] }));
    const c = ok(await store.capture({ ...scoped, ...captures[2] }));
    const b = ok(await store.capture({ ...scoped, ...captures[1] }));
    assert.ok(BigInt(c.recordedRevision) < BigInt(b.recordedRevision));
    async function commit(index: number) {
      const ready = ok(await store.prepareInstalledObserver({ ...owned, maxBytes: 1024 * 1024 }));
      assert.equal(ready.status, "ready"); if (ready.status !== "ready") assert.fail();
      assert.equal(ready.input.target.advancementId, `turn-${index}`);
      ok(await store.commitInstalledObserver({ ...owned, batchId: `examined-${index}`, input: ready.input, records: [] }));
    }
    const entries = captures.flatMap((capture, n) => JSON.parse(capture.messagesJson).map((message: Record<string, unknown>, i: number) => ({
      entryId: i ? `end-${n}` : `user-${n}`, parentId: i ? `user-${n}` : n ? `end-${n - 1}` : "previous", seq: n * 2 + i + 1, message, role: message.role,
    })));
    async function prepare(source: AcceptedReceiptSource, change?: (c: CapturedTurn) => CapturedTurn) {
      const bodyReads: string[] = [];
      const result = await prepareCommonProjectionSource({ memory: {}, scope, source, check: async () => {},
        async capture(receipt) {
          bodyReads.push(receipt.target.advancementId);
          const captured = ok(await store.read({ ...scoped, advancementId: receipt.target.advancementId })).target;
          assert.ok(captured); return change ? change(captured) : captured;
        },
        async read(cursor, maxMessages, own) {
          const after = cursor === undefined ? 0 : Number(cursor);
          const page = entries.slice(after, after + maxMessages);
          return own({ kind: "page", cursor: String(after + page.length), entries: page, hasMore: after + page.length < entries.length, serializedBytes: page.length * 100 });
        },
      });
      return { result, bodyReads };
    }
    const empty = ok(await store.readAcceptedReceipts({ ...owned, maxBytes: 1024 * 1024 }));
    await assert.rejects(prepare(empty));
    await commit(0);
    await commit(1);
    assert.equal(ok(await store.readCheckpoint(scoped)).current, a.recordedRevision, "C is the arrival hole despite B's committed examination");
    const reopened = loadNativeBinding(addon).runtimeStore;
    const incomplete = ok(await reopened.readAcceptedReceipts({ ...owned, maxBytes: 1024 * 1024 }));
    assert.deepEqual(incomplete.receipts.map(r => [r.ordinal, r.capturedRevision]), [["1", a.recordedRevision], ["2", b.recordedRevision]]);
    const partial = await prepare(incomplete);
    assert.deepEqual(partial.bodyReads, ["turn-0", "turn-1"], "unexamined C is never hydrated");
    assert.equal(partial.result.status, "prepared"); if (partial.result.status !== "prepared") assert.fail();
    assert.deepEqual(partial.result.bundle.correspondence.reconciled.map(r => r.recordedRevision), [a.recordedRevision, b.recordedRevision]);
    const mapped = mapProjectionAssembly({ correspondence: partial.result.bundle.correspondence, assembly: entries.map(e => e.message) });
    assert.equal(mapped.status, "ok"); if (mapped.status !== "ok") assert.fail();
    assert.deepEqual(mapped.value.selectedIndices, [0, 1, 2, 3]);
    await commit(2);
    const complete = ok(await reopened.readAcceptedReceipts({ ...owned, maxBytes: 1024 * 1024 }));
    const full = await prepare(complete);
    assert.equal(full.result.status, "prepared"); if (full.result.status !== "prepared") assert.fail();
    assert.deepEqual(full.result.bundle.correspondence.reconciled.map(r => r.recordedRevision), [a.recordedRevision, b.recordedRevision, c.recordedRevision]);
    assert.equal((await prepare(incomplete)).result.status, "prepared", "a frozen prefix is not widened by a later examination");
    await assert.rejects(prepare(complete, captured => ({ ...captured, recordedRevision: "999" })));
    await assert.rejects(prepare(complete, captured => ({ ...captured, messagesJson: "[]" })));
    for (const change of [
      (s: any) => { s.receipts.reverse(); },
      (s: any) => { s.receipts[1].ordinal = "3"; },
      (s: any) => { s.scopeCut = s.receipts[0].committedRevision; },
      (s: any) => { s.receipts[1].committedRevision = s.receipts[0].committedRevision; },
      (s: any) => { s.receipts[0].target.terminal.nativeGeneration = "foreign"; },
    ]) {
      const changed = structuredClone(complete); change(changed);
      await assert.rejects(prepare(changed));
    }
    let bodyReads = 0, nativeReads = 0;
    await assert.rejects(prepareCommonProjectionSource({ memory: {}, scope, source: complete,
      check: async () => { throw Error("revoked callback/window"); },
      capture: async () => { bodyReads++; assert.fail("no body after revoked authority"); },
      read: async () => { nativeReads++; assert.fail("no public read after revoked authority"); },
    }));
    assert.deepEqual({ bodyReads, nativeReads }, { bodyReads: 0, nativeReads: 0 });
    assert.equal((await reopened.readAcceptedReceipts({ ...owned, maxBytes: 1 })).status, "error");
    assert.equal((await reopened.readAcceptedReceipts({ ...owned, expected: { ...expected, activeWindow: "2" }, maxBytes: 1024 * 1024 })).status, "error");
  } finally { rmSync(dir, { recursive: true, force: true }); }
});
