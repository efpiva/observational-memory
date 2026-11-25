import assert from "node:assert/strict";
import { test } from "node:test";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { MemoryRecord, RuntimeResult } from "@efpiva/observational-memory/runtime-store";
import { captureFixture, addonPath, target } from "./capture-test-fixture.ts";
import { createSessionAccess } from "./session-access.ts";
import { mapProjectionAssembly } from "./projection-source.ts";
import { createProjectionEngineManager } from "../projection-engine.ts";
import { projectionAssemblyEstimate } from "./projection-content.ts";

function ok<T>(r: RuntimeResult<T>): T { assert.equal(r.status, "ok", JSON.stringify(r)); if (r.status !== "ok") assert.fail(); return r.result; }
const activation = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };

for (const outOfOrder of [false, true]) test(`common session ${outOfOrder ? "A,C,B retains raw with additive context" : "A,B,C permits independent exact removal"}: authorized receipts and bodies, never arrival pages`, async () => {
  const f = await captureFixture(), native = loadNativeBinding(addonPath), store = native.runtimeStore;
  const consumer = f.consumer({ ...store, async capture(r) {
    const expected = ok(await store.readMemoryOwnerBinding({ databasePath: r.databasePath, scope: r.scope }));
    return store.captureTurnInstalledLive({ ...r, expected, setup: { setupId: "live", profileId: "synthetic", configId: "synthetic",
      sourceFormat: "openclaw-2026.11.5/retained-events-v1", lookbackCutoffMs: "0" } });
  } });
  const attachments: { dispose(): Promise<void> }[] = [];
  try {
    const turns = [0, 1, 2].map(n => {
      const t = f.turn(`turn-${n}`);
      return { ...t,
        admission: { ...t.admission, entryId: `user-${n}`, logicalTurnId: `logical-${n}`, effectiveParentId: n ? `end-${n - 1}` : null, rawSeq: n * 2, activeMessagePosition: n * 2 },
        terminal: { ...t.terminal, entryId: `end-${n}`, effectiveParentId: `user-${n}`, rawSeq: n * 2 + 1, activeMessagePosition: n * 2 + 1 },
        messages: [{ role: "user", content: `question-${n}` }, { role: "assistant", content: `answer-${n}` }],
      };
    });
    const order = outOfOrder ? [0, 2, 1] : [0, 1, 2];
    for (const n of order) assert.equal((await consumer.commitTurn(turns[n])).status, "committed");
    const initial = await createSessionAccess(activation, { host: f.host, config: f.config, environment: target, loadSdk: async () => f.sdk, loadStore: async () => store });
    assert.equal(initial.status, "attached"); if (initial.status !== "attached") assert.fail();
    attachments.push(initial.binding);
    const [scope] = await initial.binding.discoverScopes(), scoped = { databasePath: initial.binding.identity.databasePath, scope };
    const expected = ok(await store.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
    for (const n of order.slice(0, 2)) {
      const ready = ok(await store.prepareInstalledObserver({ ...owned, maxBytes: 1024 * 1024 }));
      assert.equal(ready.status, "ready"); if (ready.status !== "ready") assert.fail();
      assert.equal(ready.input.target.advancementId, `turn-${n}`);
      const record: MemoryRecord = { id: "A-memory", text: "retained examined source", metadata: { sourceTime: { kind: "unknown" }, eventTime: { kind: "unknown" }, importance: "high",
        proposedClassification: { kind: "not_configured" }, admittedClassification: { kind: "not_configured" }, policyRevision: null, explanation: null },
        derivation: { kind: "observation", sources: [ready.input.messages[0].binding.source] } };
      ok(await store.commitInstalledObserver({ ...owned, input: ready.input, batchId: `observed-${n}`, records: n ? [] : [record] }));
    }
    await initial.binding.dispose();
    const checkpoint = ok(await store.readCheckpoint(scoped));
    const receipts = ok(await store.readAcceptedReceipts({ ...owned, maxBytes: 1024 * 1024 }));
    assert.equal(checkpoint.current, receipts.receipts[1].capturedRevision);
    const tooLarge = await store.readAcceptedReceipts({ ...owned, maxBytes: 1 });
    assert.equal(tooLarge.status, "error"); if (tooLarge.status === "error") assert.equal(tooLarge.code, "TOO_LARGE");
    const config = { ...f.config, backfill: { ...f.config.backfill, enabled: true } };
    f.cfg.plugins.entries["observational-memory"].config.backfill = { enabled: true };
    const events = turns.flatMap(t => t.messages.map((message, i) => ({ entryId: i ? t.terminal.entryId : t.admission.entryId,
      parentId: i ? t.terminal.effectiveParentId : t.admission.effectiveParentId, role: message.role, message }))).map((e, i) => ({ ...e, seq: i + 1 }));
    for (const mode of ["allowed", "revoked", "invalid_metadata", "too_large", "read_failure", "arbitrary"] as const) {
      let current = true, nativeReads = 0;
      const reads: string[] = [];
      const attached = await createSessionAccess(activation, { host: f.host, config, environment: target, loadSdk: async () => f.sdk,
        assertProjectionInvocationCurrent() { if (!current) throw Error("revoked callback"); },
        loadOwnerMemoryRendering: async () => native,
        loadStore: async () => ({ ...store,
          async page() { assert.fail("common replacement must not read arrival capture pages"); },
          async readAcceptedReceipts(r) {
            reads.push("metadata");
            if (mode === "too_large") return store.readAcceptedReceipts({ ...r, maxBytes: 1 });
            if (mode === "read_failure") throw Error("synthetic receipt read failure");
            if (mode === "arbitrary") return { wireVersion: 3, status: "ok", scope: r.scope, result: { status: "bounded_proof_not_attempted" } } as never;
            const reply = await store.readAcceptedReceipts(r);
            if (mode === "revoked") current = false;
            if (mode === "invalid_metadata" && reply.status === "ok") return { ...reply, result: { ...reply.result, scopeCut: "0" } };
            return reply;
          },
          async read(r) { reads.push(r.advancementId); return store.read(r); },
        }),
        loadProjectionSdk: async () => ({ SessionTranscriptReadFenceError: class extends Error {}, async readSessionTranscriptVisibleMessageDelta(r) {
          nativeReads++;
          const after = r.cursor === undefined ? 0 : Number(r.cursor), entries = events.slice(after, after + r.maxMessages);
          return { kind: "page", cursor: String(after + entries.length), entries, hasMore: after + entries.length < events.length, serializedBytes: entries.length * 100 };
        } }),
      });
      assert.equal(attached.status, "attached"); if (attached.status !== "attached") assert.fail(); attachments.push(attached.binding);
      const projection = attached.binding.forProjectionScope!((await attached.binding.discoverScopes())[0]);
      if (mode !== "allowed") {
        await assert.rejects(projection.prepareOwnerContext!());
        assert.deepEqual(reads, ["metadata"]); assert.equal(nativeReads, 0);
      } else {
        const prepared = await projection.prepareOwnerContext!(); assert.ok(prepared);
        assert.deepEqual(reads, ["metadata", "turn-0", `turn-${order[1]}`]);
        if (outOfOrder) assert.equal(prepared.correspondence, undefined, "examination order is not native correspondence");
        else {
          assert.ok(prepared.correspondence);
          assert.deepEqual(prepared.correspondence.reconciled.map(r => r.recordedRevision), receipts.receipts.map(r => r.capturedRevision));
          const mapped = mapProjectionAssembly({ correspondence: prepared.correspondence, assembly: events.map(e => e.message) });
          assert.equal(mapped.status, "ok"); if (mapped.status !== "ok") assert.fail();
          assert.deepEqual(mapped.value.selectedIndices, [0, 1, 2, 3], "unexamined input remains untouched");
        }
        assert.match(await prepared.expose(text => text), /retained examined source/);
      }
      await attached.binding.dispose();
    }
    // Reuse the persisted interrupted fixture through the actual assembly manager.
    // Each callback reopens the store; only the public transcript facade is synthetic.
    const messages = [...events.map(e => e.message), { role: "user", content: "current input" }];
    const original = structuredClone(messages);
    const recentTokens = Math.ceil((Buffer.byteLength(JSON.stringify(turns[1].messages))
      + Buffer.byteLength(JSON.stringify(turns[2].messages)) + 2) / 4);
    async function assemble(recent: number | undefined, revoke = false) {
      f.cfg.plugins.entries["observational-memory"].config.context = recent === undefined ? {} : { recentTokens: recent };
      const manager = createProjectionEngineManager({ host: f.host,
        config: { ...config, context: { ...config.context, ...(recent === undefined ? {} : { recentTokens: recent }) } },
        environment: target, binding: native, loadSdk: async () => f.sdk, loadStore: async () => store,
        loadOwnerMemoryRendering: async () => ({ async renderOwnerCurrentMemory(r) {
          const result = await native.renderOwnerCurrentMemory(r);
          if (revoke) f.setSession("replacement");
          return result;
        } }),
        loadMemoryPromptSdk: async () => ({ buildMemorySystemPromptAddition: () => "synthetic native guidance" }),
        loadProjectionSdk: async () => ({ SessionTranscriptReadFenceError: class extends Error {}, async readSessionTranscriptVisibleMessageDelta(r) {
          const after = r.cursor === undefined ? 0 : Number(r.cursor), entries = events.slice(after, after + r.maxMessages);
          return { kind: "page", cursor: String(after + entries.length), entries, hasMore: after + entries.length < events.length, serializedBytes: entries.length * 100 };
        } }),
      });
      try {
        const result = await manager.createEngine().assemble({ ...activation, messages, tokenBudget: 100000 });
        return { ...result, messages: JSON.parse(JSON.stringify(result.messages)) };
      }
      finally { f.setSession("old"); await manager.dispose(); }
    }
    function carrier(result: Awaited<ReturnType<typeof assemble>>) {
      assert.match(result.messages[0].content[0].text, /retained examined source/);
      assert.equal(result.estimatedTokens, projectionAssemblyEstimate(result.messages, result.systemPromptAddition));
      assert.deepEqual(messages, original, "assembly never mutates the caller's raw messages");
    }
    const recent = await assemble(recentTokens); carrier(recent);
    assert.deepEqual(recent.messages.slice(1), outOfOrder ? messages : messages.slice(2), "only independent exact correspondence permits removing older A");
    const additive = await assemble(undefined); carrier(additive);
    assert.deepEqual(additive.messages.slice(1), messages, "default recent budget adds complete context without removing raw input");
    assert.deepEqual((await assemble(recentTokens, true)).messages, messages, "revoked session authority after rendering returns raw only");
    const ready = ok(await store.prepareInstalledObserver({ ...owned, maxBytes: 1024 * 1024 }));
    assert.equal(ready.status, "ready"); if (ready.status !== "ready") assert.fail();
    assert.equal(ready.input.target.advancementId, `turn-${order[2]}`, "reopen resumes oldest pending input, never repeats receipts");
    ok(await store.commitInstalledObserver({ ...owned, input: ready.input, batchId: `observed-${order[2]}`, records: [] }));
    assert.deepEqual(ok(await store.readAcceptedReceipts({ ...owned, maxBytes: 1024 * 1024 })).receipts.map(r => r.target.advancementId), order.map(n => `turn-${n}`));
    const completed = await assemble(1); carrier(completed);
    assert.deepEqual(completed.messages.slice(1), outOfOrder ? messages : messages.slice(-1), "A,C,B receipts never authorize native-prefix removal; corresponding A,B,C does");
    const completedRecent = await assemble(recentTokens); carrier(completedRecent);
    assert.deepEqual(completedRecent.messages.slice(1), outOfOrder ? messages : messages.slice(2), "recent budget cannot bypass correspondence");
    assert.equal(ok(await store.readSelectedProjection(scoped)).selected, null, "recomputed context persists no replacement selection");
  } finally { await Promise.all(attachments.map(a => a.dispose())); await consumer.dispose(); await f.clean(); }
});
