import assert from "node:assert/strict";
import { test } from "node:test";
import { loadNativeBinding } from "@efpiva/observational-memory/bridge";
import type { MemoryRecord, RuntimeResult, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import { captureFixture, addonPath, target } from "./capture-test-fixture.ts";
import { createSessionAccess } from "./session-access.ts";
import { createProjectionEngineManager } from "../projection-engine.ts";
import { projectionAssemblyEstimate, projectionCarrier } from "./projection-content.ts";

function ok<T>(r: RuntimeResult<T>): T { assert.equal(r.status, "ok", JSON.stringify(r)); if (r.status !== "ok") assert.fail(); return r.result; }
const activation = { agentId: "main", sessionKey: "agent:main:main", sessionId: "old" };

test("actual addon: 64/65+ persisted examinations and reopen never make bounded replacement a lifetime limit on additive context", async () => {
  const f = await captureFixture(), native = loadNativeBinding(addonPath), store = native.runtimeStore;
  const consumer = f.consumer({ ...store, async capture(r) {
    const expected = ok(await store.readMemoryOwnerBinding({ databasePath: r.databasePath, scope: r.scope }));
    return store.captureTurnInstalledLive({ ...r, expected, setup: { setupId: "live", profileId: "synthetic", configId: "synthetic",
      sourceFormat: "openclaw-2026.11.5/retained-events-v1", lookbackCutoffMs: "0" } });
  } });
  const events: { entryId: string; parentId: string | null; role: string; message: { role: string; content: string }; seq: number }[] = [];
  let scoped: { databasePath: string; scope: Parameters<RuntimeStore["readCheckpoint"]>[0]["scope"] } | undefined;
  async function attach(s: RuntimeStore) {
    const attached = await createSessionAccess(activation, { host: f.host, config: f.config, environment: target,
      loadSdk: async () => f.sdk, loadStore: async () => s });
    assert.equal(attached.status, "attached"); if (attached.status !== "attached") assert.fail();
    return attached.binding;
  }
  const messages = [{ role: "user", content: "supported current input" }], original = structuredClone(messages);
  try {
    for (let n = 0; n < 66; n++) {
      const t = f.turn(`turn-${n}`), turn = { ...t,
        admission: { ...t.admission, entryId: `user-${n}`, logicalTurnId: `logical-${n}`, effectiveParentId: n ? `end-${n - 1}` : null, rawSeq: n * 2, activeMessagePosition: n * 2 },
        terminal: { ...t.terminal, entryId: `end-${n}`, effectiveParentId: `user-${n}`, rawSeq: n * 2 + 1, activeMessagePosition: n * 2 + 1 },
        messages: [{ role: "user", content: `question-${n}` }, { role: "assistant", content: `answer-${n}` }] };
      assert.equal((await consumer.commitTurn(turn)).status, "committed");
      events.push(...turn.messages.map((message, i) => ({ entryId: i ? turn.terminal.entryId : turn.admission.entryId,
        parentId: i ? turn.terminal.effectiveParentId : turn.admission.effectiveParentId, role: message.role, message, seq: n * 2 + i + 1 })));
      if (!scoped) {
        const initial = await attach(store);
        try { scoped = { databasePath: initial.identity.databasePath, scope: (await initial.discoverScopes())[0] }; }
        finally { await initial.dispose(); }
      }
      const reopened = loadNativeBinding(addonPath).runtimeStore, expected = ok(await reopened.readMemoryOwnerBinding(scoped)), owned = { ...scoped, expected };
      const ready = ok(await reopened.prepareInstalledObserver({ ...owned, maxBytes: 1024 * 1024 }));
      assert.equal(ready.status, "ready"); if (ready.status !== "ready") assert.fail();
      const records: MemoryRecord[] = n === 0 || n === 65 ? [{ id: `memory-${n}`, text: `complete owner record ${n}`, metadata: {
        sourceTime: { kind: "unknown" }, eventTime: { kind: "unknown" }, importance: "high", proposedClassification: { kind: "not_configured" },
        admittedClassification: { kind: "not_configured" }, policyRevision: null, explanation: null },
        derivation: { kind: "observation", sources: [ready.input.messages[0].binding.source] } }] : [];
      ok(await reopened.commitInstalledObserver({ ...owned, input: ready.input, batchId: `observed-${n}`, records }));
      assert.equal(ok(await reopened.readInstalledObserverProgress(owned)).revision, String(n + 1));
      if (n < 63) continue;
      // Each assembly creates a new attachment over the actual persisted database.
      // Exactly one supported current input isolates the receipt-work cap from input limits.
      f.cfg.plugins.entries["observational-memory"].config.backfill = { enabled: true };
      f.cfg.plugins.entries["observational-memory"].config.context = { recentTokens: 1 };
      const config = { ...f.config, backfill: { ...f.config.backfill, enabled: true }, context: { ...f.config.context, recentTokens: 1 } };
      let canonical = "", snapshots = 0;
      for (const mode of n === 65 ? ["allowed", "invalid", "foreign", "wrong-window", "denied", "revoked", "corrupt", "too-large", "arbitrary", "read-failure"] as const : ["allowed"] as const) {
        const reads = { metadata: 0, native: 0, captures: 0, legacy: 0, progress: 0 };
        let revoke = false;
        const wrapped: RuntimeStore = { ...reopened,
          async readInstalledObserverProgress(r) {
            reads.progress++; assert.deepEqual(r.scope, scoped!.scope); assert.deepEqual(JSON.parse(JSON.stringify(r.expected)), expected);
            if (mode === "read-failure") throw Error("synthetic failed progress read");
            if (mode === "too-large" || mode === "corrupt") return { wireVersion: 3, status: "error", code: mode === "too-large" ? "TOO_LARGE" : "INVALID_STORED_DATA" } as never;
            if (mode === "arbitrary") return { wireVersion: 3, status: "ok", result: { revision: "999" } } as never;
            const reply = await reopened.readInstalledObserverProgress(r);
            if (mode === "denied") f.cfg.plugins.entries["observational-memory"].config.enabled = false;
            if (mode === "wrong-window") return reopened.readInstalledObserverProgress({ ...r, expected: { ...r.expected, activeWindow: "2" } });
            if (reply.status === "ok" && mode === "foreign") return { ...reply, scope: { ...r.scope, sessionId: "foreign" } };
            if (reply.status === "ok" && mode === "invalid") return { ...reply, result: { ...reply.result, processingStart: "1" } };
            return reply;
          },
          async readAcceptedReceipts(r) { reads.metadata++; return reopened.readAcceptedReceipts(r); },
          async read(r) { reads.captures++; return reopened.read(r); },
          async page(r) { reads.legacy++; return reopened.page(r); },
          async readProjectionState() { assert.fail("common context must not fall back to legacy source memory"); },
          async readOwnerActiveMemorySnapshot(r) { snapshots++; return reopened.readOwnerActiveMemorySnapshot(r); },
        };
        const manager = createProjectionEngineManager({ host: f.host, config, environment: target, binding: native,
          loadSdk: async () => f.sdk, loadStore: async () => wrapped,
          loadOwnerMemoryRendering: async () => ({ async renderOwnerCurrentMemory(r) {
            const rendered = await native.renderOwnerCurrentMemory(r);
            if (rendered.status === "owner_rendered") canonical = rendered.result.text;
            if (mode === "revoked") { revoke = true; f.setSession("replacement"); }
            return rendered;
          } }),
          loadMemoryPromptSdk: async () => ({ buildMemorySystemPromptAddition: () => "synthetic native guidance" }),
          loadProjectionSdk: async () => ({ SessionTranscriptReadFenceError: class extends Error {}, async readSessionTranscriptVisibleMessageDelta(r) {
            reads.native++;
            const after = r.cursor === undefined ? 0 : Number(r.cursor), entries = events.slice(after, after + r.maxMessages);
            return { kind: "page", cursor: String(after + entries.length), entries, hasMore: after + entries.length < events.length, serializedBytes: entries.length * 100 };
          } }),
        });
        try {
          const result = await manager.createEngine().assemble({ ...activation, messages, tokenBudget: 100000 });
          if (mode === "allowed") {
            assert.equal(result.messages.length, 2, `${n + 1} accepted examinations still expose exactly one complete carrier`);
            assert.equal(result.messages[0].content[0].text, projectionCarrier(canonical));
            assert.match(canonical, /complete owner record 0/);
            if (n === 65) assert.match(canonical, /complete owner record 65/);
            assert.deepEqual(JSON.parse(JSON.stringify(result.messages.slice(1))), messages);
            assert.equal(result.estimatedTokens, projectionAssemblyEstimate(result.messages, result.systemPromptAddition));
            if (n === 63) assert.deepEqual(reads, { metadata: 1, native: 5, captures: 64, legacy: 0, progress: 1 });
          } else assert.deepEqual(result.messages, messages, `${mode} cannot manufacture missing replacement proof`);
          if (n >= 64) assert.deepEqual(reads, { metadata: 0, native: 0, captures: 0, legacy: 0, progress: 1 });
          assert.deepEqual(messages, original);
          if (mode === "revoked") assert.equal(revoke, true);
          if (mode === "allowed" && n >= 64) {
            const attached = await createSessionAccess(activation, { host: f.host, config, environment: target,
              loadSdk: async () => f.sdk, loadStore: async () => wrapped, loadOwnerMemoryRendering: async () => native,
              assertProjectionInvocationCurrent() {}, loadProjectionSdk: async () => assert.fail("bounded proof must not load a source reader") });
            assert.equal(attached.status, "attached"); if (attached.status !== "attached") assert.fail();
            try {
              const access = attached.binding.forProjectionScope!((await attached.binding.discoverScopes())[0]);
              const prepared = await access.prepareOwnerContext!(); assert.ok(prepared);
              assert.deepEqual(prepared.replacementProof, { status: "bounded_proof_not_attempted", reason: "receipt_count_limit", acceptedExaminations: String(n + 1) });
              assert.equal(prepared.correspondence, undefined);
              const before = snapshots;
              assert.equal(await prepared.expose(text => text), canonical);
              assert.equal(await prepared.expose(text => text), canonical, "renewed exposure retains the exact cut");
              assert.ok(snapshots > before, "each exposure renews protected owner membership");
              f.cfg.plugins.entries["observational-memory"].config.enabled = false;
              await assert.rejects(prepared.expose(() => assert.fail("denied exposure consumer must not run")));
              assert.equal(reads.metadata + reads.native + reads.captures + reads.legacy, 0);
            } finally { f.cfg.plugins.entries["observational-memory"].config.enabled = true; await attached.binding.dispose(); }
          }
        } finally { f.setSession("old"); f.cfg.plugins.entries["observational-memory"].config.enabled = true; await manager.dispose(); }
      }
      assert.ok(snapshots > 1, "owner cut is independently prepared and renewed, not bypassed with the source proof");
      delete f.cfg.plugins.entries["observational-memory"].config.backfill;
      delete f.cfg.plugins.entries["observational-memory"].config.context;
    }
    // A bounded-out installed attachment and an empty legacy generation may
    // share an owner. Neither absence of proof waives owner-cut ambiguity.
    const legacyConsumer = f.consumer(store);
    async function otherTurn(n: number) {
      const t = f.turn(`other-${n}`), turn = { ...t,
        admission: { ...t.admission, generation: "other-generation", entryId: `other-user-${n}`, logicalTurnId: `other-logical-${n}`,
          effectiveParentId: n ? `other-end-${n - 1}` : null, rawSeq: n * 2, activeMessagePosition: n * 2 },
        terminal: { ...t.terminal, generation: "other-generation", entryId: `other-end-${n}`, effectiveParentId: `other-user-${n}`,
          rawSeq: n * 2 + 1, activeMessagePosition: n * 2 + 1 },
        messages: [{ role: "user", content: `other question ${n}` }, { role: "assistant", content: `other answer ${n}` }] };
      assert.equal((await legacyConsumer.commitTurn(turn)).status, "committed");
    }
    try { await otherTurn(0); } finally { await legacyConsumer.dispose(); }
    const second = await attach(store);
    let other: NonNullable<typeof scoped>;
    try {
      const scopes = await second.discoverScopes(); assert.equal(scopes.length, 2);
      other = { databasePath: second.identity.databasePath, scope: scopes.find(s => s.nativeGeneration === "other-generation")! };
      assert.ok(other.scope);
    } finally { await second.dispose(); }
    assert.equal(ok(await store.readCheckpoint(other)).current, "0", "the other generation has no accepted examination or receipt authority");
    const otherOwner = ok(await store.readMemoryOwnerBinding(other));
    assert.equal((await store.readInstalledObserverProgress({ ...other, expected: otherOwner })).status, "error", "installed progress must reject a legacy generation without an accepted activation");
    const late = f.turn("late"), lateTurn = { ...late,
      admission: { ...late.admission, entryId: "late-user", logicalTurnId: "late-logical", effectiveParentId: "end-65", rawSeq: 132, activeMessagePosition: 132 },
      terminal: { ...late.terminal, entryId: "late-end", effectiveParentId: "late-user", rawSeq: 133, activeMessagePosition: 133 },
      messages: [{ role: "user", content: "late question" }, { role: "assistant", content: "late answer" }] };
    assert.equal((await consumer.commitTurn(lateTurn)).status, "committed");
    const expected = ok(await store.readMemoryOwnerBinding(scoped!)), owned = { ...scoped!, expected };
    const pending = ok(await store.prepareInstalledObserver({ ...owned, maxBytes: 1024 * 1024 }));
    assert.equal(pending.status, "ready"); if (pending.status !== "ready") assert.fail();
    f.cfg.plugins.entries["observational-memory"].config.backfill = { enabled: true };
    const config = { ...f.config, backfill: { ...f.config.backfill, enabled: true } };
    for (const changeCut of [false, true]) {
      let renders = 0, legacy = 0, boundedSourceReads = 0;
      const manager = createProjectionEngineManager({ host: f.host, config, environment: target, binding: native,
        loadSdk: async () => f.sdk, loadStore: async () => ({ ...store,
          async page(r) { legacy++; return store.page(r); },
          async read(r) { boundedSourceReads++; return store.read(r); },
        }),
        loadOwnerMemoryRendering: async () => ({ async renderOwnerCurrentMemory(r) {
          const result = await native.renderOwnerCurrentMemory(r);
          if (++renders === 1 && changeCut) ok(await store.commitInstalledObserver({ ...owned, input: pending.input, batchId: "other-observed-1", records: [{
            id: "later-cut", text: "new memory between independently authorized owner cuts", metadata: {
              sourceTime: { kind: "unknown" }, eventTime: { kind: "unknown" }, importance: "high", proposedClassification: { kind: "not_configured" },
              admittedClassification: { kind: "not_configured" }, policyRevision: null, explanation: null },
            derivation: { kind: "observation", sources: [pending.input.messages[0].binding.source] } }] }));
          return result;
        } }),
        loadMemoryPromptSdk: async () => ({ buildMemorySystemPromptAddition: () => "synthetic native guidance" }),
        loadProjectionSdk: async () => assert.fail("mixed proofless scopes must not load a source reader"),
      });
      try {
        const result = await manager.createEngine().assemble({ ...activation, messages, tokenBudget: 100000 });
        assert.equal(renders, 2, "both actual source-generation attachments prepare their complete owner cut");
        if (changeCut) assert.deepEqual(result.messages, messages, "mixed bounded-out/empty attachments with different owner cuts remain ambiguous");
        else {
          assert.equal(result.messages.length, 2, "same-cut bounded-out/empty attachments expose one carrier, not duplicate memory");
          assert.match(result.messages[0].content[0].text, /complete owner record 65/);
          assert.deepEqual(JSON.parse(JSON.stringify(result.messages.slice(1))), messages);
        }
        assert.equal(legacy + boundedSourceReads, 0, "proofless common scope never borrows the legacy source reader or another scope's receipts");
      } finally { await manager.dispose(); }
    }
  } finally { await consumer.dispose(); await f.clean(); }
});
