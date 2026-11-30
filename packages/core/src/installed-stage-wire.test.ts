import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import test from "node:test";
import { captureInstalledStageCommand, validateInstalledStageReply } from "./installed-stage-wire.ts";
import { coreScope } from "./runtime-store-wire.ts";

const scope = { hostNamespace: "host", persistenceDomain: "domain", agentId: "agent", nativeStoreId: "native", sessionKey: "key", sessionId: "session", lineageId: "lineage", nativeGeneration: "generation", pluginScopeEpoch: "epoch" };
const { nativeGeneration: _, ...owner } = scope;
const expected = { owner, activeWindow: "1" };
const anchor = { agentId: scope.agentId, nativeStoreId: scope.nativeStoreId, sessionKey: scope.sessionKey, sessionId: scope.sessionId, nativeGeneration: scope.nativeGeneration, entryId: "user", sequence: "10", effectiveParentId: "prior", messagePosition: "20", idempotencyKey: null };
const target = { advancementId: "turn", owner: { engineId: "engine", pluginId: null }, admission: { anchor, logicalTurnId: "logical", role: "user" }, terminal: { ...anchor, entryId: "terminal", sequence: "14", messagePosition: "22" }, deliveredMessagesDigest: { scheme: "delivered-messages-json-v1-sha256", value: "a".repeat(64) } };
const rawJson = "{}", maxBytes = 2097152;
function hash(domain: string): string {
  const h = createHash("sha256"), index = Buffer.alloc(8);
  for (const f of [domain, JSON.stringify(coreScope(scope)), target.advancementId, index, rawJson]) {
    const data = Buffer.from(f), length = Buffer.alloc(8);
    length.writeBigUInt64BE(BigInt(data.length)); h.update(length).update(data);
  }
  return h.digest("hex");
}
const messageDigest = hash("om-accepted-message-digest-v1");
function fixture(revision: string) {
  const binding = { owner: expected, scope, processingStart: "0", expectedStageRevision: revision, afterRevision: "999", capturedRevision: "1000", target, captureFormat: "delivered-messages-json-v1" };
  const input = { scope, processingStart: "0", expectedStageRevision: revision, afterRevision: "999", capturedRevision: "1000", target, messages: [{ rawJson, binding: { source: { entryId: `accepted:${hash("om-accepted-source-id-v1")}`, contentDigest: messageDigest, parentEntryId: null, sequence: null, timestamp: { kind: "unknown" } }, origin: { kind: "accepted_delivery", advancementId: "turn", capturedRevision: "1000", messageIndex: "0", messageDigest } }, position: { segment: "1", item: (BigInt(revision) + 1n).toString(), message: "0", fragment: "0" } }], maxBytes };
  return { binding, input };
}

test("installed selection, bound preparation and commit transport have no 256-delivery lifetime cap", () => {
  for (const revision of ["255", "256", "260", "9007199254740993"]) {
    const { binding, input } = fixture(revision);
    const selection = { status: "ready", binding };
    assert.deepEqual(validateInstalledStageReply("select_installed_observer", selection, { expected }, scope), selection);
    const bound = captureInstalledStageCommand("prepare_installed_observer_bound", { binding, maxBytes }, scope);
    assert.deepEqual(validateInstalledStageReply("prepare_installed_observer_bound", input, bound, scope), input);
    assert.deepEqual(captureInstalledStageCommand("commit_installed_observer", { expected, batchId: "batch", input, records: [] }, scope).input, input);
    const forged = structuredClone(input); forged.messages[0].position.item = "1";
    assert.throws(() => captureInstalledStageCommand("commit_installed_observer", { expected, batchId: "batch", input: forged, records: [] }, scope));
  }
});

test("installed transport still rejects ordinals whose successor exceeds SQLite revision representation", () => {
  const { binding, input } = fixture("9223372036854775807");
  assert.throws(() => captureInstalledStageCommand("prepare_installed_observer_bound", { binding, maxBytes }, scope));
  assert.throws(() => captureInstalledStageCommand("commit_installed_observer", { expected, batchId: "batch", input, records: [] }, scope));
});
