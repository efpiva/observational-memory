// Deliberate addon reads only after public service status reports idle or stop.
// Adapted from fixtures/recall-plugin/oracle.mjs; never uses node:sqlite.
import assert from 'node:assert/strict';
import path from 'node:path';
import { createRequire } from 'node:module';
export async function installedCore(installed) {
  const require = createRequire(path.join(installed, 'package.json'));
  return import(pathToFileURL(require.resolve('@efpiva/observational-memory')));
}
import { pathToFileURL } from 'node:url';
import { readFile, realpath } from 'node:fs/promises';
export const ok = (r, method) => { assert.equal(r.status, 'ok', `${method}:${r.code}`); return r.result; };
export async function archive(installed, state, sessionKey, sessionId) {
  const { loadPackagedNativeBinding } = await installedCore(installed);
  const { readStorageIdentity } = await import(pathToFileURL(path.join(installed, 'dist/host/storage-identity.js')));
  const store = loadPackagedNativeBinding().runtimeStore;
  const bound = JSON.parse(await readFile(path.join(state, 'observational-memory/main/source-store-binding.json'), 'utf8'));
  const identity = await readStorageIdentity({ stateRoot: await realpath(state), agentId: 'main', nativeStoreId: bound.nativeStoreId });
  assert.ok(identity);
  const locator = { hostNamespace: identity.hostNamespace, agentId: 'main', nativeStoreId: bound.nativeStoreId, sessionKey, sessionId };
  const discovery = await store.discoverScopes({ databasePath: identity.databasePath, locator, maxScopes: 64, maxBytes: 1048576 });
  const catalog = ok(discovery, 'discoverScopes'); assert.equal(catalog.status, 'found');
  assert.equal(catalog.scopes.length, 1, 'one_fresh_generation'); const scope = catalog.scopes[0].scope;
  const request = { databasePath: identity.databasePath, scope };
  const read = async (method, fields = {}) => ok(await store[method]({ ...request, ...fields }), method);
  const checkpoint = await read('readCheckpoint');
  const observer = await read('readStageProgress', { processingStart: checkpoint.start, stage: 'observer' });
  const reflector = await read('readStageProgress', { processingStart: checkpoint.start, stage: 'reflector' });
  const memory = await read('readWindowMemory', { processingStart: '0', maxRecords: 64, maxTextBytes: 65536, maxBytes: 2097152 });
  const capture = await read('page', { afterRevision: '0', upperRevision: null, limit: 64, maxBytes: 8388608 });
  assert.equal(capture.hasMore, false);
  return { store, read, request, locator, snapshot: { scope, checkpoint, observer, reflector, memory, capture } };
}
/** Independent saved metadata only. Never derives selection identity from HTTP/hooks. */
export async function savedSelection(saved) {
  const selection = await saved.read('readSelectedProjection');
  assert.ok(selection.selected, 'saved_selection_missing');
  const exact = await saved.read('readSavedProjection', {
    selectionId: selection.selected.head.selectionId, expectedRequestDigest: selection.selected.manifest.requestDigest,
  });
  assert.deepEqual(exact, selection.selected, 'immutable_selected_manifest');
  return selection;
}
export async function carrierFormatter(installed) {
  return (await import(pathToFileURL(path.join(installed, 'dist/host/projection-content.js')))).projectionCarrier;
}
/** Recheck the installed native cost owner using exact audited selected originals. */
export async function compactReduction(installed, selection, audit, finalWire, requests = []) {
  const { loadPackagedNativeBinding } = await installedCore(installed);
  const { projectionContent } = await import(pathToFileURL(path.join(installed, 'dist/host/projection-content.js')));
  const source = selection.selected.manifest.source;
  const { deliveredCarrier, projectionMessageDigest } = await import('./oracles.mjs');
  const entries = source.turns.slice(0, source.selectedTurnCount).flatMap(t => t.entries);
  const originals = entries.map(e => {
    const matches = audit.events.filter(v => v.type === 'message' && v.id === e.entryId);
    assert.equal(matches.length, 1, 'exact_selected_original');
    assert.equal(projectionMessageDigest(matches[0].message), e.completeMessageSha256, 'selected_original_digest');
    return matches[0].message;
  });
  assert.equal(originals.length, source.selectedPrefixMessageCount);
  const carrier = deliveredCarrier(finalWire, selection, await carrierFormatter(installed), requests);
  const result = await loadPackagedNativeBinding().compareProjectionCost({
    scope: selection.selected.manifest.state.scope,
    next: { source, carrierText: carrier }, baseline: { kind: 'raw', reason: 'absent' }, originals: projectionContent(originals),
  });
  assert.equal(result.status, 'projection_compared'); assert.equal(result.result.decision, 'reduced');
  return result.result;
}
export async function provenance(saved, rootId) {
  const records = saved.snapshot.memory.records.map(r => r.record);
  const reflection = records.find(r => r.id === rootId); assert.equal(reflection.derivation.kind, 'reflection');
  const sources = [];
  for (const id of reflection.derivation.observationIds) {
    const observation = records.find(r => r.id === id); assert.equal(observation.derivation.kind, 'observation');
    for (const source of observation.derivation.sources) {
      const header = await saved.read('readSourceHeader', { sourceId: source.entryId, upperRevision: null, maxBytes: 131072 }); assert.ok(header.header);
      const bound = await saved.read('readSourceBound', { header: header.header, upperRevision: header.upperRevision, maxBytes: 8388608 });
      assert.deepEqual(bound.header.binding.source, source);
      const origin = bound.header.binding.origin; assert.equal(origin.kind, 'accepted_delivery');
      const captured = saved.snapshot.capture.targets.find(t => t.target.advancementId === origin.advancementId); assert.ok(captured);
      assert.equal(captured.recordedRevision, origin.capturedRevision);
      const expected = JSON.stringify(JSON.parse(captured.messagesJson)[Number(origin.messageIndex)]);
      assert.equal(bound.rawJson, expected);
      sources.push({ source, origin, rawJson: bound.rawJson });
    }
  }
  assert.ok(sources.length); return { root: reflection, sources };
}
export async function retired(saved) {
  const discovery = await saved.store.discoverScopes({ databasePath: saved.request.databasePath, locator: saved.locator, maxScopes: 64, maxBytes: 1048576 });
  const page = await saved.store.page({ ...saved.request, afterRevision: '0', upperRevision: null, limit: 64, maxBytes: 8388608 });
  assert.equal(discovery.code, 'RETIRED_SCOPE'); assert.equal(page.code, 'RETIRED_SCOPE');
  return { discovery, page };
}
