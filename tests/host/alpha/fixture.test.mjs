import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { observerHasSeed, marker, seedPrompt } from './provider.mjs';
import { delivered, recalled, nativeFallback } from './oracles.mjs';
import { projectionCarrier } from '../../../packages/openclaw/src/host/projection-content.ts';
const field = (path, value) => ({ path, valueJson: JSON.stringify(value) });
const candidate = fields => ({ sourceFields: { sources: [{ fields }] } });
test('A6 accepts native success/noop, not the gCRGZI false-pass shape or engine quarantine', () => {
  const failed = { ok: false, key: 'agent:main:alpha-6d13759d-982e-481a-b018-1e8ca320c028', compacted: false,
    reason: "ENOENT: no such file or directory, realpath '/tmp/om-alpha-acceptance-missing/state/agents/main/sessions/sessions.json'" };
  assert.throws(() => nativeFallback(failed, ''), /native_fallback_success_required/);
  for (const compacted of [true, false]) {
    assert.equal(nativeFallback({ ok: true, compacted }, 'unrelated SQLite BUSY diagnostic retained').handled, true);
    for (const log of [
      '[context-engine] Context engine "observational-memory" owner=plugin:observational-memory failed during compact: ENOENT; quarantining it for this process and falling back to default engine "legacy".',
      '[agent/embedded] context-engine compaction failed errorMessage="ENOENT"',
    ]) assert.throws(() => nativeFallback({ ok: true, compacted }, log), /fallback_engine_exception_or_quarantine/);
  }
  for (const result of [{ ok: true }, { ok: true, compacted: 'false' }, { compacted: false }, null])
    assert.throws(() => nativeFallback(result, ''));
});
test('alpha seed is small and unchanged by native whitespace normalization', () => {
  assert.equal(seedPrompt, seedPrompt.trim());
  assert.ok(Buffer.byteLength(seedPrompt) >= 4096 && Buffer.byteLength(seedPrompt) <= 6144);
  assert.equal(observerHasSeed(candidate([field(['content'], seedPrompt)])), true);
});
test('Observer seed is granted only by selected source content text', () => {
  assert.equal(observerHasSeed(candidate([field(['content'], marker)])), true);
  assert.equal(observerHasSeed(candidate([field(['content', 0, 'text'], marker)])), true);
  assert.equal(observerHasSeed({ ...candidate([field(['content'], 'OM_ALPHA_UNCOVERED_SUFFIX')]), orientation: marker }), false);
  assert.equal(observerHasSeed({ ...candidate([]), sourceMetadata: [{ text: marker }] }), false);
  assert.equal(observerHasSeed(candidate([field(['timestamp'], marker), field(['__openclaw','modelPromptProjection','text'], marker)])), false);
  assert.equal(observerHasSeed(candidate([field(['content'], 'OM_ALPHA_UNCOVERED_SUFFIX')])), false);
  for (const f of [field(['content'], { text: marker }), field(['content', -1, 'text'], marker), { path: ['content'], valueJson: marker }])
    assert.equal(observerHasSeed(candidate([f])), false);
});
test('provider recall must be complete with exact root ancestry and raw source JSON', () => {
  const source = { entryId: 'source' }, origin = { kind: 'accepted_delivery', advancementId: 'turn' }, rawJson = '{"content":"é🙂\\\\\\\""}';
  const observation = { id: 'obs', text: 'observed', derivation: { kind: 'observation', sources: [source] } };
  const root = { id: 'root', text: 'reflected', derivation: { kind: 'reflection', observationIds: ['obs'] } };
  const evidence = { provenance: { root, sources: [{ source, origin, rawJson }] }, snapshot: { memory: { records: [{ record: root }, { record: observation }] } } };
  const result = { status: 'ok', rootId: 'root', complete: true, traversalExhausted: true, nodes: [
    { kind: 'record', id: 'root', status: 'ok', record: root, parents: ['obs'], sources: [] },
    { kind: 'record', id: 'obs', status: 'ok', record: observation, parents: [], sources: ['source'] },
    { kind: 'source', id: 'source', status: 'ok', representation: 'accepted_delivery', binding: { source, origin }, rawJson },
  ] };
  assert.equal(recalled(result, evidence).rawJsonExact, true);
  for (const change of ['incomplete', 'cursor', 'root', 'rawJson', 'missing', 'omission']) {
    const bad = structuredClone(result);
    if (change === 'incomplete') bad.complete = false;
    if (change === 'cursor') bad.cursor = 'more';
    if (change === 'root') bad.nodes[0].record.text = 'not exact';
    if (change === 'rawJson') bad.nodes[2].rawJson += ' ';
    if (change === 'missing') bad.nodes.pop();
    if (change === 'omission') bad.nodes[2].rawJson = '[native omission]';
    assert.throws(() => recalled(bad, evidence));
  }
});
const rendering = '[record-id-1] repeated reflection.\n[record-id-2] repeated reflection.';
const selection = { selected: { head: { selectionId: 'independent-saved-S1' }, manifest: { rendering: {
  emittedBytes: Buffer.byteLength(rendering), textSha256: createHash('sha256').update(rendering).digest('hex'), selectedIds: ['record-id-1','record-id-2'],
} } } };
function run(carrier = projectionCarrier(rendering), metadata = selection, hookCarrier) {
  return delivered({ event: { systemPrompt: 'guidance', historyMessages: [{ role: 'user', content: hookCarrier ?? 'removed seed' }], runId: 'actual-hook' } }, { input: [
    { role: 'system', content: 'guidance' }, { role: 'user', content: `host frame\n${carrier}\nend frame` }, { role: 'user', content: 'UNIQUE_ALPHA_SUFFIX' }, { role: 'assistant', content: 'answer' }, { role: 'user', content: 'UNIQUE_ALPHA_CURRENT' },
  ] }, { selection: metadata, projectionCarrier, removed: 'removed seed', suffix: 'UNIQUE_ALPHA_SUFFIX', current: 'UNIQUE_ALPHA_CURRENT' });
}
test('saved carrier singleton accepts different IDs with equal text and retains order checks', () => {
  const hook = { event: { systemPrompt: 'guidance', historyMessages: [{ role: 'user', content: 'removed seed' }], runId: 'actual-hook' } };
  const wire = { input: [{ role: 'user', content: projectionCarrier(rendering) }, { role: 'user', content: 'UNIQUE_ALPHA_SUFFIX' }, { role: 'user', content: 'UNIQUE_ALPHA_CURRENT' }] };
  const input = { selection, projectionCarrier, removed: 'removed seed', suffix: 'UNIQUE_ALPHA_SUFFIX', current: 'UNIQUE_ALPHA_CURRENT' };
  assert.equal(delivered(hook, wire, input).selectedCarrierOnceInUser, true);
  for (const items of [[...wire.input].reverse(), [...wire.input, wire.input[1]], [...wire.input, { role: 'user', content: 'removed seed' }]])
    assert.throws(() => delivered(hook, { input: items }, input));
});
test('raw initial A with exact final user carrier passes; missing wrong duplicate and mismatched initial carrier refuse', () => {
  assert.equal(run().selectedCarrierOnceInUser, true);
  assert.equal(run(projectionCarrier(rendering), selection, projectionCarrier(rendering)).selectedCarrierOnceInUser, true);
  for (const carrier of ['', projectionCarrier('wrong rendering'), projectionCarrier(rendering).repeat(2), projectionCarrier(rendering).replace('<om-context-v2>', '<om-context-v1>')])
    assert.throws(() => run(carrier));
  assert.throws(() => run(projectionCarrier(rendering), { selected: { ...selection.selected, manifest: { rendering: { ...selection.selected.manifest.rendering, textSha256: '0'.repeat(64) } } } }));
  assert.throws(() => run(projectionCarrier(rendering), { selected: { ...selection.selected, manifest: { rendering: { ...selection.selected.manifest.rendering, emittedBytes: 1 } } } }));
  assert.throws(() => run(projectionCarrier(rendering), selection, projectionCarrier('different hook')));
  assert.throws(() => run(projectionCarrier(rendering), selection, projectionCarrier(rendering).repeat(2)));
});
test('available exact Responses chain retains carrier suffix and current order without promoting call payloads', () => {
  const carrier = projectionCarrier(rendering);
  const hook = { event: { historyMessages: [{ role: 'user', content: 'removed seed' }] } };
  const body = { model: 'synthetic-source', input: [{ type: 'message', role: 'user', content: [{ type: 'input_text', text: carrier }] }, { role: 'user', content: 'UNIQUE_ALPHA_SUFFIX' }] };
  const prior = { body, response: { id: 'resp_invented_prior', status: 'completed', output: [{ type: 'message', role: 'assistant', content: [{ type: 'output_text', text: 'invented reply' }] }] } };
  const wire = { model: body.model, previous_response_id: prior.response.id, input: [{ role: 'user', content: 'UNIQUE_ALPHA_CURRENT' },
    { type: 'function_call', arguments: carrier }, { type: 'function_call_output', output: carrier }, { type: 'reasoning', encrypted_content: carrier }], metadata: { text: carrier }, tools: [{ description: carrier }] };
  const input = { selection, projectionCarrier, removed: 'removed seed', suffix: 'UNIQUE_ALPHA_SUFFIX', current: 'UNIQUE_ALPHA_CURRENT', requests: [prior] };
  assert.equal(delivered(hook, wire, input).selectedCarrierOnceInUser, true);
  assert.throws(() => delivered(hook, wire, { ...input, requests: [] }), /exact_prior_response_required/);
  const changed = structuredClone(prior); changed.body.input[0].content[0].text = projectionCarrier('not saved');
  assert.throws(() => delivered(hook, wire, { ...input, requests: [changed] }), /saved_rendering/);
});
test('system developer schemas and metadata cannot substitute for exact final user text', () => {
  const carrier = projectionCarrier(rendering);
  const hook = { event: { systemPrompt: 'guidance', historyMessages: [{ role: 'user', content: 'removed seed' }] } };
  const tail = [{ role: 'user', content: 'UNIQUE_ALPHA_SUFFIX' }, { role: 'user', content: 'UNIQUE_ALPHA_CURRENT' }];
  const input = { selection, projectionCarrier, removed: 'removed seed', suffix: 'UNIQUE_ALPHA_SUFFIX', current: 'UNIQUE_ALPHA_CURRENT' };
  for (const role of ['system', 'developer', 'assistant', 'tool'])
    assert.throws(() => delivered(hook, { input: [{ role, content: carrier }, ...tail] }, input));
  for (const items of [tail, [{ role: 'user', content: 'not carrier', metadata: carrier }, ...tail],
    [{ type: 'function_call', arguments: carrier }, ...tail], [{ type: 'function_call_output', output: carrier }, ...tail],
    [{ type: 'reasoning', encrypted_content: carrier }, ...tail]])
    assert.throws(() => delivered(hook, { input: items, tools: [{ description: carrier }] }, input));
  const wire = { input: [{ type: 'message', role: 'user', content: [{ type: 'input_text', text: `host frame\n${carrier}\nend frame` }] }, ...tail] };
  assert.equal(delivered(hook, wire, input).selectedCarrierOnceInUser, true);
  for (const role of ['system', 'developer'])
    assert.throws(() => delivered(hook, { input: [...wire.input, { role, content: carrier }] }, input));
  assert.throws(() => delivered(hook, { ...wire, instructions: carrier }, input));
  assert.throws(() => delivered(hook, { ...wire, input: [{ role: 'user', content: [{ type: 'text', text: carrier }] }, ...tail] }, input));
  assert.throws(() => delivered(hook, { ...wire, previous_response_id: 'resp_missing' }, input));
  assert.throws(() => delivered({ event: { ...hook.event, systemPrompt: carrier } }, wire, input));
  assert.throws(() => delivered({ event: { ...hook.event, historyMessages: [{ role: 'user', content: projectionCarrier('wrong') }] } }, wire, input));
});
