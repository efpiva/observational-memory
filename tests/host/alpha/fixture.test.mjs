import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { observerHasSeed, marker, seedPrompt } from './provider.mjs';
import { delivered, recalled, nativeFallback, RECALL_PREDICATES, sanitizeRecallPredicate } from './oracles.mjs';
import { createA5Diagnostic, a5FailureForSummary } from '../../../scripts/a5-diagnostic.mjs';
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
function recallFixture() {
  const source = { entryId: 'source' }, origin = { kind: 'accepted_delivery', advancementId: 'turn' }, rawJson = '{"content":"é🙂\\\\\\\""}';
  const observation = { id: 'obs', text: 'observed', derivation: { kind: 'observation', sources: [source] } };
  const root = { id: 'root', text: 'reflected', derivation: { kind: 'reflection', observationIds: ['obs'] } };
  const evidence = { provenance: { root, sources: [{ source, origin, rawJson }] }, snapshot: { memory: { records: [{ record: root }, { record: observation }] } } };
  const result = { status: 'ok', rootId: 'root', complete: true, traversalExhausted: true, nodes: [
    { kind: 'record', id: 'root', status: 'ok', record: root, parents: ['obs'], sources: [] },
    { kind: 'record', id: 'obs', status: 'ok', record: observation, parents: [], sources: ['source'] },
    { kind: 'source', id: 'source', status: 'ok', representation: 'accepted_delivery', binding: { source, origin }, rawJson },
  ] };
  return { result, evidence };
}
test('provider recall must be complete with exact root ancestry and raw source JSON', () => {
  const { result, evidence } = recallFixture();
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
test('recall predicates preserve exact success and identify only the first failed assertion', () => {
  const { result, evidence } = recallFixture(), tokens = [];
  assert.deepEqual(recalled(result, evidence, (...args) => tokens.push(args)),
    { complete: true, exactRecords: 2, exactSources: 1, rawJsonExact: true });
  assert.deepEqual(tokens, []);
  const cases = [
    ['omission_marker_absent', r => { r.nodes[2].rawJson = 'more characters truncated; rerun with narrower args if needed'; r.status = 'error'; }],
    ['status_ok', r => { r.status = 'error'; r.complete = false; }],
    ['complete_true', r => { r.complete = false; r.traversalExhausted = false; }],
    ['traversal_exhausted_true', r => { r.traversalExhausted = false; r.cursor = 'PRIVATE'; }],
    ['cursor_absent', r => { r.cursor = null; r.rootId = 'PRIVATE'; }],
    ['root_id_exact', r => { r.rootId = 'PRIVATE'; r.nodes = []; }],
    ['evidence_record_present', (_r, e) => { e.snapshot.memory.records.pop(); }],
    ['graph_inventory_exact', r => { r.nodes.pop(); r.nodes[0].status = 'missing'; }],
    ['node_status_ok', r => { r.nodes[0].status = 'missing'; r.nodes[0].record.text = 'PRIVATE'; }],
    ['record_exact', r => { r.nodes[0].record.text = 'PRIVATE'; r.nodes[0].parents = []; }],
    ['record_parents_exact', r => { r.nodes[0].parents = []; r.nodes[0].sources = ['PRIVATE']; }],
    ['record_sources_exact', r => { r.nodes[1].sources = []; }],
    ['source_representation_exact', r => { r.nodes[2].representation = 'PRIVATE'; r.nodes[2].binding.source = {}; }],
    ['source_binding_exact', r => { r.nodes[2].binding.source = {}; r.nodes[2].binding.origin = {}; }],
    ['source_origin_exact', r => { r.nodes[2].binding.origin = {}; r.nodes[2].rawJson = 'PRIVATE'; }],
    ['source_raw_json_exact', r => { r.nodes[2].rawJson += ' '; }],
  ];
  for (const [label, change] of cases) {
    // Clone separately so changing a returned record cannot change the evidence.
    const bad = structuredClone(result), saved = structuredClone(evidence), emitted = [];
    change(bad, saved);
    let original;
    try { recalled(bad, saved); } catch (error) { original = error; }
    assert.ok(original instanceof assert.AssertionError, label);
    assert.throws(() => recalled(bad, saved, (...args) => { emitted.push(args); throw Error('callback must not mask'); }), error => {
      for (const key of ['constructor', 'code', 'operator', 'actual', 'expected', 'message', 'generatedMessage'])
        assert.deepEqual(error[key], original[key], `${label}:${key}`);
      return true;
    });
    assert.deepEqual(emitted, [[label]]);
  }
});
test('recall does not attribute serialization, access or malformed-operand errors to a predicate', () => {
  const { result, evidence } = recallFixture();
  const accessFailure = new assert.AssertionError({ message: 'PRIVATE getter assertion' });
  const serializationFailure = Error('PRIVATE serialization');
  for (const [bad, saved, expected] of [
    [undefined, evidence, TypeError],
    [{ ...result, toJSON() { throw serializationFailure; } }, evidence, serializationFailure],
    [{ ...result, get status() { throw accessFailure; }, toJSON() { return {}; } }, evidence, accessFailure],
    [{ ...result, nodes: null }, evidence, TypeError],
    [result, { ...evidence, provenance: null }, TypeError],
    [{ ...result, nodes: result.nodes.map(n => n.kind === 'source' ? { ...n, binding: null } : n) }, evidence, TypeError],
  ]) {
    const tokens = [];
    assert.throws(() => recalled(bad, saved, token => tokens.push(token)), error =>
      typeof expected === 'function' ? error instanceof expected : error === expected);
    assert.deepEqual(tokens, []);
  }
});
test('A5 predicate closure records only known first failures within reset recall exact oracle', () => {
  const diagnostic = createA5Diagnostic(), capture = diagnostic.resetRecallPredicate;
  const base = { substep: 'reset_recall', outcome: 'failed', boundary: 'exact_oracle' };
  capture('status_ok'); assert.equal(diagnostic.failed(), undefined);
  diagnostic.mark('reset_recall'); capture('status_ok');
  assert.deepEqual(diagnostic.failed(), { substep: 'reset_recall', outcome: 'failed' });
  diagnostic.resetRecallBoundary('actor_result_lookup'); capture('status_ok');
  assert.deepEqual(diagnostic.failed(), { ...base, boundary: 'actor_result_lookup' });
  diagnostic.resetRecallBoundary('exact_oracle');
  capture('PRIVATE'); capture({ toString() { throw Error('PRIVATE'); } });
  assert.deepEqual(diagnostic.failed(), base);
  const { result, evidence } = recallFixture();
  assert.deepEqual(recalled(result, evidence, capture), recalled(result, evidence));
  assert.deepEqual(diagnostic.failed(), base);
  assert.throws(() => recalled({ ...result, status: 'error' }, evidence, capture));
  const first = diagnostic.failed();
  capture('record_exact');
  assert.deepEqual(diagnostic.failed(), { ...base, predicate: 'status_ok' });
  diagnostic.resetRecallBoundary('post_oracle_write'); capture('record_exact');
  assert.deepEqual(diagnostic.failed(), { ...base, boundary: 'post_oracle_write', oraclePassed: true });
  assert.deepEqual(first, { ...base, predicate: 'status_ok' });
  diagnostic.resetRecallBoundary('exact_oracle');
  assert.deepEqual(diagnostic.failed(), base);
  capture('record_exact'); diagnostic.mark('reset_window'); capture('status_ok');
  assert.deepEqual(diagnostic.failed(), { substep: 'reset_window', outcome: 'failed' });
  diagnostic.mark('reset_recall'); diagnostic.resetRecallBoundary('exact_oracle');
  assert.deepEqual(diagnostic.failed(), base);
  capture('record_exact'); diagnostic.complete(); capture('status_ok');
  assert.equal(diagnostic.failed(), undefined);
});
test('A5 publication whitelists frozen static predicates without reading payloads or unknown values', () => {
  assert.equal(Object.isFrozen(RECALL_PREDICATES), true);
  assert.equal(new Set(RECALL_PREDICATES).size, RECALL_PREDICATES.length);
  const summary = failure => a5FailureForSummary({ criteria: { A5: { status: 'not_exercised' } }, failures: [{ a5Failure: failure }] });
  const base = { substep: 'reset_recall', outcome: 'failed', boundary: 'exact_oracle' };
  const poison = { toString() { throw Error('PRIVATE'); }, toJSON() { throw Error('PRIVATE'); } };
  for (const label of RECALL_PREDICATES) {
    assert.equal(sanitizeRecallPredicate(label), label);
    const diagnostic = createA5Diagnostic(); diagnostic.mark('reset_recall'); diagnostic.resetRecallBoundary('exact_oracle');
    diagnostic.resetRecallPredicate(label);
    assert.deepEqual(summary({ ...diagnostic.failed(), raw: poison, actual: poison, expected: poison, error: poison }), { ...base, predicate: label });
  }
  for (const unknown of [undefined, null, '', 'PRIVATE', 'status_ok PRIVATE', 1, poison, new String('status_ok')]) {
    assert.equal(sanitizeRecallPredicate(unknown), undefined);
    assert.deepEqual(summary({ ...base, predicate: unknown }), base);
  }
  assert.deepEqual(summary({ ...base, get predicate() { throw Error('PRIVATE'); } }), base);
  assert.deepEqual(summary(Object.assign(Object.create({ predicate: 'status_ok' }), base)), base);
  for (const boundary of ['actor_submission', 'actor_terminal', 'background_settlement', 'input_receipt_lookup', 'actor_result_lookup', 'post_oracle_write', 'PRIVATE', undefined]) {
    const failure = { ...base, boundary };
    assert.deepEqual(summary({ ...failure, predicate: 'status_ok' }), summary(failure));
  }
  assert.deepEqual(summary({ ...base, substep: 'restart', predicate: 'status_ok' }), { substep: 'restart', outcome: 'failed' });
  assert.deepEqual(summary({ ...base, predicate: 'record_exact' }), { ...base, predicate: 'record_exact' });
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
