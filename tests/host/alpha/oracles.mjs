// Pure corrected message-digest/preservation oracle from the retained v2
// projection assessment. No single-assembly-callback or global warning claim.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { responseMessages } from './responses-wire.mjs';
export const canonical = v => v === null || typeof v !== 'object' ? JSON.stringify(v) : Array.isArray(v) ? `[${v.map(canonical).join(',')}]` : `{${Object.keys(v).sort().map(k => `${JSON.stringify(k)}:${canonical(v[k])}`).join(',')}}`;
export const projectionMessageDigest = v => createHash('sha256').update('om-projection-message-json-v1\0').update(canonical(v)).digest('hex');
export const visible = m => typeof m.content === 'string' ? m.content : (assert.ok(Array.isArray(m.content)), m.content.map(b => { assert.equal(b.type,'text'); return b.text; }).join(''));
export function preserved(before, after) {
  const originals = before.events.filter(e => e.type === 'message'); assert.ok(originals.length);
  for (const original of originals) assert.deepEqual(after.events.filter(e => e.id === original.id), [original], 'native_original_changed');
  return { messages: originals.length, digests: originals.map(e => ({ id: e.id, sha256: projectionMessageDigest(e.message) })) };
}
/** A6 requires native handling, not raw preservation after an engine exception. */
export function nativeFallback(result, phaseLog) {
  assert.equal(result?.ok, true, 'native_fallback_success_required');
  assert.equal(typeof result.compacted, 'boolean', 'native_fallback_compacted_boolean');
  assert.equal(typeof phaseLog, 'string', 'fallback_phase_log_required');
  const failures = phaseLog.split('\n').filter(line =>
    /Context engine "observational-memory".*(?:failed during compact|quarantin)/i.test(line)
    || /context-engine compaction failed/i.test(line));
  assert.deepEqual(failures, [], 'fallback_engine_exception_or_quarantine');
  return { handled: true, compacted: result.compacted, outcome: result.compacted ? 'compacted' : 'native_noop', engineFailureObserved: false };
}
/** Validate actual model-visible carrier bytes against independently saved metadata. */
export function savedCarrier(text, selected, projectionCarrier) {
  const expected = selected.selected.manifest.rendering;
  const sentinel = 'OM_ALPHA_RENDERING_EXTRACTION_SENTINEL';
  const template = projectionCarrier(sentinel), parts = template.split(sentinel);
  assert.equal(parts.length, 2);
  const [prefix, suffix] = parts;
  const open = '<om-context-v2>', close = '</om-context-v2>';
  assert.equal(text.split(open).length - 1, 1, 'unique_saved_carrier');
  assert.equal(text.split(close).length - 1, 1, 'unique_saved_carrier_end');
  const start = text.indexOf(prefix); assert.ok(start >= 0, 'exact_carrier_wrapper');
  const end = text.indexOf(suffix, start + prefix.length); assert.ok(end >= 0, 'exact_carrier_wrapper_end');
  const rendering = text.slice(start + prefix.length, end);
  assert.equal(Buffer.byteLength(rendering), expected.emittedBytes, 'saved_rendering_bytes');
  assert.equal(createHash('sha256').update(rendering).digest('hex'), expected.textSha256, 'saved_rendering_digest');
  const carrier = projectionCarrier(rendering);
  assert.equal(text.slice(start, end + suffix.length), carrier, 'exact_saved_carrier');
  return carrier;
}
// Fixture-only diagnostic vocabulary. Never derive labels from assertion data.
export const RECALL_PREDICATES = Object.freeze([
  'omission_marker_absent', 'status_ok', 'complete_true', 'traversal_exhausted_true',
  'cursor_absent', 'root_id_exact', 'evidence_record_present', 'graph_inventory_exact',
  'node_status_ok', 'record_exact', 'record_parents_exact', 'record_sources_exact',
  'source_present', 'source_representation_exact', 'source_binding_exact',
  'source_origin_exact', 'source_raw_json_exact',
]);
export const sanitizeRecallPredicate = label => RECALL_PREDICATES.includes(label) ? label : undefined;
// Operands are evaluated before entry, so access/serialization failures are not
// mistaken for this assertion's failure. Preserve the original thrown object.
function recallAssert(onPredicateFailure, label, operation, ...operands) {
  try { operation(...operands); }
  catch (error) {
    if (error instanceof assert.AssertionError) {
      try { onPredicateFailure?.(label); } catch {}
    }
    throw error;
  }
}
/** Exact complete recall graph, not marker presence or parseability. */
export function recalled(result, evidence, onPredicateFailure) {
  recallAssert(onPredicateFailure, 'omission_marker_absent', assert.ok, !JSON.stringify(result).includes('more characters truncated; rerun with narrower args if needed'), 'native_omission_marker_absent');
  recallAssert(onPredicateFailure, 'status_ok', assert.equal, result.status, 'ok'); recallAssert(onPredicateFailure, 'complete_true', assert.equal, result.complete, true); recallAssert(onPredicateFailure, 'traversal_exhausted_true', assert.equal, result.traversalExhausted, true);
  recallAssert(onPredicateFailure, 'cursor_absent', assert.equal, result.cursor, undefined); recallAssert(onPredicateFailure, 'root_id_exact', assert.equal, result.rootId, evidence.provenance.root.id);
  const records = new Map(evidence.snapshot.memory.records.map(r => [r.record.id, r.record]));
  const expectedRecords = new Map(), pending = [evidence.provenance.root.id];
  const expectedSources = new Map(evidence.provenance.sources.map(s => [s.source.entryId, s]));
  while (pending.length) {
    const id = pending.shift(); if (expectedRecords.has(id)) continue;
    const record = records.get(id); recallAssert(onPredicateFailure, 'evidence_record_present', assert.ok, record); expectedRecords.set(id, record);
    const d = record.derivation;
    if (d.kind !== 'observation') pending.push(...(d.observationIds ?? d.reflectionIds));
  }
  recallAssert(onPredicateFailure, 'graph_inventory_exact', assert.deepEqual, result.nodes.map(n => `${n.kind}:${n.id}`).sort(),
    [...expectedRecords.keys()].map(id => `record:${id}`).concat([...expectedSources.keys()].map(id => `source:${id}`)).sort());
  for (const node of result.nodes) {
    recallAssert(onPredicateFailure, 'node_status_ok', assert.equal, node.status, 'ok');
    if (node.kind === 'record') {
      const record = expectedRecords.get(node.id); recallAssert(onPredicateFailure, 'record_exact', assert.deepEqual, node.record, record);
      recallAssert(onPredicateFailure, 'record_parents_exact', assert.deepEqual, node.parents, record.derivation.kind === 'observation' ? [] : record.derivation.observationIds ?? record.derivation.reflectionIds);
      recallAssert(onPredicateFailure, 'record_sources_exact', assert.deepEqual, node.sources, record.derivation.kind === 'observation' ? record.derivation.sources.map(s => s.entryId) : []);
    } else {
      const source = expectedSources.get(node.id); recallAssert(onPredicateFailure, 'source_present', assert.ok, source);
      recallAssert(onPredicateFailure, 'source_representation_exact', assert.equal, node.representation, 'accepted_delivery'); recallAssert(onPredicateFailure, 'source_binding_exact', assert.deepEqual, node.binding.source, source.source);
      recallAssert(onPredicateFailure, 'source_origin_exact', assert.deepEqual, node.binding.origin, source.origin); recallAssert(onPredicateFailure, 'source_raw_json_exact', assert.equal, node.rawJson, source.rawJson);
    }
  }
  return { complete: true, exactRecords: expectedRecords.size, exactSources: expectedSources.size, rawJsonExact: true };
}
/** Final HTTP content, never schemas/metadata, establishes actual delivery. Host
 * framing may surround the exact carrier. A raw initial hook is not final proof. */
function carrierInMessages(messages, selection, projectionCarrier) {
  const texts = messages.map(visible), all = texts.join('\n');
  for (const tag of ['<om-context-v2>', '</om-context-v2>'])
    assert.equal(all.split(tag).length - 1, 1, 'unique_wire_carrier_wrapper');
  const matches = messages.filter(m => visible(m).includes('<om-context-v2>'));
  assert.equal(matches.length, 1, 'unique_wire_carrier_message');
  assert.equal(matches[0].role, 'user', 'carrier_only_in_user_text');
  return savedCarrier(visible(matches[0]), selection, projectionCarrier);
}
export function deliveredCarrier(wire, selection, projectionCarrier, requests = []) {
  return carrierInMessages(responseMessages(wire, requests), selection, projectionCarrier);
}
export function delivered(hook, wire, { selection, projectionCarrier, removed, suffix, current, requests = [] }) {
  const messages = responseMessages(wire, requests);
  const carrier = carrierInMessages(messages, selection, projectionCarrier);
  const texts = messages.map(visible);
  // Initial llm_input can precede a later successful message-only assembly.
  const initial = { messages: [{ role: 'system', content: hook.event.systemPrompt ?? '' }, ...(hook.event.historyMessages ?? [])] };
  if (initial.messages.map(visible).some(t => t.includes('<om-context-v2>') || t.includes('</om-context-v2>')))
    assert.equal(carrierInMessages(initial.messages, selection, projectionCarrier), carrier, 'hook_wire_same_saved_carrier_if_present');
  assert.ok(texts.every(s => !s.includes(removed)), 'processed_original_not_replaced');
  const contains = part => { const matches = messages.filter(m => visible(m).includes(part)); assert.equal(matches.length, 1, 'unique_retained_user'); assert.equal(matches[0].role, 'user'); return matches[0]; };
  const retainedSuffix = contains(suffix), retainedCurrent = contains(current);
  assert.ok(messages.indexOf(retainedSuffix) < messages.indexOf(retainedCurrent));
  return { selectedCarrierOnceInUser: true, selectedHead: selection.selected.head, rendering: selection.selected.manifest.rendering, processedOriginalAbsent: true, suffix: retainedSuffix, current: retainedCurrent, hookRunId: hook.event.runId, retainedDigests: [retainedSuffix,retainedCurrent].map(projectionMessageDigest), path: 'exact saved carrier in final outgoing user text; initial public llm_input may still be raw; no assumption about assembly callback count' };
}
