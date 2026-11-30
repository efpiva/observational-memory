// Invented loopback protocol evidence only. No host adapter or native launch.
import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import { createProvider, marker, observation } from './provider.mjs';
import { responsesInput, responseMessages } from './responses-wire.mjs';
const tool = name => ({ type: 'function', name, parameters: { type: 'object', properties: {} } });
const message = text => ({ type: 'message', role: 'user', content: [{ type: 'input_text', text }] });
async function fixture(t, publicRows = [], initialPhase = 'seed') {
  const root = await mkdtemp(path.join(os.tmpdir(), 'om-responses-protocol-'));
  const records = [], failures = []; let phase = initialPhase;
  const provider = createProvider({ root, rows: () => publicRows, record: (kind, value) => records.push({ kind, ...value }), phase: () => phase, fail: e => failures.push(e) });
  await new Promise(resolve => provider.server.listen(0, '127.0.0.1', resolve));
  t.after(async () => { await new Promise(resolve => provider.server.close(resolve)); await Promise.allSettled([...provider.pending]); await rm(root, { recursive: true }); });
  async function post(body, endpoint = '/v1/responses') {
    const result = await fetch(`http://127.0.0.1:${provider.server.address().port}${endpoint}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
    const text = await result.text();
    if (result.status !== 200) return { status: result.status, text };
    assert.match(result.headers.get('content-type'), /text\/event-stream/);
    assert.ok(!text.includes('[DONE]') && !text.includes('chat.completion.chunk'));
    const events = text.trim().split('\n\n').map((frame, sequence) => {
      const [name, data] = frame.split('\n'); const event = JSON.parse(data.slice(6));
      assert.equal(name, `event: ${event.type}`); assert.equal(event.sequence_number, sequence); return event;
    });
    assert.equal(events[0].type, 'response.created'); assert.equal(events.at(-1).type, 'response.completed');
    const response = events.at(-1).response;
    assert.match(response.id, /^resp_[A-Za-z0-9_-]+$/); assert.equal(response.status, 'completed');
    assert.equal(response.usage.total_tokens, response.usage.input_tokens + response.usage.output_tokens);
    assert.equal(response.usage.output_tokens_details.reasoning_tokens, 0);
    for (const [index, item] of response.output.entries()) {
      assert.equal(item.status, 'completed');
      const added = events.filter(e => e.type === 'response.output_item.added' && e.output_index === index);
      const done = events.filter(e => e.type === 'response.output_item.done' && e.output_index === index);
      assert.equal(added.length, 1); assert.equal(done.length, 1); assert.equal(added[0].item.id, item.id); assert.deepEqual(done[0].item, item);
      if (item.type === 'message') {
        assert.match(item.id, /^msg_[A-Za-z0-9_-]+$/);
        assert.equal(item.phase, response.output.length > 1 ? 'commentary' : 'final_answer');
        assert.equal(events.find(e => e.type === 'response.output_text.delta').delta, item.content[0].text);
        assert.deepEqual(events.find(e => e.type === 'response.content_part.done').part, item.content[0]);
      } else {
        assert.match(item.id, /^fc_[A-Za-z0-9_-]{1,61}$/); assert.match(item.call_id, /^call_[A-Za-z0-9_-]{1,59}$/);
        assert.equal(events.find(e => e.type === 'response.function_call_arguments.delta').delta, item.arguments);
        assert.equal(events.find(e => e.type === 'response.function_call_arguments.done').arguments, item.arguments);
      }
    }
    return { status: result.status, response, events };
  }
  return { provider, records, failures, post, setPhase: value => { phase = value; } };
}
const workerCandidate = (stage = 'observer', hasSeed = true) => ({ format: 'om-stage-input-v1', classificationMode: 'not_configured', stage,
  sourceFields: { sources: [{ fields: [{ path: ['content'], valueJson: JSON.stringify(hasSeed ? marker : 'unselected neutral source') }] }] }, sourceMetadata: [{ sourceId: 'invented-source-1' }], observations: [{ id: 'invented-obs-1', text: observation }] });
function workerInput(value, runId = 'invented-worker') {
  const prompt = `Stage input:\n${JSON.stringify(value)}`;
  return { kind: 'llm_input', context: { agentId: 'om-fixture-worker' }, event: { runId, prompt } };
}
function workerBody(input) {
  const stage = JSON.parse(input.event.prompt.slice(input.event.prompt.indexOf('{'))).stage;
  return { model: 'synthetic-http', stream: true, instructions: 'Invented guidance', input: [message(input.event.prompt)], tools: (stage === 'observer' ? ['validate_source_entry_ids', 'record_observations'] : ['validate_supporting_observation_ids', 'record_reflections']).map(tool) };
}
test('worker flat tools, complete SSE and exact call-output continuation preserve recorder proposal', async t => {
  for (const continuation of [false, true]) {
    const input = workerInput(workerCandidate()); const f = await fixture(t, [input]); const body = workerBody(input);
    const first = await f.post(body), call = first.response.output[1];
    assert.equal(call.name, 'record_observations'); assert.deepEqual(JSON.parse(call.arguments).records[0].sourceEntryIds, ['invented-source-1']);
    const result = { status: 'complete', inventedRecorderReceipt: 'exact synthetic receipt' };
    const output = { type: 'function_call_output', call_id: call.call_id, output: JSON.stringify(result) };
    const next = continuation ? { ...body, previous_response_id: first.response.id, input: [output] } : { ...body, input: [...body.input, ...first.response.output, output] };
    assert.deepEqual(responseMessages(next, f.provider.requests)[1], { role: 'user', content: input.event.prompt });
    const second = await f.post(next); assert.equal(second.response.output.length, 1);
    assert.notEqual(first.response.id, second.response.id); assert.notEqual(first.response.output[0].id, second.response.output[0].id);
    assert.deepEqual(f.records.find(r => r.kind === 'worker-complete-result').result, result); assert.deepEqual(f.failures, []);
  }
});
test('selected source seed and reflector ancestry stay distinct from metadata markers', async t => {
  for (const stage of ['observer', 'reflector']) {
    const input = workerInput(workerCandidate(stage, false)); const f = await fixture(t, [input]);
    const body = workerBody(input); body.metadata = { marker }; body.tools[0].description = marker;
    const result = await f.post(body); const proposal = JSON.parse(result.response.output[1].arguments);
    assert.equal(proposal.records.length, stage === 'observer' ? 0 : 1);
    if (stage === 'reflector') assert.deepEqual(proposal.records[0].supportingObservationIds, ['invented-obs-1']);
  }
});
test('actor recall uses exact public prompt, requested ID and actual output, not tools or metadata', async t => {
  const prompt = 'OM_ALPHA_OWN id=invented-root-1';
  const f = await fixture(t, [{ kind: 'llm_input', context: { agentId: 'main' }, event: { prompt } }], 'own');
  const body = { model: 'synthetic-source', stream: true, input: [message(prompt)], tools: [tool('om_recall')] };
  const first = await f.post(body), call = first.response.output[1]; assert.deepEqual(JSON.parse(call.arguments), { id: 'invented-root-1' });
  const actual = { status: 'ok', rootId: 'invented-root-1', nodes: [{ rawJson: '{"content":"invented exact \\u00e9"}' }] };
  await f.post({ ...body, previous_response_id: first.response.id, input: [{ type: 'function_call_output', call_id: call.call_id, output: JSON.stringify(actual) }] });
  assert.deepEqual(f.records.find(r => r.kind === 'actor-result').result, actual);
  const bad = await fixture(t, [{ kind: 'llm_input', context: { agentId: 'main' }, event: { prompt } }], 'own');
  assert.equal((await bad.post({ ...body, input: [message('not public prompt')], metadata: { prompt } })).status, 400);
});
test('unexpected endpoints, nested tools, missing prior state and wrong results refuse', async t => {
  const input = workerInput(workerCandidate());
  for (const mode of ['endpoint', 'nested', 'missing', 'prompt', 'wrong-id', 'wrong-call', 'duplicate', 'incomplete']) {
    const f = await fixture(t, [input]); const body = workerBody(input);
    if (mode === 'endpoint') { assert.equal((await f.post(body, '/v1/chat/completions')).status, 400); continue; }
    if (mode === 'nested') body.tools = [{ type: 'function', function: { name: 'record_observations', parameters: {} } }];
    if (mode === 'missing') body.previous_response_id = 'resp_unavailable';
    if (mode === 'prompt') { body.input = [message('wrong')]; body.metadata = { prompt: input.event.prompt }; }
    if (['nested', 'missing', 'prompt'].includes(mode)) { assert.equal((await f.post(body)).status, 400); continue; }
    const first = await f.post(body), call = first.response.output[1];
    const output = { type: 'function_call_output', call_id: mode === 'wrong-id' ? 'call_wrong' : call.call_id, output: mode === 'incomplete' ? '{"status":"incomplete"}' : '{"status":"complete"}' };
    const replay = structuredClone(first.response.output); if (mode === 'wrong-call') replay[1].arguments = '{}';
    const next = { ...body, input: [...body.input, ...replay, output, ...(mode === 'duplicate' ? [output] : [])] };
    assert.equal((await f.post(next)).status, 400); assert.ok(f.failures.length);
    assert.equal(f.records.some(r => r.kind === 'worker-complete-result'), false);
  }
});
test('exact bounded prior-response chain refuses ambiguous, cyclic or cross-model evidence', () => {
  const body = { model: 'synthetic-source', input: [message('invented')] };
  const prior = { body, response: { id: 'resp_prior', status: 'completed', output: [] } };
  const next = { model: body.model, input: [], previous_response_id: prior.response.id };
  assert.deepEqual(responsesInput(next, [prior]), body.input);
  assert.throws(() => responsesInput(next, [prior, prior]), /exact_prior_response_required/);
  assert.throws(() => responsesInput({ ...next, model: 'other' }, [prior]), /same_model_response_chain/);
  assert.throws(() => responsesInput(next, [{ ...prior, body: next }]), /acyclic_response_chain/);
  assert.throws(() => responsesInput({ ...body, input: Array(129).fill(message('x')) }), /bounded_responses_input/);
});
