// Canned HTTP transport. All tools/ACKs/publication are executed by installed code.
import assert from 'node:assert/strict';
import http from 'node:http';
import { writeFileSync } from 'node:fs';
import { createHash, randomUUID } from 'node:crypto';
import { responsesInput, responseMessages, responseTools, responseToolResult } from './responses-wire.mjs';
export const marker = 'OM_ALPHA_NONSENSITIVE_HARBOR';
export const observation = `${marker} observation.`;
export const reflection = `${marker} reflection.`;
// The public host trims submitted prompt whitespace. Keep exact source and
// processed-text removal assertions bound to the same canonical input.
export const seedPrompt = `${marker}\n${'Neutral synthetic harbor detail for this disposable test only. '.repeat(80)}`.trimEnd();
/** Only citable source text can justify the canned Observer record. */
export function observerHasSeed(candidate) {
  return (candidate.sourceFields?.sources ?? []).some(source => (source.fields ?? []).some(field => {
    const p = field.path;
    if (!Array.isArray(p) || !(p.length === 1 && p[0] === 'content'
      || p.length === 3 && p[0] === 'content' && Number.isSafeInteger(p[1]) && p[1] >= 0 && p[2] === 'text')) return false;
    try { const value = JSON.parse(field.valueJson); return typeof value === 'string' && value.includes(marker); }
    catch { return false; }
  }));
}
export function createProvider({ root, rows, record, phase, fail }) {
  const requests = [], workers = new Map(), actors = new Map(), pending = new Set(), sockets = new Set();
  const namespace = randomUUID().replaceAll('-', '');
  let count = 0;
  function respond(res, row, text, call) {
    const id = `resp_${namespace}_${row.order}`, messageId = `msg_${namespace}_${row.order}`;
    const part = { type: 'output_text', text, annotations: [], logprobs: [] };
    const message = { type: 'message', id: messageId, role: 'assistant', status: 'completed', phase: call ? 'commentary' : 'final_answer', content: [part] };
    const output = [message, ...(call ? [call] : [])];
    const response = { id, object: 'response', created_at: 1805750000, model: row.body.model, status: 'completed', error: null, incomplete_details: null, output, usage: { input_tokens: 100, input_tokens_details: { cached_tokens: 0 }, output_tokens: 40, output_tokens_details: { reasoning_tokens: 0 }, total_tokens: 140 } };
    const frames = [], frame = (type, fields) => frames.push({ type, sequence_number: frames.length, ...fields });
    frame('response.created', { response: { ...response, status: 'in_progress', output: [], usage: null } });
    frame('response.in_progress', { response: { ...response, status: 'in_progress', output: [], usage: null } });
    frame('response.output_item.added', { output_index: 0, item: { ...message, status: 'in_progress', content: [] } });
    frame('response.content_part.added', { output_index: 0, item_id: messageId, content_index: 0, part: { ...part, text: '' } });
    frame('response.output_text.delta', { output_index: 0, item_id: messageId, content_index: 0, delta: text, logprobs: [] });
    frame('response.output_text.done', { output_index: 0, item_id: messageId, content_index: 0, text, logprobs: [] });
    frame('response.content_part.done', { output_index: 0, item_id: messageId, content_index: 0, part });
    frame('response.output_item.done', { output_index: 0, item: message });
    if (call) {
      frame('response.output_item.added', { output_index: 1, item: { ...call, status: 'in_progress', arguments: '' } });
      frame('response.function_call_arguments.delta', { output_index: 1, item_id: call.id, delta: call.arguments });
      frame('response.function_call_arguments.done', { output_index: 1, item_id: call.id, name: call.name, arguments: call.arguments });
      frame('response.output_item.done', { output_index: 1, item: call });
    }
    frame('response.completed', { response });
    row.response = response;
    res.writeHead(200, { 'content-type': 'text/event-stream', Connection: 'close' });
    res.end(frames.map(f => `event: ${f.type}\ndata: ${JSON.stringify(f)}\n\n`).join(''));
  }
  async function handle(req, res) {
    assert.ok(++count <= 64, 'finite_http_bound'); const order = count;
    assert.equal(req.method, 'POST'); assert.equal(req.url, '/v1/responses');
    const chunks = []; let size = 0;
    for await (const chunk of req) { size += chunk.length; assert.ok(size <= 1048576); chunks.push(chunk); }
    const raw = Buffer.concat(chunks), body = JSON.parse(raw);
    assert.equal(body.stream, true);
    const inputItems = responsesInput(body, requests), messages = responseMessages(body, requests), tools = responseTools(body);
    writeFileSync(`${root}/request-${order}.json`, raw, { mode: 0o600, flag: 'wx' });
    const row = { order, phase: phase(), body, sha256: createHash('sha256').update(raw).digest('hex') }; requests.push(row);
    record('http-request', { order, phase: phase(), model: body.model, sha256: row.sha256 });
    const call = (name, args) => ({ id: `fc_${namespace}_${order}`, call_id: `call_${namespace}_${order}`, type: 'function_call', status: 'completed', name, arguments: JSON.stringify(args) });
    if (body.model === 'synthetic-http') {
      const inputs = rows().filter(r => r.kind === 'llm_input' && r.context.agentId === 'om-fixture-worker');
      const input = inputs.at(-1); assert.ok(input, 'public_worker_input_missing');
      const e = input.event, offset = e.prompt.indexOf('{'); assert.ok(offset >= 0 && offset <= 128);
      const candidate = JSON.parse(e.prompt.slice(offset));
      assert.equal(candidate.format, 'om-stage-input-v1'); assert.equal(candidate.classificationMode, 'not_configured');
      assert.ok(['observer','reflector'].includes(candidate.stage));
      // Match the exact public input prompt to the transported user text, not
      // a marker appearing somewhere in tools/system/serialized metadata.
      assert.ok(messages.some(m => m.role === 'user' && typeof m.content === 'string' && m.content.startsWith(e.prompt)));
      const key = e.runId; const previous = workers.get(key); const turn = previous ? 1 : 0;
      assert.ok(!previous?.complete, 'worker_turn_bound');
      const names = candidate.stage === 'observer' ? ['validate_source_entry_ids','record_observations'] : ['validate_supporting_observation_ids','record_reflections'];
      assert.deepEqual(tools.map(t => t.name).sort(), [...names].sort());
      if (turn) {
        const result = responseToolResult(inputItems, previous.call); assert.equal(result.status, 'complete');
        workers.set(key, { ...previous, complete: true });
        record('worker-complete-result', { runId: key, stage: candidate.stage, result });
        return respond(res, row, 'Canned submission finished.');
      }
      const observer = candidate.stage === 'observer';
      const hasSeed = observer ? observerHasSeed(candidate) : candidate.observations.some(o => o.text === observation);
      const ids = observer ? candidate.sourceMetadata.map(s => s.sourceId) : candidate.observations.map(o => o.id);
      const proposal = { outcome: 'complete', records: hasSeed ? [{ text: observer ? observation : reflection, importance: 'high', proposedClassification: { state: 'not_configured' }, [observer ? 'sourceEntryIds' : 'supportingObservationIds']: ids }] : [] };
      record('worker-proposal', { runId: key, candidate, proposal });
      const submission = call(names[1], proposal); workers.set(key, { call: submission, complete: false });
      return respond(res, row, 'Submit canned bounded memory.', submission);
    }
    assert.equal(body.model, 'synthetic-source');
    const current = phase();
    if (['own','reset','foreign','deleted'].includes(current)) {
      const previous = actors.get(current); const turn = previous ? 1 : 0; assert.ok(!previous?.complete, 'actor_turn_bound');
      if (turn) {
        const result = responseToolResult(inputItems, previous.call);
        actors.set(current, { ...previous, complete: true });
        record('actor-result', { phase: current, result });
        return respond(res, row, 'Canned recall finished.');
      }
      const input = rows().filter(r => r.kind === 'llm_input' && r.context.agentId === 'main').at(-1); assert.ok(input);
      const match = new RegExp(`OM_ALPHA_${current.toUpperCase()} id=([^\\s]+)`).exec(input.event.prompt); assert.ok(match, 'current_public_actor_prompt');
      assert.ok(messages.some(m => m.role === 'user' && m.content.startsWith(input.event.prompt)), 'exact_actor_prompt');
      assert.ok(tools.some(t => t.name === 'om_recall'));
      const recall = call('om_recall', { id: match[1] }); actors.set(current, { call: recall, complete: false });
      return respond(res, row, 'Read exact authorized memory.', recall);
    }
    return respond(res, row, `OM_ALPHA_ANSWER_${current.toUpperCase()}`);
  }
  const server = http.createServer((req, res) => {
    const closed = new Promise(resolve => res.once('close', resolve));
    const job = handle(req, res).catch(e => { fail(e); if (!res.headersSent) res.writeHead(400, { Connection: 'close' }); res.end(JSON.stringify({ error: { message: 'alpha_fixture_refused' } })); }).finally(() => closed).finally(() => pending.delete(job)); pending.add(job);
  });
  server.requestTimeout = 10000; server.headersTimeout = 10000;
  server.on('connection', s => { sockets.add(s); s.setTimeout(30000, () => s.destroy()); s.once('close', () => sockets.delete(s)); });
  return { server, requests, pending, sockets };
}
