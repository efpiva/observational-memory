// Canned HTTP transport. All tools/ACKs/publication are executed by installed code.
import assert from 'node:assert/strict';
import http from 'node:http';
import { writeFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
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
  let count = 0;
  function respond(res, body, text, call) {
    const id = `alpha-${count}`, chunk = (delta, finish_reason = null) => ({ id, object: 'chat.completion.chunk', created: 1805750000, model: body.model, choices: [{ index: 0, delta, finish_reason }] });
    const frames = [chunk({ role: 'assistant', content: '' }), chunk({ content: text }), ...(call ? [chunk({ tool_calls: [{ index: 0, ...call }] })] : []), chunk({}, call ? 'tool_calls' : 'stop'), { id, object: 'chat.completion.chunk', created: 1805750000, model: body.model, choices: [], usage: { prompt_tokens: 100, completion_tokens: 40, total_tokens: 140 } }];
    res.writeHead(200, { 'content-type': 'text/event-stream', Connection: 'close' });
    res.end(frames.map(f => `data: ${JSON.stringify(f)}\n\n`).join('') + 'data: [DONE]\n\n');
  }
  async function handle(req, res) {
    assert.ok(++count <= 64, 'finite_http_bound'); const order = count;
    assert.equal(req.method, 'POST'); assert.equal(req.url, '/v1/chat/completions');
    const chunks = []; let size = 0;
    for await (const chunk of req) { size += chunk.length; assert.ok(size <= 1048576); chunks.push(chunk); }
    const raw = Buffer.concat(chunks), body = JSON.parse(raw);
    assert.equal(body.stream, true); assert.ok(body.messages.length <= 128);
    writeFileSync(`${root}/request-${order}.json`, raw, { mode: 0o600, flag: 'wx' });
    const row = { order, phase: phase(), body, sha256: createHash('sha256').update(raw).digest('hex') }; requests.push(row);
    record('http-request', { order, phase: phase(), model: body.model, sha256: row.sha256 });
    const call = (name, args, id = `alpha-tool-${order}`) => ({ id, type: 'function', function: { name, arguments: JSON.stringify(args) } });
    if (body.model === 'synthetic-http') {
      const inputs = rows().filter(r => r.kind === 'llm_input' && r.context.agentId === 'om-fixture-worker');
      const input = inputs.at(-1); assert.ok(input, 'public_worker_input_missing');
      const e = input.event, offset = e.prompt.indexOf('{'); assert.ok(offset >= 0 && offset <= 128);
      const candidate = JSON.parse(e.prompt.slice(offset));
      assert.equal(candidate.format, 'om-stage-input-v1'); assert.equal(candidate.classificationMode, 'not_configured');
      assert.ok(['observer','reflector'].includes(candidate.stage));
      // Match the exact public input prompt to the transported user text, not
      // a marker appearing somewhere in tools/system/serialized metadata.
      assert.ok(body.messages.some(m => m.role === 'user' && typeof m.content === 'string' && m.content.startsWith(e.prompt)));
      const key = e.runId; const turn = workers.get(key) ?? 0; assert.ok(turn < 2, 'worker_turn_bound'); workers.set(key, turn + 1);
      const names = candidate.stage === 'observer' ? ['validate_source_entry_ids','record_observations'] : ['validate_supporting_observation_ids','record_reflections'];
      assert.deepEqual(body.tools.map(t => t.function.name).sort(), [...names].sort());
      if (turn) {
        const tool = body.messages.filter(m => m.role === 'tool').at(-1); assert.ok(tool); assert.equal(JSON.parse(tool.content).status, 'complete');
        record('worker-complete-result', { runId: key, stage: candidate.stage, result: JSON.parse(tool.content) });
        return respond(res, body, 'Canned submission finished.');
      }
      const observer = candidate.stage === 'observer';
      const hasSeed = observer ? observerHasSeed(candidate) : candidate.observations.some(o => o.text === observation);
      const ids = observer ? candidate.sourceMetadata.map(s => s.sourceId) : candidate.observations.map(o => o.id);
      const proposal = { outcome: 'complete', records: hasSeed ? [{ text: observer ? observation : reflection, importance: 'high', proposedClassification: { state: 'not_configured' }, [observer ? 'sourceEntryIds' : 'supportingObservationIds']: ids }] : [] };
      record('worker-proposal', { runId: key, candidate, proposal });
      return respond(res, body, 'Submit canned bounded memory.', call(names[1], proposal));
    }
    assert.equal(body.model, 'synthetic-source');
    const current = phase();
    if (['own','reset','foreign','deleted'].includes(current)) {
      const turn = actors.get(current) ?? 0; assert.ok(turn < 2, 'actor_turn_bound'); actors.set(current, turn + 1);
      if (turn) {
        const tool = body.messages.filter(m => m.role === 'tool').at(-1); assert.ok(tool);
        record('actor-result', { phase: current, result: JSON.parse(tool.content) });
        return respond(res, body, 'Canned recall finished.');
      }
      const input = rows().filter(r => r.kind === 'llm_input' && r.context.agentId === 'main').at(-1); assert.ok(input);
      const match = new RegExp(`OM_ALPHA_${current.toUpperCase()} id=([^\\s]+)`).exec(input.event.prompt); assert.ok(match, 'current_public_actor_prompt');
      assert.ok(body.tools.some(t => t.function.name === 'om_recall'));
      return respond(res, body, 'Read exact authorized memory.', call('om_recall', { id: match[1] }));
    }
    return respond(res, body, `OM_ALPHA_ANSWER_${current.toUpperCase()}`);
  }
  const server = http.createServer((req, res) => {
    const closed = new Promise(resolve => res.once('close', resolve));
    const job = handle(req, res).catch(e => { fail(e); if (!res.headersSent) res.writeHead(400, { Connection: 'close' }); res.end(JSON.stringify({ error: { message: 'alpha_fixture_refused' } })); }).finally(() => closed).finally(() => pending.delete(job)); pending.add(job);
  });
  server.requestTimeout = 10000; server.headersTimeout = 10000;
  server.on('connection', s => { sockets.add(s); s.setTimeout(30000, () => s.destroy()); s.once('close', () => sockets.delete(s)); });
  return { server, requests, pending, sockets };
}
