// Bounded canned Responses wire reads. Native AgentMessages are not wire items.
import assert from 'node:assert/strict';
export function responsesInput(wire, requests = [], seen = new Set()) {
  assert.ok(wire && typeof wire === 'object');
  assert.equal(wire.messages, undefined, 'responses_not_chat_messages');
  assert.ok(wire.instructions === undefined || typeof wire.instructions === 'string');
  assert.ok(Array.isArray(wire.input) && wire.input.length <= 128, 'bounded_responses_input');
  let input = wire.input;
  if (wire.previous_response_id !== undefined) {
    assert.ok(typeof wire.previous_response_id === 'string' && requests.length <= 64);
    assert.ok(!seen.has(wire.previous_response_id), 'acyclic_response_chain');
    seen.add(wire.previous_response_id);
    const matches = requests.filter(r => r.response?.id === wire.previous_response_id);
    assert.equal(matches.length, 1, 'exact_prior_response_required');
    const prior = matches[0];
    assert.equal(prior.body.model, wire.model, 'same_model_response_chain');
    assert.equal(prior.response.status, 'completed');
    assert.ok(Array.isArray(prior.response.output));
    input = [...responsesInput(prior.body, requests, seen), ...prior.response.output, ...input];
  }
  assert.ok(input.length <= 128 && Buffer.byteLength(JSON.stringify(input)) <= 1048576, 'bounded_resolved_input');
  return input;
}
export function responseMessages(wire, requests = []) {
  const messages = responsesInput(wire, requests).flatMap(item => {
    assert.ok(item && typeof item === 'object');
    // Calls, outputs and reasoning signatures are never message prose.
    if (item.type !== undefined && item.type !== 'message') return [];
    assert.ok(['user', 'assistant', 'system', 'developer'].includes(item.role), 'responses_message_role');
    let text;
    if (typeof item.content === 'string') text = item.content;
    else {
      assert.ok(Array.isArray(item.content) && item.content.length <= 128);
      text = item.content.map(part => {
        assert.ok(part && part.type === (item.role === 'assistant' ? 'output_text' : 'input_text'), 'responses_text_part');
        assert.equal(typeof part.text, 'string');
        return part.text;
      }).join('');
    }
    return [{ role: item.role, content: text }];
  });
  if (wire.instructions !== undefined) messages.unshift({ role: 'system', content: wire.instructions });
  return messages;
}
export function responseTools(wire) {
  const tools = wire.tools ?? [];
  assert.ok(Array.isArray(tools) && tools.length <= 128);
  for (const tool of tools) {
    assert.equal(tool.type, 'function'); assert.equal(typeof tool.name, 'string');
    assert.equal(tool.function, undefined, 'flat_responses_function');
    assert.ok(tool.parameters && typeof tool.parameters === 'object' && !Array.isArray(tool.parameters));
  }
  assert.equal(new Set(tools.map(t => t.name)).size, tools.length);
  return tools;
}
export function responseToolResult(input, expected) {
  const matches = input.filter(i => i.type === 'function_call_output' && i.call_id === expected.call_id);
  assert.equal(matches.length, 1, 'exact_function_call_output');
  const calls = input.filter(i => i.type === 'function_call' && i.call_id === expected.call_id);
  assert.equal(calls.length, 1, 'exact_function_call_replay');
  assert.equal(calls[0].name, expected.name); assert.equal(calls[0].arguments, expected.arguments);
  assert.equal(typeof matches[0].output, 'string');
  return JSON.parse(matches[0].output);
}
