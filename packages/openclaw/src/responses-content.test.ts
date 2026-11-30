import assert from "node:assert/strict";
import { test } from "node:test";
import { responsesContent, responsesDiagnostic, responsesToolId } from "./responses-content.ts";

test("exact Responses call and paired item IDs retain spelling and reject normalization-dependent identities", () => {
  for (const id of ["call_a", "call_a-b_1|fc_item-1", `call_${"a".repeat(59)}|fc_${"b".repeat(61)}`]) assert.equal(responsesToolId(id),id.split("|")[0]);
  for (const id of ["raw", "call_", "call_a|fc_", `call_${"a".repeat(60)}`, `call_a|fc_${"b".repeat(62)}`, "call_a|other", "call_a|fc_one|fc_two", "call_a.b", "call_a\n"]) assert.throws(() => responsesToolId(id));
});
test("bounded Responses signatures and encrypted replay metadata are preserved verbatim, including sources suffix", () => {
  const signature = '{ "v": 1, "id": "msg_one", "phase": "final_answer", "sources": "\\nsource" }';
  const blocks = [{ type: "text",text: "answer\nsource",textSignature: signature },
    { type: "thinking",thinking: "reason",thinkingSignature: '{"encrypted_content":"opaque"}',redacted: false,
      openclawReasoningReplay: { v: 1,source: "openai-responses",provider: "synthetic",api: "openai-responses",model: "model",sessionHash: "hash" } }];
  assert.deepEqual(responsesContent(blocks,32768),blocks);
  for (const textSignature of ["opaque", '{"v":2,"id":"msg_one"}', '{"v":1,"id":"msg_one","phase":"unknown"}', '{"v":1,"id":"msg_one","sources":"other"}', '{"v":1,"id":"msg_one","extra":true}']) {
    assert.throws(() => responsesContent([{ type: "text",text: "answer",textSignature }],32768));
  }
  for (const patch of [{ redacted: true }, { thinkingSignature: "x".repeat(32769) }, { openclawReasoningReplay: { v: 2,source: "openai-responses" } }]) {
    assert.throws(() => responsesContent([{ ...blocks[1],...patch }],32768));
  }
});
test("one successful bounded terminal diagnostic is distinct from worker completion; incomplete/unknown/conflicting diagnostics refuse", () => {
  const diagnostic = (stopReason: string, endTurn: unknown = "absent") => ({ type: "openai_responses_terminal",timestamp: 1,details: { eventType: "response.completed",stopReason,endTurn } });
  assert.deepEqual(responsesDiagnostic([diagnostic("toolUse")],"toolUse",undefined),diagnostic("toolUse"));
  assert.deepEqual(responsesDiagnostic([diagnostic("stop",true)],"stop",true),diagnostic("stop",true));
  for (const ds of [[],[diagnostic("stop"),diagnostic("stop")],[{ ...diagnostic("stop"),timestamp: Infinity }],[{ ...diagnostic("stop"),type: "unknown" }],
    [{ ...diagnostic("stop"),details: { ...diagnostic("stop").details,eventType: "response.incomplete" } }],
    [{ ...diagnostic("stop"),details: { ...diagnostic("stop").details,incompleteReason: "max_output_tokens" } }],[diagnostic("toolUse")],[diagnostic("stop","invalid")]]) {
    assert.throws(() => responsesDiagnostic(ds,"stop",undefined));
  }
  assert.throws(() => responsesDiagnostic([diagnostic("stop",true)],"stop",undefined));
});
