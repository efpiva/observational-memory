import { inputFields, inputHash, canonical, schemaCopy } from "./worker-input.ts";
import type { PreparedObservation, PreparedInputReceipt } from "./worker-input.ts";
import { plainData, text } from "@efpiva/observational-memory/admission-wire";
import { array } from "@efpiva/observational-memory/recording-wire";
import { prepareStageArguments } from "./workers-schema.ts";
import type { StageTool } from "@efpiva/observational-memory/stage-candidate";

const invalid = (): never => { throw new Error("OM_UNSUPPORTED_INPUT"); };
const integer = (v: unknown): number => typeof v === "number" && Number.isSafeInteger(v) && v >= 0 ? v : invalid();
const available = (v: unknown) => { if (inputFields(v, ["state"]).state !== "available") invalid(); };
const copy = (v: unknown, bytes: number) => schemaCopy(v, { bytes, nodes: 16384 });
export const MAINTENANCE_INPUT_LIMITS = Object.freeze({ maxTokens: 1024, assistantBytes: 128 * 1024,
  retainedAssistantBytes: 64 * 1024, resultBytes: 16 * 1024, resultsBytes: 64 * 1024, localBytes: 768 * 1024,
  // Engineering framing allowance per message/call, not an exact HTTP/tokenizer measurement.
  framingTokens: 256, finalReserve: 1024, nextOutputReserve: 1024 });
/** Source pin e13cf15 normalization-core/cjk-chars.ts and agents/tool-result-limits.ts.
 * Only the two additive floors used by native direct delivery are implemented. */
const ranges = [
  [[0xb7,0xb7],[0x3000,0x319f],[0x4e00,0x9fa5],[0xac00,0xd7af],[0xff01,0xff60]],
  [[0x1100,0x11ff],[0x2e80,0x2fff],[0x31a0,0x4dff],[0x9fa6,0x9fff],[0xa000,0xa4ff],[0xa700,0xa707],[0xa960,0xa97f],[0xd7b0,0xd7ff],[0xf900,0xfaff]],
  [[0x2c7,0x2c7],[0x2c9,0x2cb],[0x2d9,0x2d9],[0x2ea,0x2eb],[0x305,0x305],[0x323,0x323],[0xfe10,0xfe4f],[0xff61,0xffdc],[0xffe0,0xffe6]],
  [[0x1d360,0x1d371]], [[0x16fe0,0x16fff],[0x1aff0,0x1afff],[0x1b000,0x1b16f],[0x1f200,0x1f2ff],[0x20000,0x2fa1f],[0x30000,0x3347f]],
];
export function nativeWeightedChars(value: string, floor: 1 | 2 = 1): number {
  let result = value.length * floor;
  for (const point of value) {
    const cp = point.codePointAt(0)!;
    const bucket = ranges.findIndex(rs => rs.some(([start,end]) => cp >= start && cp <= end));
    if (bucket >= 0) result += [4,12,8,12,16][bucket] - point.length * floor;
  }
  return result;
}
export function nativeResultLimits(context: number) {
  if (!Number.isSafeInteger(context) || context <= 0) invalid();
  const live = Math.min(Math.floor(context * 0.3) * 4, context < 100000 ? 16000 : context < 200000 ? 32000 : 64000);
  return { live, raw: Math.max(1024, context), history: Math.min(context * 4 * 0.5, 4 * live) };
}
export function projectedToolId(raw: string): string {
  // Native/Kimi/OpenAI preservation variants are outside this selected profile.
  if (/^(?:functions\.|toolu_|call_)/.test(raw)) invalid();
  const id = raw.replace(/[^a-zA-Z0-9]/g, "").slice(0,40);
  if (!id) invalid(); return id;
}
type Call = { ordinal: number; block: number; rawId: string; projectedId: string; name: string; args: string;
  invalidArgs: boolean; issued: boolean; delivered?: string; observed: boolean };
type Usage = { input: number; output: number; cacheRead: number; cacheWrite: number; total: number };
function usage(value: unknown, context: number): Usage {
  const u = inputFields(value, ["input","output","cacheRead","cacheWrite","totalTokens","usageReport","contextUsage"]);
  available(u.usageReport); const c = inputFields(u.contextUsage, ["state","promptTokens","totalTokens"]); available(c);
  const input = integer(u.input), output = integer(u.output), cacheRead = integer(u.cacheRead), cacheWrite = integer(u.cacheWrite);
  const total = integer(u.totalTokens), prompt = integer(c.promptTokens);
  if (prompt !== input + cacheRead + cacheWrite || total !== prompt + output || integer(c.totalTokens) !== total
    || total > context || output > MAINTENANCE_INPUT_LIMITS.maxTokens) invalid();
  return { input, output, cacheRead, cacheWrite, total };
}
export type MaintenanceAccountingReceipt = ReturnType<ReturnType<typeof createMaintenanceInputLedger>["finish"]>;
/** Invocation-local, retrospective acceptance. No host message mutation or persistence. */
export function createMaintenanceInputLedger(input: { body: string; tools: readonly StageTool[]; maxTurns: number }) {
  const L = MAINTENANCE_INPUT_LIMITS;
  let initial: PreparedObservation | undefined, userPrompt: string | undefined;
  let context = 0, provider = "", model = "", active: string | undefined, ended = 0, assistants = 0;
  let localBytes = 0, retainedBytes = 0, resultBytes = 0, resultWeight = 0, cumulativeWeight = 0, frames = 0;
  let initialBytes = 0, initialWeight = 0, lastWasTool = true;
  const calls: Call[] = [], callIds = new Set<string>(), rawIds = new Set<string>(), projectedIds = new Set<string>();
  const observations: { kind: string; bytes: number; digest: string }[] = [], usages: Usage[] = [];
  function charge(kind: string, representation: string) {
    const bytes = Buffer.byteLength(representation);
    if (localBytes + bytes > L.localBytes) invalid();
    localBytes += bytes; observations.push({ kind, bytes, digest: inputHash(representation) });
    if (observations.length > 8192) invalid();
  }
  function estimate(weight = cumulativeWeight, extraFrames = 0) {
    return Math.ceil(weight / 4) + (frames + extraFrames) * L.framingTokens + L.finalReserve + L.nextOutputReserve;
  }
  function fit() { if (context && estimate() > context) invalid(); }
  function find(rawId: string, name: string): Call {
    const c = calls.find(c => c.rawId === rawId);
    if (!c || c.name !== name) return invalid(); return c;
  }
  function resultFits(value: string) {
    if (!context || !initial) return false;
    const bytes = Buffer.byteLength(value), weight = nativeWeightedChars(value), caps = nativeResultLimits(context);
    return bytes <= L.resultBytes && resultBytes + bytes <= L.resultsBytes && localBytes + bytes * 2 + 1024 <= L.localBytes
      && weight <= caps.live && nativeWeightedChars(value,2) <= caps.raw && resultWeight + weight <= caps.history
      && estimate(cumulativeWeight + weight, 1) <= context;
  }
  function reserve(c: Call, value: string) {
    if (c.delivered !== undefined || !resultFits(value)) invalid();
    // No refund if a subsequent protection check refuses.
    charge("tool-return", value); resultBytes += Buffer.byteLength(value); resultWeight += nativeWeightedChars(value);
    cumulativeWeight += nativeWeightedChars(value); frames++; c.delivered = inputHash(value); fit();
  }
  return Object.freeze({
    initial(event: unknown, observed: PreparedObservation) {
      if (initial) { if (initial.observationHash !== observed.observationHash) invalid(); return; }
      const e = inputFields(event, ["systemPrompt","prompt","historyMessages"]);
      const system = text(e.systemPrompt,512*1024), prompt = text(e.prompt,2*1024*1024+128);
      const representation = JSON.stringify({ system, prompt, history: copy(e.historyMessages,4096), tools: input.tools });
      charge("initial",representation); initialBytes = Buffer.byteLength(representation); initialWeight = nativeWeightedChars(representation);
      cumulativeWeight += initialWeight; frames++; initial = observed;
      if (context && (observed.provider !== provider || observed.model !== model)) invalid(); fit();
    },
    model(event: unknown, end: boolean) {
      const e = inputFields(event, ["callId","provider","model","api","contextTokenBudget","outcome"]);
      if (!initial || !userPrompt || e.api !== "openai-completions" || e.provider !== initial.provider || e.model !== initial.model) invalid();
      const budget = integer(e.contextTokenBudget); if (!budget || (context && budget !== context)) invalid();
      const id = text(e.callId,256);
      if (!context) { context = budget; provider = e.provider; model = e.model; }
      if (end) {
        if (active !== id || e.outcome !== "completed") invalid(); active = undefined; ended++;
      } else {
        if (active || ended !== assistants || callIds.has(id) || callIds.size >= input.maxTurns || calls.some(c => !c.observed)) invalid();
        callIds.add(id); active = id; frames++;
      }
      fit(); charge(end ? "model-end" : "model-start", JSON.stringify({ id, provider, model, api: e.api, budget }));
    },
    message(event: unknown) {
      const message = inputFields(event,["message"]).message;
      const m = inputFields(message,["role","content","api","provider","model","usage","stopReason","diagnostics","toolCallId","toolName","isError"]);
      if (m.role === "user") {
        if (userPrompt !== undefined || assistants || callIds.size) invalid();
        const blocks = array(m.content,1); if (blocks.length !== 1) invalid();
        const b = plainData(blocks[0],["type","text"]); if (b.type !== "text") invalid();
        const prompt = text(b.text,2*1024*1024+128);
        if (prompt !== input.body) invalid();
        userPrompt = prompt; charge("user-observation",JSON.stringify({ content: prompt })); return;
      }
      if (!initial || !context || !userPrompt) invalid();
      if (m.role === "assistant") {
        if (active || ended !== assistants + 1 || m.api !== "openai-completions" || m.provider !== provider || m.model !== model) invalid();
        if (m.diagnostics !== undefined && array(m.diagnostics,0).length) invalid();
        const blocks = array(m.content,128).map(v => {
          const b = inputFields(v,["type"]);
          if (b.type === "text") { const t = plainData(v,["type","text"]); return { type: "text", text: text(t.text,L.assistantBytes,false) }; }
          if (b.type !== "toolCall") return invalid();
          const t = plainData(v,["type","id","name","arguments"]);
          return { type: "toolCall", id: text(t.id,1024), name: text(t.name,128), arguments: copy(t.arguments,L.assistantBytes) };
        });
        const representation = JSON.stringify(blocks), bytes = Buffer.byteLength(representation);
        const observed = JSON.stringify({ content: blocks, usage: copy(m.usage,4096), stopReason: m.stopReason, api: m.api, provider, model });
        if (Buffer.byteLength(observed) > L.assistantBytes || retainedBytes + bytes > L.retainedAssistantBytes) invalid();
        const hasTools = blocks.some(b => b.type === "toolCall"); lastWasTool = hasTools;
        if (m.stopReason !== (hasTools ? "toolUse" : "stop")) invalid();
        usages.push(usage(m.usage,context)); assistants++; retainedBytes += bytes;
        charge("assistant",observed); cumulativeWeight += nativeWeightedChars(representation); frames++; fit();
        for (const [block,b] of blocks.entries()) if (b.type === "toolCall") {
          const rawId = b.id!, projectedId = projectedToolId(rawId), descriptor = input.tools.find(t => t.name === b.name);
          if (!descriptor || rawIds.has(rawId) || projectedIds.has(projectedId)) return invalid();
          rawIds.add(rawId); projectedIds.add(projectedId);
          let invalidArgs = false; try { prepareStageArguments(descriptor.inputSchema,b.arguments); } catch { invalidArgs = true; }
          const c: Call = { ordinal: assistants, block, rawId, projectedId, name: b.name!, args: canonical(b.arguments), invalidArgs, issued: false, observed: false };
          calls.push(c); if (calls.length > 4096) invalid();
          // Known native schema rejection text, reserved before formatter/return.
          if (invalidArgs) reserve(c,"invalid_tool_arguments");
        }
      } else if (m.role === "toolResult") {
        const id = text(m.toolCallId,1024), name = text(m.toolName,128);
        const c = calls.find(c => (c.rawId === id || c.projectedId === id) && c.name === name);
        if (!c || c.observed || c.delivered === undefined || (!c.invalidArgs && !c.issued)) return invalid();
        const blocks = array(m.content,1); if (blocks.length !== 1) invalid();
        const b = plainData(blocks[0],["type","text"]); if (b.type !== "text") invalid();
        const value = text(b.text,L.resultBytes,false);
        if (inputHash(value) !== c.delivered || (m.isError !== undefined && m.isError !== c.invalidArgs)) invalid();
        charge("tool-observation",JSON.stringify({ id, name, text: value })); c.observed = true;
      } else invalid();
    },
    claim(rawId: string, name: string, args: unknown) {
      const c = find(rawId,name);
      if (c.issued || c.invalidArgs || c.args !== canonical(args)) invalid(); c.issued = true;
    },
    deliver(rawId: string, name: string, value: string) { const c = find(rawId,name); if (!c.issued) invalid(); reserve(c,value); },
    fits: resultFits,
    finish(native: unknown, prepared: PreparedInputReceipt) {
      if (!initial || !context || active || !assistants || lastWasTool || ended !== assistants || callIds.size !== assistants || calls.some(c => !c.observed)) invalid();
      if (prepared.budget.contextTokenBudget !== context || integer(prepared.budget.estimatedPromptTokens) + L.finalReserve + L.nextOutputReserve + L.framingTokens > context) invalid();
      const a = inputFields(inputFields(inputFields(native,["meta"]).meta,["agentMeta"]).agentMeta,["usage","assistantTurns"]);
      if (a.assistantTurns !== assistants) invalid();
      const u = inputFields(a.usage,["usageReport","input","output","cacheRead","cacheWrite","total"]); available(u.usageReport);
      const totals: Usage = { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 };
      for (const usage of usages) for (const key of Object.keys(totals) as (keyof Usage)[]) totals[key] += usage[key];
      for (const key of Object.keys(totals) as (keyof Usage)[]) if (integer(u[key]) !== totals[key]) invalid();
      fit();
      return Object.freeze({ version: 1 as const, profile: "openclaw-2026.11.5-standard-http-strict40-v1" as const,
        correspondence: "retained-content-profile-assumption" as const, contextTokenBudget: context, calls: assistants, toolCalls: calls.length,
        initialBytes, initialWeightedChars: initialWeight, localBytes, retainedAssistantBytes: retainedBytes, toolResultBytes: resultBytes,
        toolResultWeightedChars: resultWeight, estimatedInputWithReserves: estimate(), framingTokensPerItem: L.framingTokens,
        nativeInitialEstimatedTokens: prepared.budget.estimatedPromptTokens, usage: Object.freeze(totals),
        observations: Object.freeze(observations.map(o => Object.freeze({ ...o }))),
        identitiesDigest: inputHash(JSON.stringify(calls.map(c => ({ ordinal: c.ordinal, block: c.block, rawId: c.rawId, projectedId: c.projectedId, name: c.name, argumentsDigest: inputHash(c.args), deliveryDigest: c.delivered })))) });
    },
  });
}
