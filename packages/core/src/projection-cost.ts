import { createHash } from "node:crypto";
import { id, plainData, text } from "./admission-wire.ts";
import { array, invalid } from "./recording-wire.ts";
import { coreSource, source } from "./projection-store-wire.ts";
import type { ProjectionSourceBinding } from "./projection-store-wire.ts";
import { coreScope, scope as captureScope } from "./runtime-store-wire.ts";
import type { RuntimeScope } from "./runtime-store-wire.ts";
import { failure, fit, limit, ownCode } from "./memory-view.ts";
import type { MemoryViewFailure } from "./memory-view.ts";

export type ProjectionTextBlock = { readonly kind: "text"; readonly text: string };
export type ProjectionAssistantBlock = ProjectionTextBlock | { readonly kind: "tool_call"; readonly name: string; readonly argumentsJson: string };
export type ProjectionContentMessage = { readonly role: "user"; readonly content: readonly ProjectionTextBlock[] }
  | { readonly role: "assistant"; readonly content: readonly ProjectionAssistantBlock[] }
  | { readonly role: "tool_result"; readonly name: string; readonly content: readonly ProjectionTextBlock[] };
export interface ProjectionCostSelection { readonly source: ProjectionSourceBinding; readonly carrierText: string }
export type ProjectionCostBaseline = { readonly kind: "raw"; readonly reason: "absent" | "known_unusable" }
  | { readonly kind: "reusable"; readonly scope: RuntimeScope; readonly selection: ProjectionCostSelection };
/** Explicit understood content, not a native-message normalizer or source/policy grant. */
export interface ProjectionCostInput {
  readonly scope: RuntimeScope; readonly next: ProjectionCostSelection;
  readonly baseline: ProjectionCostBaseline; readonly originals: readonly ProjectionContentMessage[];
}
export interface ProjectionCostSide { readonly encodedBytes: number; readonly estimatedTokens: number }
export interface ProjectionCostComparison {
  readonly formatVersion: "om-projection-cost-jsonl-v1"; readonly estimatorVersion: "utf8-ceil-div4-v1";
  readonly baselineKind: "raw_absent" | "raw_known_unusable" | "reusable";
  readonly previousSelectedTurnCount: number; readonly previousSelectedMessageCount: number;
  readonly nextSelectedTurnCount: number; readonly nextSelectedMessageCount: number; readonly newlyCoveredMessageCount: number;
  readonly changedIdentity: boolean | null; readonly before: ProjectionCostSide; readonly after: ProjectionCostSide;
  readonly decision: "reduced" | "no_progress";
}
export type CompareProjectionCostResult = { readonly wireVersion: 1; readonly status: "projection_compared";
  /** Per-call transport correlation only, not a durable receipt or provider-input proof. */
  readonly requestSha256: string; readonly result: ProjectionCostComparison } | MemoryViewFailure;
const CORE = 8 * 1024 * 1024, WIRE = 12 * 1024 * 1024;
const CODES = ["INVALID_REQUEST", "INCOMPATIBLE_WIRE", "CANNOT_FIT", "NATIVE_FAILURE"] as const;
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);
const bytes = (v: unknown) => Buffer.byteLength(JSON.stringify(v));
function coreSelection(s: ProjectionCostSelection) { return { source: coreSource(s.source), carrier_text: s.carrierText }; }
function coreMessage(m: ProjectionContentMessage) {
  const content = m.content.map(b => b.kind === "text" ? b : { kind: b.kind, name: b.name, arguments_json: b.argumentsJson });
  return m.role === "tool_result" ? { role: m.role, name: m.name, content } : { role: m.role, content };
}
function capture(input: unknown) {
  const r = plainData(input, ["scope", "next", "baseline", "originals"]);
  const scope = Object.freeze(captureScope(r.scope));
  // Lower-bound charge before serialization/copying of large content. The exact
  // canonical core envelope is bounded below, including already-covered originals.
  let used = 0;
  const string = (v: unknown): string => {
    if (typeof v === "string") { fit(v.length); fit(Buffer.byteLength(v)); }
    const s = text(v, CORE, false); used += Buffer.byteLength(s); fit(used); return s;
  };
  const name = (v: unknown): string => { const n = id(v); used += Buffer.byteLength(n); fit(used); return n; };
  const selection = (v: unknown): ProjectionCostSelection => {
    const s = plainData(v, ["source", "carrierText"]), carrierText = string(s.carrierText);
    if (!carrierText.length) invalid();
    return Object.freeze({ source: source(s.source), carrierText });
  };
  const next = selection(r.next), b = plainData(r.baseline, ["kind", "reason", "scope", "selection"], ["reason", "scope", "selection"]);
  let baseline: ProjectionCostBaseline;
  if (b.kind === "raw") {
    plainData(r.baseline, ["kind", "reason"]);
    if (b.reason !== "absent" && b.reason !== "known_unusable") invalid();
    baseline = Object.freeze({ kind: b.kind, reason: b.reason });
  } else {
    plainData(r.baseline, ["kind", "scope", "selection"]);
    if (b.kind !== "reusable") invalid();
    baseline = Object.freeze({ kind: b.kind, scope: Object.freeze(captureScope(b.scope)), selection: selection(b.selection) });
    const previous = baseline.selection.source, n = next.source;
    if (!same(scope, baseline.scope) || previous.readerProfile !== n.readerProfile || previous.readerStart !== n.readerStart
      || !same(previous.expectedOwner, n.expectedOwner) || previous.selectedTurnCount > n.selectedTurnCount
      || !same(previous.turns.slice(0, previous.selectedTurnCount), n.turns.slice(0, previous.selectedTurnCount))) invalid();
  }
  const supplied = array(r.originals, 128);
  if (supplied.length !== next.source.selectedPrefixMessageCount) invalid();
  const originals = Object.freeze(supplied.map((v): ProjectionContentMessage => {
    const m = plainData(v, ["role", "name", "content"], ["name"]);
    if (m.role !== "user" && m.role !== "assistant" && m.role !== "tool_result") invalid();
    plainData(v, m.role === "tool_result" ? ["role", "name", "content"] : ["role", "content"]);
    const content = Object.freeze(array(m.content, 128).map((v): ProjectionAssistantBlock => {
      const b = plainData(v, ["kind", "text", "name", "argumentsJson"], ["text", "name", "argumentsJson"]);
      if (b.kind === "text") { plainData(v, ["kind", "text"]); return Object.freeze({ kind: b.kind, text: string(b.text) }); }
      if (b.kind !== "tool_call" || m.role !== "assistant") invalid();
      plainData(v, ["kind", "name", "argumentsJson"]);
      return Object.freeze({ kind: b.kind, name: name(b.name), argumentsJson: string(b.argumentsJson) });
    }));
    if (m.role === "assistant") return Object.freeze({ role: m.role, content });
    const texts = content as readonly ProjectionTextBlock[];
    return m.role === "tool_result" ? Object.freeze({ role: m.role, name: name(m.name), content: texts }) : Object.freeze({ role: m.role, content: texts });
  }));
  const coreBaseline = baseline.kind === "raw" ? baseline : { kind: baseline.kind, scope: coreScope(baseline.scope), selection: coreSelection(baseline.selection) };
  fit(bytes({ scope: coreScope(scope), next: coreSelection(next), baseline: coreBaseline, originals: originals.map(coreMessage) }));
  const previous = baseline.kind === "reusable" ? baseline.selection.source : null;
  const expected = Object.freeze({ baselineKind: baseline.kind === "raw" ? (baseline.reason === "absent" ? "raw_absent" : "raw_known_unusable") : "reusable",
    previousSelectedTurnCount: previous?.selectedTurnCount ?? 0, previousSelectedMessageCount: previous?.selectedPrefixMessageCount ?? 0,
    nextSelectedTurnCount: next.source.selectedTurnCount, nextSelectedMessageCount: next.source.selectedPrefixMessageCount,
    newlyCoveredMessageCount: next.source.selectedPrefixMessageCount - (previous?.selectedPrefixMessageCount ?? 0),
    changedIdentity: baseline.kind === "raw" ? null : previous!.selectedTurnCount !== next.source.selectedTurnCount || baseline.selection.carrierText !== next.carrierText });
  const json = JSON.stringify({ wireVersion: 1, operation: "compare_projection_cost", scope, next, baseline, originals });
  fit(Buffer.byteLength(json), WIRE);
  const requestSha256 = createHash("sha256").update("om-projection-cost-request-v1\0").update(json).digest("hex");
  return { json, requestSha256, expected };
}
function side(value: unknown): ProjectionCostSide {
  const s = plainData(value, ["encodedBytes", "estimatedTokens"]), encodedBytes = limit(s.encodedBytes, CORE), estimatedTokens = limit(s.estimatedTokens, CORE / 4);
  if (encodedBytes === 0 || estimatedTokens !== Math.ceil(encodedBytes / 4)) invalid();
  return Object.freeze({ encodedBytes, estimatedTokens });
}
function result(value: unknown, c: ReturnType<typeof capture>): ProjectionCostComparison {
  const r = plainData(value, ["formatVersion", "estimatorVersion", ...Object.keys(c.expected), "before", "after", "decision"]);
  if (r.formatVersion !== "om-projection-cost-jsonl-v1" || r.estimatorVersion !== "utf8-ceil-div4-v1") invalid();
  for (const [k, v] of Object.entries(c.expected)) if (r[k] !== v) invalid();
  const before = side(r.before), after = side(r.after), decision = c.expected.changedIdentity !== false && after.estimatedTokens < before.estimatedTokens ? "reduced" : "no_progress";
  if (r.decision !== decision || (c.expected.changedIdentity === false && !same(before, after))) invalid();
  return Object.freeze({ formatVersion: r.formatVersion, estimatorVersion: r.estimatorVersion, ...c.expected, before, after, decision }) as ProjectionCostComparison;
}
/** Pure computation via Rust exactly once. No policy, source reads, store access,
 * projection activation/save/exposure, raw removal or whole-context fit authority. */
export async function compareProjectionCost(native: (json: string) => unknown, input: ProjectionCostInput): Promise<CompareProjectionCostResult> {
  let captured: ReturnType<typeof capture>;
  try { captured = capture(input); } catch (e) { return failure(ownCode(e, "INVALID_REQUEST")); }
  let reply: unknown;
  try { reply = await native(captured.json); } catch (e) { return failure(ownCode(e, "NATIVE_FAILURE")); }
  try {
    const parsed: unknown = JSON.parse(text(reply, WIRE)), r = plainData(parsed, ["wireVersion", "status", "requestSha256", "result", "code"], ["requestSha256", "result", "code"]);
    if (r.wireVersion !== 1) invalid();
    if (r.status === "error") { plainData(parsed, ["wireVersion", "status", "code"]); if (!CODES.includes(r.code as typeof CODES[number])) invalid(); return failure(r.code as typeof CODES[number]); }
    plainData(parsed, ["wireVersion", "status", "requestSha256", "result"]);
    if (r.status !== "projection_compared" || r.requestSha256 !== captured.requestSha256) invalid();
    return Object.freeze({ wireVersion: 1, status: "projection_compared", requestSha256: captured.requestSha256, result: result(r.result, captured) });
  } catch { return failure("INVALID_REPLY"); }
}
