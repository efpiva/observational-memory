import { plainData, text } from "@efpiva/observational-memory/admission-wire";
import { array } from "@efpiva/observational-memory/recording-wire";
import { inputFields, schemaCopy } from "./worker-input.ts";
const invalid = (): never => { throw new Error("OM_UNSUPPORTED_INPUT"); };
/** Pinned Responses IDs are preserved, never normalized or repaired. */
export function responsesToolId(raw: string): string {
  const match = /^call_[A-Za-z0-9_-]{1,59}(?:\|fc_[A-Za-z0-9_-]{1,61})?$/.exec(raw);
  if (!match || match[0] !== raw) invalid();
  return raw.split("|")[0];
}
export function responsesDiagnostic(value: unknown, stopReason: "stop" | "toolUse", endTurn: unknown) {
  const diagnostics = array(value, 1); if (diagnostics.length !== 1) invalid();
  const d = plainData(diagnostics[0], ["type", "timestamp", "details"]);
  const details = plainData(d.details, ["eventType", "stopReason", "endTurn"]);
  if (d.type !== "openai_responses_terminal" || typeof d.timestamp !== "number" || !Number.isFinite(d.timestamp)
    || details.eventType !== "response.completed" || details.stopReason !== stopReason
    || (details.endTurn !== "absent" && typeof details.endTurn !== "boolean")
    || (details.endTurn === "absent" ? endTurn !== undefined : endTurn !== details.endTurn)) invalid();
  return { type: d.type, timestamp: d.timestamp, details: { ...details } };
}
/** Keep opaque signatures verbatim. Parsed metadata validates, it grants no authority. */
export function responsesContent(value: unknown, maxBytes: number) {
  return array(value, 128).map(v => {
    const kind = inputFields(v, ["type"]).type;
    if (kind === "text") {
      const b = plainData(v, ["type", "text", "textSignature"], ["textSignature"]);
      const body = text(b.text, maxBytes, false);
      if (b.textSignature === undefined) return { type: "text" as const, text: body };
      const signature = text(b.textSignature, maxBytes);
      const parsed = plainData(JSON.parse(signature), ["v", "id", "phase", "sources"], ["phase", "sources"]);
      if (parsed.v !== 1) invalid(); text(parsed.id, maxBytes);
      if (parsed.phase !== undefined && (typeof parsed.phase !== "string" || !["commentary", "final_answer"].includes(parsed.phase))) invalid();
      if (parsed.sources !== undefined && !body.endsWith(text(parsed.sources, maxBytes, false))) invalid();
      return { type: "text" as const, text: body, textSignature: signature };
    }
    if (kind === "thinking") {
      const b = plainData(v, ["type", "thinking", "thinkingSignature", "openclawReasoningReplay", "redacted"], ["thinkingSignature", "openclawReasoningReplay", "redacted"]);
      if (b.redacted !== undefined && b.redacted !== false) invalid();
      const thinking = text(b.thinking, maxBytes, false);
      const signature = b.thinkingSignature === undefined ? undefined : text(b.thinkingSignature, maxBytes, false);
      let replay: Record<string, unknown> | undefined;
      if (b.openclawReasoningReplay !== undefined) {
        const r = plainData(b.openclawReasoningReplay, ["v", "source", "provider", "api", "model", "baseUrlHash", "sessionHash", "authProfileHash"], ["baseUrlHash", "sessionHash", "authProfileHash"]);
        if (r.v !== 1 || r.source !== "openai-responses" || signature === undefined) invalid();
        for (const k of ["provider", "api", "model"]) text(r[k], 1024);
        for (const k of ["baseUrlHash", "sessionHash", "authProfileHash"]) if (r[k] !== undefined) text(r[k], 1024, false);
        replay = { ...r };
      }
      return { type: "thinking" as const, thinking, ...(signature !== undefined ? { thinkingSignature: signature } : {}),
        ...(replay ? { openclawReasoningReplay: replay } : {}), ...(b.redacted !== undefined ? { redacted: b.redacted } : {}) };
    }
    if (kind !== "toolCall") return invalid();
    const b = plainData(v, ["type", "id", "name", "arguments"]);
    const id = text(b.id, 1024); responsesToolId(id);
    return { type: "toolCall" as const, id, name: text(b.name, 128), arguments: schemaCopy(b.arguments, { bytes: maxBytes, nodes: 16384 }) };
  });
}
