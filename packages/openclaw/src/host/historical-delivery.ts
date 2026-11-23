import { plainData, text } from "@efpiva/observational-memory/admission-wire";
import type { JsonPath } from "@efpiva/observational-memory/source-json";

export const HISTORICAL_ASSISTANT_CONTAINERS = ["openclawStreamFallback", "openclawAsyncDelivery", "openclawDelivery"] as const;
/** Closed historical outer markers only. Raw paths preserve spelling and content
 * separately; attribution, display and delivery markers grant no authority. */
export function historicalOuterMetadata(message: Record<string, unknown>, role: "user" | "assistant" | "toolResult",
  base: JsonPath, objectPaths: JsonPath[], valuePaths: JsonPath[]): void {
  try {
    const string = (value: unknown, bytes: number, units = bytes, nonblank = true) => {
      const s = text(value, bytes, nonblank); if (s.length > units) throw new Error();
    };
    const object = (value: unknown, path: JsonPath, keys: readonly string[], optional: readonly string[] = []) => {
      const o = plainData(value, keys, optional); objectPaths.push(path); return o;
    };
    const leaf = (path: JsonPath, key: string) => valuePaths.push([...path, key]);
    if (Object.hasOwn(message, "provenance")) {
      if (role !== "user") throw new Error();
      const path = [...base, "provenance"], o = object(message.provenance, path, ["kind", "sourceTool"], ["sourceTool"]);
      if (!["external_user", "inter_session", "internal_system"].includes(o.kind as string)) throw new Error();
      leaf(path, "kind");
      if (Object.hasOwn(o, "sourceTool")) { string(o.sourceTool, 1024); leaf(path, "sourceTool"); }
    }
    for (const key of HISTORICAL_ASSISTANT_CONTAINERS) {
      if (!Object.hasOwn(message, key)) continue;
      if (role !== "assistant") throw new Error();
      const path = [...base, key];
      if (key === "openclawStreamFallback") {
        const o = object(message[key], path, ["source", "itemId", "replacementText"]);
        if (o.source !== "segment") throw new Error();
        string(o.itemId, 1024); string(o.replacementText, 2 * 1024 * 1024, 2 * 1024 * 1024, false);
        for (const k of ["source", "itemId", "replacementText"]) leaf(path, k);
      } else if (key === "openclawAsyncDelivery") {
        const o = object(message[key], path, ["itemId", "questions"]);
        string(o.itemId, 1024, 256); leaf(path, "itemId");
        if (!Array.isArray(o.questions) || o.questions.length < 1 || o.questions.length > 12) throw new Error();
        for (const [index, question] of o.questions.entries()) {
          const p = [...path, "questions", index], q = object(question, p, ["title", "options"], ["options"]);
          string(q.title, 16384, 4096); leaf(p, "title");
          if (Object.hasOwn(q, "options")) {
            if (!Array.isArray(q.options) || q.options.length < 1 || q.options.length > 4) throw new Error();
            for (const [i, option] of q.options.entries()) { string(option, 1024, 256); valuePaths.push([...p, "options", i]); }
          }
        }
      } else {
        const o = object(message[key], path, ["mediaUrls"], ["mediaUrls"]);
        if (Object.hasOwn(o, "mediaUrls")) {
          if (!Array.isArray(o.mediaUrls) || o.mediaUrls.length !== 0) throw new Error();
          leaf(path, "mediaUrls");
        } else valuePaths.push(path);
      }
    }
  } catch { throw "UNRESOLVED_SOURCE"; }
}
