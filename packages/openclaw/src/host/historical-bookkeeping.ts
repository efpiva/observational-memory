import { plainData, text } from "@efpiva/observational-memory/admission-wire";
import type { JsonPath } from "@efpiva/observational-memory/source-json";
import { decodeSourceEvent, SOURCE_EVENT_PROFILE } from "./source-event.ts";

const TREE = ["type", "id", "parentId", "timestamp"];
const MAX = 2 * 1024 * 1024;
/** Narrow pinned runtime forms, not a generic custom-entry exemption. Validates
 * before exclusion at intake AND installed selection. Returns every object path
 * for original-byte duplicate checking, never model fields or modified JSON.
 * Other producer variants (notably system-prompt restart/prefix state) still refuse.
 */
export function historicalBookkeeping(raw: Record<string, unknown>, rawJson: string, sessionId: string): readonly JsonPath[] | null {
  if (!["model_change", "thinking_level_change", "custom"].includes(raw.type as string)) return null;
  try {
    const decoded = decodeSourceEvent(SOURCE_EVENT_PROFILE, rawJson);
    if (decoded.status !== "decoded") throw new Error();
    const fields = raw.type === "model_change" ? ["provider", "modelId"] : raw.type === "thinking_level_change" ? ["thinkingLevel"] : ["customType", "data"];
    plainData(raw, [...TREE, ...fields], ["timestamp"]);
    for (const key of ["id", ...(raw.parentId === null ? [] : ["parentId"])]) text(raw[key], 1024);
    if (raw.type !== "custom") {
      for (const key of fields) text(raw[key], 1024);
      return [[]];
    }
    const data = (keys: string[]) => plainData(raw.data, keys);
    const millis = (v: unknown) => { if (typeof v !== "number" || !Number.isSafeInteger(v)) throw new Error(); };
    switch (raw.customType) {
      case "model-snapshot": {
        const d = data(["timestamp", "provider", "modelApi", "modelId"]);
        millis(d.timestamp);
        for (const key of ["provider", "modelApi", "modelId"]) text(d[key], 1024);
        break;
      }
      case "openclaw:bootstrap-context:full": {
        const d = data(["timestamp", "runId", "sessionId"]);
        millis(d.timestamp); text(d.runId, 1024); text(d.sessionId, 1024);
        if (d.sessionId !== sessionId) throw new Error();
        break;
      }
      case "openclaw.system-prompt": {
        const d = data(["routeKey", "historyId", "toolPolicy", "tools"]);
        text(d.routeKey, MAX); if (d.historyId !== null) text(d.historyId, 1024);
        if (typeof d.toolPolicy !== "string" || !/^[a-f0-9]{64}$/.test(d.toolPolicy)) throw new Error();
        if (!Array.isArray(d.tools)) throw new Error();
        for (const value of d.tools) {
          const tool = plainData(value, ["name", "description", "parameters"]);
          text(tool.name, 1024); text(tool.description, MAX, false);
          // Published JSON tool schemas are opaque runtime state, not evidence.
          if (!tool.parameters || typeof tool.parameters !== "object" || Array.isArray(tool.parameters)) throw new Error();
        }
        break;
      }
      default: throw new Error();
    }
    const paths: JsonPath[] = [[]];
    function containers(v: unknown, path: JsonPath) {
      if (v !== null && typeof v === "object") {
        if (!Array.isArray(v)) paths.push(path);
        for (const [k, child] of Object.entries(v)) containers(child, [...path, Array.isArray(v) ? Number(k) : k]);
      }
    }
    containers(raw.data, ["data"]);
    return paths;
  } catch { throw "UNRESOLVED_SOURCE"; }
}
