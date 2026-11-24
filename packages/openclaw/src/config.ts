import { types } from "node:util";

const MAX_CONFIG_BYTES = 128 * 1024;
const MAX_LOOKBACK_DAYS = Number.MAX_SAFE_INTEGER / 86_400_000;
const AGENT_ID = /^[a-z0-9][a-z0-9_-]{0,63}$/;
const ELIGIBILITY = "retained_history_acceptance_unknown" as const;

type StageConfig = { readonly model: string | null; readonly instructions: string };
export interface OmConfig {
  readonly enabled: boolean;
  readonly worker: { readonly agentId: string; readonly sourceAgentIds: readonly string[] } | null;
  readonly backfill: { readonly enabled: boolean; readonly eligibility: typeof ELIGIBILITY; readonly lookbackDays: number | null };
  readonly observer: StageConfig & { readonly batchMaxTokens: number };
  readonly reflector: StageConfig;
  readonly observationMaintenance: StageConfig;
  readonly reflectionMaintenance: StageConfig;
  readonly memory: { readonly pressureTokens: number; readonly targetTokens: number };
  readonly context: { readonly recentTokens: number };
  readonly work: { readonly maxWorkers: number; readonly maxModelTurns: number };
  readonly maintenance: { readonly search: { readonly maxCalls: number; readonly maxResults: number } };
  readonly provenance: { readonly maxNodes: number; readonly maxDepth: number; readonly maxTokens: number };
  readonly embeddings: {
    readonly protocol: "openai-compatible"; readonly provider: string; readonly baseUrl: string;
    readonly model: string; readonly profileVersion: string; readonly dimensions: number; readonly auth: "host-api-key";
  } | null;
  readonly telemetry: { readonly enabled: boolean };
}
export type OmConfigResult =
  | { readonly status: "disabled"; readonly config: OmConfig }
  | { readonly status: "enabled"; readonly config: OmConfig }
  | { readonly status: "invalid"; readonly code: "INVALID_OM_CONFIG" };

type Data = Record<string, unknown>;
function invalid(): never { throw new Error("INVALID_OM_CONFIG"); }
function freeze<T>(value: T): T {
  if (value !== null && typeof value === "object") {
    for (const child of Object.values(value)) freeze(child);
    Object.freeze(value);
  }
  return value;
}

/** Parse operator intent only. No host identities, models or credentials are resolved here. */
export function parseOmConfig(input: unknown): OmConfigResult {
  try {
    // Count the supplied JSON representation, not the expanded defaults. Descriptor reads
    // avoid getters/toJSON; each interpreted value is checked before serialization.
    let bytes = 0;
    function charge(value: string): void {
      bytes += Buffer.byteLength(value, "utf8");
      if (bytes > MAX_CONFIG_BYTES) invalid();
    }
    function scalar<T extends string | number | boolean | null>(value: T): T {
      charge(JSON.stringify(value)); return value;
    }
    function object(value: unknown, keys: readonly string[]): Data {
      if (!value || typeof value !== "object" || types.isProxy(value) || Array.isArray(value)) invalid();
      const proto = Object.getPrototypeOf(value);
      if (proto !== Object.prototype && proto !== null) invalid();
      const own = Reflect.ownKeys(value);
      if (own.length > keys.length) invalid();
      const copy: Data = Object.create(null);
      let count = 0;
      charge("{}");
      for (const key of own) {
        if (typeof key !== "string" || !keys.includes(key)) invalid();
        const descriptor = Object.getOwnPropertyDescriptor(value, key);
        if (!descriptor || !("value" in descriptor) || !descriptor.enumerable) invalid();
        copy[key] = descriptor.value;
        if (descriptor.value !== undefined) {
          charge(`${count++ ? "," : ""}${JSON.stringify(key)}:`);
        }
      }
      return copy;
    }
    function text(value: unknown, maximum: number, empty = false): string {
      if (typeof value !== "string" || value.length > maximum || !value.isWellFormed()
        || Buffer.byteLength(value, "utf8") > maximum || (!empty && !value.trim())) invalid();
      return scalar(value);
    }
    function positive(value: unknown): number {
      if (typeof value !== "number" || !Number.isSafeInteger(value) || value <= 0) invalid();
      return scalar(value);
    }
    function boolean(value: unknown): boolean {
      if (typeof value !== "boolean") invalid();
      return scalar(value);
    }
    function model(value: unknown): string | null { return value === null ? scalar(null) : text(value, 1024); }
    function stage(value: unknown, observer = false): StageConfig & { batchMaxTokens?: number } {
      const data = value === undefined ? {} : object(value, observer ? ["model", "instructions", "batchMaxTokens"] : ["model", "instructions"]);
      return {
        model: data.model === undefined ? null : model(data.model),
        instructions: data.instructions === undefined ? "" : text(data.instructions, 8192, true),
        ...(observer ? { batchMaxTokens: data.batchMaxTokens === undefined ? 12000 : positive(data.batchMaxTokens) } : {}),
      };
    }
    function budgets(value: unknown, defaults: Record<string, number>): Record<string, number> {
      const data = value === undefined ? {} : object(value, Object.keys(defaults));
      return Object.fromEntries(Object.entries(defaults).map(([key, fallback]) => [key, data[key] === undefined ? fallback : positive(data[key])]));
    }
    const root = input === undefined ? {} : object(input, ["enabled", "worker", "backfill", "observer", "reflector", "observationMaintenance", "reflectionMaintenance", "memory", "context", "work", "maintenance", "provenance", "embeddings", "telemetry"]);
    const enabled = root.enabled === undefined ? false : boolean(root.enabled);
    let worker: OmConfig["worker"] = null;
    if (root.worker !== undefined) {
      const data = object(root.worker, ["agentId", "sourceAgentIds"]);
      const agentId = text(data.agentId, 64);
      if (!AGENT_ID.test(agentId)) invalid();
      const sources = data.sourceAgentIds;
      if (!Array.isArray(sources) || types.isProxy(sources) || sources.length < 1 || sources.length > 128
        || Reflect.ownKeys(sources).length !== sources.length + 1) invalid();
      charge("[]");
      const sourceAgentIds: string[] = [];
      for (let index = 0; index < sources.length; index++) {
        const descriptor = Object.getOwnPropertyDescriptor(sources, String(index));
        if (!descriptor || !("value" in descriptor) || !descriptor.enumerable) invalid();
        if (index) charge(",");
        const id = text(descriptor.value, 64);
        if (!AGENT_ID.test(id) || id === agentId || sourceAgentIds.includes(id)) invalid();
        sourceAgentIds.push(id);
      }
      worker = { agentId, sourceAgentIds };
    }
    if (enabled && !worker) invalid();
    const backfill = root.backfill === undefined ? {} : object(root.backfill, ["enabled", "eligibility", "lookbackDays"]);
    const backfillEnabled = backfill.enabled === undefined ? false : boolean(backfill.enabled);
    if (backfill.eligibility !== undefined && text(backfill.eligibility, 64) !== ELIGIBILITY) invalid();
    let lookbackDays: number | null = null;
    if (backfill.lookbackDays !== undefined) {
      const value = backfill.lookbackDays;
      if (value !== null && (typeof value !== "number" || !Number.isFinite(value) || value <= 0 || value > MAX_LOOKBACK_DAYS)) invalid();
      lookbackDays = scalar(value as number | null);
    }
    const memory = budgets(root.memory, { pressureTokens: 12000, targetTokens: 8000 }) as OmConfig["memory"];
    if (memory.targetTokens > memory.pressureTokens) invalid();
    const maintenance = root.maintenance === undefined ? {} : object(root.maintenance, ["search"]);
    let embeddings: OmConfig["embeddings"] = null;
    if (root.embeddings !== undefined && root.embeddings !== null) {
      const data = object(root.embeddings, ["protocol", "provider", "baseUrl", "model", "profileVersion", "dimensions", "auth"]);
      if (text(data.protocol, 1024) !== "openai-compatible" || text(data.auth, 1024) !== "host-api-key") invalid();
      const rawUrl = text(data.baseUrl, 4096);
      // Do not let URL's permissive parser repair whitespace, backslashes, or
      // empty query/fragment delimiters into a different endpoint.
      if (rawUrl.trim() !== rawUrl || /[\u0000-\u0020\u007f\s\\?#]/u.test(rawUrl) || !/^https?:\/\//i.test(rawUrl)) invalid();
      const url = new URL(rawUrl);
      if (Buffer.byteLength(url.href, "utf8") > 4096) invalid();
      if (url.username || url.password || (url.protocol !== "https:" && !(url.protocol === "http:"
        && ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname)))) invalid();
      // HTTP exceptions must be literal loopback hosts, not URL-normalized numeric aliases.
      const authority = /^https?:\/\/([^/]+)/i.exec(rawUrl)?.[1];
      if (!authority || authority.includes("@") || (url.protocol === "http:"
        && !/^(?:localhost|127\.0\.0\.1|\[::1\])(?::[0-9]+)?$/i.test(authority))) invalid();
      embeddings = {
        protocol: "openai-compatible", auth: "host-api-key", provider: text(data.provider, 1024),
        baseUrl: url.href, model: text(data.model, 1024), profileVersion: text(data.profileVersion, 1024),
        dimensions: positive(data.dimensions),
      };
    } else if (root.embeddings === null) scalar(null);
    const telemetry = root.telemetry === undefined ? {} : object(root.telemetry, ["enabled"]);
    const config: OmConfig = {
      enabled, worker, backfill: { enabled: backfillEnabled, eligibility: ELIGIBILITY, lookbackDays },
      observer: stage(root.observer, true) as OmConfig["observer"], reflector: stage(root.reflector),
      observationMaintenance: stage(root.observationMaintenance), reflectionMaintenance: stage(root.reflectionMaintenance),
      memory, context: budgets(root.context, { recentTokens: 8000 }) as OmConfig["context"],
      work: budgets(root.work, { maxWorkers: 4, maxModelTurns: 16 }) as OmConfig["work"],
      maintenance: { search: budgets(maintenance.search, { maxCalls: 4, maxResults: 20 }) as OmConfig["maintenance"]["search"] },
      provenance: budgets(root.provenance, { maxNodes: 32, maxDepth: 4, maxTokens: 4000 }) as OmConfig["provenance"],
      embeddings, telemetry: { enabled: telemetry.enabled === undefined ? false : boolean(telemetry.enabled) },
    };
    return freeze({ status: enabled ? "enabled" : "disabled", config });
  } catch {
    return freeze({ status: "invalid", code: "INVALID_OM_CONFIG" });
  }
}

// JSON Schema cannot express UTF8 byte counts, safe URL policy or cross-field
// identity/budget relationships. The parser remains authoritative for those checks.
const stringSchema = (bytes: number) => ({ type: "string", minLength: 1, maxLength: bytes, "x-maxUtf8Bytes": bytes });
const integerSchema = (value: number) => ({ type: "integer", minimum: 1, maximum: Number.MAX_SAFE_INTEGER, default: value });
const closedSchema = <T>(properties: T, required?: string[]) => ({ type: "object", additionalProperties: false, properties, ...(required ? { required } : {}) });
const modelSchema = { anyOf: [{ type: "null" }, stringSchema(1024)], default: null };
const stageSchema = {
  model: modelSchema,
  instructions: { type: "string", maxLength: 8192, "x-maxUtf8Bytes": 8192, default: "" },
};
const agentSchema = { type: "string", pattern: "^[a-z0-9][a-z0-9_-]{0,63}$", maxLength: 64 };
export const omConfigSchema = freeze({
  ...closedSchema({
    enabled: { type: "boolean", default: false },
    worker: closedSchema({
      agentId: agentSchema,
      sourceAgentIds: { type: "array", items: agentSchema, minItems: 1, maxItems: 128, uniqueItems: true },
    }, ["agentId", "sourceAgentIds"]),
    backfill: closedSchema({
      enabled: { type: "boolean", default: false },
      eligibility: { type: "string", const: ELIGIBILITY, default: ELIGIBILITY },
      lookbackDays: { anyOf: [{ type: "null" }, { type: "number", exclusiveMinimum: 0, maximum: MAX_LOOKBACK_DAYS }], default: null },
    }),
    observer: closedSchema({ ...stageSchema, batchMaxTokens: integerSchema(12000) }),
    reflector: closedSchema(stageSchema), observationMaintenance: closedSchema(stageSchema), reflectionMaintenance: closedSchema(stageSchema),
    memory: closedSchema({ pressureTokens: integerSchema(12000), targetTokens: integerSchema(8000) }),
    context: closedSchema({ recentTokens: integerSchema(8000) }),
    work: closedSchema({ maxWorkers: integerSchema(4), maxModelTurns: integerSchema(16) }),
    maintenance: closedSchema({ search: closedSchema({ maxCalls: integerSchema(4), maxResults: integerSchema(20) }) }),
    provenance: closedSchema({ maxNodes: integerSchema(32), maxDepth: integerSchema(4), maxTokens: integerSchema(4000) }),
    embeddings: {
      default: null,
      anyOf: [
        { type: "null" },
        closedSchema({
          protocol: { type: "string", const: "openai-compatible" }, provider: stringSchema(1024),
          baseUrl: { ...stringSchema(4096), format: "uri", pattern: "^[hH][tT][tT][pP][sS]?://" },
          model: stringSchema(1024), profileVersion: stringSchema(1024),
          dimensions: { type: "integer", minimum: 1, maximum: Number.MAX_SAFE_INTEGER },
          auth: { type: "string", const: "host-api-key" },
        }, ["protocol", "provider", "baseUrl", "model", "profileVersion", "dimensions", "auth"]),
      ],
    },
    telemetry: closedSchema({ enabled: { type: "boolean", default: false } }),
  }),
  allOf: [{ if: { properties: { enabled: { const: true } }, required: ["enabled"] }, then: { required: ["worker"] } }],
  "x-maxJsonBytes": MAX_CONFIG_BYTES,
});
