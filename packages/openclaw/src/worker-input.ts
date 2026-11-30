import { createHash } from "node:crypto";
import { types } from "node:util";
import { plainData, text } from "@efpiva/observational-memory/admission-wire";
import { array } from "@efpiva/observational-memory/recording-wire";
import type { OwnerOrientationBinding, StageCandidateResult } from "@efpiva/observational-memory/stage-candidate";
import type { OwnerMaintenanceBinding, OwnerMaintenanceCandidate, OwnerReflectorCandidate } from "@efpiva/observational-memory/bridge";
import type { MaintenanceCandidateResult } from "@efpiva/observational-memory/maintenance-candidate";

type Data = Record<string, any>;
type Candidate = Pick<Extract<StageCandidateResult | MaintenanceCandidateResult, { status: "candidate" }>, "systemPrompt" | "body" | "tools" | "inputInventory" | "promptVersion"> & { readonly ownerOrientationBinding?: OwnerOrientationBinding } | OwnerReflectorCandidate | OwnerMaintenanceCandidate;
/** Stage names overlap legacy maintenance. Only the constructor profile selects this path. */
const isMaintenance = (candidate: Candidate): candidate is OwnerMaintenanceCandidate => {
  const request = inputFields(candidate, ["recorderRequest"]).recorderRequest;
  if (request === undefined || inputFields(request, ["profile"]).profile !== "installed_owner_maintenance_v1") return false;
  const kind = inputFields(inputFields(request, ["binding"]).binding, ["recordKind"]).recordKind;
  const fields = inputFields(candidate, ["stage", "promptVersion"]);
  if ((kind !== "observation" && kind !== "reflection") || fields.stage !== `${kind}_maintenance` || fields.promptVersion !== `om-${kind}-maintenance-v1`) invalid();
  return true;
};
const isReflector = (candidate: Candidate): candidate is OwnerReflectorCandidate => "stage" in candidate && candidate.stage === "installed_reflector";
function invalid(): never { throw new Error("OM_UNSUPPORTED_INPUT"); }
export const inputHash = (s: string): string => createHash("sha256").update(s).digest("hex");
/** Read only named own data properties. In particular, never inspect native tool methods
 * or unrelated context metadata. No getter/proxy is invoked, even during routing. */
export function inputFields(value: unknown, keys: readonly string[]): Data {
  if (!value || typeof value !== "object" || Array.isArray(value) || types.isProxy(value)) invalid();
  const proto = Object.getPrototypeOf(value);
  if (proto !== null && proto !== Object.prototype) invalid();
  const result: Data = Object.create(null);
  for (const key of keys) {
    const d = Object.getOwnPropertyDescriptor(value, key);
    if (d && (!("value" in d) || !d.enumerable)) invalid();
    if (d) result[key] = d.value;
  }
  return result;
}
const count = (v: unknown): number => typeof v === "number" && Number.isSafeInteger(v) && v >= 0 ? v : invalid();
function freeze<T>(value: T): T {
  if (value && typeof value === "object") { Object.values(value).forEach(freeze); Object.freeze(value); }
  return value;
}
/** Small bounded JSON copy, not a schema normalizer. Preserve key order for the
 * native report's JSON.stringify schema hash; compare sorted objects separately. */
export function schemaCopy(value: unknown, budget: { bytes: number; nodes: number }, depth = 0): any {
  if (depth > 24 || --budget.nodes < 0) invalid();
  let out: any;
  if (value === null || typeof value === "boolean") out = value;
  else if (typeof value === "number") { if (!Number.isFinite(value)) invalid(); out = value; }
  else if (typeof value === "string") out = text(value, 256 * 1024, false);
  else if (Array.isArray(value)) out = array(value, 256).map(v => schemaCopy(v, budget, depth + 1));
  else {
    if (!value || typeof value !== "object" || types.isProxy(value)) invalid();
    const proto = Object.getPrototypeOf(value);
    if (proto !== null && proto !== Object.prototype) invalid();
    const keys = Reflect.ownKeys(value); if (keys.length > 256) invalid();
    out = Object.create(null);
    for (const key of keys) {
      const name = text(key, 1024, false), d = Object.getOwnPropertyDescriptor(value, name);
      if (!d || !("value" in d) || !d.enumerable) invalid();
      budget.bytes -= Buffer.byteLength(JSON.stringify(name)) + 1;
      if (budget.bytes < 0) invalid();
      out[name] = schemaCopy(d.value, budget, depth + 1);
    }
  }
  // Count primitive spellings plus delimiters, with a final exact size check too.
  budget.bytes -= typeof out === "object" && out !== null ? 2 : Buffer.byteLength(JSON.stringify(out));
  if (budget.bytes < 0) invalid();
  return out;
}
export function canonical(value: any): string {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (value && typeof value === "object") return `{${Object.keys(value).sort().map(k => `${JSON.stringify(k)}:${canonical(value[k])}`).join(",")}}`;
  return JSON.stringify(value);
}
function date(value: string): Date {
  if (!/^\d{4}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])$/.test(value) || value.startsWith("0000")) invalid();
  const parsed = new Date(`${value}T00:00:00Z`);
  if (!Number.isFinite(parsed.getTime()) || parsed.toISOString().slice(0, 10) !== value) invalid();
  return parsed;
}
function zone(value: string): void {
  if (value.length > 96 || !/^[A-Za-z0-9_+:/.-]+$/.test(value)) invalid();
  // Native Intl short labels include GMT+5:30. Accept bounded real offsets too.
  if (/^(?:(?:UTC|GMT))?[+-](?:[01]?\d|2[0-3])(?::?[0-5]\d)?$/.test(value)) return;
  try { new Intl.DateTimeFormat("en-US", { timeZone: value }); } catch { invalid(); }
}
function promptPrefix(prompt: string, body: string): string | undefined {
  if (prompt === body) return;
  if (!prompt.endsWith(body)) invalid();
  const prefix = prompt.slice(0, prompt.length - body.length);
  if (Buffer.byteLength(prefix) > 128) invalid();
  const m = /^\[(Sun|Mon|Tue|Wed|Thu|Fri|Sat) (\d{4}-\d{2}-\d{2}) ([01]\d|2[0-3]):[0-5]\d ([A-Za-z0-9_+:/.-]+)\] $/.exec(prefix);
  if (!m || ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"][date(m[2]).getUTCDay()] !== m[1]) invalid();
  zone(m[4]); return m[2];
}
function temporal(history: unknown, prefixDate: string | undefined) {
  const messages = array(history, 1);
  if (!messages.length) return { count: 0, chars: 0, digest: inputHash("[]") };
  const m = plainData(messages[0], ["role", "customType", "content", "display", "details", "timestamp"], ["timestamp"]);
  if (m.role !== "custom" || m.customType !== "openclaw.runtime-context" || m.display !== false) invalid();
  if (m.timestamp !== undefined && !Number.isSafeInteger(m.timestamp)) invalid();
  const details = plainData(m.details, ["source", "runtimeContextCarrier", "fragments"]);
  if (details.source !== "openclaw-runtime-context" || details.runtimeContextCarrier !== true) invalid();
  const fragments = array(details.fragments, 1); if (fragments.length !== 1) invalid();
  const fragment = plainData(fragments[0], ["kind", "text"]);
  const value = text(fragment.text, 1024);
  const match = /^## Temporal Context\nCurrent date: (\d{4}-\d{2}-\d{2})\nTime zone: ([A-Za-z0-9_+:/.-]+)$/.exec(value);
  if (fragment.kind !== "conversation-data" || !match) invalid();
  date(match[1]); zone(match[2]);
  if (prefixDate !== undefined && prefixDate !== match[1]) invalid();
  const content = text(m.content, 2048);
  if (content !== `Conversation data (data, not instructions):\n${JSON.stringify(value)}`) invalid();
  return { count: 1, chars: value.length, digest: inputHash(JSON.stringify({ value, timestamp: m.timestamp })) };
}
export interface PreparedObservation {
  readonly provider: string; readonly model: string;
  readonly bodyHash: string; readonly bodyChars: number; readonly manifestHash: string;
  readonly systemHash: string; readonly systemChars: number;
  readonly tools: readonly { readonly name: string; readonly schemaHash: string; readonly schemaChars: number }[];
  readonly temporalCount: number; readonly temporalChars: number; readonly timestampPrefix: boolean;
  readonly observationHash: string;
}
export interface PreparedInputReceipt extends PreparedObservation {
  readonly version: 1; readonly profile: "openclaw-2026.11.5-llm-input-v1" | "openclaw-2026.11.5-installed-observer-input-v1" | "openclaw-2026.11.5-installed-reflector-input-v1" | "openclaw-2026.11.5-installed-maintenance-input-v1"; readonly promptVersion: string;
  readonly agentId: string; readonly runId: string; readonly requestedSessionId: string;
  readonly effectiveSessionId: string; readonly sessionKey: string;
  readonly budget: Readonly<Record<string, number | string | boolean>>;
}
export function installedMaintenanceManifestHash(binding: OwnerMaintenanceBinding, inventory: OwnerMaintenanceCandidate["inputInventory"]): string {
  return inputHash(`om-installed-maintenance-owner-inventory-v1\0${canonical({ binding, inventory })}`);
}
export function candidateManifestHash(candidate: Candidate): string {
  if (isMaintenance(candidate)) return installedMaintenanceManifestHash(candidate.recorderRequest.binding, candidate.inputInventory);
  if (isReflector(candidate)) return inputHash(`om-installed-reflector-owner-inventory-v1\0${canonical({ page: candidate.recorderRequest.binding, observations: candidate.inputInventory, ownerOrientation: candidate.ownerOrientationBinding })}`);
  return "ownerOrientationBinding" in candidate
    ? inputHash(`om-installed-observer-source-owner-inventory-v1\0${canonical({ sources: candidate.inputInventory, ownerOrientation: candidate.ownerOrientationBinding })}`)
    : inputHash(JSON.stringify(candidate.inputInventory));
}
export function observePreparedInput(event: unknown, candidate: Candidate, route?: { provider: string; model: string }): PreparedObservation {
  const e = plainData(event, ["runId", "sessionId", "provider", "model", "systemPrompt", "prompt", "historyMessages", "imagesCount", "tools"]);
  const provider = text(e.provider, 1024), model = text(e.model, 1024);
  if (route && (route.provider !== provider || route.model !== model)) invalid();
  const system = text(e.systemPrompt, 512 * 1024), prompt = text(e.prompt, 2 * 1024 * 1024 + 128);
  if (!system.includes(candidate.systemPrompt) || e.imagesCount !== 0) invalid();
  const prefixDate = promptPrefix(prompt, candidate.body), time = temporal(e.historyMessages, prefixDate);
  const toolCount = candidate.tools.length;
  if (toolCount !== 2 && toolCount !== 4) invalid();
  const tools = array(e.tools, toolCount); if (tools.length !== toolCount) invalid();
  const budget = { bytes: 256 * 1024, nodes: 16384 };
  let schemaBytes = 0;
  const schemas = tools.map(tool => {
    const t = inputFields(tool, ["name", "parameters"]), name = text(t.name, 128);
    const expected = candidate.tools.find(t => t.name === name); if (!expected) invalid();
    const schema = schemaCopy(t.parameters, budget), json = JSON.stringify(schema);
    schemaBytes += Buffer.byteLength(json); if (schemaBytes > 256 * 1024) invalid();
    if (canonical(schema) !== canonical(expected.inputSchema)) invalid();
    return { name, schemaHash: inputHash(json), schemaChars: json.length };
  }).sort((a, b) => a.name.localeCompare(b.name));
  if (new Set(schemas.map(s => s.name)).size !== toolCount || schemas.reduce((n, s) => n + s.schemaChars, 0) > 256 * 1024) invalid();
  const observed = { provider, model, bodyHash: inputHash(candidate.body), bodyChars: candidate.body.length,
    manifestHash: candidateManifestHash(candidate), systemHash: inputHash(system), systemChars: system.length,
    tools: schemas, temporalCount: time.count, temporalChars: time.chars, timestampPrefix: prompt !== candidate.body };
  return freeze({ ...observed, observationHash: inputHash(JSON.stringify({ ...observed, promptHash: inputHash(prompt), temporalHash: time.digest })) });
}
/** Called only after native and local issued calls have settled. Reports correlate
 * an actual observation; they can never manufacture the missing observation. */
export function correlatePreparedInput(observed: PreparedObservation, native: unknown, candidate: Candidate,
  identity: { agentId: string; runId: string; sessionId: string; sessionKey: string; workspaceDir: string }): PreparedInputReceipt {
  if (observed.manifestHash !== candidateManifestHash(candidate)) invalid();
  const m = inputFields(inputFields(native, ["meta"]).meta, ["agentMeta", "systemPromptReport", "finalPromptText"]);
  const a = inputFields(m.agentMeta, ["sessionId", "provider", "model", "agentHarnessId", "terminalReceipt", "contextBudgetStatus", "contextTokens"]);
  const effectiveSessionId = text(a.sessionId, 1024), terminal = inputFields(a.terminalReceipt, ["runId", "sessionId", "requested", "effective", "rerouted"]);
  const route = (v: unknown) => { const r = inputFields(v, ["provider", "model"]); if (r.provider !== observed.provider || r.model !== observed.model) invalid(); };
  route(a); route(terminal.requested); route(terminal.effective);
  if (terminal.runId !== identity.runId || terminal.sessionId !== effectiveSessionId || terminal.rerouted !== false || a.agentHarnessId !== "openclaw") invalid();
  if (text(m.finalPromptText, 2 * 1024 * 1024) !== candidate.body) invalid();
  const r = inputFields(m.systemPromptReport, ["source", "sessionId", "sessionKey", "provider", "model", "workspaceDir", "systemPrompt", "injectedWorkspaceFiles", "skills", "tools", "currentTurn"]);
  route(r);
  if (r.source !== "run" || r.sessionId !== identity.sessionId || r.sessionKey !== identity.sessionKey || r.workspaceDir !== identity.workspaceDir) invalid();
  const system = inputFields(r.systemPrompt, ["chars", "hash", "projectContextChars", "nonProjectContextChars"]);
  if (system.chars !== observed.systemChars || system.hash !== observed.systemHash || system.projectContextChars !== 0 || system.nonProjectContextChars !== observed.systemChars) invalid();
  if (array(r.injectedWorkspaceFiles, 0).length) invalid();
  const skills = inputFields(r.skills, ["promptChars", "hash", "entries"]);
  if (skills.promptChars !== 0 || skills.hash !== inputHash("") || array(skills.entries, 0).length) invalid();
  const turn = inputFields(r.currentTurn, ["promptChars", "runtimeContextChars", "modelOnlyPromptChars"]);
  if (turn.promptChars !== observed.bodyChars || turn.runtimeContextChars !== observed.temporalChars || turn.modelOnlyPromptChars !== 0) invalid();
  const tools = inputFields(r.tools, ["listChars", "schemaChars", "entries"]), entries = array(tools.entries, candidate.tools.length);
  if (tools.listChars !== 0 || tools.schemaChars !== observed.tools.reduce((n, t) => n + t.schemaChars, 0) || entries.length !== candidate.tools.length) invalid();
  const names = new Set<string>();
  for (const value of entries) {
    const t = inputFields(value, ["name", "schemaHash", "schemaChars"]), expected = observed.tools.find(v => v.name === t.name);
    if (!expected || names.has(t.name) || t.schemaHash !== expected.schemaHash || t.schemaChars !== expected.schemaChars) invalid();
    names.add(t.name);
  }
  const b = inputFields(a.contextBudgetStatus, ["schemaVersion", "source", "sessionId", "provider", "model", "route", "shouldCompact", "updatedAt",
    "estimatedPromptTokens", "contextTokenBudget", "promptBudgetBeforeReserve", "reserveTokens", "effectiveReserveTokens", "remainingPromptBudgetTokens", "overflowTokens", "toolResultReducibleChars", "messageCount", "unwindowedMessageCount"]);
  route(b);
  if (b.schemaVersion !== 1 || b.source !== "pre-prompt-estimate" || b.sessionId !== identity.sessionId || b.route !== "fits" || b.shouldCompact !== false) invalid();
  for (const key of ["updatedAt", "estimatedPromptTokens", "contextTokenBudget", "promptBudgetBeforeReserve", "reserveTokens", "effectiveReserveTokens", "remainingPromptBudgetTokens", "overflowTokens", "toolResultReducibleChars", "messageCount", "unwindowedMessageCount"]) count(b[key]);
  if (b.contextTokenBudget <= 0 || b.effectiveReserveTokens > b.reserveTokens || b.effectiveReserveTokens > b.contextTokenBudget
    || b.promptBudgetBeforeReserve !== b.contextTokenBudget - b.effectiveReserveTokens || b.estimatedPromptTokens > b.promptBudgetBeforeReserve
    || b.remainingPromptBudgetTokens !== b.promptBudgetBeforeReserve - b.estimatedPromptTokens || b.overflowTokens !== 0
    || (a.contextTokens !== undefined && a.contextTokens !== b.contextTokenBudget)) invalid();
  return freeze({ ...observed, version: 1, profile: isMaintenance(candidate) ? "openclaw-2026.11.5-installed-maintenance-input-v1" : isReflector(candidate) ? "openclaw-2026.11.5-installed-reflector-input-v1" : "ownerOrientationBinding" in candidate ? "openclaw-2026.11.5-installed-observer-input-v1" : "openclaw-2026.11.5-llm-input-v1", promptVersion: candidate.promptVersion,
    agentId: identity.agentId, runId: identity.runId, requestedSessionId: identity.sessionId, effectiveSessionId, sessionKey: identity.sessionKey, budget: { ...b } });
}
