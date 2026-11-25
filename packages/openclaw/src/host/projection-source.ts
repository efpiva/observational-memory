import { createHash } from "node:crypto";
import { types } from "node:util";
import { admissionDescriptor, counter, id, plainData, text } from "@efpiva/observational-memory/admission-wire";
import type { AdmissionDescriptor } from "@efpiva/observational-memory/admission-wire";
import { acceptedReceiptSource, scope as runtimeScope } from "@efpiva/observational-memory/runtime-store-wire";
import type { CapturedTurn, RuntimeScope } from "@efpiva/observational-memory/runtime-store-wire";
import type { AcceptedReceiptSource } from "@efpiva/observational-memory/runtime-store";
import { PLUGIN_ID } from "./capture-data.ts";

/** A local interpretation of the public 2026.11.5 visible-message contract, not an SDK binding. */
export const PROJECTION_SOURCE_PROFILE = "openclaw-2026.11.5-complete-prefix-v1";
const MIB = 1024 * 1024;
const I64_MAX = "9223372036854775807";
type Data = Record<string, unknown>;
export interface ProjectionVisibleEntry {
  readonly entryId: string;
  readonly parentId: string | null;
  /** Visible ordinal only. Never compared to capture sequence/messagePosition. */
  readonly seq: number;
  readonly message: Readonly<Data>;
  readonly role: string;
  readonly createdAt?: string;
  readonly idempotencyKey?: string;
}
export interface ProjectionVisiblePage {
  readonly kind: "page";
  readonly cursor: string;
  readonly entries: readonly ProjectionVisibleEntry[];
  readonly hasMore: false;
  readonly serializedBytes: number;
}
export type ProjectionVisibleReadPage = Omit<ProjectionVisiblePage, "hasMore"> & { readonly hasMore: boolean };
export interface ReconcileProjectionSourceRequest {
  readonly scope: RuntimeScope;
  readonly processingStart: string;
  /** Caller-supplied committed Observer boundary, not established by this helper. */
  readonly processedThrough: string;
  readonly captures: readonly CapturedTurn[];
  /** Common path only: immutable examination order, preserving real capture revisions. */
  readonly acceptedReceipts?: AcceptedReceiptSource;
  readonly selectedAdvancementIds: readonly string[];
  readonly sourcePage: ProjectionVisiblePage;
  readonly validationRequestedCursor: string;
  readonly validationPage: ProjectionVisiblePage;
}
interface EntryCorrespondence {
  readonly entryId: string;
  readonly parentId: string | null;
  readonly seq: number;
  readonly messageDigest: string;
}
interface CaptureCorrespondence {
  readonly advancementId: string;
  readonly recordedRevision: string;
  readonly deliveredMessagesDigest: AdmissionDescriptor["deliveredMessagesDigest"];
  readonly entries: readonly EntryCorrespondence[];
}
/** Protected source data, not model context or evidence of access/coverage/currentness.
 * Retaining the source permits structural revalidation without a brand or trusted flags.
 * Selection is exactly the source's whole-capture ID prefix. Trailing page entries are not reconciled.
 */
export interface ProjectionCorrespondence {
  readonly profile: typeof PROJECTION_SOURCE_PROFILE;
  readonly source: ReconcileProjectionSourceRequest;
  readonly reconciled: readonly CaptureCorrespondence[];
}
export interface ProjectionAssemblyMapping {
  readonly profile: typeof PROJECTION_SOURCE_PROFILE;
  readonly mappedIndices: readonly number[];
  readonly selectedIndices: readonly number[];
  readonly selectedAdvancementIds: readonly string[];
  readonly selectedEntryIds: readonly string[];
}
export type ProjectionSourceCode = "INVALID_DATA" | "LIMIT_EXCEEDED" | "NO_CAPTURE_PREFIX" | "SOURCE_MISMATCH" | "AMBIGUOUS_MAPPING";
export type ProjectionSourceResult<T> = { readonly status: "ok"; readonly value: T }
  | { readonly status: "refused"; readonly code: ProjectionSourceCode };
class Refusal extends Error {
  readonly code: ProjectionSourceCode;
  constructor(code: ProjectionSourceCode) { super(code); this.code = code; }
}
function refuse(code: ProjectionSourceCode = "INVALID_DATA"): never { throw new Refusal(code); }
function result<T>(run: () => T): ProjectionSourceResult<T> {
  try { return Object.freeze({ status: "ok", value: run() }); }
  catch (error) { return Object.freeze({ status: "refused", code: error instanceof Refusal ? error.code : "INVALID_DATA" }); }
}

/** Stricter than capture-data.snapshotJson: do not change accepted-capture semantics.
 * Shared per-call budgets include copied inputs, parsed capture data and canonicalization work.
 * Also used by foreground public-source composition.
 */
export class ProjectionJsonBudget {
  private nodes = 0;
  private bytes = 0;
  private work = 0;
  private readonly keys = new WeakMap<object, string>();
  node(depth: number): void {
    if (++this.nodes > 50_000 || depth > 64) refuse("LIMIT_EXCEEDED");
  }
  private charge(bytes: number): void {
    if ((this.bytes += bytes) > 4 * MIB) refuse("LIMIT_EXCEEDED");
  }
  copy(value: unknown, maximum = MIB): unknown {
    const start = this.bytes, ancestors = new Set<object>();
    const token = (s: string) => {
      this.charge(Buffer.byteLength(s));
      if (this.bytes - start > maximum) refuse("LIMIT_EXCEEDED");
    };
    const copy = (v: unknown, depth: number): unknown => {
      this.node(depth);
      if (v === null || typeof v === "boolean" || typeof v === "number" || typeof v === "string") {
        if (typeof v === "number" && (!Number.isFinite(v) || Object.is(v, -0) || (Number.isInteger(v) && !Number.isSafeInteger(v)))) refuse();
        if (typeof v === "string" && (v.length > maximum || !v.isWellFormed())) refuse();
        token(JSON.stringify(v)); return v;
      }
      if (!v || typeof v !== "object" || types.isProxy(v) || ancestors.has(v)) refuse();
      const array = Array.isArray(v), proto = Object.getPrototypeOf(v);
      if (proto !== null && proto !== (array ? Array.prototype : Object.prototype)) refuse();
      if (array && v.length > 50_000) refuse("LIMIT_EXCEEDED");
      const keys = Reflect.ownKeys(v);
      if (keys.length > 50_001) refuse("LIMIT_EXCEEDED");
      ancestors.add(v);
      const output: unknown[] | Data = array ? [] : Object.create(null);
      token(array ? "[]" : "{}");
      if (array) {
        if (keys.length !== v.length + 1) refuse();
        for (let i = 0; i < v.length; ++i) {
          const d = Object.getOwnPropertyDescriptor(v, String(i));
          if (!d || !("value" in d) || !d.enumerable) refuse();
          if (i) token(",");
          (output as unknown[]).push(copy(d.value, depth + 1));
        }
      } else {
        for (const [i, key] of keys.entries()) {
          if (typeof key !== "string" || key === "toJSON" || key.length > maximum || !key.isWellFormed()) refuse();
          const d = Object.getOwnPropertyDescriptor(v, key);
          if (!d || !("value" in d) || !d.enumerable) refuse();
          token(`${i ? "," : ""}${JSON.stringify(key)}:`);
          (output as Data)[key] = copy(d.value, depth + 1);
        }
      }
      ancestors.delete(v);
      return Object.freeze(output);
    };
    return copy(value, 0);
  }
  /** Cached complete values. Only object-key order is normalized. */
  key(value: unknown): string {
    if (value !== null && typeof value === "object") {
      const cached = this.keys.get(value);
      if (cached !== undefined) return cached;
    }
    const key = value !== null && typeof value === "object"
      ? Array.isArray(value) ? `[${value.map(v => this.key(v)).join(",")}]`
        : `{${Object.keys(value).sort().map(k => `${JSON.stringify(k)}:${this.key((value as Data)[k])}`).join(",")}}`
      : JSON.stringify(value);
    if ((this.work += Buffer.byteLength(key)) > 4 * MIB) refuse("LIMIT_EXCEEDED");
    if (value !== null && typeof value === "object") this.keys.set(value, key);
    return key;
  }
  representation(value: unknown): void {
    if (Buffer.byteLength(this.key(value)) > MIB) refuse("LIMIT_EXCEEDED");
  }
  /** Reject ambiguous JSON objects and lossy numeric spellings before JSON.parse.
   * Numeric tokens must be the JSON.stringify spelling, as produced by capture.
   */
  messages(raw: string): readonly unknown[] {
    text(raw, MIB, false);
    let at = 0;
    const whitespace = () => { while (at < raw.length && /[\t\r\n ]/.test(raw[at])) ++at; };
    const string = (): string => {
      const start = at++;
      while (at < raw.length) {
        const c = raw[at++];
        if (c === '"') return JSON.parse(raw.slice(start, at)) as string;
        if (c === "\\") ++at;
      }
      return refuse();
    };
    const scan = (depth: number): void => {
      this.node(depth); whitespace();
      const c = raw[at];
      if (c === '"') { string(); return; }
      if (c === "{" || c === "[") {
        const object = c === "{", close = object ? "}" : "]", keys = new Set<string>();
        ++at; whitespace(); if (raw[at] === close) { ++at; return; }
        while (at < raw.length) {
          if (object) {
            if (raw[at] !== '"') refuse();
            const key = string(); if (keys.has(key)) refuse(); keys.add(key);
            whitespace(); if (raw[at++] !== ":") refuse();
          }
          scan(depth + 1); whitespace();
          if (raw[at] === close) { ++at; return; }
          if (raw[at++] !== ",") refuse(); whitespace();
        }
        refuse();
      }
      const start = at;
      while (at < raw.length && !/[\t\r\n ,\]}]/.test(raw[at])) ++at;
      const token = raw.slice(start, at), value: unknown = JSON.parse(token);
      if (typeof value !== "number" && value !== null && typeof value !== "boolean") refuse();
      if (typeof value === "number" && JSON.stringify(value) !== token) refuse();
    };
    scan(0); whitespace(); if (at !== raw.length) refuse();
    const messages = this.copy(JSON.parse(raw));
    if (!Array.isArray(messages) || messages.length < 2 || messages.length > 128) refuse();
    return messages;
  }
}
function array(value: unknown, maximum: number): readonly unknown[] {
  if (!Array.isArray(value)) refuse();
  if (value.length > maximum) refuse("LIMIT_EXCEEDED");
  return value;
}
function message(value: unknown): Readonly<Data> {
  if (!value || typeof value !== "object" || Array.isArray(value)) refuse();
  const m = value as Data; id(m.role); return m;
}
function page(value: unknown, budget: ProjectionJsonBudget): ProjectionVisiblePage {
  const result = projectionVisiblePage(value, budget);
  if (result.hasMore) refuse();
  return result as ProjectionVisiblePage;
}
/** Already-owned data only. Prefix pages are explicitly opt-in and never reconciled as complete. */
export function projectionVisiblePage(value: unknown, budget: ProjectionJsonBudget, allowPrefix = false): ProjectionVisibleReadPage {
  budget.representation(value);
  const p = plainData(value, ["kind", "cursor", "entries", "hasMore", "serializedBytes"]);
  if (p.kind !== "page" || typeof p.hasMore !== "boolean" || (!allowPrefix && p.hasMore)) refuse();
  text(p.cursor, 16 * 1024);
  if (typeof p.serializedBytes !== "number" || !Number.isSafeInteger(p.serializedBytes) || p.serializedBytes < 0 || p.serializedBytes > MIB) refuse();
  const entries = array(p.entries, 128), ids = new Set<string>();
  let seq = 0;
  for (const value of entries) {
    const e = plainData(value, ["entryId", "parentId", "seq", "message", "role", "createdAt", "idempotencyKey"], ["createdAt", "idempotencyKey"]);
    const entryId = id(e.entryId); if (ids.has(entryId)) refuse(); ids.add(entryId);
    if (e.parentId !== null) id(e.parentId);
    if (typeof e.seq !== "number" || !Number.isSafeInteger(e.seq) || e.seq <= seq) refuse(); seq = e.seq;
    if (id(e.role) !== message(e.message).role) refuse();
    if (Object.hasOwn(e, "createdAt")) text(e.createdAt, 1024);
    if (Object.hasOwn(e, "idempotencyKey")) id(e.idempotencyKey);
  }
  if (entries.length === 0 && p.serializedBytes !== 0) refuse();
  return value as ProjectionVisibleReadPage;
}
function digest(value: string): string {
  return createHash("sha256").update("om-projection-message-json-v1\0").update(value).digest("hex");
}
function deliveredDigest(value: string): string {
  return createHash("sha256").update("om-delivered-messages-json-v1\0").update(value).digest("hex");
}
/** Already-owned captures only. Validate independently of any native correspondence claim. */
export function projectionCapturedMessages(capture: CapturedTurn, budget: ProjectionJsonBudget): readonly unknown[] {
  if (capture.captureFormat !== "delivered-messages-json-v1") refuse();
  const raw = text(capture.messagesJson, MIB, false);
  if (deliveredDigest(raw) !== capture.target.deliveredMessagesDigest.value) refuse("SOURCE_MISMATCH");
  return budget.messages(raw);
}
interface Reconciled {
  correspondence: ProjectionCorrespondence;
  entries: readonly ProjectionVisibleEntry[];
  selectedCount: number;
}
function reconcile(value: unknown, budget: ProjectionJsonBudget): Reconciled {
  const r = plainData(value, ["scope", "processingStart", "processedThrough", "captures", "selectedAdvancementIds", "sourcePage", "validationRequestedCursor", "validationPage", "acceptedReceipts"], ["acceptedReceipts"]);
  const scope = runtimeScope(r.scope);
  if (scope.nativeGeneration === null) refuse();
  const start = counter(r.processingStart, I64_MAX), through = counter(r.processedThrough, I64_MAX);
  if (BigInt(start) > BigInt(through)) refuse();
  const captures = array(r.captures, 64), selection = array(r.selectedAdvancementIds, 64);
  const accepted = r.acceptedReceipts === undefined ? undefined : acceptedReceiptSource(r.acceptedReceipts, scope);
  if (accepted && (accepted.processingStart !== start || accepted.scopeCut !== through || accepted.receipts.length !== captures.length)) refuse();
  if (captures.length === 0 || selection.length === 0 || selection.length > captures.length) refuse("NO_CAPTURE_PREFIX");
  const source = page(r.sourcePage, budget), validation = page(r.validationPage, budget);
  text(r.validationRequestedCursor, 16 * 1024);
  if (r.validationRequestedCursor !== source.cursor || validation.cursor !== source.cursor || validation.entries.length !== 0) refuse("SOURCE_MISMATCH");
  const sourceKeys = source.entries.map(e => budget.key(e.message));
  if (new Set(sourceKeys).size !== sourceKeys.length) refuse("AMBIGUOUS_MAPPING");
  const advancementIds = new Set<string>(), reconciled: CaptureCorrespondence[] = [];
  let previous = start, offset = 0, selectedCount = 0;
  for (const [index, raw] of captures.entries()) {
    budget.representation(raw);
    const c = plainData(raw, ["recordedRevision", "target", "captureFormat", "messagesJson"]);
    const revision = counter(c.recordedRevision, I64_MAX, true);
    if ((!accepted && BigInt(revision) <= BigInt(previous)) || BigInt(revision) <= BigInt(start) || BigInt(revision) > BigInt(through)) refuse();
    previous = revision;
    const target = admissionDescriptor(c.target, scope as unknown as Data);
    if (accepted && (accepted.receipts[index].capturedRevision !== revision || budget.key(accepted.receipts[index].target) !== budget.key(target))) refuse("SOURCE_MISMATCH");
    if (target.owner.engineId !== PLUGIN_ID || target.owner.pluginId !== PLUGIN_ID || advancementIds.has(target.advancementId)) refuse();
    advancementIds.add(target.advancementId);
    if (index < selection.length && id(selection[index]) !== target.advancementId) refuse("NO_CAPTURE_PREFIX");
    // Verify exact delivered bytes before parsing, never hash a reserialized payload.
    const messages = projectionCapturedMessages(raw as CapturedTurn, budget);
    if (offset + messages.length > source.entries.length) refuse("SOURCE_MISMATCH");
    const entries = source.entries.slice(offset, offset + messages.length);
    const boundary = (entry: ProjectionVisibleEntry, anchor: AdmissionDescriptor["terminal"], role: string) => {
      if (entry.entryId !== anchor.entryId || entry.parentId !== anchor.effectiveParentId || entry.role !== role
        || (entry.idempotencyKey ?? null) !== anchor.idempotencyKey) refuse("SOURCE_MISMATCH");
    };
    boundary(entries[0], target.admission.anchor, "user");
    boundary(entries[entries.length - 1], target.terminal, "assistant");
    for (let i = 0; i < messages.length; ++i) {
      message(messages[i]);
      if (budget.key(messages[i]) !== sourceKeys[offset + i]) refuse("SOURCE_MISMATCH");
    }
    reconciled.push(Object.freeze({ advancementId: target.advancementId, recordedRevision: revision,
      deliveredMessagesDigest: Object.freeze(target.deliveredMessagesDigest),
      entries: Object.freeze(entries.map((entry, i) => Object.freeze({ entryId: entry.entryId, parentId: entry.parentId, seq: entry.seq, messageDigest: digest(sourceKeys[offset + i]) }))) }));
    offset += messages.length;
    if (index < selection.length) selectedCount = offset;
  }
  const correspondence: ProjectionCorrespondence = Object.freeze({ profile: PROJECTION_SOURCE_PROFILE,
    source: value as ReconcileProjectionSourceRequest, reconciled: Object.freeze(reconciled) });
  budget.representation(correspondence);
  return { correspondence, entries: source.entries.slice(0, offset), selectedCount };
}

/** Conditional data correspondence only. No reader invocation, authority or frontier attestation. */
export function reconcileProjectionSource(input: ReconcileProjectionSourceRequest): ProjectionSourceResult<ProjectionCorrespondence> {
  return result(() => {
    const budget = new ProjectionJsonBudget();
    return reconcile(budget.copy(input, 4 * MIB), budget).correspondence;
  });
}

/** Revalidate all supplied structure, then map complete values uniquely in increasing order.
 * No rewritten messages, carrier, model text or publication is returned.
 */
export function mapProjectionAssembly(input: {
  readonly correspondence: ProjectionCorrespondence;
  readonly assembly: readonly unknown[];
}): ProjectionSourceResult<ProjectionAssemblyMapping> {
  return result(() => {
    const budget = new ProjectionJsonBudget();
    const r = plainData(budget.copy(input, 4 * MIB), ["correspondence", "assembly"]);
    const c = plainData(r.correspondence, ["profile", "source", "reconciled"]);
    if (c.profile !== PROJECTION_SOURCE_PROFILE) refuse();
    budget.representation(r.correspondence);
    const checked = reconcile(c.source, budget);
    if (budget.key(r.correspondence) !== budget.key(checked.correspondence)) refuse("SOURCE_MISMATCH");
    const assembly = array(r.assembly, 128); budget.representation(assembly);
    const positions = new Map<string, number>();
    for (const [index, value] of assembly.entries()) {
      message(value);
      const key = budget.key(value); positions.set(key, positions.has(key) ? -1 : index);
    }
    let previous = -1;
    const mapped = checked.entries.map(entry => {
      const position = positions.get(budget.key(entry.message));
      if (position === undefined) refuse("SOURCE_MISMATCH");
      if (position === -1) refuse("AMBIGUOUS_MAPPING");
      if (position <= previous) refuse("SOURCE_MISMATCH");
      previous = position; return position;
    });
    return Object.freeze({ profile: PROJECTION_SOURCE_PROFILE, mappedIndices: Object.freeze(mapped),
      selectedIndices: Object.freeze(mapped.slice(0, checked.selectedCount)),
      selectedAdvancementIds: Object.freeze([...checked.correspondence.source.selectedAdvancementIds]),
      selectedEntryIds: Object.freeze(checked.entries.slice(0, checked.selectedCount).map(e => e.entryId)) });
  });
}
