import type { InputManifest, PolicyScope } from "@efpiva/observational-memory/policy/types";
import type { SessionAccess, SessionScopeAccess } from "./host/session-access.ts";
import type { OwnerRecallCut, OwnerRecallParent } from "./host/actor-owner-recall.ts";
import type { OwnerRecordEdge, CapturedSourceHeader, RecordHeader, RuntimeResult, RuntimeScope } from "@efpiva/observational-memory/runtime-store";

/** Existing graph ceilings, not another runtime configuration surface. */
export const RECALL_LIMITS = Object.freeze({ pageBytes: 128 * 1024, records: 64, references: 1024, depth: 32, pending: 512, deliveredBytes: 2 * 1024 * 1024 });
type Kind = "record" | "source";
type Pending = { kind: Kind; id: string; depth: number; edge?: OwnerRecordEdge; parent?: OwnerRecallParent };
export type RecallIssue = "missing" | "denied" | "unsupported" | "too_large" | "unavailable" | "depth_limit" | "record_limit" | "reference_limit" | "pending_limit";
export interface RecallNode { readonly id: string; readonly kind: Kind; readonly status: "ok" | RecallIssue; readonly [key: string]: unknown }
export interface RecallState {
  readonly rootId: string; readonly scope: RuntimeScope; readonly upperRevision: string;
  readonly owner?: OwnerRecallCut;
  readonly pending: Pending[]; readonly visited: Set<string>;
  records: number; references: number; deliveredBytes: number; complete: boolean;
}
export interface RecallPage {
  readonly status: "ok"; readonly rootId: string; readonly nodes: readonly RecallNode[];
  readonly complete: boolean; readonly traversalExhausted: boolean; readonly cursor?: string;
}
export type RecallStart = { status: "found"; state: RecallState } | { status: "missing" | "ambiguous" | "unavailable" };
export function recallToolResult(page: RecallPage) {
  return { content: [{ type: "text" as const, text: JSON.stringify(page) }], details: { status: page.status, complete: page.complete } };
}
function bytes(page: RecallPage): number { return Buffer.byteLength(JSON.stringify(recallToolResult(page))); }
function failure(reply: Exclude<RuntimeResult<unknown>, { status: "ok" }>): RecallIssue {
  return reply.code === "TOO_LARGE" ? "too_large" : reply.code === "UNSUPPORTED_SCHEMA" || reply.code === "INCOMPATIBLE_WIRE" ? "unsupported" : "unavailable";
}
function item(scope: RuntimeScope, kind: InputManifest[number]["kind"], id: string, contentDigest: string, classification: InputManifest[number]["classification"]): InputManifest[number] {
  const policyScope: PolicyScope = { ...scope, nativeGeneration: scope.nativeGeneration ?? undefined };
  return { scope: policyScope, kind, id, contentDigest, classification };
}
export function recordReadManifest(h: RecordHeader): InputManifest {
  return [item(h.scope, h.kind, h.id, h.payloadDigest, h.admittedClassification)];
}
export function sourceReadManifest(h: CapturedSourceHeader): InputManifest {
  return [item(h.scope, "read", h.target.advancementId, h.target.deliveredMessagesDigest.value, { kind: "not_configured" }),
    item(h.scope, "source", h.binding.source.entryId, h.binding.source.contentDigest, { kind: "not_configured" })];
}
/** Only metadata crosses candidate scopes. Any uncertainty prevents arbitrary selection. */
export async function startRecall(access: SessionAccess, rootId: string, current: () => void): Promise<RecallStart> {
  const scopes = await access.discoverScopes(); current();
  const matches: { scope: RuntimeScope; upperRevision: string; kind: Kind; owner?: OwnerRecallCut }[] = [];
  const owners = new Set<string>();
  for (const scope of scopes) {
    current(); const scoped = access.forScope(scope);
    const record = await scoped.readRecordHeader(rootId, null); current();
    if (record.status !== "ok") return { status: "unavailable" };
    const source = await scoped.readSourceHeader(rootId, record.result.upperRevision); current();
    if (source.status !== "ok") return { status: "unavailable" };
    if (record.result.header) matches.push({ scope, upperRevision: record.result.upperRevision, kind: "record" });
    if (source.result.header) matches.push({ scope, upperRevision: source.result.upperRevision, kind: "source" });
    const { nativeGeneration: _generation, ...owner } = scope, ownerKey = JSON.stringify(owner);
    if (scoped.ownerRecall && !owners.has(ownerKey)) {
      owners.add(ownerKey);
      try {
        const found = await scoped.ownerRecall.lookup(rootId); current();
        if (found.header) matches.push({ scope, upperRevision: found.context.cut, kind: "record", owner: found.context });
      } catch { current(); return { status: "unavailable" }; }
    }
  }
  if (matches.length !== 1) return { status: matches.length ? "ambiguous" : "missing" };
  const match = matches[0];
  return { status: "found", state: { rootId, scope: match.scope, upperRevision: match.upperRevision, ...(match.owner ? { owner: match.owner } : {}),
    pending: [{ kind: match.kind, id: rootId, depth: 0 }], visited: new Set(), records: 0, references: 0, deliveredBytes: 0, complete: true } };
}
/** Explicit alternative disclosure authority. Protected header/body reads remain scoped. */
export interface RecallExposure {
  expose(manifest: InputManifest, digest: string, node: RecallNode, header: RecordHeader | CapturedSourceHeader): Promise<RecallNode>;
  fits?(page: RecallPage): boolean;
}
async function readNode(access: Pick<SessionAccess, "forScope">, scoped: SessionScopeAccess, state: RecallState, next: Pending, current: () => void, exposure?: RecallExposure): Promise<{ node: RecallNode; children: Pending[] }> {
  const fail = (status: RecallIssue) => ({ node: { id: next.id, kind: next.kind, status }, children: [] });
  if (next.depth > RECALL_LIMITS.depth) return fail("depth_limit");
  if (next.kind === "record" && state.records >= RECALL_LIMITS.records) return fail("record_limit");
  try {
    current();
    if (state.owner) {
      // Owner recall is an actor route, never an alternative worker exposure.
      if (exposure || !scoped.ownerRecall) return fail("unavailable");
      if (next.kind === "source") {
        if (next.edge?.kind !== "terminal" || !next.parent) return fail("unavailable");
        const reader = access.forScope(next.edge.reference.scope).ownerRecall;
        if (!reader) return fail("unavailable");
        const node = await reader.terminal(state.owner, next.edge.reference, next.parent); current();
        return node ? { node, children: [] } : fail("missing");
      }
      const result = await scoped.ownerRecall.record(state.owner, next.id, next.edge?.kind === "memory" ? next.edge : undefined); current();
      if (!result) return fail("missing");
      const children: Pending[] = result.header.lineage.map((edge, slot) => ({ kind: edge.kind === "memory" ? "record" : "source",
        id: edge.kind === "memory" ? edge.id : edge.reference.source.entryId, depth: next.depth + 1, edge,
        parent: { id: result.header.id, integrity: result.header.integrityDigest, slot } }));
      return { node: result.node, children };
    }
    if (next.kind === "source") {
      const lookup = await scoped.readSourceHeader(next.id, state.upperRevision); current();
      if (lookup.status !== "ok") return fail(failure(lookup));
      const header = lookup.result.header;
      if (!header) return fail("missing");
      const body = await scoped.readSourceBound(header, state.upperRevision); current();
      if (body.status !== "ok") return fail(failure(body));
      if (!body.result) return fail("missing");
      const node: RecallNode = { id: next.id, kind: "source", status: "ok", representation: "accepted_delivery", binding: body.result.header.binding, rawJson: body.result.rawJson };
      const exposed = exposure ? await exposure.expose(sourceReadManifest(header), header.binding.source.contentDigest, node, header)
        : await scoped.exposeRecall(sourceReadManifest(header), header.binding.source.contentDigest, () => node); current();
      return { node: exposed, children: [] };
    }
    const lookup = await scoped.readRecordHeader(next.id, state.upperRevision); current();
    if (lookup.status !== "ok") return fail(failure(lookup));
    const header = lookup.result.header;
    if (!header) return fail("missing");
    const body = await scoped.readRecordBound(header, state.upperRevision); current();
    if (body.status !== "ok") return fail(failure(body));
    if (!body.result) return fail("missing");
    const record = body.result.record, derivation = record.derivation;
    const sources = derivation.kind === "observation" ? derivation.sources.map(s => s.entryId) : [];
    const parents = derivation.kind === "observation" ? [] : derivation.kind === "consolidated_reflection" ? [...derivation.reflectionIds] : [...derivation.observationIds];
    const node: RecallNode = { id: next.id, kind: "record", status: "ok", recordKind: header.kind, record, parents, sources };
    const exposed = exposure ? await exposure.expose(recordReadManifest(header), header.payloadDigest, node, header)
      : await scoped.exposeRecall(recordReadManifest(header), header.payloadDigest, () => node); current();
    return { node: exposed, children: [...parents.map(id => ({ kind: "record" as const, id, depth: next.depth + 1 })), ...sources.map(id => ({ kind: "source" as const, id, depth: next.depth + 1 }))] };
  } catch (error) {
    current();
    const message = error instanceof Error ? error.message : "";
    return fail(message === "OM_RECALL_DENIED" ? "denied" : message === "OM_RECALL_TOO_LARGE" ? "too_large"
      : message === "OM_RECALL_UNSUPPORTED" ? "unsupported" : "unavailable");
  }
}
/** Shared finite expansion rule; callers retain their own scoped node identity. */
export function recallExpansionLimit(references: number, children: number, pendingAfter: number): "reference_limit" | "pending_limit" | undefined {
  if (references + children > RECALL_LIMITS.references) return "reference_limit";
  if (pendingAfter > RECALL_LIMITS.pending) return "pending_limit";
  return undefined;
}
function pendingKey(next: Pending): string {
  // Source IDs alone do not identify mixed-origin evidence. Include the exact
  // scope, origin and source digest, while sharing owner-local memory ancestry.
  return next.edge?.kind === "terminal" ? `source:${JSON.stringify(next.edge.reference)}` : `${next.kind}:${next.id}`;
}
/** State retains IDs, exact provenance metadata and counters, never payloads.
 * A body that does not fit is reread at the same cut on the next page. */
export async function readRecallPage(access: Pick<SessionAccess, "forScope">, state: RecallState, nextCursor: string, current: () => void, exposure?: RecallExposure, pageFits?: (page: RecallPage) => boolean): Promise<RecallPage> {
  const scoped = access.forScope(state.scope), nodes: RecallNode[] = [];
  function page(cursor = true): RecallPage {
    return { status: "ok", rootId: state.rootId, nodes, complete: state.complete && state.pending.length === 0,
      traversalExhausted: state.pending.length === 0, ...(cursor && state.pending.length ? { cursor: nextCursor } : {}) };
  }
  const fits = (value: RecallPage) => bytes(value) <= RECALL_LIMITS.pageBytes
    && exposure?.fits?.(value) !== false && pageFits?.(value) !== false;
  while (state.pending.length) {
    current(); const next = state.pending[0], key = pendingKey(next);
    if (state.visited.has(key)) { state.pending.shift(); continue; }
    let { node, children } = await readNode(access, scoped, state, next, current, exposure); current();
    let fresh = children.filter(c => !state.visited.has(pendingKey(c)) && !state.pending.some(p => pendingKey(p) === pendingKey(c)));
    const limit = recallExpansionLimit(state.references, children.length, state.pending.length - 1 + fresh.length);
    if (limit) node = { ...node, expansion: limit };
    let dataBytes = node.status === "ok" ? Buffer.byteLength(JSON.stringify(node)) : 0;
    // Never truncate an individual record/source or exceed the aggregate budget.
    if (dataBytes + state.deliveredBytes > RECALL_LIMITS.deliveredBytes || !fits({ ...page(), nodes: [node] })) {
      node = { id: next.id, kind: next.kind, status: "too_large" }; children = []; fresh = []; dataBytes = 0;
    }
    if (!fits({ ...page(), nodes: [...nodes, node] })) {
      if (!nodes.length) throw new Error("OM_RECALL_UNAVAILABLE");
      break;
    }
    state.pending.shift(); state.visited.add(key);
    if (node.status !== "ok" || limit) state.complete = false;
    // Count consumed distinct records regardless of outcome, not page-boundary
    // rereads or the remaining nodes refused after the ceiling is reached.
    if (next.kind === "record" && state.records < RECALL_LIMITS.records) state.records++;
    state.deliveredBytes += dataBytes;
    if (!limit) { state.references += children.length; state.pending.push(...fresh); }
    nodes.push(node);
  }
  current(); const result = page();
  if (!fits(result)) throw new Error("OM_RECALL_UNAVAILABLE");
  current();
  return result;
}
