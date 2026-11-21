import { randomUUID } from "node:crypto";
import { canonical } from "./worker-input.ts";
import type { SessionScopeAccess } from "./host/session-access.ts";
import type { MaintenanceCandidateRequest, MaintenanceCandidateResult } from "@efpiva/observational-memory/maintenance-candidate";
import type { FullReadReference, MaintenanceRecorderInvocation } from "@efpiva/observational-memory/maintenance-recording-wire";
import type { InputManifest } from "@efpiva/observational-memory/policy/types";
import type { RecordHeader, CapturedSourceHeader, MemoryRecord } from "@efpiva/observational-memory/runtime-store";
import type { RecordMembership } from "@efpiva/observational-memory/membership-store-wire";
import { readRecallPage, recordReadManifest } from "./recall-reader.ts";
import type { RecallPage, RecallState } from "./recall-reader.ts";
import type { createMaintenanceInputLedger } from "./maintenance-worker-input.ts";

type Ledger = ReturnType<typeof createMaintenanceInputLedger>;
export interface MaintenanceFullRead {
  readonly header: RecordHeader; readonly record: MemoryRecord; readonly membership: RecordMembership;
  readonly reference: FullReadReference;
}
export function immutable<T>(value: T): T {
  if (value && typeof value === "object") { Object.values(value).forEach(immutable); Object.freeze(value); }
  return value;
}
/** Read/search assembly only. Does not publish or allocate stored records. */
export function createMaintenanceTools(input: {
  request: MaintenanceCandidateRequest; candidate: Extract<MaintenanceCandidateResult,{ status: "candidate" }>;
  access: SessionScopeAccess; ledger: Ledger; current(): void;
  recorder(): MaintenanceRecorderInvocation;
  maxSearchCalls: number; maxSearchResults: number;
}) {
  const { request, access, ledger, current } = input, cut = request.snapshot.cut;
  let manifest: InputManifest = immutable(input.candidate.inputInventory.map(({ role,...rest }) => ({ kind: role,...rest })));
  const reads = new Map<string,MaintenanceFullRead>();
  const sourceFacts = new Map<string,CapturedSourceHeader>();
  type Traversal = { roots: readonly string[]; states: RecallState[]; index: number };
  const cursors = new Map<string,Traversal>(); let cursorCount = 0, searchCount = 0;
  function merge(extra: InputManifest) {
    const entries = new Map(manifest.map(m => [`${m.kind}:${m.id}`,m]));
    for (const m of extra) {
      const key = `${m.kind}:${m.id}`, prior = entries.get(key);
      if (prior && canonical(prior) !== canonical(m)) throw new Error("OM_MAINTENANCE_MANIFEST_CONFLICT");
      entries.set(key,m);
    }
    const next = [...entries.values()];
    if (next.length > 128 || Buffer.byteLength(JSON.stringify(next)) > 256*1024) throw new Error("OM_MAINTENANCE_CAPACITY");
    manifest = immutable(next);
  }
  async function guard<T>(operation: () => T | Promise<T>, final = false): Promise<T> {
    if (!final) current(); const boundary = access.createStagePolicy(manifest);
    try {
      const returned = await boundary.guard({ action: "model_request", manifest }, operation);
      if (!final) current(); if (returned.status !== "allowed") throw new Error("OM_MAINTENANCE_POLICY_REFUSED");
      return returned.value;
    } finally { boundary.dispose(); }
  }
  async function evidence(header: RecordHeader, record: MemoryRecord): Promise<MaintenanceFullRead> {
    const membership = await access.readMemoryMemberships({ processingStart: request.snapshot.processingStart, cut, headers: [header] }); current();
    if (membership.length !== 1 || membership[0].state === "not_yet_in_window") throw new Error("OM_MAINTENANCE_MEMBERSHIP_REFUSED");
    const reference: FullReadReference = { scope: input.candidate.recorderRequest.scope, id: header.id, recordKind: header.kind, state: membership[0].state };
    return immutable({ header, record, membership: membership[0], reference });
  }
  return Object.freeze({
    async initial() {
      for (const reference of input.candidate.recorderRequest.references) {
        const body = request.bodies.find(b => b.header.id === reference.id);
        if (!body) throw new Error("OM_MAINTENANCE_MISSING_INITIAL");
        const fact = await evidence(body.header,body.record);
        if (JSON.stringify(fact.reference) !== JSON.stringify(reference)) throw new Error("OM_MAINTENANCE_INITIAL_MISMATCH");
        reads.set(reference.id,fact);
      }
    },
    manifest: () => manifest,
    facts: () => immutable([...reads.values()]),
    sources: () => immutable([...sourceFacts.values()]),
    guard,
    async deliver(callId: string, name: string, value: unknown, extra: InputManifest = [], facts: readonly MaintenanceFullRead[] = [], sources: readonly CapturedSourceHeader[] = []) {
      current(); const encoded = JSON.stringify(value);
      ledger.deliver(callId,name,encoded); // Reservation is never refunded.
      merge(extra); await guard(() => undefined); current();
      const fresh = facts.filter(f => !reads.has(f.header.id));
      if (fresh.length) {
        const registered = await input.recorder().registerFullReads(fresh.map(f => f.reference)); current();
        if (registered.status !== "ok") throw new Error("OM_MAINTENANCE_REGISTRATION_REFUSED");
        for (const f of fresh) reads.set(f.header.id,f);
      }
      for (const h of sources) sourceFacts.set(h.binding.source.entryId,h);
      return { content: [{ type: "text" as const, text: encoded }], details: { status: "delivered" } };
    },
    async search(args: Record<string,unknown>) {
      current();
      if (++searchCount > input.maxSearchCalls) return { value: { status: "unavailable", code: "search_limit", cut }, manifest: [] as InputManifest };
      const result = await access.searchMemoryHeaders({ text: args.query as string, limit: Math.min((args.limit as number | undefined) ?? 8,input.maxSearchResults,8),
        maxRecords: 64, upperRevision: cut }); current();
      if (result.status !== "ok") return { value: { ...result, cut }, manifest: [] as InputManifest };
      if (result.upperRevision !== cut) throw new Error("OM_MAINTENANCE_CUT_MISMATCH");
      const headers = result.hits.map(h => h.header);
      const memberships = await access.readMemoryMemberships({ processingStart: request.snapshot.processingStart, cut, headers }); current();
      if (memberships.length !== headers.length) throw new Error("OM_MAINTENANCE_MEMBERSHIP_REFUSED");
      const hits: unknown[] = [], inventory: InputManifest[number][] = []; let unavailableBodies = 0;
      for (const [i,hit] of result.hits.entries()) {
        current(); const state = memberships[i].state;
        if (state === "not_yet_in_window" || (args.kind && args.kind !== hit.header.kind)
          || (args.state === "active" && state !== "active") || (args.state === "inactive" && state === "active")) continue;
        const body = await access.readRecordBound(hit.header,cut); current();
        if (body.status !== "ok" || !body.result) { unavailableBodies++; continue; }
        // Bounded excerpt, never a full-read reference or silently shortened full record.
        let snippet = "";
        for (const point of body.result.record.text) { if (Buffer.byteLength(snippet + point) > 512) break; snippet += point; }
        hits.push({ id: hit.header.id, kind: hit.header.kind, state, snippet, excerpt: snippet !== body.result.record.text });
        inventory.push(...recordReadManifest(hit.header));
      }
      return { value: { status: "ok", availability: "partial", partialReasons: [...result.partialReasons,"filtered_bounded_top_set",...(unavailableBodies ? ["body_unavailable"] : [])], cut,
        examined: result.examined, missing: result.missing, hasMore: result.hasMore, hits }, manifest: inventory as InputManifest };
    },
    async read(args: Record<string,unknown>) {
      current(); const roots = immutable([...(args.ids as string[])]);
      let traversal: Traversal;
      if (args.cursor !== undefined) {
        const found = cursors.get(args.cursor as string);
        if (!found || JSON.stringify(found.roots) !== JSON.stringify(roots)) return { value: { status: "unavailable", code: "invalid_cursor", cut }, manifest: [] as InputManifest, facts: [], sources: [] };
        cursors.delete(args.cursor as string); traversal = found;
      } else {
        if (cursorCount >= 128) return { value: { status: "unavailable", code: "cursor_limit", cut }, manifest: [] as InputManifest, facts: [], sources: [] };
        const states: RecallState[] = [];
        for (const rootId of roots) {
          const record = await access.readRecordHeader(rootId,cut); current();
          if (record.status !== "ok" || record.result.upperRevision !== cut) throw new Error("OM_MAINTENANCE_HEADER_REFUSED");
          let kind: "record" | "source" = "record";
          if (!record.result.header) {
            const source = await access.readSourceHeader(rootId,cut); current();
            if (source.status !== "ok" || source.result.upperRevision !== cut) throw new Error("OM_MAINTENANCE_HEADER_REFUSED");
            if (source.result.header) kind = "source";
          }
          states.push({ rootId, scope: request.snapshot.scope, upperRevision: cut, pending: [{ kind, id: rootId, depth: 0 }], visited: new Set(), records: 0, references: 0, deliveredBytes: 0, complete: true });
        }
        traversal = { roots,states,index: 0 };
      }
      const cursor = randomUUID(), facts = new Map<string,{ manifest: InputManifest; header: RecordHeader | CapturedSourceHeader }>();
      const envelope = (page: RecallPage) => ({ status: "ok", cut, roots, page,
        complete: page.traversalExhausted && traversal.index === traversal.states.length - 1 && page.complete,
        ...(!page.traversalExhausted || traversal.index < traversal.states.length - 1 ? { cursor } : {}) });
      const page = await readRecallPage({ forScope: () => access },traversal.states[traversal.index],cursor,current,{
        async expose(manifest,_digest,node,header) { current(); facts.set(`${node.kind}:${node.id}`,{ manifest,header }); return node; },
        fits: page => ledger.fits(JSON.stringify(envelope(page))),
      }); current();
      const envelopeValue = envelope(page);
      if (page.traversalExhausted) traversal.index++;
      const value = { ...envelopeValue, complete: traversal.states.every(s => s.complete) && traversal.index === traversal.states.length,
        ...((traversal.index < traversal.states.length) ? { cursor } : { cursor: undefined }) };
      if (traversal.index < traversal.states.length) {
        if (++cursorCount > 128 || cursors.size >= 128) throw new Error("OM_MAINTENANCE_CAPACITY");
        cursors.set(cursor,traversal);
      }
      const manifest: InputManifest[number][] = [], full: MaintenanceFullRead[] = [], sources: CapturedSourceHeader[] = [];
      for (const node of page.nodes) {
        if (node.status !== "ok") continue;
        const fact = facts.get(`${node.kind}:${node.id}`); if (!fact) throw new Error("OM_MAINTENANCE_MISSING_FACT");
        manifest.push(...fact.manifest);
        if (node.kind === "record") {
          const header = fact.header as RecordHeader;
          if (header.kind === request.recordKind) full.push(await evidence(header,node.record as MemoryRecord));
        } else sources.push(fact.header as CapturedSourceHeader);
      }
      current(); return { value, manifest, facts: full, sources };
    },
  });
}
