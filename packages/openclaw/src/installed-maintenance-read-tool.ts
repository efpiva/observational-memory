// Private callable adapter only. No worker/session registration or model dispatch.
import { randomUUID } from "node:crypto";
import { id } from "@efpiva/observational-memory/admission-wire";
import { policyScope, scope as recorderScope } from "@efpiva/observational-memory/recording-wire";
import { captureRuntimeRequest, validateRuntimeReply } from "@efpiva/observational-memory/runtime-store-wire";
import type { OwnerFullReadInput } from "@efpiva/observational-memory/bridge";
import type { GuardRequest, InputManifest, InstalledMaintenanceToolDeliveryRequest, MaintenanceDeliveryEvidence, PolicyFactory, PolicyHost, PolicyScope } from "@efpiva/observational-memory/policy/types";
import { POLICY_LIMITS } from "@efpiva/observational-memory/policy/types";
import type { RuntimeScope } from "@efpiva/observational-memory/runtime-store";
import type { prepareSessionOwnerMaintenance } from "./host/session-owner-maintenance.ts";
import type { OwnerMemoryNode, OwnerTerminalNode } from "./host/session-owner-lineage.ts";
import { createPolicyBoundary } from "./policy/boundary.ts";
import { maintenanceDisclosureRequest } from "./policy/installed-maintenance-binding.ts";
import { deliveryCommitment, deliveryHash, evidenceKey } from "./policy/maintenance-tool-delivery-binding.ts";
import { immutable } from "./maintenance-tools.ts";
import { RECALL_LIMITS, recallExpansionLimit } from "./recall-reader.ts";
import { prepareStageArguments } from "./workers-schema.ts";
import { inputHash } from "./worker-input.ts";
import { responsesToolId } from "./responses-content.ts";
import { checkedSearchResult } from "./installed-maintenance-search-evidence.ts";
import type { createInstalledMaintenanceSearch } from "./installed-maintenance-search-tool.ts";
import type { createMaintenanceInputLedger } from "./maintenance-worker-input.ts";

type Prepared = Extract<Awaited<ReturnType<typeof prepareSessionOwnerMaintenance>>, { status: "prepared" }>;
type EvidenceNode = OwnerMemoryNode | OwnerTerminalNode;
type Path = { root: string; slots: number[]; kind: "record" | "source"; id: string };
type Traversal = { roots: readonly string[]; pending: Path[]; visited: Set<string>; complete: boolean };
type OutputNode = { id: string; kind: "record" | "source"; status: string; [key: string]: unknown };
type Receipt = { tool: "read_memory" | "search_memory"; callId: string; argumentsDigest: string; outputBytes: number; outputDigest: string; keys: readonly string[] };
type Delivery = InstalledMaintenanceToolDeliveryRequest["delivery"];
const refuse = (): never => { throw Error("OM_MAINTENANCE_READ_REFUSED"); };
const same = (a: unknown, b: unknown) => deliveryHash("compare", a) === deliveryHash("compare", b);

type ReadToolInput = {
  prepared: Prepared; scope: Readonly<RuntimeScope>; worker: { agentId: string; provider: string; model: string };
  invocationId: string; ledger: Pick<ReturnType<typeof createMaintenanceInputLedger>, "claim" | "fits" | "deliver">;
  host: PolicyHost; policyFactory?: PolicyFactory; current(): void; admit?(): void;
  search?: Awaited<ReturnType<typeof createInstalledMaintenanceSearch>>;
};
/** A checked initial grant is deliberately renewed here; it cannot authorize a
 * dynamic result. The host must independently support exact tool delivery. */
export async function createInstalledMaintenanceReadTool(input: ReadToolInput) {
  try { return await prepareReadTool(input); }
  catch { try { input.prepared.dispose(); } catch { /* No retry. */ } return refuse(); }
}
async function prepareReadTool(input: ReadToolInput) {
  const { prepared, ledger } = input, invocationId = id(input.invocationId);
  const scope = immutable(policyScope(recorderScope(input.scope, false))), worker = immutable({ ...input.worker });
  const initial = immutable(maintenanceDisclosureRequest(prepared.candidate, scope, worker)), identity = initial.disclosure.identity;
  if (!same(identity, prepared.pressure.identity)) return refuse();
  const descriptor = prepared.candidate.tools.find(t => t.name === "read_memory"); if (!descriptor) return refuse();
  let closed = false, executing = false, cursorCount = 0, records = 0, references = 0, deliveredBytes = 0;
  let activeSignal: AbortSignal | undefined;
  const cursors = new Map<string, Traversal>(), evidence = new Map<string, MaintenanceDeliveryEvidence>();
  const sourceManifests = new Map<string, InputManifest>(), receipts: Receipt[] = [];
  const supports = new Map<string,OwnerFullReadInput>();
  const registered = new Set(prepared.candidate.recorderRequest.references.map(r => r.id));
  function close() {
    closed = true; cursors.clear(); evidence.clear(); sourceManifests.clear(); supports.clear(); receipts.length = 0;
    try { prepared.dispose(); } catch { /* No retry or native exception disclosure. */ }
  }
  function current() { input.current(); if (executing) input.admit?.(); if (closed || activeSignal?.aborted) return refuse(); }
  function admit() { current(); input.admit?.(); }
  async function renew() {
    current(); await prepared.renew(); current();
    if (!same(maintenanceDisclosureRequest(prepared.candidate, scope, worker), initial)) return refuse();
  }
  // Retain actual host receivers, but put the exact method-owned request behind
  // the boundary. Neither tool arguments nor the model can supply a grant.
  type HandoffFence = { check(): void; dispose(): void };
  async function guard<T>(bound: PolicyScope, request: GuardRequest, effect: () => Promise<T>, retained?: HandoffFence[]): Promise<T> {
    await renew(); current();
    let invalidated = false;
    const host: PolicyHost = {
      apiVersion: 3, installedMaintenanceDisclosureVersion: input.host.installedMaintenanceDisclosureVersion,
      installedMaintenanceToolDeliveryVersion: input.host.installedMaintenanceToolDeliveryVersion,
      installedMaintenanceSearchDeliveryVersion: input.host.installedMaintenanceSearchDeliveryVersion,
      resolvePolicyContext(s) { current(); return input.host.resolvePolicyContext(s); },
      authorizeAccess(binding) { current(); return same(binding.request, request) && same(binding.context.scope, bound)
        ? input.host.authorizeAccess(binding) : { status: "denied" }; },
      attachExposure: () => ({ status: "denied" }), resolveStorage: () => ({ status: "denied" }),
      subscribeInvalidation(s, invalidate) { current(); return input.host.subscribeInvalidation(s, () => { invalidated = true; invalidate(); }); },
    };
    const made = createPolicyBoundary(bound, host, input.policyFactory);
    if (made.status !== "allowed") return refuse();
    // Keep every final grant's invalidation fence alive across later grants and
    // synchronous teardown. The flag survives our own boundary disposal.
    retained?.push({ check() { input.current(); if (invalidated) return refuse(); }, dispose: () => made.value.dispose() });
    try {
      const result = await made.value.guard(request, async () => { await renew(); current(); return effect(); });
      current(); if (result.status !== "allowed") return refuse(); return result.value;
    } finally { if (!retained) made.value.dispose(); }
  }
  function capacity(extra?: unknown) {
    const metadata = { evidence: [...evidence.values()], manifests: [...sourceManifests], receipts, cursors: [...cursors.values()].map(t => ({ ...t, visited: [...t.visited] })), extra };
    if (evidence.size > POLICY_LIMITS.manifestItems || cursors.size > 128 || Buffer.byteLength(JSON.stringify(metadata)) > POLICY_LIMITS.manifestBytes) return refuse();
  }
  function request(receipt: Receipt, part: "owner" | "source", selected: string | null = null): InstalledMaintenanceToolDeliveryRequest {
    const items = receipt.keys.map(k => evidence.get(k) ?? refuse());
    const delivery: Delivery = immutable({ version: 1, initial, invocationId, callId: receipt.callId, projectedCallId: responsesToolId(receipt.callId), tool: receipt.tool,
      argumentsDigest: receipt.argumentsDigest, outputBytes: receipt.outputBytes, outputDigest: receipt.outputDigest,
      evidence: items, evidenceDigest: deliveryHash("evidence", items), part, selected });
    const manifest: InputManifest = part === "source" ? sourceManifests.get(selected!) ?? refuse() : immutable([{ kind: "read", id: "om-installed-maintenance-tool-delivery-v1", scope,
      contentDigest: deliveryCommitment(delivery), classification: { kind: "not_configured" } }]);
    return immutable({ action: "installed_maintenance_tool_delivery", manifest, delivery });
  }
  async function authorize<T>(receipt: Receipt, effect: () => Promise<T>, retained?: HandoffFence[]) {
    const sources = receipt.keys.map(k => evidence.get(k) ?? refuse()).filter((e): e is Extract<MaintenanceDeliveryEvidence, { kind: "terminal_source" }> => e.kind === "terminal_source");
    async function source(at: number): Promise<T> {
      if (at === sources.length) { await renew(); current(); return effect(); }
      const e = sources[at], bound = policyScope(recorderScope(e.scope, true));
      return guard(bound, request(receipt, "source", e.key), () => source(at + 1), retained);
    }
    return guard(scope, request(receipt, "owner"), () => source(0), retained);
  }
  function remember(e: MaintenanceDeliveryEvidence, manifest?: InputManifest) {
    const prior = [...evidence.values()].find(p => p.kind === e.kind && ("id" in p && "id" in e ? p.id === e.id
      : p.kind === "terminal_source" && e.kind === "terminal_source" && p.sourceId === e.sourceId && same(p.scope, e.scope) && p.originDigest === e.originDigest && p.manifestDigest === e.manifestDigest));
    if (prior && !same(prior, e)) return refuse();
    evidence.set(e.key, immutable(e));
    if (manifest) { const prior = sourceManifests.get(e.key); if (prior && !same(prior, manifest)) return refuse(); sourceManifests.set(e.key, immutable(manifest)); }
    capacity();
  }
  function validate(node: EvidenceNode) {
    const owner = identity.owner;
    if (node.kind === "memory") {
      if (node.header.admittedClassification.kind !== "not_configured" || node.record.metadata.admittedClassification.kind !== "not_configured"
        || node.record.metadata.proposedClassification.kind !== "not_configured" || node.membership.state === "not_yet_in_window"
        || (node.membership.event !== null && BigInt(node.membership.event.revision) > BigInt(identity.viewVersion))) return refuse();
      const args = { databasePath: "/protected/validation-only", scope: input.scope, header: node.header, upperRevision: identity.cut, maxBytes: 2 * 1024 * 1024 };
      const captured = captureRuntimeRequest("read_owner_record_bound", args);
      validateRuntimeReply(JSON.stringify({ wireVersion: 3, status: "ok", operation: captured.operation, scope: input.scope, result: { header: node.header, record: node.record } }), captured);
      const memberships = { databasePath: args.databasePath, scope: input.scope, owner, window: identity.window, cut: identity.cut, headers: [node.header] };
      const m = captureRuntimeRequest("read_owner_memberships", memberships);
      validateRuntimeReply(JSON.stringify({ wireVersion: 3, status: "ok", operation: m.operation, scope: input.scope, result: [node.membership] }), m);
    } else {
      const args = { databasePath: "/protected/validation-only", scope: node.header.reference.scope, owner, header: node.header, maxBytes: 8 * 1024 * 1024 };
      const captured = captureRuntimeRequest("read_terminal_source_bound", args);
      validateRuntimeReply(JSON.stringify({ wireVersion: 3, status: "ok", operation: captured.operation, scope: args.scope, result: { header: node.header, body: node.body } }), captured);
    }
  }
  async function resolve(path: Path): Promise<EvidenceNode | null> {
    current(); let node: EvidenceNode | null = await prepared.readNode(path.root); current();
    for (const slot of path.slots) { if (!node || node.kind !== "memory") return refuse(); node = await prepared.readEdge(node, slot); current(); }
    if (node) validate(node); return node;
  }
  function output(node: EvidenceNode): OutputNode {
    return node.kind === "memory" ? { id: node.header.id, kind: "record", status: "ok", recordKind: node.header.kind, state: node.membership.state, record: node.record }
      : { id: node.header.reference.source.entryId, kind: "source", status: "ok", representation: node.header.container.kind,
        source: node.header.reference.source, origin: node.header.reference.origin, rawJson: node.body,
        ...(node.header.container.kind !== "accepted" ? { provenance: { kind: "historical_snapshot", acceptance: "acceptance_unknown" } } : {}) };
  }
  function fact(node: EvidenceNode, shown: OutputNode): MaintenanceDeliveryEvidence {
    const serialized = JSON.stringify(shown), common = { nodeDigest: inputHash(serialized), nodeBytes: Buffer.byteLength(serialized) };
    const unsigned = node.kind === "memory" ? { kind: "owner_record" as const, owner: identity.owner, window: identity.window, cut: identity.cut, id: node.header.id,
      recordKind: node.header.kind, integrityDigest: node.header.integrityDigest, payloadDigest: node.header.payloadDigest, membershipDigest: deliveryHash("membership", node.membership), classification: { kind: "not_configured" as const }, ...common }
      : { kind: "terminal_source" as const, scope: node.header.reference.scope, sourceId: node.header.reference.source.entryId, sourceDigest: node.header.reference.source.contentDigest,
        originDigest: deliveryHash("origin", node.header.reference.origin), containerDigest: deliveryHash("container", node.header.container), manifestDigest: deliveryHash("manifest", node.integrityManifest), ...common };
    return immutable({ ...unsigned, key: evidenceKey(unsigned) });
  }
  try { await guard(scope, initial, async () => undefined); } catch { close(); return refuse(); }
  return Object.freeze({ name: "read_memory" as const, label: "Read memory", description: descriptor.description, parameters: descriptor.inputSchema,
    prepareArguments: (value: unknown) => prepareStageArguments(descriptor.inputSchema, value),
    dispose: close,
    /** Clean-terminal renewal is content-free and does not claim consumption. */
    async renew() { try { await guard(scope, initial, async () => undefined); for (const receipt of receipts) await authorize(receipt, async () => undefined); current(); } catch { close(); return refuse(); } },
    /** Acquire only after the worker's outer renewals and awaited teardown.
     * No protected value leaves here. The one-shot synchronous release covers
     * later promise continuations, all delivered grants and final cleanup. */
    async prepareHandoff() {
      const retained: HandoffFence[] = []; let used = false;
      function dispose() { for (const fence of retained) fence.dispose(); }
      try {
        await guard(scope, initial, async () => undefined, retained);
        for (const receipt of receipts) await authorize(receipt, async () => undefined, retained);
        current();
        return Object.freeze({
          release<T>(value: T, teardown: () => void): T {
            try {
              if (used) return refuse(); used = true;
              current(); for (const fence of retained) fence.check();
              teardown(); dispose();
              // Teardown may synchronously invalidate a different grant. Check
              // all retained flags even after their subscriptions are removed.
              for (const fence of retained) fence.check();
              return value;
            } finally { dispose(); }
          },
          dispose() { used = true; dispose(); },
        });
      } catch { dispose(); close(); return refuse(); }
    },
    fullReads() { current(); return Object.freeze([...supports.values()]); },
    async feedback(callId: string, name: string, result: unknown) {
      try { admit(); await guard(scope, initial, async()=>undefined); for(const receipt of receipts) await authorize(receipt,async()=>undefined);
        admit(); const encoded=JSON.stringify(result); ledger.deliver(callId,name,encoded); admit();
        return immutable({content:[{type:"text" as const,text:encoded}],details:result});
      } catch { close(); return refuse(); }
    },
    async executeSearch(callId: string, value: unknown, signal?: AbortSignal) {
      try {
        admit(); if(executing || signal?.aborted || input.host.installedMaintenanceSearchDeliveryVersion!==1 || !input.search) return refuse();
        executing=true; activeSignal=signal;
        const descriptor=prepared.candidate.tools.find(t=>t.name==="search_memory") ?? refuse();
        const args=immutable(prepareStageArguments(descriptor.inputSchema,value)); ledger.claim(callId,"search_memory",args);
        await renew(); for(const prior of receipts)await authorize(prior,async()=>undefined); admit(); const product=await input.search.search(args); admit();
        const checked=checkedSearchResult(product,identity,Math.min((args.limit as number|undefined)??8,prepared.searchLimits.maxResults,8));
        if(!ledger.fits(checked.encoded))return refuse();
        for(const e of checked.evidence)remember(e);
        const receipt:Receipt=immutable({tool:"search_memory",callId,argumentsDigest:deliveryHash("arguments",args),outputBytes:Buffer.byteLength(checked.encoded),outputDigest:inputHash(checked.encoded),keys:[...evidence.keys()]});
        capacity(receipt);
        const result=await authorize(receipt,async()=>{await renew();admit();ledger.deliver(callId,"search_memory",checked.encoded);
          return immutable({content:[{type:"text" as const,text:checked.encoded}],details:{status:"delivered" as const}});});
        admit(); receipts.push(receipt);capacity();return result;
      } catch {close();return refuse();} finally {executing=false;activeSignal=undefined;}
    },
    receipt() { current(); return immutable({ version: 1, meaning: "authorized-return-not-provider-consumption", invocationId, candidateDigest: initial.disclosure.candidateDigest,
      evidence: [...evidence.values()], deliveries: receipts.map(r => ({ ...r, keys: [...r.keys] })) }); },
    async execute(callId: string, value: unknown, signal?: AbortSignal) {
      try {
        admit(); if (executing || signal?.aborted || input.host.installedMaintenanceToolDeliveryVersion !== 1) return refuse(); executing = true; activeSignal = signal;
        const args = immutable(prepareStageArguments(descriptor.inputSchema, value));
        ledger.claim(callId, "read_memory", args); await renew(); for(const prior of receipts)await authorize(prior,async()=>undefined); current();
        const roots = immutable([...(args.ids as string[])]), nextCursor = randomUUID();
        let traversal: Traversal | undefined, invalid: string | undefined;
        if (args.cursor !== undefined) {
          traversal = cursors.get(args.cursor as string);
          if (!traversal || !same(traversal.roots, roots)) { traversal = undefined; invalid = "invalid_cursor"; }
          else cursors.delete(args.cursor as string);
        } else if (cursorCount >= 128) invalid = "cursor_limit";
        else traversal = { roots, pending: roots.map(root => ({ root, slots: [], kind: "record" as const, id: root })), visited: new Set(), complete: true };
        const nodes: OutputNode[] = [], pageFacts: { node: EvidenceNode; shown: OutputNode }[] = [];
        function envelope(items = nodes) {
          return invalid ? { status: "unavailable", code: invalid, cut: identity.cut } : { status: "ok", cut: identity.cut, roots,
            page: { nodes: items, traversalExhausted: traversal!.pending.length === 0 }, complete: traversal!.complete && traversal!.pending.length === 0,
            ...(traversal!.pending.length ? { cursor: nextCursor } : {}) };
        }
        const fits = (value: unknown) => { const encoded = JSON.stringify(value); return Buffer.byteLength(encoded) <= RECALL_LIMITS.pageBytes && ledger.fits(encoded); };
        while (traversal?.pending.length) {
          current(); const path = traversal.pending[0], depth = path.slots.length;
          let node: EvidenceNode | null = null, shown: OutputNode;
          if (depth > RECALL_LIMITS.depth) shown = { id: path.id, kind: path.kind, status: "depth_limit" };
          else if (path.kind === "record" && records >= RECALL_LIMITS.records) shown = { id: path.id, kind: path.kind, status: "record_limit" };
          else { node = await resolve(path); current(); shown = node ? output(node) : { id: path.root, kind: "record", status: "missing" }; }
          const key = node ? deliveryHash("node-identity", node.kind === "memory" ? { owner: identity.owner, id: node.header.id, revision: node.header.createdRevision, ordinal: node.header.appendOrdinal }
            : node.header.reference) : deliveryHash("missing-path", path);
          if (traversal.visited.has(key)) { traversal.pending.shift(); continue; }
          let children = node?.kind === "memory" ? node.header.lineage.map((edge, slot) => ({ root: path.root, slots: [...path.slots, slot], kind: edge.kind === "terminal" ? "source" as const : "record" as const, id: edge.kind === "terminal" ? edge.reference.source.entryId : edge.id })) : [];
          const limit = recallExpansionLimit(references, children.length, traversal.pending.length - 1 + children.length);
          if (limit) { shown = { ...shown, expansion: limit }; children = []; traversal.complete = false; }
          let size = shown.status === "ok" ? Buffer.byteLength(JSON.stringify(shown)) : 0;
          // A complete item too large for a fresh page is an explicit incomplete
          // outcome. A merely full current page keeps its pending ID/path only.
          if (size + deliveredBytes > RECALL_LIMITS.deliveredBytes || !fits(envelope([shown]))) {
            shown = { id: shown.id, kind: shown.kind, status: "too_large" }; node = null; children = []; size = 0;
          }
          if (!fits(envelope([...nodes, shown]))) { if (!nodes.length) return refuse(); break; }
          traversal.pending.shift(); traversal.visited.add(key); traversal.pending.push(...children);
          if (shown.status !== "ok") traversal.complete = false;
          if (shown.kind === "record" && records < RECALL_LIMITS.records) records++;
          references += children.length; deliveredBytes += size; nodes.push(shown);
          if (node && shown.status === "ok") pageFacts.push({ node, shown });
        }
        const encoded = JSON.stringify(envelope()); if (!ledger.fits(encoded)) return refuse();
        if (traversal?.pending.length) { if (++cursorCount > 128) return refuse(); cursors.set(nextCursor, traversal); }
        const full: OwnerFullReadInput[] = [];
        for (const { node, shown } of pageFacts) {
          remember(fact(node, shown), node.kind === "terminal" ? node.integrityManifest : undefined);
          if (node.kind === "memory" && node.header.kind === initial.disclosure.recordKind && !registered.has(node.header.id)) full.push({ membership: node.membership, body: { header: node.header, record: node.record } });
        }
        if(Buffer.byteLength(JSON.stringify([...supports.values(),...full]))>8*1024*1024)return refuse();
        const receipt: Receipt = immutable({ tool: "read_memory", callId, argumentsDigest: deliveryHash("arguments", args), outputBytes: Buffer.byteLength(encoded), outputDigest: inputHash(encoded), keys: [...evidence.keys()] });
        capacity(receipt);
        const result = await authorize(receipt, async () => {
          await renew(); admit(); ledger.deliver(callId, "read_memory", encoded);
          if (full.length) { current(); const registered = await prepared.candidate.recorder.registerFullReads(full); current(); if (registered.status !== "ok") return refuse(); }
          await renew(); current();
          return immutable({ content: [{ type: "text" as const, text: encoded }], details: { status: "delivered" as const } });
        });
        admit(); for (const read of full) { registered.add(read.body.header.id); supports.set(read.body.header.id,read); } receipts.push(receipt); capacity();
        return result;
      } catch { close(); return refuse(); }
      finally { executing = false; activeSignal = undefined; }
    },
  });
}
