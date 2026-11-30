import { id } from "@efpiva/observational-memory/admission-wire";
import { captureRuntimeRequest, validateRuntimeReply } from "@efpiva/observational-memory/runtime-store-wire";
import type { BoundOwnerRecord, BoundTerminalSource, MemoryOwnerBinding, OwnerRecordEdge, OwnerRecordHeader, OwnerRecordHeaderPage, OwnerRecordLookup, RuntimeResult, RuntimeScope, RuntimeStore, TerminalSourceHeader, TerminalSourceReference } from "@efpiva/observational-memory/runtime-store";
import type { InputManifest } from "@efpiva/observational-memory/policy/types";
import { historyHash } from "./session-history-policy.ts";
import { ownerTerminalManifest } from "./session-owner-lineage.ts";
import type { RecallNode } from "../recall-reader.ts";

export interface OwnerRecallCut { readonly binding: MemoryOwnerBinding; readonly cut: string }
export interface OwnerRecallParent { readonly id: string; readonly integrity: string; readonly slot: number }
export interface ActorOwnerRecall {
  lookup(recordId: string): Promise<{ context: OwnerRecallCut; header: OwnerRecordHeader | null }>;
  record(context: OwnerRecallCut, recordId: string, edge?: Extract<OwnerRecordEdge, { kind: "memory" }>): Promise<{ node: RecallNode; header: OwnerRecordHeader } | null>;
  terminal(context: OwnerRecallCut, reference: TerminalSourceReference, parent: OwnerRecallParent): Promise<RecallNode | null>;
}
const refuse = (): never => { throw Error("OM_OWNER_RECALL_UNAVAILABLE"); };
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);
/** Actor-only exact reads. No worker disclosure, broad memory collector or write API.
 * Every effect goes through the invocation-bound attachment's existing guards. */
export function createActorOwnerRecall(input: {
  scope: RuntimeScope; databasePath: string; store: RuntimeStore; live(): void;
  protect<T>(mode: "record_read" | "source_read", manifest: InputManifest, effect: () => Promise<T>): Promise<T>;
  expose<T>(manifest: InputManifest, digest: string, consumer: () => T): Promise<T>;
}): ActorOwnerRecall {
  const { scope, store } = input, scoped = { databasePath: input.databasePath, scope };
  const policyScope = Object.freeze({ ...scope, nativeGeneration: scope.nativeGeneration ?? undefined });
  const nc = Object.freeze({ kind: "not_configured" } as const);
  function manifest(domain: string, value: unknown): InputManifest {
    return Object.freeze([{ kind: "read", id: domain, scope: policyScope, contentDigest: historyHash(domain, value), classification: nc }]);
  }
  async function read<T>(mode: "record_read" | "source_read", inventory: InputManifest,
    operation: Parameters<typeof captureRuntimeRequest>[0], args: object, effect: () => Promise<RuntimeResult<T>>, before?: () => Promise<void>): Promise<T> {
    const captured = captureRuntimeRequest(operation, args); input.live();
    const raw = await input.protect(mode, inventory, async () => {
      await before?.(); input.live();
      const reply = await effect(); input.live(); return reply;
    });
    input.live();
    const reply = validateRuntimeReply(JSON.stringify(raw.status === "ok" ? { ...raw, operation } : raw), captured);
    if (reply.status !== "ok") {
      if (reply.code === "TOO_LARGE") throw Error("OM_RECALL_TOO_LARGE");
      if (reply.code === "UNSUPPORTED_SCHEMA" || reply.code === "INCOMPATIBLE_WIRE") throw Error("OM_RECALL_UNSUPPORTED");
      return refuse();
    }
    if (!("result" in reply)) return refuse();
    return reply.result as T;
  }
  async function binding(action: "record_access" | "source_access" = "record_access") {
    return read<MemoryOwnerBinding>(action === "record_access" ? "record_read" : "source_read", manifest("om-actor-owner-binding-v1", scoped),
      "read_memory_owner_binding", scoped, () => store.readMemoryOwnerBinding(scoped));
  }
  async function renew(context: OwnerRecallCut, source = false) {
    if (!same(await binding(source ? "source_access" : "record_access"), context.binding)) return refuse();
    input.live();
  }
  async function header(context: OwnerRecallCut, recordId: string) {
    await renew(context);
    const args = { ...scoped, owner: context.binding.owner, recordId: id(recordId), upperRevision: context.cut, maxBytes: 1024 * 1024 };
    const found = await read<OwnerRecordLookup>("record_read", manifest("om-actor-owner-header-v1", args),
      "read_owner_record_header", args, () => store.readOwnerRecordHeader(args));
    await renew(context); return found.header;
  }
  return Object.freeze<ActorOwnerRecall>({
    async lookup(recordId: string) {
      const expected = await binding();
      // A single finite header page supplies the graph cut without hydrating any
      // record payload or collecting the active graph. It is not a source cut.
      const args = { ...scoped, expected, after: null, upperRevision: null, limit: 1, maxBytes: 2 * 1024 * 1024 };
      const page = await read<OwnerRecordHeaderPage>("record_read", manifest("om-actor-owner-cut-v1", args),
        "read_owner_record_headers", args, () => store.readOwnerRecordHeaders(args));
      const context = Object.freeze({ binding: expected, cut: page.upperRevision });
      return { context, header: await header(context, recordId) };
    },
    async record(context, recordId, edge) {
      const h = await header(context, recordId); if (!h) return null;
      if (edge && (h.id !== edge.id || h.kind !== edge.recordKind || h.createdRevision !== edge.createdRevision || h.appendOrdinal !== edge.appendOrdinal)) return refuse();
      const inventory: InputManifest = Object.freeze([
        { kind: h.kind, id: h.id, scope: policyScope, contentDigest: h.payloadDigest, classification: h.admittedClassification },
        ...manifest("om-actor-owner-record-v1", { context, header: h }),
      ]);
      const args = { ...scoped, header: h, upperRevision: context.cut, maxBytes: 2 * 1024 * 1024 };
      const body = await read<BoundOwnerRecord | null>("record_read", inventory,
        "read_owner_record_bound", args, () => store.readOwnerRecordBound(args), () => renew(context));
      await renew(context); if (!body) return null;
      const parents = h.lineage.flatMap(e => e.kind === "memory" ? [e.id] : []), sources = h.lineage.flatMap(e => e.kind === "terminal" ? [e.reference.source.entryId] : []);
      const node: RecallNode = { id: h.id, kind: "record", status: "ok", recordKind: h.kind, record: body.record, parents, sources };
      const exposed = await input.expose(inventory, h.payloadDigest, () => node); await renew(context);
      return { node: exposed, header: h };
    },
    async terminal(context, reference, parent) {
      await renew(context, true);
      const args = { ...scoped, owner: context.binding.owner, reference, maxBytes: 3 * 1024 * 1024 };
      const h = await read<TerminalSourceHeader | null>("source_read", manifest("om-actor-owner-source-header-v1", { args, context, parent }),
        "read_terminal_source_header", args, () => store.readTerminalSourceHeader(args));
      await renew(context, true); if (!h) return null;
      const inventory = ownerTerminalManifest(h, { owner: context.binding.owner, window: context.binding.activeWindow, cut: context.cut,
        parent: parent.id, parentIntegrity: parent.integrity, slot: parent.slot }, { scope: policyScope, manifest });
      const bodyArgs = { ...scoped, owner: context.binding.owner, header: h, maxBytes: 8 * 1024 * 1024 };
      const body = await read<BoundTerminalSource | null>("source_read", inventory,
        "read_terminal_source_bound", bodyArgs, () => store.readTerminalSourceBound(bodyArgs), () => renew(context, true));
      await renew(context, true); if (!body) return null;
      const node: RecallNode = { id: reference.source.entryId, kind: "source", status: "ok", representation: reference.origin.kind === "accepted" ? "accepted_delivery" : reference.origin.kind,
        source: reference.source, origin: reference.origin, rawJson: body.body,
        ...(h.container.kind === "accepted" ? { binding: h.container.header.binding } : { provenance: { kind: "historical_snapshot", acceptance: "acceptance_unknown" } }) };
      const exposed = await input.expose(inventory, reference.source.contentDigest, () => node); await renew(context, true); return exposed;
    },
  });
}
