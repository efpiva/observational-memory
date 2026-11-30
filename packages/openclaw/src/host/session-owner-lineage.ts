import { id } from "@efpiva/observational-memory/admission-wire";
import { captureRuntimeRequest } from "@efpiva/observational-memory/runtime-store-wire";
import type { BoundOwnerRecord, BoundTerminalSource, MemoryOwnerBinding, OwnerActiveMemorySnapshot, OwnerRecordEdge, OwnerRecordHeader, OwnerRecordLookup, OwnerRecordMembership, RuntimeResult, TerminalSourceHeader } from "@efpiva/observational-memory/runtime-store";
import type { InputManifest } from "@efpiva/observational-memory/policy/types";
import { sourceReadManifest } from "../recall-reader.ts";
import { createSessionHistoryPolicy, historyHash } from "./session-history-policy.ts";
import type { OwnerMemoryReadInput } from "./session-owner-memory.ts";

const refuse = (): never => { throw Error("OM_OWNER_LINEAGE_REFUSED"); };
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);
type RecordRead = Readonly<{ membership: OwnerRecordMembership; body: BoundOwnerRecord }>;
/** Invocation-private protected evidence, not proposal support or model output.
 * Object identity is a handle only for this reader; copying it conveys nothing. */
export interface OwnerMemoryNode {
  readonly kind: "memory"; readonly header: OwnerRecordHeader;
  readonly membership: OwnerRecordMembership; readonly record: BoundOwnerRecord["record"];
}
export interface OwnerTerminalNode {
  readonly kind: "terminal"; readonly header: TerminalSourceHeader; readonly body: string;
  readonly integrityManifest: InputManifest;
}
type ParentBinding = Readonly<{ owner: OwnerActiveMemorySnapshot["owner"]; window: string; cut: string; parent: string; parentIntegrity: string; slot: number }>;
/** Pure commitments to the full integrity containers and selected evidence.
 * The shared codec checks structural integrity, not stored identity or authority;
 * this reader calls it only after its separately guarded exact metadata lookup. */
export function ownerTerminalManifest(header: TerminalSourceHeader, binding: ParentBinding,
  policy: Pick<ReturnType<typeof createSessionHistoryPolicy>, "scope" | "manifest">): InputManifest {
  const request = { databasePath: "/protected/manifest-only", scope: header.reference.scope, owner: binding.owner, header, maxBytes: 8 * 1024 * 1024 };
  const checked = captureRuntimeRequest("read_terminal_source_bound", request).command.header as TerminalSourceHeader;
  if (!same({ ...checked.reference.scope, nativeGeneration: checked.reference.scope.nativeGeneration ?? undefined }, policy.scope)) return refuse();
  const nc = Object.freeze({ kind: "not_configured" } as const), c = checked.container;
  const sources: InputManifest = c.kind === "accepted" ? sourceReadManifest(c.header) : [
    { kind: "read", id: `historical-import:${c.descriptor.importId}`, scope: policy.scope,
      contentDigest: historyHash("om-historical-container-v1", c.descriptor), classification: nc },
    { kind: "source", id: (c.kind === "historical_event" ? c.header : c.plan.manifest.parent).source.entryId, scope: policy.scope,
      contentDigest: (c.kind === "historical_event" ? c.header : c.plan.manifest.parent).source.contentDigest, classification: nc },
    ...(c.kind === "historical_fragment" ? [{ kind: "source" as const, id: checked.reference.source.entryId, scope: policy.scope,
      contentDigest: checked.reference.source.contentDigest, classification: nc }] : []),
  ];
  // Includes descriptor, full stored plan, fragment index, exact source scope,
  // parent header integrity, owner/window and frozen graph cut, without raw data.
  return Object.freeze([...sources.map(item => Object.freeze({ kind: item.kind, id: item.id, scope: Object.freeze({ ...item.scope }), contentDigest: item.contentDigest, classification: Object.freeze(item.classification) })),
    ...policy.manifest("om-owner-lineage-bound-v1", { binding, header: checked })]);
}

export function createOwnerLineageReader(deps: {
  input: OwnerMemoryReadInput; snapshot: OwnerActiveMemorySnapshot; expected: MemoryOwnerBinding;
  renew(): Promise<void>;
  read<T>(operation: Parameters<typeof captureRuntimeRequest>[0], args: object, effect: () => Promise<RuntimeResult<T>>): Promise<T>;
  readRecord(header: OwnerRecordHeader, kind?: "observation" | "reflection"): Promise<RecordRead>;
}) {
  const { input, snapshot, expected, read } = deps, { store } = input;
  const scoped = Object.freeze({ databasePath: input.identity.databasePath, scope: input.scope });
  const policy = createSessionHistoryPolicy(input), nodes = new WeakMap<OwnerMemoryNode, OwnerRecordHeader>();
  async function lookup(recordId: string, kind?: "observation" | "reflection", edge?: Extract<OwnerRecordEdge, { kind: "memory" }>): Promise<OwnerMemoryNode | null> {
    input.live();
    const args = Object.freeze({ ...scoped, owner: snapshot.owner, recordId: id(recordId), upperRevision: snapshot.cut, maxBytes: 1024 * 1024 });
    const found = await policy.metadata("om-owner-lineage-header-v1", args, async () => {
      await deps.renew(); input.live();
      return read<OwnerRecordLookup>("read_owner_record_header", args, () => store.readOwnerRecordHeader(args));
    });
    await deps.renew(); input.live();
    if (!found.header) { if (edge) return refuse(); return null; }
    const h = found.header;
    if (edge && (h.id !== edge.id || h.kind !== edge.recordKind || h.createdRevision !== edge.createdRevision || h.appendOrdinal !== edge.appendOrdinal)) return refuse();
    const result = await deps.readRecord(h, kind); input.live();
    const node: OwnerMemoryNode = Object.freeze({ kind: "memory", header: result.body.header, membership: result.membership, record: result.body.record });
    nodes.set(node, result.body.header);
    return node;
  }
  async function readEdge(parent: OwnerMemoryNode, slot: number): Promise<OwnerMemoryNode | OwnerTerminalNode> {
    input.live();
    const h = nodes.get(parent);
    if (!h || !Number.isSafeInteger(slot) || slot < 0 || slot >= h.lineage.length) return refuse();
    const edge = h.lineage[slot];
    if (edge.kind === "memory") return (await lookup(edge.id, undefined, edge))!;
    const reference = edge.reference, sourceScoped = Object.freeze({ databasePath: scoped.databasePath, scope: reference.scope });
    const sourcePolicy = createSessionHistoryPolicy({ ...input, scope: reference.scope });
    const binding: ParentBinding = Object.freeze({ owner: snapshot.owner, window: snapshot.window, cut: snapshot.cut,
      parent: h.id, parentIntegrity: h.integrityDigest, slot });
    async function renewSource() {
      await deps.renew(); input.live();
      const now = await sourcePolicy.metadata("om-owner-lineage-source-owner-v1", { ...sourceScoped, binding }, () =>
        read<MemoryOwnerBinding>("read_memory_owner_binding", sourceScoped, () => store.readMemoryOwnerBinding(sourceScoped)), "source_access");
      if (!same(now, expected)) return refuse();
      input.live();
    }
    await renewSource(); input.live();
    const args = Object.freeze({ ...sourceScoped, owner: snapshot.owner, reference, maxBytes: 3 * 1024 * 1024 });
    const header = await sourcePolicy.metadata("om-owner-lineage-source-header-v1", { args, binding }, async () => {
      await renewSource(); input.live();
      return read<TerminalSourceHeader | null>("read_terminal_source_header", args, () => store.readTerminalSourceHeader(args));
    }, "source_access");
    await renewSource(); input.live();
    if (!header || !same(header.reference, reference)) return refuse();
    const integrityManifest = ownerTerminalManifest(header, binding, sourcePolicy);
    const bodyArgs = Object.freeze({ ...sourceScoped, owner: snapshot.owner, header, maxBytes: 8 * 1024 * 1024 });
    const result = await sourcePolicy.guard({ action: "source_access", manifest: integrityManifest }, async () => {
      await renewSource(); input.live();
      return read<BoundTerminalSource | null>("read_terminal_source_bound", bodyArgs, () => store.readTerminalSourceBound(bodyArgs));
    });
    await renewSource(); input.live();
    if (!result) return refuse();
    return Object.freeze({ kind: "terminal", header: result.header, body: result.body, integrityManifest });
  }
  return Object.freeze({ readNode: (recordId: string, kind: "observation" | "reflection") => lookup(recordId, kind), readEdge });
}
