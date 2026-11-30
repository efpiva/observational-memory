import { createOwnerLineageReader } from "./session-owner-lineage.ts";
import { rediscoveryExcerpt } from "../maintenance-search-result.ts";
import { inputHash } from "../worker-input.ts";
import { ownerMemoryInputBudget } from "@efpiva/observational-memory/owner-memory-view";
import type { CapturedOwnerMemoryInput } from "@efpiva/observational-memory/owner-memory-view";
import { captureRuntimeRequest, memoryOwnerBinding, ownerHeader, validateRuntimeReply } from "@efpiva/observational-memory/runtime-store-wire";
import type { BoundOwnerRecord, MemoryOwnerBinding, OwnerActiveMemorySnapshot, OwnerRecordHeader, OwnerRecordMembership, RuntimeResult, RuntimeScope, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import type { Placement, StorageIdentity } from "./storage-identity.ts";
import { createSessionHistoryPolicy } from "./session-history-policy.ts";

const refuse = (): never => { throw Error("OM_OWNER_ORIENTATION_REFUSED"); };
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);
export type OwnerMemoryReadInput = {
  scope: Readonly<RuntimeScope>; identity: StorageIdentity; store: RuntimeStore; revision: string;
  live(): void; current(): Promise<{ readonly storePath: string; readonly placement: Placement }>;
  subscribe(invalidate: () => void): () => void;
};
/** Private attachment correspondence, not an additional grant or source attribution. */
export function ownerMemoryAttachment(input: OwnerMemoryReadInput, expected: MemoryOwnerBinding) {
  return Object.freeze({ scope: Object.freeze({ ...input.scope }), identity: Object.freeze({ ...input.identity }), revision: input.revision, expected });
}
/** Internal protected collection, not an exposure or maintenance grant.
 * One invocation, one finite cut, complete hydration before any pure operation. */
export async function collectSessionOwnerMemory(input: OwnerMemoryReadInput) {
  const { scope, store } = input, scoped = Object.freeze({ databasePath: input.identity.databasePath, scope });
  const policy = createSessionHistoryPolicy(input), placement = await input.current(); input.live();
  async function current() {
    input.live();
    const now = await input.current(); input.live();
    if (!same(placement, now)) return refuse();
  }
  async function read<T>(operation: Parameters<typeof captureRuntimeRequest>[0], args: object, effect: () => Promise<RuntimeResult<T>>): Promise<T> {
    const captured = captureRuntimeRequest(operation, args);
    await current(); input.live();
    const raw = await effect(); input.live();
    const reply = validateRuntimeReply(JSON.stringify(raw.status === "ok" ? { ...raw, operation } : raw), captured);
    if (reply.status !== "ok" || !("result" in reply)) return refuse();
    await current(); input.live();
    return reply.result as T;
  }
  async function binding(): Promise<MemoryOwnerBinding> {
    await current(); input.live();
    return policy.metadata("om-owner-orientation-binding-v1", scoped, () => read("read_memory_owner_binding", scoped, () => store.readMemoryOwnerBinding(scoped)));
  }
  const owner = memoryOwnerBinding(await binding(), scope);
  async function renew() {
    if (!same(await binding(), owner)) return refuse();
    await current(); input.live();
  }
  const args = Object.freeze({ ...scoped, owner: owner.owner, window: owner.activeWindow, upperRevision: null });
  const snapshot = await policy.metadata("om-owner-orientation-snapshot-v1", args, async () => {
    await renew(); input.live();
    return read<OwnerActiveMemorySnapshot>("read_owner_active_memory_snapshot", args, () => store.readOwnerActiveMemorySnapshot(args));
  });
  await renew(); input.live();
  const charge = ownerMemoryInputBudget(snapshot), bodies: BoundOwnerRecord[] = [];
  for (const { header } of snapshot.active) {
    const bodyArgs = Object.freeze({ ...scoped, header, upperRevision: snapshot.cut, maxBytes: 2 * 1024 * 1024 });
    const body = await policy.guard({ action: "owner_record_read", manifest: [],
      ownerRecord: { owner: owner.owner, window: owner.activeWindow, cut: snapshot.cut, header } }, async () => {
      await renew(); input.live();
      return read<BoundOwnerRecord | null>("read_owner_record_bound", bodyArgs, () => store.readOwnerRecordBound(bodyArgs));
    });
    await renew(); input.live();
    if (!body) return refuse();
    charge(body); // Charge before retaining; exhaustion stops all remaining reads.
    bodies.push(body);
  }
  const captured: CapturedOwnerMemoryInput = Object.freeze({ snapshot, bodies: Object.freeze(bodies) });
  /** Known headers are hints only. Fixed-cut membership precedes protected body I/O.
   * This does not register a full read with an orientation or maintenance recorder. */
  async function membershipFor(header: OwnerRecordHeader, kind?: "observation" | "reflection", check = () => input.live()) {
    check();
    const h = ownerHeader(header, snapshot.owner);
    if ((kind !== undefined && h.kind !== kind) || BigInt(h.birthWindow) > BigInt(snapshot.window) || BigInt(h.createdRevision) > BigInt(snapshot.cut)) return refuse();
    const membershipArgs = Object.freeze({ ...scoped, owner: snapshot.owner, window: snapshot.window, cut: snapshot.cut, headers: Object.freeze([h]) });
    const memberships = await policy.metadata("om-owner-maintenance-membership-v1", membershipArgs, async () => {
      await renew(); check();
      return read<readonly OwnerRecordMembership[]>("read_owner_memberships", membershipArgs, () => { check(); return store.readOwnerMemberships(membershipArgs); });
    });
    const membership = memberships[0], active = snapshot.active.find(p => p.header.id === h.id);
    if (!membership || membership.state === "not_yet_in_window"
      || (membership.event && BigInt(membership.event.revision) > BigInt(snapshot.viewVersion))
      || (membership.state === "active" ? !same(membership.record, active) : !!active)) return refuse();
    check(); return Object.freeze({ header: h, membership });
  }
  async function readBody(h: OwnerRecordHeader, check = () => input.live()) {
    check();
    const bodyArgs = Object.freeze({ ...scoped, header: h, upperRevision: snapshot.cut, maxBytes: 2 * 1024 * 1024 });
    const body = await policy.guard({ action: "owner_record_read", manifest: [],
      ownerRecord: { owner: snapshot.owner, window: snapshot.window, cut: snapshot.cut, header: h } }, async () => {
      await renew(); check();
      return read<BoundOwnerRecord | null>("read_owner_record_bound", bodyArgs, () => { check(); return store.readOwnerRecordBound(bodyArgs); });
    });
    await renew(); check();
    if (!body || body.record.metadata.proposedClassification.kind !== "not_configured") return refuse();
    return body;
  }
  async function readRecord(header: OwnerRecordHeader, kind?: "observation" | "reflection") {
    const fact = await membershipFor(header, kind), body = await readBody(fact.header);
    return Object.freeze({ membership: fact.membership, body });
  }
  async function readSearchExcerpt(header: OwnerRecordHeader, filter: { readonly kind?: "observation" | "reflection"; readonly state?: "active" | "inactive" | "all" }, signal?: AbortSignal) {
    function check() { input.live(); if (signal?.aborted) return refuse(); }
    const fact = await membershipFor(header, undefined, check), { membership } = fact; check();
    if ((filter.kind && filter.kind !== fact.header.kind) || (filter.state === "active" && membership.state !== "active")
      || (filter.state === "inactive" && membership.state === "active")) return null;
    const body = await readBody(fact.header, check); check();
    const item = Object.freeze({ id: fact.header.id, kind: fact.header.kind, state: membership.state,
      ...rediscoveryExcerpt(body.record.text), citable: false as const });
    const h = fact.header, encoded = JSON.stringify(item);
    // Compact excerpt evidence deliberately lacks both body/record and the
    // membership.record shape required by registerFullReads.
    const evidence = Object.freeze({ purpose: "rediscovery_excerpt" as const, citable: false as const,
      headerBinding: Object.freeze({ id: h.id, recordKind: h.kind, birthWindow: h.birthWindow, createdRevision: h.createdRevision,
        appendOrdinal: h.appendOrdinal, integrityDigest: h.integrityDigest, payloadDigest: h.payloadDigest, positionDigest: membership.record.positionDigest }),
      classification: h.admittedClassification, membership: Object.freeze({ state: membership.state, event: membership.event }),
      itemBytes: Buffer.byteLength(encoded), itemDigest: inputHash(encoded) });
    check(); return Object.freeze({ item, evidence });
  }
  const lineage = createOwnerLineageReader({ input, snapshot, expected: owner, renew, read, readRecord });
  return Object.freeze({ expected: owner, captured, renew, readSearchExcerpt, readKnown: (header: OwnerRecordHeader, kind: "observation" | "reflection") => readRecord(header, kind), ...lineage, async renewSelected(selectedHeaders: readonly BoundOwnerRecord["header"][]) {
    // Compare only the selected active headers/classifications. Unrelated new
    // memory or accepted-source revisions do not revoke this finite cut.
    const now = await policy.metadata("om-owner-orientation-renew-v1", args, async () => {
      const binding = await read<MemoryOwnerBinding>("read_memory_owner_binding", scoped, () => store.readMemoryOwnerBinding(scoped));
      if (!same(binding, owner)) return refuse();
      return read<OwnerActiveMemorySnapshot>("read_owner_active_memory_snapshot", args, () => store.readOwnerActiveMemorySnapshot(args));
    });
    if (!same(now.owner, snapshot.owner) || now.window !== snapshot.window || selectedHeaders.some(h => !now.active.some(v => same(v.header, h)))) return refuse();
    input.live();
  } });
}
