import { createOwnerLineageReader } from "./session-owner-lineage.ts";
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
  async function readRecord(header: OwnerRecordHeader, kind?: "observation" | "reflection") {
    const h = ownerHeader(header, snapshot.owner);
    if ((kind !== undefined && h.kind !== kind) || BigInt(h.birthWindow) > BigInt(snapshot.window) || BigInt(h.createdRevision) > BigInt(snapshot.cut)) return refuse();
    const membershipArgs = Object.freeze({ ...scoped, owner: snapshot.owner, window: snapshot.window, cut: snapshot.cut, headers: Object.freeze([h]) });
    const memberships = await policy.metadata("om-owner-maintenance-membership-v1", membershipArgs, async () => {
      await renew(); input.live();
      return read<readonly OwnerRecordMembership[]>("read_owner_memberships", membershipArgs, () => store.readOwnerMemberships(membershipArgs));
    });
    const membership = memberships[0], active = snapshot.active.find(p => p.header.id === h.id);
    if (!membership || membership.state === "not_yet_in_window"
      || (membership.event && BigInt(membership.event.revision) > BigInt(snapshot.viewVersion))
      || (membership.state === "active" ? !same(membership.record, active) : !!active)) return refuse();
    const bodyArgs = Object.freeze({ ...scoped, header: h, upperRevision: snapshot.cut, maxBytes: 2 * 1024 * 1024 });
    const body = await policy.guard({ action: "owner_record_read", manifest: [],
      ownerRecord: { owner: snapshot.owner, window: snapshot.window, cut: snapshot.cut, header: h } }, async () => {
      await renew(); input.live();
      return read<BoundOwnerRecord | null>("read_owner_record_bound", bodyArgs, () => store.readOwnerRecordBound(bodyArgs));
    });
    await renew(); input.live();
    if (!body || body.record.metadata.proposedClassification.kind !== "not_configured") return refuse();
    return Object.freeze({ membership, body });
  }
  const lineage = createOwnerLineageReader({ input, snapshot, expected: owner, renew, read, readRecord });
  return Object.freeze({ expected: owner, captured, renew, readKnown: (header: OwnerRecordHeader, kind: "observation" | "reflection") => readRecord(header, kind), ...lineage, async renewSelected(selectedHeaders: readonly BoundOwnerRecord["header"][]) {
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
