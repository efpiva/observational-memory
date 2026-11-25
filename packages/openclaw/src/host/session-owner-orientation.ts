import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import { ownerMemoryInputBudget } from "@efpiva/observational-memory/owner-memory-view";
import type { ProtectedOwnerOrientation } from "@efpiva/observational-memory/owner-memory-view";
export type { OwnerPriorMemory, ProtectedOwnerOrientation } from "@efpiva/observational-memory/owner-memory-view";
import { captureRuntimeRequest, memoryOwnerBinding, validateRuntimeReply } from "@efpiva/observational-memory/runtime-store-wire";
import type { BoundOwnerRecord, MemoryOwnerBinding, OwnerActiveMemorySnapshot, RuntimeResult, RuntimeScope, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import type { Placement, StorageIdentity } from "./storage-identity.ts";
import { createSessionHistoryPolicy } from "./session-history-policy.ts";

const refuse = (): never => { throw Error("OM_OWNER_ORIENTATION_REFUSED"); };
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);

/** One invocation, one finite cut, complete protected hydration before selection. */
type PreparationInput = {
  scope: Readonly<RuntimeScope>; identity: StorageIdentity; store: RuntimeStore; revision: string;
  live(): void; current(): Promise<{ readonly storePath: string; readonly placement: Placement }>;
  subscribe(invalidate: () => void): () => void;
  loadSelection(): Promise<Pick<NativeBinding, "selectOwnerMemoryOrientation">>;
};
export async function prepareSessionOwnerOrientation(input: PreparationInput): Promise<ProtectedOwnerOrientation> {
  return (await prepareSessionOwnerOrientationAuthority(input)).orientation;
}
export async function prepareSessionOwnerOrientationAuthority(input: PreparationInput): Promise<{
  readonly expected: MemoryOwnerBinding; readonly orientation: ProtectedOwnerOrientation; readonly renew: () => Promise<void>;
}> {
  const { scope, store } = input, scoped = Object.freeze({ databasePath: input.identity.databasePath, scope });
  const policy = createSessionHistoryPolicy(input), placement = await input.current(); input.live();
  async function current() {
    const now = await input.current(); input.live();
    if (!same(placement, now)) return refuse();
  }
  async function read<T>(operation: Parameters<typeof captureRuntimeRequest>[0], args: object, effect: () => Promise<RuntimeResult<T>>): Promise<T> {
    const captured = captureRuntimeRequest(operation, args);
    input.live();
    const raw = await effect(); input.live();
    const reply = validateRuntimeReply(JSON.stringify(raw.status === "ok" ? { ...raw, operation } : raw), captured);
    if (reply.status !== "ok" || !("result" in reply)) return refuse();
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
  const selection = await input.loadSelection(); input.live();
  if (typeof selection?.selectOwnerMemoryOrientation !== "function") return refuse();
  await renew(); input.live();
  const result = await selection.selectOwnerMemoryOrientation({ snapshot, bodies, maxRecords: 64, maxTextBytes: 65536 });
  await renew(); input.live();
  if (result.status !== "owner_orientation") return refuse();
  const byId = new Map(bodies.map(b => [b.header.id, b.record]));
  const selected = Object.freeze(result.result.selected.map(({ header }) => {
    const record = byId.get(header.id); if (!record) return refuse();
    const { integrityDigest, payloadDigest, birthWindow, createdRevision, appendOrdinal } = header;
    return Object.freeze({ id: header.id, recordKind: header.kind, text: record.text,
      sourceTime: record.metadata.sourceTime, eventTime: record.metadata.eventTime, importance: record.metadata.importance,
      classification: header.admittedClassification,
      headerBinding: Object.freeze({ integrityDigest, payloadDigest, birthWindow, createdRevision, appendOrdinal }) });
  }));
  input.live();
  const orientation: ProtectedOwnerOrientation = Object.freeze({ purpose: "bounded_orientation", identity: result.result.identity, selected });
  const selectedHeaders = result.result.selected.map(v => v.header);
  return Object.freeze({ expected: owner, orientation, async renew() {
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
