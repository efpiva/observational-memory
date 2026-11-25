import { captureRuntimeRequest, memoryOwnerBinding, validateRuntimeReply } from "@efpiva/observational-memory/runtime-store-wire";
import type { InstalledObserverPreparation, InstalledObserverSelection, MemoryOwnerBinding, ObserverInput, RuntimeResult, RuntimeScope, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import type { Placement, StorageIdentity } from "./storage-identity.ts";
import { createSessionHistoryPolicy, historyHash } from "./session-history-policy.ts";

const refuse = (): never => { throw Error("OM_ACCEPTED_DELIVERY_REFUSED"); };
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);

/** One protected saved container for the shared Observer, not model/commit authority.
 * Rust alone proves source order and revalidates the selected binding at hydration. */
export async function prepareSessionAcceptedDelivery(input: {
  scope: Readonly<RuntimeScope>; identity: StorageIdentity; store: RuntimeStore; revision: string;
  live(): void; current(): Promise<{ readonly storePath: string; readonly placement: Placement }>;
  subscribe(invalidate: () => void): () => void;
}): Promise<InstalledObserverPreparation> {
  return (await prepareSessionAcceptedDeliveryAuthority(input)).preparation;
}

/** Internal retained proof, not a model or commit grant. Renewal is metadata-only. */
export async function prepareSessionAcceptedDeliveryAuthority(input: Parameters<typeof prepareSessionAcceptedDelivery>[0]) {
  const { scope, store } = input, scoped = Object.freeze({ databasePath: input.identity.databasePath, scope });
  const policy = createSessionHistoryPolicy(input), placement = await input.current(); input.live();
  async function current() {
    const now = await input.current(); input.live();
    if (!same(placement, now)) return refuse();
  }
  async function read<T>(operation: Parameters<typeof captureRuntimeRequest>[0], args: object, effect: () => Promise<RuntimeResult<T>>): Promise<T> {
    const captured = captureRuntimeRequest(operation, args);
    await current(); input.live();
    const raw = await effect(); input.live();
    // Reconstruct/own every reply before another await, even with a trusted facade.
    const reply = validateRuntimeReply(JSON.stringify(raw.status === "ok" ? { ...raw, operation } : raw), captured);
    if (reply.status !== "ok" || !("result" in reply)) return refuse();
    await current(); input.live();
    return reply.result as T;
  }
  async function binding(): Promise<MemoryOwnerBinding> {
    return policy.metadata("om-accepted-delivery-owner-v1", scoped, () => read("read_memory_owner_binding", scoped, () => store.readMemoryOwnerBinding(scoped)));
  }
  const owner = memoryOwnerBinding(await binding(), scope); input.live();
  const owned = Object.freeze({ ...scoped, expected: owner });
  async function renewOwner() {
    if (!same(await binding(), owner)) return refuse();
    await current(); input.live();
  }
  async function selection() {
    return policy.metadata("om-accepted-delivery-select-v1", owned,
      () => read<InstalledObserverSelection>("select_installed_observer", owned, () => store.selectInstalledObserver(owned)));
  }
  const selected = await selection(); input.live();
  async function renew() {
    await renewOwner(); input.live();
    if (!same(await selection(), selected)) return refuse();
    await current(); input.live();
  }
  if (selected.status !== "ready") {
    await renewOwner(); input.live();
    return Object.freeze({ preparation: selected });
  }
  const args = Object.freeze({ ...scoped, binding: selected.binding, maxBytes: 8 * 1024 * 1024 });
  // The actual container and its entire descriptor are both method-owned inputs
  // to the existing standalone source guard. No empty-manifest body permission.
  const manifest = Object.freeze([
    Object.freeze({ kind: "read" as const, id: selected.binding.target.advancementId, scope: policy.scope,
      contentDigest: selected.binding.target.deliveredMessagesDigest.value, classification: Object.freeze({ kind: "not_configured" as const }) }),
    ...policy.manifest("om-accepted-delivery-bound-v1", args),
  ]);
  const prepared = await policy.guard({ action: "source_access", manifest }, async () => {
    await renew(); input.live();
    return read<ObserverInput>("prepare_installed_observer_bound", args, () => store.prepareInstalledObserverBound(args));
  });
  input.live();
  await renew(); input.live();
  return Object.freeze({ preparation: Object.freeze({ status: "ready" as const, input: prepared }),
    expected: owner, selected: selected.binding, integrityManifest: manifest,
    sourceAuthorityDigest: historyHash("om-accepted-delivery-authority-v1", { owner, selected: selected.binding, manifest }), renew });
}
