import { captureRuntimeRequest, memoryOwnerBinding, validateRuntimeReply } from "@efpiva/observational-memory/runtime-store-wire";
import type { BoundOwnerRecord, MemoryOwnerBinding, OwnerReflectorPage, OwnerReflectorProgress, RuntimeResult, RuntimeScope, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import type { Placement, StorageIdentity } from "./storage-identity.ts";
import { createSessionHistoryPolicy } from "./session-history-policy.ts";

/** Protected storage input only. Neither model-fit evidence nor a completed pass. */
export type ProtectedOwnerReflector = {
  readonly status: "ready" | "empty" | "blocked";
  readonly page: OwnerReflectorPage;
  readonly bodies: readonly BoundOwnerRecord[];
};
const refuse = (): never => { throw Error("OM_OWNER_REFLECTOR_REFUSED"); };
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);

/** One native frozen page for historical and accepted originals, without source hydration. */
type PreparationInput = {
  scope: Readonly<RuntimeScope>; identity: StorageIdentity; store: RuntimeStore; revision: string;
  live(): void; current(): Promise<{ readonly storePath: string; readonly placement: Placement }>;
  subscribe(invalidate: () => void): () => void;
};
export async function prepareSessionOwnerReflector(input: PreparationInput): Promise<ProtectedOwnerReflector> {
  return (await prepareSessionOwnerReflectorAuthority(input)).protected;
}
/** Internal metadata-only renewal retains the original frozen page. */
export async function prepareSessionOwnerReflectorAuthority(input: PreparationInput) {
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
    // Own and validate before any further await can change a facade's reply.
    const reply = validateRuntimeReply(JSON.stringify(raw.status === "ok" ? { ...raw, operation } : raw), captured);
    if (reply.status !== "ok" || !("result" in reply)) return refuse();
    await current(); input.live();
    return reply.result as T;
  }
  async function binding(): Promise<MemoryOwnerBinding> {
    return policy.metadata("om-owner-reflector-binding-v1", scoped, () => read("read_memory_owner_binding", scoped, () => store.readMemoryOwnerBinding(scoped)));
  }
  const owner = memoryOwnerBinding(await binding(), scope), owned = Object.freeze({ ...scoped, expected: owner });
  async function progress(): Promise<OwnerReflectorProgress> {
    return policy.metadata("om-owner-reflector-progress-v1", owned, () => read("read_owner_reflector_progress", owned, () => store.readOwnerReflectorProgress(owned)));
  }
  const expected = await progress();
  async function renew() {
    if (!same(await binding(), owner)) return refuse();
    const now = await progress();
    if (now.revision !== expected.revision || !same(now.after, expected.after)) return refuse();
    await current(); input.live();
  }
  const args = Object.freeze({ ...owned, limit: 64, maxBytes: 2 * 1024 * 1024 });
  const page = await policy.metadata("om-owner-reflector-page-v1", args, async () => {
    await renew(); input.live();
    return read<OwnerReflectorPage>("prepare_owner_reflector", args, () => store.prepareOwnerReflector(args));
  });
  if (!same(page.binding, owner) || page.expectedRevision !== expected.revision || !same(page.after, expected.after)) return refuse();
  await renew(); input.live();
  const bodies: BoundOwnerRecord[] = [];
  for (const header of page.headers) {
    const bodyArgs = Object.freeze({ ...scoped, header, upperRevision: page.upperGraphRevision, maxBytes: page.maxBytes });
    const body = await policy.guard({ action: "owner_record_read", manifest: [],
      ownerRecord: { owner: owner.owner, window: owner.activeWindow, cut: page.upperGraphRevision, header } }, async () => {
      await renew(); input.live();
      return read<BoundOwnerRecord | null>("read_owner_record_bound", bodyArgs, () => store.readOwnerRecordBound(bodyArgs));
    });
    await renew(); input.live();
    if (!body || body.record.derivation.kind !== "observation") return refuse();
    bodies.push(body);
  }
  await renew(); input.live();
  // A nonempty prefix remains usable even when its next coordinate is blocked.
  // Renewal deliberately never re-prepares or expands this frozen page.
  const protectedInput: ProtectedOwnerReflector = Object.freeze({ status: bodies.length ? "ready" : page.frontier.kind === "blocked" ? "blocked" : "empty",
    page, bodies: Object.freeze(bodies) });
  return Object.freeze({ protected: protectedInput, renew, async renewAfterIssue() {
    // Publication advanced the frontier. Never renew the stale pre-write cursor.
    if (!same(await binding(), owner)) return refuse();
    await current(); input.live();
  } });
}
