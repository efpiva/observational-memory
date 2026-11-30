import { captureRuntimeRequest, memoryOwnerBinding, validateRuntimeReply } from "@efpiva/observational-memory/runtime-store-wire";
import type { BackfillBoundary, InstalledObserverSelection, RuntimeResult, RuntimeScope, RuntimeStore } from "@efpiva/observational-memory/runtime-store";
import type { Placement, StorageIdentity } from "./storage-identity.ts";
import { assertInstalledHistorySetup, createSessionHistoryPolicy } from "./session-history-policy.ts";

/** Metadata only. A successful native selection positively attests the exact
 * saved activation, including its mode. A missing boundary alone never does. */
export async function verifySessionInstalledExtraction(input: {
  scope: Readonly<RuntimeScope>; identity: StorageIdentity; store: RuntimeStore; revision: string;
  historyEnabled: boolean; live(): void;
  current(): Promise<{ readonly storePath: string; readonly placement: Placement }>;
  subscribe(invalidate: () => void): () => void;
}): Promise<"history_first" | "live_only"> {
  const refuse = (): never => { throw Error("OM_INSTALLED_EXTRACTION_REFUSED"); };
  const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);
  const { scope, store } = input, scoped = Object.freeze({ databasePath: input.identity.databasePath, scope });
  const policy = createSessionHistoryPolicy(input), placement = await input.current(); input.live();
  async function current() {
    if (!same(await input.current(), placement)) return refuse();
    input.live();
  }
  async function read<T>(operation: "read_memory_owner_binding" | "select_installed_observer" | "read_backfill_boundary",
    args: object, effect: () => Promise<RuntimeResult<T>>): Promise<T> {
    const captured = captureRuntimeRequest(operation, args);
    return policy.metadata(`om-extraction-${operation}-v1`, args, async () => {
      await current(); input.live();
      const raw = await effect(); input.live();
      const reply = validateRuntimeReply(JSON.stringify(raw.status === "ok" ? { ...raw, operation } : raw), captured);
      if (reply.status !== "ok" || !("result" in reply)) return refuse();
      await current(); input.live();
      return reply.result as T;
    });
  }
  const owner = memoryOwnerBinding(await read("read_memory_owner_binding", scoped, () => store.readMemoryOwnerBinding(scoped)), scope);
  const owned = Object.freeze({ ...scoped, expected: owner });
  // route() inside this native metadata operation rejects uninstalled, alternate
  // generation and null-generation handles before owner-wide Reflector effects.
  const selected = await read<InstalledObserverSelection>("select_installed_observer", owned, () => store.selectInstalledObserver(owned));
  // A held same-scope Observer unit may report pending_reflector only while
  // prior committed observations are eligible. Never relax unsupported routes
  // here: this proof also gates owner-wide maintenance in the shared driver.
  if (selected.status === "unsupported_pending_delivery") return refuse();
  const boundary = await read<BackfillBoundary | null>("read_backfill_boundary", owned, () => store.readBackfillBoundary(owned));
  if (boundary) {
    if (!input.historyEnabled || !same(boundary.captureScope, scope)) return refuse();
    assertInstalledHistorySetup(boundary);
    return "history_first";
  }
  // select_installed_observer has already required an installed route; its
  // history mode requires a consistent saved boundary, even when fully drained.
  if (selected.status === "pending_history") return refuse();
  // The positively established live-only activation cannot be reinterpreted as
  // retrospective history when configuration changes, regardless of progress.
  if (input.historyEnabled) throw Error("OM_INSTALLED_EXTRACTION_MODE_TRANSITION_UNSUPPORTED");
  return "live_only";
}
