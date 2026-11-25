import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import type { CapturedOwnerMemoryIdentity, CurrentOwnerMemoryRendering } from "@efpiva/observational-memory/owner-memory-view";
import type { OmConfig } from "../config.ts";
import { collectSessionOwnerMemory } from "./session-owner-memory.ts";
import type { OwnerMemoryReadInput } from "./session-owner-memory.ts";

/** Point-in-time accounting only, not freshness, disclosure or maintenance authority. */
export interface OwnerMemoryPressure {
  readonly identity: CapturedOwnerMemoryIdentity;
  readonly recordCount: number;
  readonly emittedBytes: number;
  readonly estimatedTokens: number;
  readonly rendererVersion: CurrentOwnerMemoryRendering["rendererVersion"];
  readonly estimatorVersion: CurrentOwnerMemoryRendering["estimatorVersion"];
  readonly pressureTokens: number;
  readonly targetTokens: number;
  readonly underPressure: boolean;
}
const refuse = (): never => { throw Error("OM_OWNER_PRESSURE_REFUSED"); };
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);
export async function readSessionOwnerPressure(input: OwnerMemoryReadInput & {
  readonly config: OmConfig;
  loadRendering(): Promise<Pick<NativeBinding, "renderOwnerCurrentMemory">>;
}): Promise<OwnerMemoryPressure> {
  // Service-owned validated settings. These are soft targets, not input bounds.
  const { pressureTokens, targetTokens } = input.config.memory;
  const native = await input.loadRendering(); input.live();
  if (typeof native?.renderOwnerCurrentMemory !== "function") return refuse();
  const memory = await collectSessionOwnerMemory(input);
  await memory.renew(); input.live();
  // The checked native facade owns complete input/reply validation and rendering.
  const rendered = await native.renderOwnerCurrentMemory(memory.captured);
  await memory.renew(); input.live();
  if (rendered.status !== "owner_rendered") return refuse();
  const { snapshot } = memory.captured, r = rendered.result;
  if (!same(r.identity.owner, snapshot.owner) || r.identity.window !== snapshot.window
    || r.identity.cut !== snapshot.cut || r.identity.viewVersion !== snapshot.viewVersion) return refuse();
  const result: OwnerMemoryPressure = Object.freeze({ identity: r.identity, recordCount: snapshot.active.length,
    emittedBytes: r.emittedBytes, estimatedTokens: r.estimatedTokens,
    rendererVersion: r.rendererVersion, estimatorVersion: r.estimatorVersion, pressureTokens, targetTokens,
    underPressure: snapshot.active.length > 0 && r.estimatedTokens > pressureTokens });
  input.live();
  return result;
}
