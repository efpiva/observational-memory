import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import type { OwnerRecordHeader } from "@efpiva/observational-memory/runtime-store";
import type { OmConfig } from "../config.ts";
import type { OwnerMemoryReadInput } from "./session-owner-memory.ts";
import { collectSessionOwnerPressure } from "./session-owner-pressure.ts";
import { verifySessionInstalledExtraction } from "./session-installed-extraction.ts";

const refuse = (): never => { throw Error("OM_OWNER_MAINTENANCE_REFUSED"); };
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);
/** Internal preparation for the fixed trusted worker only. Not a SessionAccess
 * method, tool, consumer callback, model grant or durable maintenance attempt.
 * The host supplies its discovered scope and live, verified placement owner.
 * The checked facade owns candidate/budget correspondence and recorder creation. */
export async function prepareSessionOwnerMaintenance(input: OwnerMemoryReadInput & {
  readonly config: OmConfig;
  readonly recordKind: "observation" | "reflection";
  loadRendering(): Promise<Pick<NativeBinding, "renderOwnerCurrentMemory">>;
  loadCandidate(): Promise<Pick<NativeBinding, "prepareInstalledMaintenanceCandidate">>;
}) {
  const kind = input.recordKind, { pressureTokens, targetTokens } = input.config.memory;
  if (kind !== "observation" && kind !== "reflection") return refuse();
  const mode = await verifySessionInstalledExtraction({ ...input, historyEnabled: input.config.backfill.enabled });
  input.live();
  const { memory, pressure } = await collectSessionOwnerPressure(input);
  if (pressure.pressureTokens !== pressureTokens || pressure.targetTokens !== targetTokens) return refuse();
  if (!pressure.underPressure) return Object.freeze({ status: "skipped" as const, pressure });
  const native = await input.loadCandidate();
  await memory.renew(); input.live();
  if (typeof native?.prepareInstalledMaintenanceCandidate !== "function") return refuse();
  const candidate = await native.prepareInstalledMaintenanceCandidate({ ...memory.captured, stage: "installed_maintenance",
    recordKind: kind, classificationMode: "not_configured", pressureTokens: String(pressureTokens), targetTokens: String(targetTokens),
    maxCandidates: 64, maxCandidateTextBytes: 65536, maxOrientationRecords: 64, maxOrientationTextBytes: 65536, maxOutputBytes: 2 * 1024 * 1024 });
  if (candidate.status !== "candidate") return refuse();
  const { recorder } = candidate;
  let disposed = false, unsubscribe = () => {};
  function dispose() { if (!disposed) { disposed = true; recorder.abandon(); } unsubscribe(); }
  async function renew() {
    if (disposed) return refuse();
    await memory.renew(); input.live();
    if (mode !== await verifySessionInstalledExtraction({ ...input, historyEnabled: input.config.backfill.enabled })) return refuse();
    input.live();
    if (disposed || input.config.memory.pressureTokens !== pressureTokens || input.config.memory.targetTokens !== targetTokens) return refuse();
  }
  async function guarded<T>(effect: () => Promise<T>) {
    try { await renew(); input.live(); const result = await effect(); await renew(); input.live(); return result; }
    catch (error) { dispose(); throw error; }
  }
  try {
    unsubscribe = input.subscribe(dispose);
    await renew(); input.live();
    if (!same(candidate.recorderRequest.binding.identity, pressure.identity) || candidate.recorderRequest.binding.recordKind !== kind
      || candidate.stage !== `${kind}_maintenance`) return refuse();
    return Object.freeze({ status: "prepared" as const, pressure, candidate, renew: () => guarded(async () => {}), dispose,
      // Complete protected evidence, not implicit registerFullReads or egress.
      readKnown: (header: OwnerRecordHeader) => guarded(() => memory.readKnown(header, kind)) });
  } catch (error) { dispose(); throw error; }
}
