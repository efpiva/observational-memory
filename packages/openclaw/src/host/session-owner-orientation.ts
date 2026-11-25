import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import type { ProtectedOwnerOrientation } from "@efpiva/observational-memory/owner-memory-view";
export type { OwnerPriorMemory, ProtectedOwnerOrientation } from "@efpiva/observational-memory/owner-memory-view";
import type { MemoryOwnerBinding } from "@efpiva/observational-memory/runtime-store";
import { collectSessionOwnerMemory } from "./session-owner-memory.ts";
import type { OwnerMemoryReadInput } from "./session-owner-memory.ts";

const refuse = (): never => { throw Error("OM_OWNER_ORIENTATION_REFUSED"); };
type PreparationInput = OwnerMemoryReadInput & {
  loadSelection(): Promise<Pick<NativeBinding, "selectOwnerMemoryOrientation">>;
};
export async function prepareSessionOwnerOrientation(input: PreparationInput): Promise<ProtectedOwnerOrientation> {
  return (await prepareSessionOwnerOrientationAuthority(input)).orientation;
}
export async function prepareSessionOwnerOrientationAuthority(input: PreparationInput): Promise<{
  readonly expected: MemoryOwnerBinding; readonly orientation: ProtectedOwnerOrientation; readonly renew: () => Promise<void>;
}> {
  const { expected, captured: { snapshot, bodies }, renew, renewSelected } = await collectSessionOwnerMemory(input);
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
  return Object.freeze({ expected, orientation, renew: () => renewSelected(selectedHeaders) });
}
