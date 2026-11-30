import type { NativeBinding } from "@efpiva/observational-memory/bridge";
import { ownerMemoryIdentity } from "@efpiva/observational-memory/owner-memory-view";
import type { InputManifest } from "@efpiva/observational-memory/policy/types";
import { collectSessionOwnerMemory } from "./session-owner-memory.ts";
import type { OwnerMemoryReadInput } from "./session-owner-memory.ts";
import { historyHash } from "./session-history-policy.ts";
import { projectionCarrier } from "./projection-content.ts";

const refuse = (): never => { throw Error("OM_OWNER_CONTEXT_REFUSED"); };
/** Complete protected fixed-cut data, never orientation or maintenance disclosure.
 * The projection attachment must separately authorize exposure of this inventory. */
export async function prepareSessionOwnerContext(input: OwnerMemoryReadInput & {
  loadRendering(): Promise<Pick<NativeBinding, "renderOwnerCurrentMemory">>;
}) {
  const memory = await collectSessionOwnerMemory(input), { snapshot } = memory.captured;
  if (!snapshot.active.length) return undefined;
  // One context commitment plus the complete record inventory must fit policy.
  if (snapshot.active.length >= 128) return refuse();
  const native = await input.loadRendering(); input.live();
  await memory.renew(); input.live();
  const rendered = await native.renderOwnerCurrentMemory(memory.captured); input.live();
  if (rendered.status !== "owner_rendered") return refuse();
  const identity = ownerMemoryIdentity(rendered.result.identity, snapshot);
  const scope = Object.freeze({ ...input.scope, nativeGeneration: input.scope.nativeGeneration ?? undefined });
  const manifest: InputManifest = Object.freeze([
    Object.freeze({ kind: "read" as const, id: "om-actor-owner-context-v1", scope,
      contentDigest: historyHash("om-actor-owner-context-v1", identity), classification: Object.freeze({ kind: "not_configured" as const }) }),
    ...snapshot.active.map(({ header }) => Object.freeze({ kind: header.kind, id: header.id, scope,
      contentDigest: header.payloadDigest, classification: header.admittedClassification })),
  ]);
  const text = rendered.result.text;
  const digest = historyHash("om-actor-owner-context-carrier-v1", { identity, carrier: projectionCarrier(text) });
  async function renew() {
    await memory.renewSelected(snapshot.active.map(p => p.header)); input.live();
  }
  await renew(); input.live();
  return Object.freeze({ identity, manifest, text, digest, renew });
}
