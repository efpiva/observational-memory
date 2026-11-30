import type { OmConfig } from "./config.ts";
import type { prepareSessionOwnerMaintenance } from "./host/session-owner-maintenance.ts";
import type { createSessionOwnerIndex } from "./host/session-owner-index.ts";
import { MAINTENANCE_INPUT_LIMITS } from "./maintenance-worker-input.ts";
import { canonical, inputHash } from "./worker-input.ts";
import { prepareStageArguments } from "./workers-schema.ts";

type Prepared = Extract<Awaited<ReturnType<typeof prepareSessionOwnerMaintenance>>, { status: "prepared" }>;
type Index = Awaited<ReturnType<typeof createSessionOwnerIndex>>;
type Fact = NonNullable<Awaited<ReturnType<Prepared["readSearchExcerpt"]>>>;
type Evidence = Fact["evidence"] & { readonly identity: Prepared["pressure"]["identity"] };
const refuse = (): never => { throw Error("OM_INSTALLED_MAINTENANCE_SEARCH_REFUSED"); };
const EVIDENCE_BYTES = 256 * 1024;
/** Invocation-private preparation only. Neither returned excerpts nor their
 * evidence are a disclosure grant, delivered tool result or full-read support. */
export async function createInstalledMaintenanceSearch(input: {
  maintenance: Prepared; index: Index; config: OmConfig; signal?: AbortSignal; live(): void;
}) {
  const { maintenance, index, signal } = input, identity = maintenance.candidate.recorderRequest.binding.identity;
  const attachment = canonical(maintenance.attachment), schema = structuredClone(maintenance.candidate.tools.find(t => t.name === "search_memory")?.inputSchema ?? refuse());
  const { maxCalls, maxResults } = maintenance.searchLimits;
  let calls = 0;
  function live() { input.live(); if (signal?.aborted) return refuse(); }
  function correspondence() {
    live();
    if (canonical(input.config.maintenance.search) !== canonical(maintenance.searchLimits)
      || canonical(index.attachment) !== attachment || canonical(maintenance.attachment) !== attachment
      || canonical(identity) !== canonical(maintenance.pressure.identity)
      || canonical(identity.owner) !== canonical(index.attachment.expected.owner) || identity.window !== index.attachment.expected.activeWindow) return refuse();
  }
  async function renew() {
    correspondence(); await maintenance.renew(); live(); await index.renew(); correspondence();
  }
  await renew();
  function product<T extends object>(value: T, inventory: readonly Evidence[] = []) {
    live(); const encoded = JSON.stringify(value);
    if (Buffer.byteLength(encoded) > MAINTENANCE_INPUT_LIMITS.resultBytes || Buffer.byteLength(JSON.stringify(inventory)) > EVIDENCE_BYTES) return refuse();
    return Object.freeze({ value: Object.freeze(value), inventory: Object.freeze(inventory), resultBytes: Buffer.byteLength(encoded), resultDigest: inputHash(encoded) });
  }
  return Object.freeze({
    async search(value: unknown) {
      live(); const args = prepareStageArguments(schema, value), call = ++calls;
      await renew();
      if (call > maxCalls) return product({ status: "unavailable" as const, code: "search_limit", cut: identity.cut });
      const limit = Math.min((args.limit as number | undefined) ?? 8, maxResults, 8);
      const ranked = await index.searchHeaders({ text: args.query as string, limit, maxRecords: 64, upperRevision: identity.cut, ...(signal ? { signal } : {}) });
      await renew();
      if (ranked.status !== "ok") return product({ status: "unavailable" as const, code: ranked.code, cut: identity.cut });
      if (ranked.upperRevision !== identity.cut) return refuse();
      const hits: Fact["item"][] = [], inventory: Evidence[] = [];
      const partialReasons: string[] = [...ranked.partialReasons, "filtered_bounded_top_set"];
      let filtered = 0, itemBytes = 0, evidenceBytes = 2;
      // Fixed overhead reserve keeps count/reason fields inside the existing
      // result cap, including heavily escaped IDs/excerpts. Never shorten a hit.
      const base = { status: "ok" as const, availability: "partial" as const, cut: identity.cut,
        examined: ranked.examined, missing: ranked.missing, hasMore: ranked.hasMore, ranked: ranked.hits.length };
      const overhead = Buffer.byteLength(JSON.stringify({ ...base, partialReasons, filtered: 64, hits: [] })) + 512;
      for (const hit of ranked.hits) {
        live();
        if (hits.length === limit) { partialReasons.push("result_limit"); break; }
        const fact = await maintenance.readSearchExcerpt(hit.header, {
          ...(args.kind ? { kind: args.kind as "observation" | "reflection" } : {}),
          ...(args.state ? { state: args.state as "active" | "inactive" | "all" } : {}),
        }, signal);
        live();
        if (!fact) { filtered++; continue; }
        const evidence: Evidence = Object.freeze({ identity, ...fact.evidence });
        const nextBytes = fact.evidence.itemBytes + Number(hits.length > 0), nextEvidenceBytes = Buffer.byteLength(JSON.stringify(evidence)) + Number(inventory.length > 0);
        if (overhead + itemBytes + nextBytes > MAINTENANCE_INPUT_LIMITS.resultBytes) { partialReasons.push("result_limit"); break; }
        if (evidenceBytes + nextEvidenceBytes > EVIDENCE_BYTES) { partialReasons.push("evidence_limit"); break; }
        itemBytes += nextBytes; evidenceBytes += nextEvidenceBytes; hits.push(fact.item); inventory.push(evidence);
      }
      await renew();
      return product({ ...base, partialReasons: Object.freeze(partialReasons), filtered, hits: Object.freeze(hits) }, inventory);
    },
  });
}
