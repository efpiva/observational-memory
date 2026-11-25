import { id, text } from "@efpiva/observational-memory/admission-wire";
import { captureRuntimeRequest, memoryOwnerBinding, ownerHeader, validateRuntimeReply } from "@efpiva/observational-memory/runtime-store-wire";
import type { BoundOwnerRecord, MemoryOwnerBinding, OwnerRecordHeader, OwnerRecordHeaderPage, OwnerVectorMetadataPage, OwnerVectorPutOutcome, OwnerVectorRanking, RuntimeResult } from "@efpiva/observational-memory/runtime-store";
import type { EmbeddingGuardRequest, GuardRequest, InputManifest, PolicyBoundary, PolicyContext, PolicyHost } from "@efpiva/observational-memory/policy/types";
import type { OmConfig } from "../config.ts";
import { createPolicyBoundary } from "../policy/boundary.ts";
import { embeddingDigest, EMBEDDING_LIMITS } from "../policy/embedding-binding.ts";
import type { CaptureHost } from "./accepted-capture.ts";
import { PLUGIN_ID } from "./capture-data.ts";
import { createEmbeddingTransport, embeddingConfiguration, embeddingUnavailable, prepareEmbedding } from "./embeddings.ts";
import type { EmbeddingDependencies } from "./embeddings.ts";
import { indexHeaderPage, searchHeaderPages, indexItems, indexSpace, ownHeaderSearch, ownIndexPage, verifyIndexEmbedding, INDEX_BYTES } from "./indexing.ts";
import type { HeaderSearchRequest, HeaderSearchResult, IndexDocument, IndexPageRequest, IndexPageResult, IndexUnavailable } from "./indexing.ts";
import { createSessionHistoryPolicy, historyHash } from "./session-history-policy.ts";
import { verifySessionInstalledExtraction } from "./session-installed-extraction.ts";
import { ownerMemoryAttachment } from "./session-owner-memory.ts";
import type { OwnerMemoryReadInput } from "./session-owner-memory.ts";

type Header = OwnerRecordHeader;
export type OwnerIndexPageRequest = IndexPageRequest<Header>;
export type OwnerHeaderSearchRequest = HeaderSearchRequest & { readonly upperRevision: string };
const refuse = (): never => { throw Error("OM_OWNER_INDEX_REFUSED"); };
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);
/** Private trusted composition only. No SessionAccess/model surface or provider
 * selection by a tool. scope is the discovered positive operational attachment;
 * headers retain their real historical/live provenance, separately from it. */
export async function createSessionOwnerIndex(input: OwnerMemoryReadInput & {
  readonly config: OmConfig; readonly host: CaptureHost; readonly signal: AbortSignal;
  supervise<T>(operation: () => Promise<T>): Promise<T>;
  readonly embeddingDependencies?: EmbeddingDependencies;
}) {
  id(input.scope.nativeGeneration);
  const lifetime = new AbortController(), pending = new Set<Promise<unknown>>();
  function close() { lifetime.abort(); }
  function live(): void { input.live(); if (lifetime.signal.aborted || input.signal.aborted) return refuse(); }
  function track<T>(operation: () => Promise<T>) {
    const result = input.supervise(operation); pending.add(result);
    void result.then(() => pending.delete(result), () => pending.delete(result)); return result;
  }
  const unsubscribe = input.subscribe(close); input.signal.addEventListener("abort", close, { once: true });
  async function dispose() { close(); unsubscribe(); input.signal.removeEventListener("abort", close); await Promise.allSettled([...pending]); }
  const local = { ...input, live }, policy = createSessionHistoryPolicy(local), scoped = Object.freeze({ databasePath: input.identity.databasePath, scope: input.scope });
  try {
    const placement = await input.current(); live();
    async function current() { if (!same(await input.current(), placement)) return refuse(); live(); }
    async function checked<T>(operation: Parameters<typeof captureRuntimeRequest>[0], args: object, effect: () => Promise<RuntimeResult<T>>, check: () => void = live): Promise<T> {
      const captured = captureRuntimeRequest(operation, args);
      await current(); check(); const raw = await effect(); check();
      const reply = validateRuntimeReply(JSON.stringify(raw.status === "ok" ? { ...raw, operation } : raw), captured);
      if (reply.status !== "ok" || !("result" in reply)) return refuse();
      await current(); check(); return reply.result as T;
    }
    const mode = await verifySessionInstalledExtraction({ ...local, historyEnabled: input.config.backfill.enabled }); live();
    const expected = memoryOwnerBinding(await policy.metadata("om-owner-index-binding-v1", scoped,
      () => checked("read_memory_owner_binding", scoped, () => input.store.readMemoryOwnerBinding(scoped))), input.scope);
    const owned = Object.freeze({ ...scoped, expected });
    async function renew(check: () => void) {
      const now = await policy.metadata("om-owner-index-binding-v1", scoped,
        () => checked<MemoryOwnerBinding>("read_memory_owner_binding", scoped, () => input.store.readMemoryOwnerBinding(scoped), check));
      if (!same(now, expected) || mode !== await verifySessionInstalledExtraction({ ...local, historyEnabled: input.config.backfill.enabled })) return refuse();
      await current(); check();
    }
    // These are policy-context commitments, not fabricated source attribution.
    function documentManifest(header: Header, cut: string): InputManifest[number] {
      return Object.freeze({ kind: header.kind, id: header.id, scope: policy.scope,
        contentDigest: historyHash("om-owner-index-document-v1", { authority: input.scope, expected, cut, header }), classification: header.admittedClassification });
    }
    function manifests(headers: readonly Header[], cut: string): InputManifest { return Object.freeze(headers.map(h => documentManifest(h, cut))); }
    async function guard<T>(request: GuardRequest, check: () => void, effect: () => Promise<T>) {
      const result = await policy.guard(request, async () => { await renew(check); check(); return effect(); });
      await renew(check); check(); return result;
    }
    const embed = createEmbeddingTransport(input.host, input.scope.agentId, () => { live(); return input.host.currentConfig(); }, input.embeddingDependencies);
    function embeddingBoundary(request: EmbeddingGuardRequest, cut: string, check: () => void, headers: readonly Header[] = []): PolicyBoundary {
      const context: PolicyContext = Object.freeze({ scope: policy.scope, policyRevision: input.revision, classificationMode: "not_configured", trustedCaller: PLUGIN_ID });
      const host: PolicyHost = { apiVersion: 3,
        async resolvePolicyContext() { await renew(check); return context; },
        async authorizeAccess(binding) {
          await renew(check); check();
          // Every actual auth/HTTP operation is separately guarded. The full
          // immutable serialized request is exact, including input order/body.
          const allowed = same(binding.context, context) && same(binding.request, request)
            && request.manifest.every(m => request.embedding.purpose === "query" ? m.kind === "search"
              : same(m, documentManifest(headers.find(h => h.id === m.id) ?? refuse(), cut)));
          return { status: allowed ? "allowed" : "denied" };
        },
        attachExposure: () => ({ status: "denied" }), resolveStorage: () => ({ status: "denied" }),
        subscribeInvalidation(_scope, invalidate) { return input.subscribe(invalidate); },
      };
      const made = createPolicyBoundary(policy.scope, host); if (made.status !== "allowed") return refuse();
      const inner = made.value;
      const wrapped: PolicyBoundary = { ...inner, guard: (r, effect) => track(() => inner.guard(r, async binding => { await renew(check); check(); return effect(binding); })) };
      return Object.freeze(wrapped);
    }
    async function operation<T extends IndexPageResult<Header> | HeaderSearchResult<Header>>(signal: AbortSignal | undefined,
      run: (config: NonNullable<OmConfig["embeddings"]>, check: () => void, issued: () => void) => Promise<T>): Promise<T | IndexUnavailable> {
      let issued = false;
      try {
        live(); if (signal?.aborted) return embeddingUnavailable("cancelled");
        if (!input.config.embeddings) return embeddingUnavailable("disabled");
        const config = Object.freeze(structuredClone(input.config.embeddings));
        let configured: ReturnType<typeof embeddingConfiguration>;
        try { configured = embeddingConfiguration(config); } catch { return embeddingUnavailable("invalid_input"); }
        function check() { live(); if (signal?.aborted || !same(embeddingConfiguration(input.config.embeddings!), configured)) return refuse(); }
        return await track(async () => { await renew(check); const result = await run(config, check, () => { issued = true; });
          if (result.status === "ok") await renew(check); return result; });
      } catch { if (issued) return Object.freeze({ status: "unavailable", code: "commit_unconfirmed" });
        return embeddingUnavailable(signal?.aborted || lifetime.signal.aborted || input.signal.aborted ? "cancelled" : "source_refused"); }
    }
    async function page(after: Header | null, upperRevision: string | null, limit: number, check: () => void) {
      const args = Object.freeze({ ...owned, after, upperRevision, limit, maxBytes: INDEX_BYTES });
      const result = await guard({ action: "record_access", manifest: policy.manifest("om-owner-index-headers-v1", args) }, check,
        () => checked<OwnerRecordHeaderPage>("read_owner_record_headers", args, () => input.store.readOwnerRecordHeaders(args), check));
      return result;
    }
    function indexPage(value: OwnerIndexPageRequest): Promise<IndexPageResult<Header> | IndexUnavailable> {
      let request: OwnerIndexPageRequest;
      try { request = ownIndexPage(value, input.scope, v => ownerHeader(v, expected.owner)); }
      catch { return Promise.resolve(embeddingUnavailable("invalid_input")); }
      return operation(request.signal, async (config, check, markIssued) => {
        const retainedHeaders: Header[] = [];
        const space = indexSpace(config), range = await page(request.after, request.upperRevision, 16, check);
        const result = await indexHeaderPage(request, space, range, { check,
          async metadata(headers) {
            // Vectors written after the record cut may already exist. Select an
            // explicit later metadata cut without adding records to this page.
            const metadataCut = (await page(null, null, 1, check)).upperRevision;
            const args = Object.freeze({ ...owned, space, candidateHeaders: headers, upperRevision: metadataCut, maxBytes: INDEX_BYTES });
            return guard({ action: "record_access", manifest: manifests(headers, range.upperRevision) }, check,
              () => checked<OwnerVectorMetadataPage>("read_owner_vector_metadata", args, () => input.store.readOwnerVectorMetadata(args), check));
          },
          async document(header, cut): Promise<IndexDocument<Header>> {
            const args = Object.freeze({ ...scoped, header, upperRevision: cut, maxBytes: INDEX_BYTES });
            const body = await guard({ action: "owner_record_read", manifest: [], ownerRecord: { owner: expected.owner, window: expected.activeWindow, cut, header } }, check,
              () => checked<BoundOwnerRecord | null>("read_owner_record_bound", args, () => input.store.readOwnerRecordBound(args), check));
            if (!body || body.record.metadata.proposedClassification.kind !== "not_configured") return refuse();
            let value: string; try { value = text(body.record.text, EMBEDDING_LIMITS.documentBytes, false); } catch { return refuse(); }
            retainedHeaders.push(header);
            return Object.freeze({ header, text: value, manifest: documentManifest(header, cut) });
          },
          prepare: batch => prepareEmbedding(config, Object.freeze(batch.map(d => d.manifest)), batch.map(d => d.text), "documents"),
          embed: prepared => embed(prepared, r => embeddingBoundary(r, range.upperRevision, check, retainedHeaders), lifetime.signal, request.signal),
          async put(batch, prepared, response) {
            const args = { ...owned, space, items: indexItems(batch, prepared, response, space) }; let issued = false;
            try {
              return await guard({ action: "commit", manifest: prepared.request.manifest }, check, () => {
                indexItems(batch, prepared, response, space); check();
                return checked<OwnerVectorPutOutcome>("put_owner_vectors", args, () => { check(); issued = true; markIssued(); return input.store.putOwnerVectors(args); }, check);
              });
            } catch (error) { if (issued) return Object.freeze({ status: "unavailable", code: "commit_unconfirmed" }); throw error; }
          },
        });
        return result;
      });
    }
    /** Fixed-cut header rankings only, not model delivery, full reads or citable
     * proposal support. Incomplete vector coverage is explicitly partial. */
    function searchHeaders(value: OwnerHeaderSearchRequest): Promise<HeaderSearchResult<Header> | IndexUnavailable> {
      let request: HeaderSearchRequest;
      try { request = ownHeaderSearch(value); if (request.upperRevision === undefined) return refuse(); }
      catch { return Promise.resolve(embeddingUnavailable("invalid_input")); }
      return operation(request.signal, async (config, check) => {
        const space = indexSpace(config);
        return searchHeaderPages<Header>(request, space, { check,
          page: (after, cut, limit) => page(after, cut, limit, check),
          prepare() {
            const contentDigest = embeddingDigest("query", request.text);
            return prepareEmbedding(config, [Object.freeze({ kind: "search", id: `query:${contentDigest}`, scope: policy.scope, contentDigest, classification: Object.freeze({ kind: "not_configured" }) })], [request.text], "query");
          },
          async authorizeEmpty(prepared) { await guard(prepared.request, check, async () => {}); },
          embed: (prepared, cut) => embed(prepared, r => embeddingBoundary(r, cut, check), lifetime.signal, request.signal),
          async rank(headers, cut, prepared, response) {
            verifyIndexEmbedding(prepared, response, space);
            const args = { ...owned, space, candidateHeaders: headers, upperRevision: cut, queryValues: response.vectors[0].values, limit: request.limit, maxBytes: INDEX_BYTES };
            return guard({ action: "search_rank", manifest: Object.freeze([...manifests(headers, cut), ...prepared.request.manifest]) }, check, () => {
              verifyIndexEmbedding(prepared, response, space); check();
              return checked<OwnerVectorRanking>("rank_owner_vectors", args, () => input.store.rankOwnerVectors(args), check);
            });
          },
        });
      });
    }
    return Object.freeze({ attachment: ownerMemoryAttachment(input, expected), indexPage, searchHeaders, close, dispose,
      renew: () => track(async () => { live(); await renew(live); }) });
  } catch (error) { await dispose(); throw error; }
}
