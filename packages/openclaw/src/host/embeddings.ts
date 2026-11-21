import { plainData, text } from "@efpiva/observational-memory/admission-wire";
import type { OmConfig } from "../config.ts";
import { captureEmbeddingBinding, embeddingArray, embeddingDigest, embeddingProfile, embeddingUrl, EMBEDDING_LIMITS } from "../policy/embedding-binding.ts";
import type { EmbeddingGuardRequest, EmbeddingRequestBinding, InputManifest, PolicyBoundary } from "@efpiva/observational-memory/policy/types";
import type { CaptureHost } from "./accepted-capture.ts";

export type EmbeddingUnavailableCode = "disabled" | "invalid_input" | "source_refused" | "policy_refused" | "cancelled" | "deadline"
  | "missing_host" | "auth_unavailable" | "http_error" | "invalid_response" | "response_too_large";
export type EmbeddingResult = { readonly status: "unavailable"; readonly code: EmbeddingUnavailableCode } | {
  readonly status: "ok"; readonly manifest: InputManifest; readonly embedding: EmbeddingRequestBinding;
  readonly vectors: readonly { readonly id: string; readonly kind: "observation" | "reflection" | "search"; readonly values: readonly number[] }[];
};
export const embeddingUnavailable = (code: EmbeddingUnavailableCode): { readonly status: "unavailable"; readonly code: EmbeddingUnavailableCode } => Object.freeze({ status: "unavailable", code });
class Unavailable {
  readonly code: EmbeddingUnavailableCode;
  constructor(code: EmbeddingUnavailableCode) { this.code = code; }
}
function fail(code: EmbeddingUnavailableCode): never { throw new Unavailable(code); }
async function effectResult<T>(run: () => Promise<T>, fallback: EmbeddingUnavailableCode) {
  try { return { status: "ready" as const, value: await run() }; }
  catch (error) { return embeddingUnavailable(error instanceof Unavailable ? error.code : fallback); }
}
export interface PreparedEmbedding {
  readonly request: EmbeddingGuardRequest;
  readonly url: string;
  /** Immutable UTF-8 string. These exact retained bytes, never a later serialization, are sent. */
  readonly body: string;
}
function freeze<T>(value: T): T {
  if (value && typeof value === "object") { for (const child of Object.values(value)) freeze(child); Object.freeze(value); }
  return value;
}
export function embeddingConfiguration(config: NonNullable<OmConfig["embeddings"]>) {
  const { baseUrl, ...rawProfile } = plainData(config, ["protocol", "provider", "baseUrl", "model", "profileVersion", "dimensions", "auth"]);
  const profile = embeddingProfile(rawProfile), base = new URL(embeddingUrl(baseUrl));
  base.pathname = `${base.pathname.replace(/\/+$/, "")}/embeddings`;
  return Object.freeze({ profile, url: embeddingUrl(base.href) });
}
export function prepareEmbedding(config: NonNullable<OmConfig["embeddings"]>, input: InputManifest,
  values: readonly string[], purpose: "documents" | "query"): PreparedEmbedding {
  const { profile, url } = embeddingConfiguration(config);
  const texts = embeddingArray(values, purpose === "query" ? 1 : EMBEDDING_LIMITS.documents).map(v => text(v,
    purpose === "query" ? EMBEDDING_LIMITS.queryBytes : EMBEDDING_LIMITS.documentBytes, false));
  if (texts.reduce((sum, v) => sum + Buffer.byteLength(v), 0) > (purpose === "query" ? EMBEDDING_LIMITS.queryBytes : EMBEDDING_LIMITS.documentBytes)) fail("invalid_input");
  const manifest: InputManifest = freeze(structuredClone(input));
  if (manifest.length !== texts.length) fail("invalid_input");
  if (purpose === "query" && manifest[0].contentDigest !== embeddingDigest("query", texts[0])) fail("invalid_input");
  const body = JSON.stringify({ model: profile.model, input: texts, dimensions: profile.dimensions, encoding_format: "float" });
  const inputs = texts.map((v, i) => { const serialized = JSON.stringify(v); return {
    kind: manifest[i].kind, id: manifest[i].id, serializedDigest: embeddingDigest("input", serialized), serializedBytes: Buffer.byteLength(serialized),
  }; });
  const embedding = captureEmbeddingBinding({ profile, destination: { url, method: "POST" }, purpose, inputs,
    bodyDigest: embeddingDigest("body", body), bodyBytes: Buffer.byteLength(body) }, manifest);
  return freeze({ request: { action: "embedding_request", manifest, embedding }, url, body });
}
/** Prove byte correspondence at each effect point, including direct internal transport callers. */
export function assertEmbeddingCorrespondence(prepared: PreparedEmbedding, request: EmbeddingGuardRequest): void {
  if (request.action !== "embedding_request" || JSON.stringify(request) !== JSON.stringify(prepared.request)) fail("policy_refused");
  const e = captureEmbeddingBinding(request.embedding, request.manifest);
  if (prepared.url !== e.destination.url || Buffer.byteLength(prepared.body) !== e.bodyBytes
    || embeddingDigest("body", prepared.body) !== e.bodyDigest) fail("policy_refused");
  const b = plainData(JSON.parse(prepared.body), ["model", "input", "dimensions", "encoding_format"]);
  if (b.model !== e.profile.model || b.dimensions !== e.profile.dimensions || b.encoding_format !== "float") fail("policy_refused");
  const values = embeddingArray(b.input, e.purpose === "query" ? 1 : EMBEDDING_LIMITS.documents);
  if (values.length !== e.inputs.length) fail("policy_refused");
  let bytes = 0;
  for (const [i, v] of values.entries()) {
    const value = text(v, e.purpose === "query" ? EMBEDDING_LIMITS.queryBytes : EMBEDDING_LIMITS.documentBytes, false);
    bytes += Buffer.byteLength(value);
    const serialized = JSON.stringify(value), entry = e.inputs[i];
    if (Buffer.byteLength(serialized) !== entry.serializedBytes || embeddingDigest("input", serialized) !== entry.serializedDigest) fail("policy_refused");
  }
  if (bytes > (e.purpose === "query" ? EMBEDDING_LIMITS.queryBytes : EMBEDDING_LIMITS.documentBytes)
    || prepared.body !== JSON.stringify({ model: b.model, input: values, dimensions: b.dimensions, encoding_format: "float" })
    || (e.purpose === "query" && request.manifest[0].contentDigest !== embeddingDigest("query", values[0] as string))) fail("policy_refused");
}
/** Trusted internal test dependencies only, never plugin settings or model arguments. */
export interface EmbeddingDependencies {
  loadMarkerPredicate?: () => Promise<(value: string) => boolean>;
  fetch?: typeof globalThis.fetch;
  scheduleDeadline?: (expire: () => void, milliseconds: number) => () => void;
}
async function loadMarkerPredicate(): Promise<(value: string) => boolean> {
  const path = "openclaw/plugin-sdk/provider-auth";
  const sdk = await import(path);
  if (typeof sdk.isNonSecretApiKeyMarker !== "function") fail("missing_host");
  return sdk.isNonSecretApiKeyMarker;
}
/** Captures dependency functions only. Does not resolve credentials, load SDK helpers or send. */
export function createEmbeddingTransport(host: CaptureHost, sourceAgentId: string, currentConfig: () => unknown, dependencies: EmbeddingDependencies = {}) {
  const marker = dependencies.loadMarkerPredicate ?? loadMarkerPredicate, fetch = dependencies.fetch ?? globalThis.fetch;
  const schedule = dependencies.scheduleDeadline ?? ((expire, ms) => { const timer = setTimeout(expire, ms); timer.unref(); return () => clearTimeout(timer); });
  return async function invoke(input: PreparedEmbedding, makeBoundary: (request: EmbeddingGuardRequest) => PolicyBoundary,
    lifetime: AbortSignal, caller?: AbortSignal): Promise<EmbeddingResult> {
    let boundary: PolicyBoundary | undefined;
    const controller = new AbortController(); let expired = false;
    const abort = () => controller.abort();
    const expiresAt = performance.now() + EMBEDDING_LIMITS.deadlineMs;
    const clear = schedule(() => { expired = true; abort(); }, EMBEDDING_LIMITS.deadlineMs);
    lifetime.addEventListener("abort", abort, { once: true }); caller?.addEventListener("abort", abort, { once: true });
    function active() {
      if (expired || performance.now() >= expiresAt) { expired = true; abort(); fail("deadline"); }
      if (lifetime.aborted || caller?.aborted || controller.signal.aborted) { abort(); fail("cancelled"); }
    }
    // Racing only ends the attempt. Boundary guards remain session-supervised through
    // real auth/HTTP settlement; disposal joins them even after this attempt returns.
    async function untilStopped<T>(promise: Promise<T>): Promise<T> {
      let listener!: () => void;
      const stopped = new Promise<never>((_, reject) => {
        listener = () => reject(new Unavailable(expired ? "deadline" : "cancelled"));
        controller.signal.addEventListener("abort", listener, { once: true });
        if (controller.signal.aborted) listener();
      });
      try { return await Promise.race([promise, stopped]); }
      finally { controller.signal.removeEventListener("abort", listener); }
    }
    try {
      active();
      // Own caller data synchronously, before policy/auth awaits. Body is not reserialized.
      const prepared = freeze(structuredClone(input));
      assertEmbeddingCorrespondence(prepared, prepared.request);
      boundary = makeBoundary(prepared.request);
      const auth = await untilStopped(boundary.guard(prepared.request, binding => effectResult(async () => {
        if (binding.request.action !== "embedding_request") fail("policy_refused");
        assertEmbeddingCorrespondence(prepared, binding.request); active();
        const api = host.profileApi as any, runtime = api.runtime, agent = runtime?.agent, modelAuth = runtime?.modelAuth;
        if (typeof agent?.resolveAgentWorkspaceDir !== "function" || typeof modelAuth?.resolveApiKeyForProvider !== "function") fail("missing_host");
        const cfg = currentConfig(); active();
        const workspaceDir = text(agent.resolveAgentWorkspaceDir(cfg, sourceAgentId), 4096);
        active();
        // Ambient host-owned auth, not session credentials. Preserve receiver and
        // only the three documented arguments. No cancellation is supported here.
        const reply: unknown = await modelAuth.resolveApiKeyForProvider({ provider: prepared.request.embedding.profile.provider, cfg, workspaceDir });
        active();
        if (!reply || typeof reply !== "object") fail("auth_unavailable");
        const r = reply as Record<string, unknown>, apiKey = r.apiKey;
        if (r.mode !== "api-key" || r.nativeAuth !== undefined || typeof apiKey !== "string"
          || apiKey.length === 0 || Buffer.byteLength(apiKey) > EMBEDDING_LIMITS.authBytes
          || !/^[A-Za-z0-9._~+\/-]+=*$/.test(apiKey)) fail("auth_unavailable");
        const predicate = await marker(); active();
        if (typeof predicate !== "function" || predicate(apiKey)) fail("auth_unavailable");
        return apiKey;
      }, "auth_unavailable")));
      active();
      if (auth.status !== "allowed") fail("policy_refused");
      if (auth.value.status !== "ready") return auth.value;
      const credential = auth.value.value;
      const response = await untilStopped(boundary.guard(prepared.request, binding => effectResult(async () => {
        if (binding.request.action !== "embedding_request") fail("policy_refused");
        assertEmbeddingCorrespondence(prepared, binding.request); active();
        let reply: Response;
        try {
          reply = await fetch(prepared.url, { method: "POST", headers: { "content-type": "application/json", authorization: `Bearer ${credential}` },
            body: prepared.body, redirect: "manual", credentials: "omit", signal: controller.signal });
        } catch { active(); return fail("http_error"); }
        active();
        if (!reply.ok) { try { await reply.body?.cancel(); } catch { /* No provider text. */ } return fail("http_error"); }
        return readVectors(reply, prepared.request.embedding, active);
      }, "http_error")));
      active();
      if (response.status !== "allowed") fail("policy_refused");
      if (response.value.status !== "ready") return response.value;
      return Object.freeze({ status: "ok", manifest: prepared.request.manifest, embedding: prepared.request.embedding, vectors: response.value.value });
    } catch (error) {
      if (expired) return embeddingUnavailable("deadline");
      if (lifetime.aborted || caller?.aborted) return embeddingUnavailable("cancelled");
      return embeddingUnavailable(error instanceof Unavailable ? error.code : "invalid_input");
    } finally {
      clear(); abort(); lifetime.removeEventListener("abort", abort); caller?.removeEventListener("abort", abort); boundary?.dispose();
    }
  };
}
async function readVectors(response: Response, embedding: EmbeddingRequestBinding, active: () => void) {
  const reader = response.body?.getReader();
  if (!reader) return fail("invalid_response");
  const chunks: Uint8Array[] = []; let size = 0;
  try {
    while (true) {
      active(); const next = await reader.read(); active();
      if (next.done) break;
      size += next.value.byteLength;
      if (size > EMBEDDING_LIMITS.responseBytes) fail("response_too_large");
      chunks.push(next.value);
    }
  } finally { try { await reader.cancel(); } catch { /* Release only. */ } reader.releaseLock(); }
  active();
  try {
    const value = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(Buffer.concat(chunks, size)));
    if (!value || value.model !== embedding.profile.model || !Array.isArray(value.data) || value.data.length !== embedding.inputs.length) fail("invalid_response");
    const vectors: { id: string; kind: "observation" | "reflection" | "search"; values: readonly number[] }[] = new Array(embedding.inputs.length);
    for (const row of value.data) {
      if (!row || !Number.isSafeInteger(row.index) || row.index < 0 || row.index >= vectors.length || vectors[row.index]
        || !Array.isArray(row.embedding) || row.embedding.length !== embedding.profile.dimensions
        || !row.embedding.every((v: unknown) => typeof v === "number" && Number.isFinite(v))) fail("invalid_response");
      const entry = embedding.inputs[row.index];
      vectors[row.index] = Object.freeze({ id: entry.id, kind: entry.kind, values: Object.freeze([...row.embedding]) });
    }
    if (vectors.some(v => !v)) fail("invalid_response");
    active(); return Object.freeze(vectors);
  } catch (error) { if (error instanceof Unavailable) throw error; return fail("invalid_response"); }
}
