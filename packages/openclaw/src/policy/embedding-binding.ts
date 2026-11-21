import { createHash } from "node:crypto";
import { types } from "node:util";
import { plainData, text } from "@efpiva/observational-memory/admission-wire";
import type { EmbeddingProfileBinding, EmbeddingRequestBinding, InputManifest } from "@efpiva/observational-memory/policy/types";

export const EMBEDDING_LIMITS = Object.freeze({ documents: 16, documentBytes: 64 * 1024, queryBytes: 8 * 1024,
  dimensions: 4096, bodyBytes: 512 * 1024, responseBytes: 2 * 1024 * 1024, authBytes: 16 * 1024, deadlineMs: 30_000 });
const invalid = (): never => { throw new Error("OM_EMBEDDING_INVALID"); };
export function embeddingDigest(domain: "input" | "body" | "query", bytes: string): string {
  const prefix = `om-embedding-${domain}-v1`;
  return `${prefix}-sha256:${createHash("sha256").update(`${prefix}\0`).update(bytes, "utf8").digest("hex")}`;
}
function digest(value: unknown, domain: "input" | "body"): string {
  if (typeof value !== "string" || !new RegExp(`^om-embedding-${domain}-v1-sha256:[a-f0-9]{64}$`).test(value)) invalid();
  return value as string;
}
function count(value: unknown, maximum: number): number {
  if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 1 || value > maximum) invalid();
  return value as number;
}
export function embeddingArray(value: unknown, maximum: number): readonly unknown[] {
  if (!Array.isArray(value) || types.isProxy(value) || value.length < 1 || value.length > maximum
    || Reflect.ownKeys(value).length !== value.length + 1) return invalid();
  return Object.freeze(Array.from({ length: value.length }, (_, i) => {
    const d = Object.getOwnPropertyDescriptor(value, String(i));
    if (!d || !("value" in d) || !d.enumerable) return invalid();
    return d.value;
  }));
}
export function embeddingProfile(value: unknown): EmbeddingProfileBinding {
  const p = plainData(value, ["protocol", "provider", "model", "profileVersion", "dimensions", "auth"]);
  if (p.protocol !== "openai-compatible" || p.auth !== "host-api-key") return invalid();
  return Object.freeze({ protocol: p.protocol, provider: text(p.provider, 1024), model: text(p.model, 1024),
    profileVersion: text(p.profileVersion, 1024), dimensions: count(p.dimensions, EMBEDDING_LIMITS.dimensions), auth: p.auth });
}
export function embeddingUrl(value: unknown): string {
  const raw = text(value, 4096);
  if (/[\s\\?#]/u.test(raw) || !/^https?:\/\//i.test(raw)) return invalid();
  const url = new URL(raw);
  if (url.href !== raw || url.username || url.password || (url.protocol !== "https:" && !(url.protocol === "http:"
    && /^(?:localhost|127\.0\.0\.1|\[::1\])(?::[0-9]+)?$/i.test(/^http:\/\/([^/]+)/i.exec(raw)?.[1] ?? "")))) return invalid();
  return raw;
}
export function captureEmbeddingBinding(value: unknown, manifest: InputManifest): EmbeddingRequestBinding {
  const b = plainData(value, ["profile", "destination", "purpose", "inputs", "bodyDigest", "bodyBytes"]);
  const profile = embeddingProfile(b.profile), d = plainData(b.destination, ["url", "method"]);
  if (d.method !== "POST" || (b.purpose !== "documents" && b.purpose !== "query")) return invalid();
  const purpose = b.purpose;
  const entries = embeddingArray(b.inputs, purpose === "query" ? 1 : EMBEDDING_LIMITS.documents);
  if (manifest.length !== entries.length || new Set(manifest.map(m => m.id)).size !== manifest.length) return invalid();
  let serializedBytes = 0;
  const inputs = Object.freeze(entries.map((value, i) => {
    const input = plainData(value, ["kind", "id", "serializedDigest", "serializedBytes"]), m = manifest[i];
    if ((purpose === "documents" ? !["observation", "reflection"].includes(input.kind as string) : input.kind !== "search")
      || input.kind !== m.kind || input.id !== m.id) return invalid();
    text(m.contentDigest, 1024); text(m.id, 1024);
    for (const value of Object.values(m.scope)) if (value !== undefined) text(value, 1024);
    if (m.classification.kind !== "not_configured") {
      if (m.classification.catalogId !== null) text(m.classification.catalogId, 1024);
      for (const label of m.classification.labelIds) text(label, 1024);
      if (m.classification.explanation !== null) text(m.classification.explanation, 8192, false);
    }
    if (purpose === "query" && (m.classification.kind !== "not_configured"
      || !/^om-embedding-query-v1-sha256:[a-f0-9]{64}$/.test(m.contentDigest) || m.id !== `query:${m.contentDigest}`)) return invalid();
    // JSON string values can expand controls sixfold plus the two quotes.
    const size = count(input.serializedBytes, (purpose === "query" ? EMBEDDING_LIMITS.queryBytes : EMBEDDING_LIMITS.documentBytes) * 6 + 2);
    serializedBytes += size;
    return Object.freeze({ kind: input.kind as "observation" | "reflection" | "search", id: m.id,
      serializedDigest: digest(input.serializedDigest, "input"), serializedBytes: size });
  }));
  const bodyBytes = count(b.bodyBytes, EMBEDDING_LIMITS.bodyBytes);
  const maximumTextBytes = purpose === "query" ? EMBEDDING_LIMITS.queryBytes : EMBEDDING_LIMITS.documentBytes;
  if (serializedBytes > maximumTextBytes * 6 + inputs.length * 2 || serializedBytes >= bodyBytes) return invalid();
  return Object.freeze({ profile, destination: Object.freeze({ url: embeddingUrl(d.url), method: "POST" }), purpose, inputs,
    bodyDigest: digest(b.bodyDigest, "body"), bodyBytes });
}
