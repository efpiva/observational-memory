export const SIGNALS = ["traces", "metrics", "logs"] as const;
export type Signal = typeof SIGNALS[number];
export type ProfileReason = "disabled" | "missing_endpoint" | "invalid_profile" | "unsupported_protocol" | "unsupported_certificate";
export interface SignalProfile { readonly endpoint: string; readonly headers: Readonly<Record<string, string>> }
export type TelemetryProfile = { readonly status: "configured"; readonly signals: Readonly<Record<Signal, SignalProfile>> }
  | { readonly status: "disabled" | "unconfigured" | "unsupported"; readonly reason: ProfileReason };
const prefix = "OTEL_EXPORTER_OTLP";
const suffixes = ["ENDPOINT", "PROTOCOL", "HEADERS", "CERTIFICATE", "CLIENT_CERTIFICATE", "CLIENT_KEY"];
const forbidden = new Set(["host", "connection", "content-length", "content-type", "content-encoding", "transfer-encoding", "trailer", "te", "upgrade", "expect", "proxy-authorization", "proxy-connection", "traceparent", "tracestate", "baggage", "forwarded", "via", "b3", "grpc-trace-bin", "uber-trace-id"]);
function headers(raw: string | undefined): Record<string, string> {
  const result: Record<string, string> = Object.create(null);
  if (!raw) return result;
  for (const pair of raw.split(",")) {
    const at = pair.indexOf("="); if (at < 1) throw Error();
    const name = decodeURIComponent(pair.slice(0, at).trim()).toLowerCase(), value = decodeURIComponent(pair.slice(at + 1).trim());
    if (!/^[!#$%&'*+.^_`|~0-9a-z-]+$/.test(name) || forbidden.has(name) || name.startsWith("proxy-")
      || name.startsWith("x-forwarded-") || name.startsWith("x-b3-") || Object.hasOwn(result, name) || /[^\x20-\x7e]/.test(value)) throw Error();
    result[name] = value;
  }
  return result;
}
function endpoint(raw: string): URL {
  if (!raw || Buffer.byteLength(raw) > 4096 || /[\s\x00-\x1f\x7f\\?#]/.test(raw)) throw Error();
  const u = new URL(raw);
  if (u.username || u.password || u.search || u.hash || !["http:", "https:"].includes(u.protocol)
    || (u.protocol === "http:" && !["127.0.0.1", "[::1]"].includes(u.hostname))) throw Error();
  // URL normalizes nonliteral IPv4 encodings. Require the literal authority as supplied.
  if (u.protocol === "http:" && !/^http:\/\/(127\.0\.0\.1|\[::1\])(?::[0-9]+)?(?:\/|$)/.test(raw)) throw Error();
  return u;
}
/** Called synchronously at service start. No transport or SDK reads ambient configuration. */
export function captureTelemetryProfile(enabled: boolean, environment: NodeJS.ProcessEnv = process.env): TelemetryProfile {
  if (!enabled) return Object.freeze({ status: "disabled", reason: "disabled" });
  try {
    const env: Record<string, string> = Object.create(null);
    for (const signal of ["", ...SIGNALS.map(s => `_${s.toUpperCase()}`)]) for (const suffix of suffixes) {
      const key = `${prefix}${signal}_${suffix}`, value = environment[key];
      if (value !== undefined) { if (typeof value !== "string" || !value.isWellFormed()) throw Error(); env[key] = value; }
    }
    if (Buffer.byteLength(JSON.stringify(env)) > 32768) throw Error();
    for (const [key, value] of Object.entries(env)) {
      if (!value) continue;
      if (key.endsWith("_CERTIFICATE") || key.endsWith("_CLIENT_KEY")) return Object.freeze({ status: "unsupported", reason: "unsupported_certificate" });
      if (key.endsWith("_PROTOCOL") && value !== "http/json") return Object.freeze({ status: "unsupported", reason: "unsupported_protocol" });
      if (key.endsWith("_ENDPOINT")) endpoint(value);
      if (key.endsWith("_HEADERS")) headers(value);
    }
    const generalHeaders = headers(env[`${prefix}_HEADERS`]);
    const signals = {} as Record<Signal, SignalProfile>;
    for (const signal of SIGNALS) {
      const base = `${prefix}_${signal.toUpperCase()}`;
      const raw = env[`${base}_ENDPOINT`] || env[`${prefix}_ENDPOINT`];
      if (!raw) return Object.freeze({ status: "unconfigured", reason: "missing_endpoint" });
      if ((env[`${base}_PROTOCOL`] || env[`${prefix}_PROTOCOL`]) !== "http/json") return Object.freeze({ status: "unsupported", reason: "unsupported_protocol" });
      const url = endpoint(raw);
      if (!env[`${base}_ENDPOINT`]) url.pathname = `${url.pathname.replace(/\/$/, "")}/v1/${signal}`;
      const merged = { ...generalHeaders, ...headers(env[`${base}_HEADERS`]) };
      if (Object.keys(merged).length > 32 || Buffer.byteLength(JSON.stringify(merged)) > 16384) throw Error();
      signals[signal] = Object.freeze({ endpoint: endpoint(url.href).href, headers: Object.freeze(merged) });
    }
    return Object.freeze({ status: "configured", signals: Object.freeze(signals) });
  } catch { return Object.freeze({ status: "unsupported", reason: "invalid_profile" }); }
}
