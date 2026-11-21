import http from "node:http";
import https from "node:https";
import type { ClientRequest } from "node:http";
import type { Signal, SignalProfile } from "./telemetry-config.ts";
export type ExportOutcome = "full" | "partial" | "rejected" | "malformed" | "unavailable" | "oversized" | "capacity" | "deadline" | "closed" | "unsupported_batch";
export interface ExportResult { code: 0 | 1; error?: Error }
export function exportResult(outcome: ExportOutcome): ExportResult {
  if (outcome === "full") return { code: 0 };
  const error = new Error(`OM_TELEMETRY_${outcome.toUpperCase()}`);
  error.stack = error.message; // SDK diagnostics receive neither caller stacks nor local paths.
  return { code: 1, error };
}
interface Export { settled: boolean; stopped: boolean; request?: ClientRequest; deadline: NodeJS.Timeout; retry?: NodeJS.Timeout; finish(outcome: ExportOutcome): void }
function responseOutcome(signal: Signal, body: string, count: number): ExportOutcome {
  try {
    const value = JSON.parse(body);
    if (!value || typeof value !== "object" || Array.isArray(value)) return "malformed";
    if (value.partialSuccess === undefined) return "full";
    const p = value.partialSuccess;
    if (!p || typeof p !== "object" || Array.isArray(p)) return "malformed";
    const field = signal === "traces" ? "rejectedSpans" : signal === "logs" ? "rejectedLogRecords" : "rejectedDataPoints";
    const raw = p[field] ?? "0";
    if (!(typeof raw === "string" && /^(0|[1-9][0-9]{0,19})$/.test(raw)) && !(typeof raw === "number" && Number.isSafeInteger(raw) && raw >= 0)) return "malformed";
    const rejected = BigInt(raw);
    if (rejected > BigInt(count) || (p.errorMessage !== undefined && typeof p.errorMessage !== "string")) return "malformed";
    return rejected > 0n ? rejected === BigInt(count) ? "rejected" : "partial" : p.errorMessage ? "partial" : "full";
  } catch { return "malformed"; }
}
/** Two active exports per signal. No queue. Requests remain owned through local close,
 * even if their callback already timed out. No remote cancellation claim. */
export class TelemetryHttp {
  private readonly agent: http.Agent | https.Agent;
  private readonly exports = new Set<Export>();
  private readonly requests = new Set<ClientRequest>();
  private readonly waiters = new Set<() => void>();
  private closed = false;
  private readonly signal: Signal;
  private readonly profile: SignalProfile;
  private readonly observe: (outcome: ExportOutcome) => void;
  constructor(signal: Signal, profile: SignalProfile, observe: (outcome: ExportOutcome) => void) {
    this.signal = signal; this.profile = profile; this.observe = observe;
    this.agent = profile.endpoint.startsWith("https:") ? new https.Agent({ keepAlive: false, maxSockets: 2, rejectUnauthorized: true }) : new http.Agent({ keepAlive: false, maxSockets: 2 });
  }
  private observed(outcome: ExportOutcome): void { try { this.observe(outcome); } catch { /* No diagnostic authority. */ } }
  send(body: string, count: number, callback: (result: ExportResult) => void): void {
    const end = performance.now() + 2000;
    const immediate = (outcome: ExportOutcome) => { this.observed(outcome); try { callback(exportResult(outcome)); } catch { /* Caller cannot escape event callbacks. */ } };
    if (this.closed) return immediate("closed");
    if (Buffer.byteLength(body) > 524288) return immediate("oversized");
    if (this.exports.size >= 2 || this.requests.size >= 2) return immediate("capacity");
    const exp: Export = { settled: false, stopped: false, deadline: undefined!, finish: outcome => {
      if (exp.settled) return;
      exp.settled = true; clearTimeout(exp.deadline); clearTimeout(exp.retry);
      immediate(outcome);
      if (!exp.request) this.exports.delete(exp);
      for (const waiter of this.waiters) waiter();
    } };
    exp.deadline = setTimeout(() => { exp.stopped = true; exp.finish("deadline"); exp.request?.destroy(); }, Math.max(0, end - performance.now()));
    this.exports.add(exp);
    const attempt = (retried: boolean) => {
      exp.retry = undefined;
      if (exp.stopped || exp.settled || this.closed) return;
      let outcome: ExportOutcome = "unavailable", retryable = true, delay = 25 + Math.floor(Math.random() * 25);
      let request: ClientRequest;
      try {
        const url = new URL(this.profile.endpoint), transport = url.protocol === "https:" ? https : http;
        request = transport.request(url, { method: "POST", agent: this.agent, headers: { ...this.profile.headers,
          "content-type": "application/json", "content-length": Buffer.byteLength(body) } }, response => {
          const status = response.statusCode;
          retryable = [429, 502, 503, 504].includes(status ?? 0);
          if (status !== 200 && !retryable) outcome = "rejected";
          const after = response.headers["retry-after"];
          if (typeof after === "string") {
            const milliseconds = /^\d+$/.test(after) ? Number(after) * 1000 : Date.parse(after) - Date.now();
            // An unbounded or unusable server delay is not permission for an early retry.
            if (!Number.isFinite(milliseconds) || milliseconds < 0 || milliseconds >= end - performance.now()) retryable = false;
            else delay = Math.ceil(milliseconds);
          }
          let size = 0; const chunks: Buffer[] = [];
          response.on("data", (chunk: Buffer) => {
            size += chunk.length;
            if (size > 65536) { outcome = "oversized"; retryable = false; request.destroy(); }
            else chunks.push(chunk);
          });
          response.on("error", () => { /* Fixed unavailable unless a stronger refusal was recorded. */ });
          response.on("end", () => {
            if (size > 65536) return;
            if (status === 200) { retryable = false; outcome = responseOutcome(this.signal, Buffer.concat(chunks).toString("utf8"), count); }
          });
        });
        exp.request = request; this.requests.add(request);
        request.on("error", () => { /* Never pass network/provider errors into SDK diagnostics. */ });
        request.once("close", () => {
          this.requests.delete(request); exp.request = undefined;
          if (exp.settled || exp.stopped || this.closed) { this.exports.delete(exp); for (const waiter of this.waiters) waiter(); return; }
          if (retryable && !retried && delay < end - performance.now()) exp.retry = setTimeout(() => attempt(true), delay);
          else { exp.finish(outcome); this.exports.delete(exp); }
          for (const waiter of this.waiters) waiter();
        });
        request.end(body);
      } catch { exp.finish("unavailable"); exp.request?.destroy(); }
    };
    attempt(false);
  }
  async forceFlush(): Promise<void> {
    if (!this.exports.size && !this.requests.size) return;
    await new Promise<void>((resolve, reject) => {
      const finish = (clean: boolean) => { clearTimeout(timer); this.waiters.delete(check); clean ? resolve() : reject(exportResult("deadline").error); };
      const check = () => { if (!this.requests.size && [...this.exports].every(e => e.settled)) finish(true); };
      const timer = setTimeout(() => finish(false), 2250);
      this.waiters.add(check); check();
    });
  }
  /** Synchronously stop admission and timers. Flush is the provider's separate responsibility. */
  close(): void {
    if (this.closed) return;
    this.closed = true;
    for (const exp of this.exports) { exp.stopped = true; exp.finish("closed"); exp.request?.destroy(); }
    this.agent.destroy();
  }
  async shutdown(): Promise<boolean> {
    this.close();
    if (!this.requests.size) return true;
    return new Promise(resolve => {
      const finish = (clean: boolean) => { clearTimeout(timer); this.waiters.delete(check); resolve(clean); };
      const check = () => { if (!this.requests.size) finish(true); };
      const timer = setTimeout(() => finish(false), 250);
      this.waiters.add(check); check();
    });
  }
}
