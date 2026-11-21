import assert from "node:assert/strict";
import { createServer } from "node:http";
import type { IncomingMessage, ServerResponse } from "node:http";
import { fileURLToPath } from "node:url";
import protobuf from "protobufjs";
import type { Signal } from "./telemetry-config.ts";
export interface CapturedExport { path: string; headers: IncomingMessage["headers"]; body: any }
export async function collector(reply: (request: IncomingMessage, response: ServerResponse) => void = (_q, r) => r.end("{}")) {
  const received: CapturedExport[] = [];
  const server = createServer((q, r) => {
    const chunks: Buffer[] = []; let size = 0;
    q.on("data", chunk => { size += chunk.length; if (size > 524288) q.destroy(); else chunks.push(chunk); });
    q.on("end", () => { received.push({ path: q.url!, headers: { ...q.headers }, body: JSON.parse(Buffer.concat(chunks).toString()) }); reply(q, r); });
  });
  await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(0, "127.0.0.1", resolve); });
  const address = server.address(); assert.ok(address && typeof address !== "string");
  const endpoint = `http://127.0.0.1:${address.port}`;
  return { received, server, endpoint, environment: { OTEL_EXPORTER_OTLP_ENDPOINT: endpoint, OTEL_EXPORTER_OTLP_PROTOCOL: "http/json" },
    async close() { server.closeAllConnections(); await new Promise<void>((resolve, reject) => server.close(e => e ? reject(e) : resolve())); } };
}
let schema: Promise<protobuf.Root> | undefined;
/** Independent pinned public protobuf parser. Only OTLP's documented hex-ID JSON
 * deviation is normalized before protobufjs's ordinary protobuf-JSON conversion. */
export async function decodeExport(signal: Signal, input: unknown): Promise<any> {
  schema ??= (async () => {
    const root = new protobuf.Root();
    const base = fileURLToPath(new URL("./telemetry-test-proto/", import.meta.url));
    root.resolvePath = (_origin, target) => `${base}${target}`;
    await root.load(["trace", "metrics", "logs"].map(s => `opentelemetry/proto/collector/${s}/v1/${s}_service.proto`));
    root.resolveAll(); return root;
  })();
  const root = await schema;
  const message = root.lookupType(`opentelemetry.proto.collector.${signal === "traces" ? "trace" : signal}.v1.Export${signal === "traces" ? "Trace" : signal === "logs" ? "Logs" : "Metrics"}ServiceRequest`);
  function ids(value: any): any {
    if (Array.isArray(value)) return value.map(ids);
    if (value && typeof value === "object") return Object.fromEntries(Object.entries(value).map(([k, v]) => {
      if (["traceId", "spanId", "parentSpanId"].includes(k)) {
        assert.equal(typeof v, "string"); assert.match(v as string, new RegExp(`^[0-9a-f]{${k === "traceId" ? 32 : 16}}$`));
        return [k, Buffer.from(v as string, "hex").toString("base64")];
      }
      if (["timeUnixNano", "observedTimeUnixNano", "startTimeUnixNano", "endTimeUnixNano", "count", "intValue"].includes(k)) assert.equal(typeof v, "string", `${k} must be a decimal string`);
      if (k === "bucketCounts") assert.ok((v as any[]).every(n => typeof n === "string" && /^\d+$/.test(n)));
      if (["kind", "code", "aggregationTemporality", "severityNumber"].includes(k)) assert.equal(typeof v, "number", `${k} must be a numeric enum`);
      return [k, ids(v)];
    }));
    return value;
  }
  const parsed = message.fromObject(ids(input));
  assert.equal(message.verify(parsed), null);
  const wire = message.encode(parsed).finish();
  return message.toObject(message.decode(wire), { longs: String, enums: Number, bytes: String });
}
export function exportedSpans(received: CapturedExport[]): any[] {
  return received.flatMap(r => (r.body.resourceSpans ?? []).flatMap((resource: any) => resource.scopeSpans.flatMap((scope: any) => scope.spans)));
}
