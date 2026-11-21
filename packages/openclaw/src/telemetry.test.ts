import assert from "node:assert/strict";
import { test } from "node:test";
import { spawn, spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import https from "node:https";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Duplex } from "node:stream";
import { context, diag, DiagLogLevel, metrics, trace } from "@opentelemetry/api";
import { captureTelemetryProfile } from "./telemetry-config.ts";
import { TelemetryHttp } from "./telemetry-http.ts";
import type { ExportResult } from "./telemetry-http.ts";
import { createTelemetry } from "./telemetry.ts";
import { diagnosticAttributes, encodeSpans, METRICS } from "./telemetry-wire.ts";
import { collector, decodeExport, exportedSpans } from "./telemetry-test-fixture.ts";

const attrs = (values: any[]) => Object.fromEntries(values.map(v => [v.key, v.value.stringValue ?? v.value.intValue]));
test("real SDK traces/logs/cumulative counters/explicit histograms/gauges independently decode without global registration", async () => {
  const c = await collector(), t = createTelemetry(true);
  const prior = { tracer: trace.getTracerProvider(), meter: metrics.getMeterProvider(), context: context.active() };
  try {
    await t.start(c.environment); assert.equal(t.status().state, "ready");
    const o = t.begin("observer"); o.end({ outcome: "saved", records: 3 }); o.end({ outcome: "saved", records: 999 });
    t.work({ liveCount: 2, pendingCount: 4 });
    t.store({ version: 1, layer: "native", operation: "capture", site: "capture_execution", sqliteCode: 5, phase: "commit_capture" });
    await t.flush();
    const traces = c.received.filter(r => r.path === "/v1/traces");
    assert.equal(traces.length, 1, JSON.stringify(t.status()));
    const tracesDecoded = await decodeExport("traces", traces[0].body);
    const resource = tracesDecoded.resourceSpans[0];
    assert.deepEqual(attrs(resource.resource.attributes), { "service.name": "openclaw-om", "service.version": "0.1.0" });
    assert.deepEqual(resource.scopeSpans[0].scope, { name: "openclaw-om", version: "0.1.0" });
    const span = resource.scopeSpans[0].spans[0];
    assert.equal(span.name, "om.observer"); assert.equal(span.kind, 1); assert.equal(span.status.code, 1);
    assert.equal(Buffer.from(span.traceId, "base64").length, 16); assert.equal(Buffer.from(span.spanId, "base64").length, 8);
    assert.ok(BigInt(span.startTimeUnixNano) > 0n && BigInt(span.endTimeUnixNano) >= BigInt(span.startTimeUnixNano));
    assert.equal(span.parentSpanId, undefined); assert.deepEqual(attrs(span.attributes), { operation: "observer", outcome: "saved" });
    const logs = c.received.filter(r => r.path === "/v1/logs"); assert.equal(logs.length, 1, JSON.stringify(t.status()));
    const logData = (await decodeExport("logs", logs[0].body)).resourceLogs.flatMap((r: any) => r.scopeLogs.flatMap((s: any) => s.logRecords));
    assert.equal(logData.length, 2);
    assert.equal(logData[0].body.stringValue, "OM_OPERATION"); assert.equal(logData[0].traceId, span.traceId); assert.equal(logData[0].spanId, span.spanId);
    assert.equal(logData[1].traceId, undefined); assert.deepEqual(attrs(logData[1].attributes), { layer: "native", operation: "capture", site: "capture_execution", sqliteCode: "5", phase: "commit_capture" });
    for (const log of logData) { assert.equal(log.severityNumber, 9); assert.ok(BigInt(log.observedTimeUnixNano) >= BigInt(log.timeUnixNano)); }
    const metricRequest = c.received.find(r => r.path === "/v1/metrics"); assert.ok(metricRequest, JSON.stringify(t.status()));
    const data = (await decodeExport("metrics", metricRequest.body)).resourceMetrics[0].scopeMetrics[0].metrics;
    const byName = Object.fromEntries(data.map((m: any) => [m.name, m]));
    assert.equal(byName[METRICS.operations].sum.dataPoints[0].asDouble, 1);
    assert.equal(byName[METRICS.records].sum.dataPoints[0].asDouble, 3);
    for (const name of [METRICS.operations, METRICS.records]) { assert.equal(byName[name].sum.aggregationTemporality, 2); assert.equal(byName[name].sum.isMonotonic, true); }
    const h = byName[METRICS.duration].histogram; assert.equal(h.aggregationTemporality, 2);
    assert.equal(h.dataPoints[0].count, "1"); assert.equal(h.dataPoints[0].bucketCounts.reduce((a: number, b: string) => a + Number(b), 0), 1);
    assert.equal(h.dataPoints[0].bucketCounts.length, h.dataPoints[0].explicitBounds.length + 1);
    assert.ok(h.dataPoints[0].sum >= 0); assert.equal(h.dataPoints[0].min, h.dataPoints[0].max);
    assert.equal(byName[METRICS.live].gauge.dataPoints[0].asDouble, 2); assert.equal(byName[METRICS.pending].gauge.dataPoints[0].asDouble, 4);
    t.begin("observer").end({ outcome: "saved", records: 2 }); await t.flush();
    const last = c.received.filter(r => r.path === "/v1/metrics").at(-1)!;
    const second = (await decodeExport("metrics", last.body)).resourceMetrics[0].scopeMetrics[0].metrics;
    assert.equal(second.find((m: any) => m.name === METRICS.records).sum.dataPoints[0].asDouble, 5);
    t.work(); await t.flush();
    const without = c.received.filter(r => r.path === "/v1/metrics").at(-1)!;
    assert.ok(!JSON.stringify(without.body).includes(METRICS.live), "unknown work state is omitted, never zero");
    assert.equal(trace.getTracerProvider(), prior.tracer); assert.equal(metrics.getMeterProvider(), prior.meter); assert.equal(context.active(), prior.context);
    await t.shutdown(); assert.equal(t.status().state, "stopped");
  } finally { await t.shutdown(); await c.close(); }
});

test("profile precedence, intentional general credential sharing, captured environment and strict refusals", async () => {
  const c = await collector(), other = await collector(), t = createTelemetry(true);
  try {
    const env = { ...c.environment, OTEL_EXPORTER_OTLP_HEADERS: "authorization=shared,x-mode=general", OTEL_EXPORTER_OTLP_TRACES_HEADERS: "X-Mode=trace%20only", OTEL_EXPORTER_OTLP_LOGS_ENDPOINT: `${c.endpoint}/custom` };
    await t.start(env); env.OTEL_EXPORTER_OTLP_ENDPOINT = other.endpoint;
    t.begin("reflector").end({ outcome: "clean_empty", records: 0 }); await t.flush();
    assert.equal(other.received.length, 0);
    for (const r of c.received) { assert.equal(r.headers.authorization, "shared"); assert.equal(r.headers["x-mode"], r.path === "/v1/traces" ? "trace only" : "general"); }
    assert.ok(c.received.some(r => r.path === "/custom"));
    for (const extra of [ { OTEL_EXPORTER_OTLP_PROTOCOL: "grpc" }, { OTEL_EXPORTER_OTLP_CLIENT_KEY: "/no/read/canary" },
      { OTEL_EXPORTER_OTLP_ENDPOINT: "http://example.com" }, { OTEL_EXPORTER_OTLP_ENDPOINT: "http://127.1" },
      { OTEL_EXPORTER_OTLP_ENDPOINT: `${c.endpoint}/?secret=yes` }, { OTEL_EXPORTER_OTLP_ENDPOINT: `${c.endpoint}/#x` },
      { OTEL_EXPORTER_OTLP_ENDPOINT: `${c.endpoint}/?` }, { OTEL_EXPORTER_OTLP_ENDPOINT: `${c.endpoint}/#` },
      { OTEL_EXPORTER_OTLP_ENDPOINT: "https://user:pass@example.com" }, { OTEL_EXPORTER_OTLP_HEADERS: "traceparent=canary" },
      { OTEL_EXPORTER_OTLP_HEADERS: "host=evil" }, { OTEL_EXPORTER_OTLP_HEADERS: "x=a,X=b" }, { OTEL_EXPORTER_OTLP_HEADERS: "x=%0Asecret" },
      { OTEL_EXPORTER_OTLP_HEADERS: "x=a,%78=b" }, { OTEL_EXPORTER_OTLP_HEADERS: "x-forwarded-host=evil" },
      { OTEL_EXPORTER_OTLP_HEADERS: "x=" + "a".repeat(17000) }, { OTEL_EXPORTER_OTLP_HEADERS: "x=" + "a".repeat(33000) },
      { OTEL_EXPORTER_OTLP_PROTOCOL: "grpc", OTEL_EXPORTER_OTLP_TRACES_PROTOCOL: "http/json" },
      { OTEL_EXPORTER_OTLP_HEADERS: "x=%QZ" }, { OTEL_EXPORTER_OTLP_HEADERS: Array.from({ length: 33 }, (_, i) => `x-${i}=v`).join(",") },
      { OTEL_EXPORTER_OTLP_ENDPOINT: "not a url", OTEL_EXPORTER_OTLP_TRACES_ENDPOINT: c.endpoint },
    ]) {
      const denied = createTelemetry(true), before = c.received.length;
      await denied.start({ ...c.environment, ...extra }); assert.equal(denied.status().state, "unsupported", JSON.stringify(extra));
      denied.begin("observer").end({ outcome: "saved", records: 1 }); await denied.flush(); await denied.shutdown();
      assert.equal(c.received.length, before);
    }
    assert.equal(captureTelemetryProfile(true, {}).status, "unconfigured");
  } finally { await t.shutdown(); await c.close(); await other.close(); }
});

test("disabled/unconfigured start never loads the SDK implementation or attempts network", () => {
  const source = fileURLToPath(new URL("./telemetry.ts", import.meta.url));
  const script = `import { registerHooks } from 'node:module';
    registerHooks({ resolve(specifier, context, next) { if (specifier.includes('telemetry-sdk') || specifier.startsWith('@opentelemetry/')) throw Error('SDK loaded'); return next(specifier, context); } });
    const { createTelemetry } = await import(${JSON.stringify(source)});
    for (const enabled of [false,true]) { const t=createTelemetry(enabled); await t.start({}); if(!['disabled','unconfigured'].includes(t.status().state)) throw Error('bad state'); await t.shutdown(); }`;
  const result = spawnSync(process.execPath, ["--input-type=module", "-e", script], { encoding: "utf8", timeout: 5000 });
  assert.equal(result.status, 0, result.stderr);
});

test("hostile collector replies remain content-free through real SDK reader/processor diagnostics", async () => {
  const canary = "PRIVATE-COLLECTOR-CANARY", diagnostics: unknown[] = [];
  // Test-only diagnostic observer. Production never installs or replaces this logger.
  const log = (...args: unknown[]) => diagnostics.push(...args.map(a => a instanceof Error ? a.stack : a));
  diag.setLogger({ error: log, warn: log, info: log, debug: log, verbose: log }, DiagLogLevel.ALL);
  try {
    for (const body of [canary, JSON.stringify({ partialSuccess: { errorMessage: canary } }), JSON.stringify({ partialSuccess: { rejectedSpans: "-1", errorMessage: canary } }), "x".repeat(65537)]) {
      const c = await collector((_q, r) => { r.setHeader("secret-header", canary); r.end(body); }), t = createTelemetry(true);
      try {
        await t.start(c.environment); t.begin("observer").end({ outcome: "saved", records: 1 }); await t.flush();
        assert.ok(Object.values(t.status().exports).every(s => s.last && s.last !== "full"));
      } finally { await t.shutdown(); await c.close(); }
    }
    assert.ok(diagnostics.length > 0, "actual public SDK diagnostic path observed");
    assert.ok(!JSON.stringify(diagnostics).includes(canary));
  } finally { diag.disable(); }
});

test("HTTP response classification, one transient retry, no redirects and partial success never retries", async () => {
  for (const [mode, expected, attempts] of [["retry", "full", 2], ["permanent", "rejected", 1], ["partial", "partial", 1], ["rejected", "rejected", 1], ["warning", "partial", 1], ["unknown", "full", 1], ["redirect", "rejected", 1], ["retry_after", "full", 2], ["retry_after_long", "unavailable", 1]] as const) {
    let n = 0;
    const c = await collector((_q, r) => { n++;
      if (["retry", "retry_after", "retry_after_long"].includes(mode) && n === 1) {
        r.statusCode = 503;
        if (mode !== "retry") r.setHeader("retry-after", mode === "retry_after" ? "0" : "10");
        r.end("hidden");
      }
      else if (mode === "permanent") { r.statusCode = 400; r.end("hidden"); }
      else if (mode === "redirect") { r.statusCode = 307; r.setHeader("location", "/elsewhere"); r.end("{}"); }
      else if (["partial", "rejected", "warning"].includes(mode)) r.end(JSON.stringify({ partialSuccess: { rejectedSpans: mode === "partial" ? "1" : mode === "rejected" ? "2" : "0", errorMessage: "hidden" } }));
      else r.end('{"futureField":"ignored"}');
    });
    const outcomes: string[] = [], http = new TelemetryHttp("traces", { endpoint: c.endpoint, headers: {} }, o => outcomes.push(o));
    try { const result = await new Promise<ExportResult>(resolve => http.send("{}", 2, resolve)); assert.equal(result.code, expected === "full" ? 0 : 1); assert.deepEqual(outcomes, [expected]); assert.equal(n, attempts); if (result.error) assert.equal(result.error.stack, result.error.message); }
    finally { assert.equal(await http.shutdown(), true); await c.close(); }
  }
});

test("absolute deadline bounds trickle/stall, capacity, shutdown races and post-close sends settle once", { timeout: 10000 }, async () => {
  const intervals = new Set<NodeJS.Timeout>();
  const c = await collector((_q, r) => { r.write("{"); const timer = setInterval(() => r.write(" "), 20); intervals.add(timer); r.once("close", () => { clearInterval(timer); intervals.delete(timer); }); });
  const outcomes: string[] = [], transport = new TelemetryHttp("logs", { endpoint: c.endpoint, headers: {} }, o => outcomes.push(o));
  let callbacks = 0;
  const send = () => new Promise<ExportResult>(resolve => transport.send("{}", 1, r => { callbacks++; resolve(r); }));
  try {
    const start = performance.now(), one = send(), two = send(); assert.equal((await send()).error?.message, "OM_TELEMETRY_CAPACITY");
    await Promise.all([one, two]); assert.ok(performance.now() - start < 2600); assert.deepEqual(outcomes.sort(), ["capacity", "deadline", "deadline"]);
    assert.equal(await transport.shutdown(), true); assert.equal((await send()).error?.message, "OM_TELEMETRY_CLOSED"); assert.equal(callbacks, 4);
    const racing = new TelemetryHttp("traces", { endpoint: c.endpoint, headers: {} }, () => {});
    let raceCount = 0; const pending = new Promise<ExportResult>(resolve => racing.send("{}", 1, r => { raceCount++; resolve(r); }));
    assert.equal(await racing.shutdown(), true); await pending; assert.equal(raceCount, 1);
    const oversized = new TelemetryHttp("logs", { endpoint: c.endpoint, headers: {} }, () => {}), before = c.received.length;
    try {
      const rejected = await new Promise<ExportResult>(resolve => oversized.send("x".repeat(524289), 1, resolve));
      assert.equal(rejected.error?.message, "OM_TELEMETRY_OVERSIZED"); assert.equal(c.received.length, before);
    } finally { assert.equal(await oversized.shutdown(), true); }
  } finally { await transport.shutdown(); for (const timer of intervals) clearInterval(timer); await c.close(); }
});

test("unsupported whole SDK batches refuse before send instead of silently dropping protected attributes", async () => {
  const { TracerProvider, InMemorySpanExporter, SimpleSpanProcessor } = await import("@opentelemetry/sdk-trace");
  const { resourceFromAttributes } = await import("@opentelemetry/resources");
  const exporter = new InMemorySpanExporter();
  const provider = new TracerProvider({ resource: resourceFromAttributes({ "service.name": "openclaw-om", "service.version": "0.1.0" }), spanProcessors: [new SimpleSpanProcessor({ exporter })] });
  try {
    provider.getTracer("openclaw-om", "0.1.0").startSpan("om.observer", { attributes: { operation: "observer", outcome: "saved" } }).end();
    await provider.forceFlush(); const [span] = exporter.getFinishedSpans();
    assert.equal(encodeSpans([span]).count, 1);
    const protectedSpan = { ...span, attributes: { ...span.attributes, prompt: "PRIVATE" } };
    assert.throws(() => encodeSpans([span, protectedSpan]), /^Error: OM_TELEMETRY_UNSUPPORTED_BATCH$/);
    assert.throws(() => encodeSpans(Array(65).fill(span)), /^Error: OM_TELEMETRY_UNSUPPORTED_BATCH$/);
    let accessed = false;
    assert.throws(() => diagnosticAttributes(Object.defineProperty({}, "layer", { enumerable: true, get() { accessed = true; return "native"; } }) as any));
    assert.equal(accessed, false, "closed diagnostic validation never invokes caller hooks");
  } finally { await provider.shutdown(); }
});

test("owned HTTPS verification refuses initial and late ambient TLS bypass before HTTP delivery", { timeout: 15000 }, async () => {
  const directory = mkdtempSync(join(tmpdir(), "om-telemetry-tls-"));
  const sockets = new Set<Duplex>(), received: unknown[] = [];
  let server: https.Server | undefined;
  try {
    const generated = spawnSync("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
      "-subj", "/CN=localhost", "-keyout", join(directory, "key.pem"), "-out", join(directory, "cert.pem")],
    { encoding: "utf8", timeout: 5000 });
    assert.equal(generated.status, 0, generated.stderr);
    server = https.createServer({ key: readFileSync(join(directory, "key.pem")), cert: readFileSync(join(directory, "cert.pem")) }, (request, response) => {
      received.push({ authorization: request.headers.authorization });
      request.on("data", chunk => received.push({ body: chunk.toString() }));
      request.on("end", () => response.end("{}"));
    });
    server.on("connection", socket => { sockets.add(socket); socket.once("close", () => sockets.delete(socket)); });
    await new Promise<void>((resolve, reject) => { server!.once("error", reject); server!.listen(0, "127.0.0.1", resolve); });
    const address = server.address(); assert.ok(address && typeof address !== "string");
    const source = fileURLToPath(new URL("./telemetry-http.ts", import.meta.url));
    const results: Array<{ mode: string; codes: number[]; outcomes: string[]; callbacks: number[]; clean: boolean }> = [];
    for (const mode of ["initial", "late"] as const) {
      // Only the child mutates TLS policy. The same late-mode transport first refuses
      // normally, then must continue refusing after the ambient bypass is enabled.
      const script = `const { TelemetryHttp } = await import(${JSON.stringify(source)});
        const outcomes=[], callbacks=[], codes=[];
        const transport=new TelemetryHttp('traces', {endpoint:${JSON.stringify(`https://127.0.0.1:${address.port}/v1/traces`)}, headers:{authorization:'synthetic-tls-canary'}}, o=>outcomes.push(o));
        async function send() { const i=callbacks.length; callbacks.push(0);
          const result=await new Promise(resolve=>transport.send('{"synthetic":"body-canary"}',1,r=>{callbacks[i]++; resolve(r);}));
          codes.push(result.code); await transport.forceFlush(); }
        await send();
        if (${JSON.stringify(mode)}==='late') { process.env.NODE_TLS_REJECT_UNAUTHORIZED='0'; await send(); }
        const clean=await transport.shutdown();
        process.stdout.write(JSON.stringify({mode:${JSON.stringify(mode)},codes,outcomes,callbacks,clean}));`;
      const child = spawn(process.execPath, ["--input-type=module", "-e", script], {
        env: { NODE_TLS_REJECT_UNAUTHORIZED: mode === "initial" ? "0" : "1" }, timeout: 7000,
      });
      const output: Buffer[] = [], errors: Buffer[] = [];
      child.stdout.on("data", chunk => output.push(chunk)); child.stderr.on("data", chunk => errors.push(chunk));
      await new Promise<void>((resolve, reject) => {
        child.once("error", reject);
        child.once("close", (code, signal) => code === 0 && !signal ? resolve() : reject(Error(Buffer.concat(errors).toString() || "TLS child failed")));
      });
      results.push(JSON.parse(Buffer.concat(output).toString()));
    }
    assert.deepEqual(results, [
      { mode: "initial", codes: [1], outcomes: ["unavailable"], callbacks: [1], clean: true },
      { mode: "late", codes: [1, 1], outcomes: ["unavailable", "unavailable"], callbacks: [1, 1], clean: true },
    ]);
    assert.deepEqual(received, [], "self-signed receiver gets neither HTTP headers nor body");
  } finally {
    for (const socket of sockets) socket.destroy();
    if (server?.listening) await new Promise<void>((resolve, reject) => server!.close(error => error ? reject(error) : resolve()));
    assert.equal(sockets.size, 0, "all receiver sockets closed");
    rmSync(directory, { recursive: true, force: true });
  }
});

test("environment snapshot is retained across real process-env mutation and no ambient proxy is adopted", async () => {
  const c = await collector(), other = await collector();
  try {
    const source = fileURLToPath(new URL("./telemetry.ts", import.meta.url));
    const script = `const { createTelemetry } = await import(${JSON.stringify(source)}); const t=createTelemetry(true);
      await t.start(); process.env.OTEL_EXPORTER_OTLP_ENDPOINT=${JSON.stringify(other.endpoint)};
      process.env.OTEL_EXPORTER_OTLP_HEADERS='authorization=late-canary';
      t.begin('observer').end({outcome:'saved',records:1}); await t.flush(); await t.shutdown();
      if(t.status().exports.traces.last!=='full') throw Error('export failed');`;
    const child = spawn(process.execPath, ["--input-type=module", "-e", script], { timeout: 5000,
      env: { ...c.environment, HTTP_PROXY: other.endpoint, HTTPS_PROXY: other.endpoint, NODE_USE_ENV_PROXY: "1" } });
    const errors: Buffer[] = []; child.stderr.on("data", chunk => errors.push(chunk)); child.stdout.resume();
    await new Promise<void>((resolve, reject) => {
      child.once("error", reject); child.once("close", (code, signal) => code === 0 && !signal ? resolve() : reject(Error(Buffer.concat(errors).toString() || "child failed")));
    });
    assert.equal(other.received.length, 0); assert.ok(c.received.length >= 3);
    assert.ok(c.received.every(r => r.headers.authorization === undefined));
  } finally { await c.close(); await other.close(); }
});
