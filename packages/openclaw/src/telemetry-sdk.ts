import { ROOT_CONTEXT, SpanStatusCode, trace } from "@opentelemetry/api";
import { resourceFromAttributes } from "@opentelemetry/resources";
import { BatchSpanProcessor, TracerProvider } from "@opentelemetry/sdk-trace";
import type { SpanExporter } from "@opentelemetry/sdk-trace";
import { BatchLogRecordProcessor, LoggerProvider } from "@opentelemetry/sdk-logs";
import type { LogRecordExporter } from "@opentelemetry/sdk-logs";
import { AggregationTemporality, AggregationType, MeterProvider, PeriodicExportingMetricReader } from "@opentelemetry/sdk-metrics";
import type { PushMetricExporter } from "@opentelemetry/sdk-metrics";
import type { TelemetryProfile, Signal } from "./telemetry-config.ts";
import { TelemetryHttp, exportResult } from "./telemetry-http.ts";
import type { ExportOutcome, ExportResult } from "./telemetry-http.ts";
import { diagnosticAttributes, encodeLogs, encodeMetrics, encodeSpans, IDENTITY, METRICS, VERSION } from "./telemetry-wire.ts";
import { OPERATIONS, OUTCOMES } from "./telemetry.ts";
import type { TelemetryBackend } from "./telemetry.ts";
/** Public exporter interfaces only. No global registration, env detectors or diagnostics. */
export function createTelemetryBackend(profile: Extract<TelemetryProfile, { status: "configured" }>, observe: (signal: Signal, outcome: ExportOutcome) => void): TelemetryBackend {
  const transports = Object.fromEntries((["traces", "metrics", "logs"] as const).map(s => [s, new TelemetryHttp(s, profile.signals[s], outcome => observe(s, outcome))])) as Record<Signal, TelemetryHttp>;
  const emit = <T>(signal: Signal, value: T, encode: (input: T) => { body: string; count: number }, callback: (result: ExportResult) => void) => {
    let encoded: { body: string; count: number };
    try { encoded = encode(value); }
    catch { try { observe(signal, "unsupported_batch"); } catch { /* No effect authority. */ } callback(exportResult("unsupported_batch")); return; }
    transports[signal].send(encoded.body, encoded.count, callback);
  };
  const spans: SpanExporter = { export: (value, cb) => emit("traces", value, encodeSpans, cb), async shutdown() { await transports.traces.shutdown(); } };
  const logs: LogRecordExporter = { export: (value, cb) => emit("logs", value, encodeLogs, cb), forceFlush: () => transports.logs.forceFlush(), async shutdown() { await transports.logs.shutdown(); } };
  const metrics: PushMetricExporter = { export: (value, cb) => emit("metrics", value, encodeMetrics, cb),
    // Gauge points carry no OTLP temporality. Delta collection avoids retaining an old
    // observation when the validated native count becomes unavailable.
    selectAggregationTemporality: type => type === "OBSERVABLE_GAUGE" ? AggregationTemporality.DELTA : AggregationTemporality.CUMULATIVE, forceFlush: () => transports.metrics.forceFlush(), async shutdown() { await transports.metrics.shutdown(); } };
  const resource = resourceFromAttributes({ "service.name": IDENTITY, "service.version": VERSION });
  const batch = { maxQueueSize: 128, maxExportBatchSize: 64, scheduledDelayMillis: 1000, exportTimeoutMillis: 2100 };
  const tracerProvider = new TracerProvider({ resource, spanLimits: { attributeCountLimit: 8, attributeValueLengthLimit: 128, eventCountLimit: 0, linkCountLimit: 0 }, spanProcessors: [new BatchSpanProcessor({ ...batch, exporter: spans })] });
  const logProvider = new LoggerProvider({ resource, logRecordLimits: { attributeCountLimit: 8, attributeValueLengthLimit: 128 }, processors: [new BatchLogRecordProcessor({ ...batch, exporter: logs })] });
  const reader = new PeriodicExportingMetricReader({ exporter: metrics, exportIntervalMillis: 10000, exportTimeoutMillis: 2100, maxExportBatchSize: 64, cardinalityLimits: { default: 32 } });
  const meterProvider = new MeterProvider({ resource, readers: [reader], sdkMetricsEnabled: false, views: [{ instrumentName: METRICS.duration,
    aggregation: { type: AggregationType.EXPLICIT_BUCKET_HISTOGRAM, options: { boundaries: [0.01, 0.1, 1, 10, 60], recordMinMax: true } } }] });
  const tracer = tracerProvider.getTracer(IDENTITY, VERSION), logger = logProvider.getLogger(IDENTITY, VERSION), meter = meterProvider.getMeter(IDENTITY, VERSION);
  const operations = meter.createCounter(METRICS.operations, { unit: "1" }), duration = meter.createHistogram(METRICS.duration, { unit: "s" }),
    records = meter.createCounter(METRICS.records, { unit: "1" }), changes = meter.createCounter(METRICS.changes, { unit: "1" });
  let counts: { liveCount: number; pendingCount: number } | undefined, closed = false, shutdown: Promise<boolean> | undefined;
  meter.createObservableGauge(METRICS.live, { unit: "1" }).addCallback(result => { if (counts) result.observe(counts.liveCount); });
  meter.createObservableGauge(METRICS.pending, { unit: "1" }).addCallback(result => { if (counts) result.observe(counts.pendingCount); });
  const flush = async () => { await Promise.allSettled([tracerProvider.forceFlush({ timeoutMillis: 2800 }), logProvider.forceFlush({ timeoutMillis: 2800 }), meterProvider.forceFlush({ timeoutMillis: 2800 })]); };
  return {
    begin(operation) {
      if (closed || !OPERATIONS.includes(operation)) return { end() {} };
      const started = performance.now(), span = tracer.startSpan(`om.${operation}`, { attributes: { operation } }, ROOT_CONTEXT);
      let ended = false;
      return { end(completion) {
        if (ended) return; ended = true;
        if (closed) { span.end(); return; }
        if (!completion || Object.keys(completion).some(k => !["outcome", "records", "changes"].includes(k)) || !OUTCOMES.includes(completion.outcome)
          || [completion.records, completion.changes].some(v => v !== undefined && (!Number.isSafeInteger(v) || v < 0))
          || ((completion.records !== undefined || completion.changes !== undefined) && !["saved", "clean_empty", "no_progress"].includes(completion.outcome))) { span.end(); return; }
        const attrs = { operation, outcome: completion.outcome };
        span.setAttribute("outcome", completion.outcome);
        span.setStatus({ code: ["refused", "unconfirmed", "cancelled"].includes(completion.outcome) ? SpanStatusCode.ERROR : SpanStatusCode.OK });
        const ownContext = trace.setSpan(ROOT_CONTEXT, span);
        logger.emit({ context: ownContext, body: "OM_OPERATION", severityNumber: 9, severityText: "INFO", attributes: attrs });
        operations.add(1, attrs, ROOT_CONTEXT); duration.record(Math.max(0, performance.now() - started) / 1000, attrs, ROOT_CONTEXT);
        if (completion.records !== undefined) records.add(completion.records, attrs, ROOT_CONTEXT);
        if (completion.changes !== undefined) changes.add(completion.changes, attrs, ROOT_CONTEXT);
        span.end();
      } };
    },
    work(value) {
      if (closed) return;
      if (!value) { counts = undefined; return; }
      if (Object.keys(value).some(k => !["liveCount", "pendingCount"].includes(k)) || ![value.liveCount, value.pendingCount].every(v => Number.isSafeInteger(v) && v >= 0)) { counts = undefined; return; }
      counts = { liveCount: value.liveCount, pendingCount: value.pendingCount };
    },
    store(event) {
      if (closed) return;
      const attrs = diagnosticAttributes(event);
      logger.emit({ context: ROOT_CONTEXT, body: "OM_STORE_DIAGNOSTIC", severityNumber: 9, severityText: "INFO", attributes: attrs });
    },
    flush,
    shutdown() {
      if (shutdown) return shutdown;
      closed = true;
      shutdown = (async () => {
        let timer: NodeJS.Timeout | undefined;
        const complete = (async () => { await flush(); await Promise.allSettled([tracerProvider.shutdown(), logProvider.shutdown(), meterProvider.shutdown({ timeoutMillis: 2800 })]); })();
        const settled = await Promise.race([complete.then(() => true), new Promise<false>(resolve => { timer = setTimeout(() => resolve(false), 3000); })]);
        clearTimeout(timer);
        const clean = await Promise.all(Object.values(transports).map(t => t.shutdown()));
        // Force-closing also settles SDK callbacks, but bounded flush is not receipt.
        return settled && clean.every(Boolean);
      })();
      return shutdown;
    },
  };
}
