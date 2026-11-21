import { DataPointType, AggregationTemporality } from "@opentelemetry/sdk-metrics";
import type { ResourceMetrics, MetricData } from "@opentelemetry/sdk-metrics";
import type { ReadableSpan } from "@opentelemetry/sdk-trace";
import type { ReadableLogRecord } from "@opentelemetry/sdk-logs";
import { OPERATIONS, OUTCOMES } from "./telemetry.ts";
import { nativeStoreDiagnostic } from "@efpiva/observational-memory/diagnostics";
import type { StoreDiagnostic } from "@efpiva/observational-memory/diagnostics";
import { RUNTIME_ERROR_CODES } from "@efpiva/observational-memory/runtime-store-wire";
import { plainData } from "@efpiva/observational-memory/admission-wire";
export const IDENTITY = "openclaw-om", VERSION = "0.1.0";
export const METRICS = { operations: "om.operations", duration: "om.operation.duration", records: "om.records.persisted", changes: "om.membership.changes", live: "om.work.live", pending: "om.work.pending" } as const;
const fail = (): never => { throw Error("OM_TELEMETRY_UNSUPPORTED_BATCH"); };
const uint = (v: number) => { if (!Number.isSafeInteger(v) || v < 0) fail(); return String(v); };
const finite = (v: number) => { if (!Number.isFinite(v) || v < 0) fail(); return v; };
function time(value: readonly number[]): string {
  if (value.length !== 2 || value[1] >= 1e9) fail();
  return (BigInt(uint(value[0])) * 1000000000n + BigInt(uint(value[1]))).toString();
}
function identifier(value: string, length: number): string {
  if (typeof value !== "string" || !new RegExp(`^[a-f0-9]{${length}}$`).test(value) || /^0+$/.test(value)) fail(); return value;
}
function exact(value: object, keys: readonly string[]): void { if (Object.keys(value).some(k => !keys.includes(k))) fail(); }
export function diagnosticAttributes(event: StoreDiagnostic): Record<string, string | number> {
  const data = plainData(event, ["version", "layer", "operation", "site", "sqliteCode", "phase", "code"], ["sqliteCode", "phase", "code"]);
  if (data.layer === "native") {
    const native = plainData(data, ["version", "layer", "operation", "site", "sqliteCode", "phase"], ["phase"]);
    if (Object.values(native).some(v => v !== null && typeof v !== "number" && (typeof v !== "string" || v.length > 128))) return fail();
    const parsed = nativeStoreDiagnostic(JSON.stringify(native));
    if (!parsed) return fail();
    return Object.fromEntries(Object.entries(parsed).filter(([k, v]) => k !== "version" && v !== null)) as Record<string, string | number>;
  }
  exact(data, ["version", "layer", "operation", "site", "code"]);
  if (data.version !== 1 || data.layer !== "typescript" || !["read_checkpoint", "capture", "acquire"].includes(data.operation as string)
    || data.site !== "reply_refused" || !RUNTIME_ERROR_CODES.includes(data.code as any)) return fail();
  return { layer: data.layer, operation: data.operation as string, site: data.site, code: data.code as string };
}
function operationAttributes(a: Record<string, unknown>, complete = true): void {
  exact(a, ["operation", "outcome"]);
  if (!OPERATIONS.includes(a.operation as any) || (complete && !OUTCOMES.includes(a.outcome as any))) fail();
  if (!complete && a.outcome !== undefined && !OUTCOMES.includes(a.outcome as any)) fail();
}
function attributes(a: Record<string, unknown>): object[] {
  return Object.entries(a).map(([key, value]) => ({ key, value: typeof value === "string" ? { stringValue: value }
    : typeof value === "number" && Number.isSafeInteger(value) ? { intValue: String(value) } : fail() }));
}
function resource(value: { attributes: Record<string, unknown>; schemaUrl?: string }): object {
  exact(value.attributes, ["service.name", "service.version"]);
  if (value.attributes["service.name"] !== IDENTITY || value.attributes["service.version"] !== VERSION || value.schemaUrl) fail();
  return { attributes: attributes(value.attributes), droppedAttributesCount: 0 };
}
function scope(value: { name: string; version?: string; schemaUrl?: string; attributes?: Record<string, unknown>; droppedAttributesCount?: number }): object {
  if (value.name !== IDENTITY || value.version !== VERSION || value.schemaUrl || Object.keys(value.attributes ?? {}).length || value.droppedAttributesCount) fail();
  return { name: IDENTITY, version: VERSION };
}
function context(value: { traceId: string; spanId: string; traceFlags: number; traceState?: unknown }): object {
  if (![0, 1].includes(value.traceFlags) || value.traceState) fail();
  return { traceId: identifier(value.traceId, 32), spanId: identifier(value.spanId, 16), flags: value.traceFlags };
}
function batch(count: number): void { if (!Number.isInteger(count) || count < 1 || count > 64) fail(); }
export function encodeSpans(spans: ReadableSpan[]): { body: string; count: number } {
  batch(spans.length);
  const resourceSpans = spans.map(s => {
    operationAttributes(s.attributes);
    if (s.name !== `om.${s.attributes.operation}` || s.kind !== 0 || !s.ended || s.parentSpanContext || s.events.length || s.links.length
      || s.droppedAttributesCount || s.droppedEventsCount || s.droppedLinksCount || s.status.message || ![0, 1, 2].includes(s.status.code)) fail();
    return { resource: resource(s.resource), scopeSpans: [{ scope: scope(s.instrumentationScope), spans: [{
      ...context(s.spanContext()), name: s.name, kind: 1, startTimeUnixNano: time(s.startTime), endTimeUnixNano: time(s.endTime),
      attributes: attributes(s.attributes), status: { code: s.status.code }, droppedAttributesCount: 0, droppedEventsCount: 0, droppedLinksCount: 0,
    }] }] };
  });
  return { body: JSON.stringify({ resourceSpans }), count: spans.length };
}
export function encodeLogs(logs: ReadableLogRecord[]): { body: string; count: number } {
  batch(logs.length);
  const resourceLogs = logs.map(l => {
    if (l.droppedAttributesCount || l.eventName || l.severityText !== "INFO" || l.severityNumber !== 9) fail();
    if (l.body === "OM_OPERATION") operationAttributes(l.attributes);
    else if (l.body === "OM_STORE_DIAGNOSTIC") {
      const a = l.attributes;
      const event = { version: 1, ...a, ...(a.layer === "native" ? { sqliteCode: a.sqliteCode ?? null } : {}) } as StoreDiagnostic;
      if (JSON.stringify(diagnosticAttributes(event)) !== JSON.stringify(a)) fail();
    } else fail();
    return { resource: resource(l.resource), scopeLogs: [{ scope: scope(l.instrumentationScope), logRecords: [{
      timeUnixNano: time(l.hrTime), observedTimeUnixNano: time(l.hrTimeObserved), severityNumber: 9, severityText: "INFO",
      body: { stringValue: l.body }, attributes: attributes(l.attributes), droppedAttributesCount: 0,
      ...(l.spanContext ? context(l.spanContext) : {}),
    }] }] };
  });
  return { body: JSON.stringify({ resourceLogs }), count: logs.length };
}
export function encodeMetrics(r: ResourceMetrics): { body: string; count: number } {
  let count = 0;
  const scopeMetrics = r.scopeMetrics.map(s => ({ scope: scope(s.scope), metrics: s.metrics.map(m => {
    const { name, description, unit, valueType } = m.descriptor;
    if (!Object.values(METRICS).includes(name as any) || description !== "" || valueType !== 1 || unit !== (name === METRICS.duration ? "s" : "1")) fail();
    count += m.dataPoints.length;
    const points = (m: MetricData) => m.dataPoints.map(p => {
      const gauge = [METRICS.live, METRICS.pending].includes(name as any);
      if (gauge) exact(p.attributes, []); else operationAttributes(p.attributes);
      const common = { attributes: attributes(p.attributes), startTimeUnixNano: time(p.startTime), timeUnixNano: time(p.endTime) };
      if (m.dataPointType !== DataPointType.HISTOGRAM) return { ...common, asDouble: finite(p.value as number) };
      const h = p.value as import("@opentelemetry/sdk-metrics").Histogram;
      const bounds = h.buckets.boundaries, buckets = h.buckets.counts;
      if (buckets.length !== bounds.length + 1 || bounds.some((v, i) => !Number.isFinite(v) || (i > 0 && v <= bounds[i - 1]))
        || buckets.reduce((a, b) => a + b, 0) !== h.count) fail();
      return { ...common, count: uint(h.count), sum: finite(h.sum ?? fail()), explicitBounds: bounds, bucketCounts: buckets.map(uint),
        ...(h.min === undefined ? {} : { min: finite(h.min) }), ...(h.max === undefined ? {} : { max: finite(h.max) }) };
    });
    if (m.dataPointType === DataPointType.GAUGE && [METRICS.live, METRICS.pending].includes(name as any)) return { name, unit, gauge: { dataPoints: points(m) } };
    if (m.aggregationTemporality !== AggregationTemporality.CUMULATIVE) fail();
    if (m.dataPointType === DataPointType.HISTOGRAM && name === METRICS.duration) return { name, unit, histogram: { aggregationTemporality: 2, dataPoints: points(m) } };
    if (m.dataPointType !== DataPointType.SUM || !m.isMonotonic || ![METRICS.operations, METRICS.records, METRICS.changes].includes(name as any)) fail();
    return { name, unit, sum: { aggregationTemporality: 2, isMonotonic: true, dataPoints: points(m) } };
  }) }));
  batch(count);
  return { body: JSON.stringify({ resourceMetrics: [{ resource: resource(r.resource), scopeMetrics }] }), count };
}
