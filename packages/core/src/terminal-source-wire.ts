// Protected exact evidence transport, not traversal, examination or authorization.
import { createHash } from "node:crypto";
import { plainData, text } from "./admission-wire.ts";
import { invalid, same } from "./recording-wire.ts";
import { bounded, verifyMessage, coreTarget, coreBinding } from "./stage-store-wire.ts";
import { memoryOwner } from "./installed-intake-wire.ts";
import type { MemoryOwner } from "./installed-intake-wire.ts";
import { terminalSourceReference, coreTerminalSourceReference } from "./installed-stage-wire.ts";
import type { TerminalSourceReference } from "./installed-stage-wire.ts";
import { capturedSourceHeader } from "./exact-source-wire.ts";
import type { CapturedSourceHeader } from "./exact-source-wire.ts";
import { entry, entryHeader, historicalDescriptor, sourceHeader, historicalCoreJson, coreDescriptor, coreSourceHeader, numeric } from "./historical-store-wire.ts";
import type { HistoricalDescriptor, HistoricalSourceHeader } from "./historical-store-wire.ts";
import { historicalFragmentPlan, coreFragmentManifest } from "./historical-fragment-wire.ts";
import type { HistoricalFragmentPlan } from "./historical-fragment-wire.ts";
import { coreScope } from "./runtime-store-wire.ts";
import type { RuntimeScope, ScopedStoreRequest } from "./runtime-store-wire.ts";
export type TerminalSourceContainer = { readonly kind: "accepted"; readonly header: CapturedSourceHeader }
  | { readonly kind: "historical_event"; readonly descriptor: HistoricalDescriptor; readonly header: HistoricalSourceHeader }
  | { readonly kind: "historical_fragment"; readonly descriptor: HistoricalDescriptor; readonly plan: HistoricalFragmentPlan };
export interface TerminalSourceHeader { readonly reference: TerminalSourceReference; readonly container: TerminalSourceContainer }
export interface BoundTerminalSource { readonly header: TerminalSourceHeader; readonly body: string }
export interface ReadTerminalSourceHeaderRequest extends ScopedStoreRequest { owner: MemoryOwner; reference: TerminalSourceReference; maxBytes: number }
export interface ReadTerminalSourceBoundRequest extends ScopedStoreRequest { owner: MemoryOwner; header: TerminalSourceHeader; maxBytes: number }
type Operation = "read_terminal_source_header" | "read_terminal_source_bound";
type Data = Record<string, unknown>;
const HEADER = 3 * 1024 * 1024, BODY = 8 * 1024 * 1024;
const equal = (a: unknown, b: unknown): void => { if (!same(a, b)) invalid(); };
const bytes = (v: unknown) => Buffer.byteLength(historicalCoreJson(v));
function coreHeader(h: TerminalSourceHeader) {
  const reference = coreTerminalSourceReference(h.reference), c = h.container;
  if (c.kind === "accepted") {
    const h = c.header, b = coreBinding(h.binding), t = coreTarget(h.target);
    const anchor = (a: typeof t.terminal) => ({ ...a, sequence: a.sequence === null ? null : numeric(a.sequence), message_position: a.message_position === null ? null : numeric(a.message_position) });
    const header = { scope: coreScope(h.scope), binding: { ...b, origin: { ...b.origin, captured_revision: numeric(b.origin.captured_revision), message_index: numeric(b.origin.message_index) } }, target: { ...t, admission: { ...t.admission, anchor: anchor(t.admission.anchor) }, terminal: anchor(t.terminal) }, capture_format: h.captureFormat };
    return { reference, container: { kind: c.kind, header } };
  }
  const descriptor = coreDescriptor(c.descriptor);
  if (c.kind === "historical_event") return { reference, container: { kind: c.kind, descriptor, header: coreSourceHeader(c.header) } };
  const p = c.plan, plan = { manifest: coreFragmentManifest(p.manifest), manifest_digest: p.manifestDigest, fragments: p.fragments.map(f => ({ fragment_id: f.fragmentId, body_digest: f.bodyDigest, body_bytes: numeric(f.bodyBytes) })) };
  return { reference, container: { kind: c.kind, descriptor, plan } };
}
export function terminalSourceHeader(v: unknown, s: RuntimeScope): TerminalSourceHeader {
  const h = plainData(v, ["reference", "container"]), reference = terminalSourceReference(h.reference, s), o = reference.origin;
  const c = plainData(h.container, ["kind", "header", "descriptor", "plan"], ["header", "descriptor", "plan"]);
  let container: TerminalSourceContainer;
  if (c.kind !== o.kind) invalid();
  if (o.kind === "accepted") {
    plainData(c, ["kind", "header"]);
    const header = capturedSourceHeader(c.header, s); equal(header.binding, o.delivery);
    container = Object.freeze({ kind: "accepted", header });
  } else {
    plainData(c, ["kind", "descriptor", o.kind === "historical_event" ? "header" : "plan"]);
    const descriptor = historicalDescriptor(c.descriptor, s);
    if (descriptor.importId !== o.importId || descriptor.snapshotDigest !== o.snapshotDigest) invalid();
    if (o.kind === "historical_event") {
      const header = sourceHeader(c.header, descriptor);
      if (header.ordinal !== o.ordinal) invalid(); equal(header.source, reference.source);
      container = Object.freeze({ kind: "historical_event", descriptor, header });
    } else {
      const plan = historicalFragmentPlan(c.plan, s), selected = plan.fragments[Number(o.fragmentIndex)];
      equal(plan.manifest.descriptor, descriptor);
      if (plan.manifest.parent.ordinal !== o.ordinal || plan.manifestDigest !== o.manifestDigest || !selected
        || selected.fragmentId !== reference.source.entryId || selected.bodyDigest !== reference.source.contentDigest) invalid();
      equal(plan.manifest.parent.source.timestamp, reference.source.timestamp);
      container = Object.freeze({ kind: "historical_fragment", descriptor, plan });
    }
  }
  const result = Object.freeze({ reference, container });
  if (bytes(coreHeader(result)) > HEADER) invalid();
  return result;
}
export function terminalRequestFields(op: Operation): readonly string[] { return ["owner", op === "read_terminal_source_header" ? "reference" : "header", "maxBytes"]; }
export function captureTerminalCommand(op: Operation, r: Data, s: RuntimeScope): Data {
  return { owner: memoryOwner(r.owner, s), ...(op === "read_terminal_source_header" ? { reference: terminalSourceReference(r.reference, s) } : { header: terminalSourceHeader(r.header, s) }), maxBytes: bounded(r.maxBytes, op === "read_terminal_source_header" ? HEADER : BODY) };
}
export function validateTerminalReply(op: Operation, v: unknown, c: Data, s: RuntimeScope): TerminalSourceHeader | BoundTerminalSource | null {
  if (v === null) { if (bytes(null) > (c.maxBytes as number)) invalid(); return null; }
  if (op === "read_terminal_source_header") { const h = terminalSourceHeader(v, s); equal(h.reference, c.reference); if (bytes(coreHeader(h)) > (c.maxBytes as number)) invalid(); return h; }
  const r = plainData(v, ["header", "body"]), header = terminalSourceHeader(r.header, s), body = text(r.body, 4 * 1024 * 1024, false);
  equal(header, c.header);
  const container = header.container, reference = header.reference;
  if (container.kind === "accepted") verifyMessage(s, body, container.header.binding);
  else if (container.kind === "historical_event") {
    // Existing event codec verifies exact raw digest, derived ID, and byte count.
    const h = container.header, e = entry({ ordinal: h.ordinal, native: h.native, source: h.source, origin: h.origin, rawJson: body }, container.descriptor);
    equal(entryHeader(e), container.header);
  } else {
    const o = reference.origin; if (o.kind !== "historical_fragment") invalid();
    const f = container.plan.fragments[Number(o.fragmentIndex)];
    if (f.bodyBytes !== String(Buffer.byteLength(body)) || f.bodyDigest !== createHash("sha256").update("om-historical-fragment-body-v1\0").update(body).digest("hex")) invalid();
  }
  if (bytes({ header: coreHeader(header), body }) > (c.maxBytes as number)) invalid();
  return Object.freeze({ header, body });
}
