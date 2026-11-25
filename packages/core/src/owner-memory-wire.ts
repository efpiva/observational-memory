// One lossless metadata codec shared by owner store reads and pure views.
import { createHash } from "node:crypto";
import { counter, plainData } from "./admission-wire.ts";
import { array, invalid } from "./recording-wire.ts";
import { revision, compareCreation, digest } from "./stage-store-wire.ts";
import { memoryOwner } from "./installed-intake-wire.ts";
import type { MemoryOwner } from "./installed-intake-wire.ts";
import { ownerHeader, coreOwnerHeader, coreOwner } from "./installed-stage-wire.ts";
import type { OwnerRecordHeader } from "./installed-stage-wire.ts";
import { historicalCoreJson, numeric } from "./historical-store-wire.ts";
import type { ScopedStoreRequest } from "./runtime-store-wire.ts";
export interface OwnerSourcePosition { readonly window: string; readonly segment: "history" | "accepted"; readonly item: string; readonly message: string; readonly fragment: string | null }
export interface OwnerSourceBounds { readonly start: OwnerSourcePosition; readonly end: OwnerSourcePosition }
export interface PositionedOwnerRecord { readonly header: OwnerRecordHeader; readonly bounds: OwnerSourceBounds; readonly origin: "observer" | "reflector" | "maintenance"; readonly positionDigest: string }
export interface OwnerActiveMemorySnapshot { readonly owner: MemoryOwner; readonly window: string; readonly cut: string; readonly viewVersion: string; readonly active: readonly PositionedOwnerRecord[] }
export interface ReadOwnerActiveMemorySnapshotRequest extends ScopedStoreRequest { owner: MemoryOwner; window: string; upperRevision: string | null }
export function compareOwnerPosition(a: OwnerSourcePosition, b: OwnerSourcePosition): number {
  for (const [x,y] of [[BigInt(a.window),BigInt(b.window)], [a.segment === "history" ? 0n : 1n,b.segment === "history" ? 0n : 1n], [BigInt(a.item),BigInt(b.item)], [BigInt(a.message),BigInt(b.message)], [a.fragment === null ? -1n : BigInt(a.fragment),b.fragment === null ? -1n : BigInt(b.fragment)]]) if (x !== y) return x < y ? -1 : 1;
  return 0;
}
function position(v: unknown): OwnerSourcePosition {
  const p = plainData(v, ["window", "segment", "item", "message", "fragment"]), window = revision(p.window, true);
  if (p.segment !== "history" && p.segment !== "accepted") invalid();
  const item = counter(p.item, p.segment === "history" ? "99999" : "256", p.segment === "accepted"), message = counter(p.message, p.segment === "history" ? "0" : "4095"), fragment = p.fragment === null ? null : counter(p.fragment, "1023");
  if (p.segment === "accepted" && fragment !== null) invalid();
  return Object.freeze({ window, segment: p.segment, item, message, fragment });
}
export function coreOwnerPosition(p: OwnerSourcePosition) { return { window: numeric(p.window), segment: p.segment, item: numeric(p.item), message: numeric(p.message), fragment: p.fragment === null ? null : numeric(p.fragment) }; }
export function coreOwnerBounds(b: OwnerSourceBounds) { return { start: coreOwnerPosition(b.start), end: coreOwnerPosition(b.end) }; }
export function coreOwnerPositioned(p: PositionedOwnerRecord) { return { header: coreOwnerHeader(p.header), bounds: coreOwnerBounds(p.bounds), origin: p.origin, position_digest: p.positionDigest }; }
export function coreOwnerSnapshot(s: OwnerActiveMemorySnapshot) { return { owner: coreOwner(s.owner), window: numeric(s.window), cut: numeric(s.cut), view_version: numeric(s.viewVersion), active: s.active.map(coreOwnerPositioned) }; }
export function ownerHash(domain: string, value: unknown): string {
  const h = createHash("sha256");
  for (const v of [domain, historicalCoreJson(value)]) { const b = Buffer.from(v), size = Buffer.alloc(8); size.writeBigUInt64BE(BigInt(b.length)); h.update(size).update(b); }
  return h.digest("hex");
}
export function ownerSnapshotDigest(s: OwnerActiveMemorySnapshot): string { return ownerHash("om-owner-active-snapshot-v1", coreOwnerSnapshot(s)); }
export function ownerPositioned(v: unknown, owner: MemoryOwner): PositionedOwnerRecord {
  const p = plainData(v, ["header", "bounds", "origin", "positionDigest"]), header = ownerHeader(p.header, owner), b = plainData(p.bounds, ["start", "end"]), bounds = Object.freeze({ start: position(b.start), end: position(b.end) });
  if (p.origin !== "observer" && p.origin !== "reflector" && p.origin !== "maintenance") invalid();
  if (compareOwnerPosition(bounds.start,bounds.end) > 0 || BigInt(bounds.end.window) > BigInt(header.birthWindow)) invalid();
  if (p.origin === "observer") {
    if (header.kind !== "observation" || bounds.start.window !== header.birthWindow || bounds.end.window !== header.birthWindow || !header.lineage.length || header.lineage.some(e => e.kind !== "terminal")) invalid();
  } else {
    const kind = p.origin === "reflector" ? "observation" : header.kind;
    if ((p.origin === "reflector" && header.kind !== "reflection") || header.lineage.length < (p.origin === "maintenance" ? 2 : 1) || header.lineage.some(e => e.kind !== "memory" || e.recordKind !== kind || BigInt(e.createdRevision) >= BigInt(header.createdRevision))) invalid();
  }
  const result = Object.freeze({ header, bounds, origin: p.origin, positionDigest: digest(p.positionDigest) }), unsigned = coreOwnerPositioned(result); unsigned.position_digest = "";
  if (Buffer.byteLength(historicalCoreJson(unsigned)) > 1024 * 1024 || result.positionDigest !== ownerHash("om-owner-position-v1", unsigned)) invalid();
  return result;
}
export function ownerSnapshot(v: unknown, expected?: MemoryOwner): OwnerActiveMemorySnapshot {
  const s = plainData(v, ["owner", "window", "cut", "viewVersion", "active"]), owner = memoryOwner(s.owner, expected), window = revision(s.window, true), cut = revision(s.cut), viewVersion = revision(s.viewVersion);
  if (BigInt(viewVersion) > BigInt(cut)) invalid();
  let previous: { revision: string; ordinal: string } | null = null; const ids = new Set<string>();
  let used = Buffer.byteLength(historicalCoreJson({ owner:coreOwner(owner),window:numeric(window),cut:numeric(cut),view_version:numeric(viewVersion),active:[] }));
  const active = Object.freeze(array(s.active, 4096).map(v => {
    const p = ownerPositioned(v, owner), h = p.header, coordinate = { revision: h.createdRevision, ordinal: h.appendOrdinal };
    if (BigInt(h.birthWindow) > BigInt(window) || BigInt(h.createdRevision) > BigInt(cut) || ids.has(h.id) || (previous !== null && compareCreation(previous,coordinate) >= 0)) invalid();
    used += Buffer.byteLength(historicalCoreJson(coreOwnerPositioned(p))) + Number(ids.size > 0);
    if (used > 8 * 1024 * 1024) invalid();
    previous = coordinate; ids.add(h.id); return p;
  }));
  const result = Object.freeze({ owner, window, cut, viewVersion, active });
  if (Buffer.byteLength(historicalCoreJson(coreOwnerSnapshot(result))) > 8 * 1024 * 1024) invalid();
  return result;
}
// Reject duplicate object fields (including escaped aliases), without
// restricting whitespace, key order or opaque JSON strings.
export function parseOwnerReply(encoded: string): unknown {
  const parse = JSON.parse as (text: string) => unknown;
  // JSON.parse discards duplicates. A tiny lexical pass retains only object keys.
  const stack: ({ object: boolean; keys: Set<string>; key: boolean } | null)[] = [];
  for (let i = 0; i < encoded.length; i++) {
    const c = encoded[i];
    if (c === '"') {
      const start = i; for (i++; i < encoded.length; i++) { if (encoded[i] === "\\") i++; else if (encoded[i] === '"') break; }
      const top = stack.at(-1);
      if (top?.object && top.key) { const key = parse(encoded.slice(start,i+1)) as string; if (top.keys.has(key)) invalid(); top.keys.add(key); top.key = false; }
    } else if (c === "{") stack.push({ object: true, keys: new Set(), key: true });
    else if (c === "[") stack.push(null);
    else if (c === "}" || c === "]") stack.pop();
    else if (c === ",") { const top = stack.at(-1); if (top?.object) top.key = true; }
  }
  return parse(encoded);
}
