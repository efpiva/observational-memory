import { noteProjection } from "./projection-diagnostic.ts";
import type { ProjectionFailureNote, ProjectionFailureSite } from "./projection-diagnostic.ts";
import { plainData, text } from "@efpiva/observational-memory/admission-wire";
import type { ProjectionSourceBinding } from "@efpiva/observational-memory/projection-store-wire";
import type { AcceptedReceiptSource, CapturedTurn, CapturePage, RuntimeScope, ProjectionState } from "@efpiva/observational-memory/runtime-store";
import { ProjectionJsonBudget, PROJECTION_SOURCE_PROFILE, projectionCapturedMessages, projectionVisiblePage, reconcileProjectionSource } from "./projection-source.ts";
import type { ProjectionCorrespondence, ProjectionVisiblePage } from "./projection-source.ts";

/** Trusted public facade dependency, loaded only for a foreground source operation. */
export interface ProjectionSdk {
  readSessionTranscriptVisibleMessageDelta(request: ProjectionNativeRead): Promise<unknown>;
  SessionTranscriptReadFenceError: new (...args: any[]) => Error;
}
export interface ProjectionNativeRead {
  readonly agentId: string; readonly sessionKey: string; readonly sessionId: string; readonly storePath: string;
  readonly start: "reset-window"; readonly maxMessages: number; readonly maxBytes: number; readonly cursor?: string;
}
export interface PreparedProjectionSource<M> {
  readonly memory: M;
  readonly correspondence: ProjectionCorrespondence;
  readonly source: ProjectionSourceBinding;
}
export type ProjectionSourcePreparation<M> = { readonly status: "prepared"; readonly bundle: PreparedProjectionSource<M> }
  | { readonly status: "incompatible"; readonly reason: "native_discontinuity" | "source_mismatch" | "unsupported_profile" };
class Incompatible extends Error {
  readonly reason: "native_discontinuity" | "source_mismatch";
  constructor(reason: "native_discontinuity" | "source_mismatch") { super(reason); this.reason = reason; }
}
const unavailable = (): never => { throw new Error("OM_PROJECTION_UNAVAILABLE"); };

/** Data recipe only. The caller privately owns every effect and current-authority check. */
export async function prepareNativeProjectionSource<M>(hooks: {
  readonly noteFailure?: ProjectionFailureNote;
  readonly memory: M; readonly scope: Readonly<RuntimeScope>; readonly state: Pick<ProjectionState, "checkpoint">;
  readonly saved?: ProjectionSourceBinding;
  readonly selectedTurnCount?: number;
  check(): Promise<void>;
  /** Only the common consumer supplies this immutable metadata prefix. */
  readonly acceptedReceipts?: AcceptedReceiptSource;
  captures(): Promise<CapturePage | readonly CapturedTurn[]>;
  /** Own/validate synchronously after the public await, inside the source guard. */
  read<T>(cursor: string | undefined, maxMessages: number, own: (raw: unknown) => T): Promise<T>;
}): Promise<ProjectionSourcePreparation<M>> {
  if (hooks.selectedTurnCount !== undefined && (hooks.saved || !Number.isInteger(hooks.selectedTurnCount)
    || hooks.selectedTurnCount < 1 || hooks.selectedTurnCount > 64)) return unavailable();
  await hooks.check();
  const saved = hooks.saved;
  if (saved && (saved.readerProfile !== PROJECTION_SOURCE_PROFILE || saved.readerStart !== "reset_window")) {
    await hooks.check();
    return Object.freeze({ status: "incompatible", reason: "unsupported_profile" });
  }
  const budget = new ProjectionJsonBudget();
  const equal = (a: unknown, b: unknown) => budget.key(a) === budget.key(b);
  async function read(cursor?: string, maxMessages = 128, prefix = false, site: ProjectionFailureSite = "NATIVE_FULL") {
    await hooks.check();
    const result = await hooks.read(cursor, maxMessages, raw => {
      try {
        const owned = budget.copy(raw);
        if (!owned || typeof owned !== "object" || Array.isArray(owned)) return unavailable();
        const kind = (owned as Record<string, unknown>).kind;
        if (kind === "missing") {
          plainData(owned, ["kind"]); return null;
        }
        if (kind === "reset") {
          const r = plainData(owned, ["kind", "cursor", "reason"]);
          text(r.cursor, 16384);
          if (!["anchor_missing", "anchor_moved", "generation_mismatch", "invalid_cursor", "scope_mismatch", "session_reset"].includes(r.reason as string)) return unavailable();
          return null;
        }
        // Recognized rebuilding remains rejected, never retried or accepted.
        if (kind === "unavailable" && (owned as Record<string, unknown>).reason === "projection_rebuilding") noteProjection(hooks.noteFailure, site, "PROJECTION_REBUILDING");
        // Unknown fields, supersession, requiredBytes and partial drains are unavailable.
        return projectionVisiblePage(owned, budget, prefix);
      } catch (error) { noteProjection(hooks.noteFailure, site, "INVALID"); throw error; }
    });
    await hooks.check();
    if (result === null) throw new Incompatible("native_discontinuity");
    return result;
  }
  async function emptyTail(cursor: string) {
    const tail = await read(cursor, 128, false, "NATIVE_TAIL");
    if (tail.entries.length || tail.cursor !== cursor || tail.serializedBytes !== 0) {
      noteProjection(hooks.noteFailure, "EMPTY_TAIL", "MISMATCH"); return unavailable();
    }
    return tail as ProjectionVisiblePage;
  }
  let phase: ProjectionFailureSite = "CAPTURE_PAGE";
  try {
    if (hooks.state.checkpoint.start === hooks.state.checkpoint.current) return unavailable();
    const captured = await hooks.captures();
    await hooks.check();
    let targets: readonly CapturedTurn[];
    if (hooks.acceptedReceipts) {
      if (!Array.isArray(captured) || !captured.length || captured.length !== hooks.acceptedReceipts.receipts.length) return unavailable();
      targets = captured;
    } else {
      const captures = captured as CapturePage;
      if (captures.hasMore || !captures.targets.length || captures.afterRevision !== hooks.state.checkpoint.current
        || captures.upperRevision !== hooks.state.checkpoint.current || captures.targets.at(-1)!.recordedRevision !== hooks.state.checkpoint.current) return unavailable();
      targets = captures.targets;
    }
    // Corrupt accepted containers are unavailable storage, not proof of native incompatibility.
    const captureBudget = new ProjectionJsonBudget();
    for (const capture of targets) projectionCapturedMessages(capture, captureBudget);
    if (hooks.selectedTurnCount !== undefined && hooks.selectedTurnCount > targets.length) return unavailable();
    phase = "NATIVE_FULL"; const full = await read();
    const validation = await emptyTail(full.cursor);
    const selection = saved ? saved.turns.slice(0, saved.selectedTurnCount).map(t => t.advancementId)
      : targets.slice(0, hooks.selectedTurnCount ?? targets.length).map(t => t.target.advancementId);
    phase = "RECONCILE"; const reconciled = reconcileProjectionSource({ scope: hooks.scope, processingStart: hooks.state.checkpoint.start,
      processedThrough: hooks.state.checkpoint.current, captures: targets, selectedAdvancementIds: selection,
      ...(hooks.acceptedReceipts ? { acceptedReceipts: hooks.acceptedReceipts } : {}),
      sourcePage: full as ProjectionVisiblePage, validationRequestedCursor: full.cursor, validationPage: validation });
    if (reconciled.status !== "ok") {
      if (reconciled.code === "SOURCE_MISMATCH") throw new Incompatible("source_mismatch");
      return unavailable();
    }
    const correspondence = reconciled.value;
    const turns = Object.freeze(correspondence.reconciled.map(t => Object.freeze({ advancementId: t.advancementId,
      recordedRevision: t.recordedRevision, deliveredMessagesDigest: t.deliveredMessagesDigest,
      entries: Object.freeze(t.entries.map(e => Object.freeze({ entryId: e.entryId, effectiveParentId: e.parentId,
        visibleOrdinal: String(e.seq), completeMessageSha256: e.messageDigest }))) })));
    const selectedTurnCount = selection.length;
    const selectedPrefixMessageCount = turns.slice(0, selectedTurnCount).reduce((n, t) => n + t.entries.length, 0);
    const selectedTerminalEntryId = turns[selectedTurnCount - 1].entries.at(-1)!.entryId;
    const expectedOwner = targets[0].target.owner;
    if (saved && (!equal(turns, saved.turns) || !equal(expectedOwner, saved.expectedOwner)
      || selectedPrefixMessageCount !== saved.selectedPrefixMessageCount || selectedTerminalEntryId !== saved.selectedTerminalEntryId)) {
      throw new Incompatible("source_mismatch");
    }
    let selectedTerminalCursor: string;
    if (saved) {
      selectedTerminalCursor = saved.selectedTerminalCursor;
      phase = "NATIVE_SUFFIX"; const suffix = await read(selectedTerminalCursor, 128, false, "NATIVE_SUFFIX");
      phase = "SAVED_SUFFIX";
      if (!equal(suffix.entries, full.entries.slice(selectedPrefixMessageCount)) || suffix.cursor !== full.cursor
        || suffix.serializedBytes > full.serializedBytes) { noteProjection(hooks.noteFailure, "SAVED_SUFFIX", "MISMATCH"); return unavailable(); }
      await emptyTail(suffix.cursor);
    } else {
      phase = "NATIVE_PREFIX"; const prefix = await read(undefined, selectedPrefixMessageCount, true, "NATIVE_PREFIX");
      if (!equal(prefix.entries, full.entries.slice(0, selectedPrefixMessageCount))
        || prefix.hasMore !== (full.entries.length > selectedPrefixMessageCount)) { noteProjection(hooks.noteFailure, "NATIVE_PREFIX", "MISMATCH"); return unavailable(); }
      selectedTerminalCursor = prefix.cursor;
      phase = "NATIVE_SUFFIX"; const suffix = await read(selectedTerminalCursor, 128, false, "NATIVE_SUFFIX");
      if (!equal(suffix.entries, full.entries.slice(selectedPrefixMessageCount)) || suffix.cursor !== full.cursor
        || prefix.serializedBytes + suffix.serializedBytes !== full.serializedBytes) { noteProjection(hooks.noteFailure, "NATIVE_SUFFIX", "MISMATCH"); return unavailable(); }
      await emptyTail(suffix.cursor);
    }
    await hooks.check();
    const source: ProjectionSourceBinding = saved ?? Object.freeze({ readerProfile: PROJECTION_SOURCE_PROFILE, readerStart: "reset_window",
      selectedTerminalCursor, selectedTerminalEntryId, selectedPrefixMessageCount, expectedOwner, turns, selectedTurnCount });
    return Object.freeze({ status: "prepared", bundle: Object.freeze({ memory: hooks.memory, correspondence, source }) });
  } catch (error) {
    if (!(error instanceof Incompatible)) { noteProjection(hooks.noteFailure, phase); throw error; }
    // A data discontinuity cannot conceal changed authority, selection, window or closure.
    await hooks.check();
    return Object.freeze({ status: "incompatible", reason: error.reason });
  }
}
