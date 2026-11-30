import { noteProjection } from "./projection-diagnostic.ts";
import type { ProjectionFailureNote, ProjectionFailureSite } from "./projection-diagnostic.ts";
import { createHash, randomUUID } from "node:crypto";
import { plainData } from "@efpiva/observational-memory/admission-wire";
import { validateMemoryRendering } from "@efpiva/observational-memory/memory-view";
import type { CapturedMemoryInput, CurrentMemoryRendering } from "@efpiva/observational-memory/memory-view";
import type { InputManifest } from "@efpiva/observational-memory/policy/types";
import { projectionRequestDigest, saveProjection as captureSaveProjection, validateProjectionReply } from "@efpiva/observational-memory/projection-store-wire";
import type { SelectedProjection, SavedProjection, ProjectionSourceBinding, ProjectionHead, ProjectionSaveReceipt, SaveProjection } from "@efpiva/observational-memory/projection-store-wire";
import { RUNTIME_STORE_WIRE_VERSION, scope as runtimeScope } from "@efpiva/observational-memory/runtime-store-wire";
import type { RuntimeScope } from "@efpiva/observational-memory/runtime-store";
import type { CapturedOwnerMemoryIdentity } from "@efpiva/observational-memory/owner-memory-view";
import type { prepareSessionOwnerContext } from "./session-owner-context.ts";
import type { ProtectedProjectionMemory } from "./session-access.ts";
import type { ProcessingCheckpoint, ProjectionState } from "@efpiva/observational-memory/runtime-store";
import type { ProjectionCorrespondence } from "./projection-source.ts";
import type { PreparedProjectionSource, ProjectionSourcePreparation } from "./projection-native-source.ts";

/** Invocation-local disposition of optional foreground work, never coverage. */
export interface BoundedReplacementProofNotAttempted {
  readonly status: "bounded_proof_not_attempted";
  readonly reason: "receipt_count_limit";
  readonly acceptedExaminations: string;
}
export interface PreparedOwnerContext {
  readonly identity: CapturedOwnerMemoryIdentity;
  readonly replacementProof?: BoundedReplacementProofNotAttempted;
  /** Optional removal proof, bounded by the committed accepted checkpoint.
   * Absence does not withhold independently authorized additive owner context. */
  readonly correspondence?: ProjectionCorrespondence;
  /** Inert assembly only. No persisted replacement selection. */
  expose<T>(consumer: (text: string) => T): Promise<T>;
}

/** Protected saved evidence only, not native continuity, reduction or provider authority. */
export interface PreparedSelectedProjection {
  readonly selected: SavedProjection;
  readonly input: CapturedMemoryInput;
  readonly rendering: CurrentMemoryRendering;
}
export type SelectedProjectionPreparation = { readonly status: "no_selection" }
  | { readonly status: "unusable"; readonly reason: "policy_changed" | "legacy_memory" }
  | { readonly status: "prepared"; readonly memory: PreparedSelectedProjection };
/** Effect knowledge is separate from permission to reuse a selection. No reduction claim. */
export type ProjectionSaveOutcome = { readonly status: "saved"; readonly head: ProjectionHead; readonly requestDigest: string }
  | { readonly status: "unavailable"; readonly effect: "not_issued" | "not_saved" | "saved" | "unknown" };
export interface ProjectionScopeAccess {
  readonly scope: Readonly<RuntimeScope>;
  prepareOwnerContext?(): Promise<PreparedOwnerContext | undefined>;
  prepareProjectionMemory(): Promise<ProtectedProjectionMemory>;
  prepareSelectedProjection(): Promise<SelectedProjectionPreparation>;
  prepareProjectionSource(memory: ProtectedProjectionMemory, selectedTurnCount?: number): Promise<ProjectionSourcePreparation<ProtectedProjectionMemory>>;
  revalidateSelectedProjectionSource(memory: PreparedSelectedProjection): Promise<ProjectionSourcePreparation<PreparedSelectedProjection>>;
  saveProjection(source: PreparedProjectionSource<ProtectedProjectionMemory>, baseline: SelectedProjectionPreparation): Promise<ProjectionSaveOutcome>;
  /** Consumer builds inert context data only. Guards cannot undo consumer effects. */
  exposeSelectedProjection<T>(memory: PreparedSelectedProjection, consumer: (text: string) => T | Promise<T>): Promise<T>;
}
const unavailable = (): never => { throw new Error("OM_PROJECTION_UNAVAILABLE"); };
const same = (a: unknown, b: unknown) => JSON.stringify(a) === JSON.stringify(b);

/** Own metadata immediately after the store await, before the guard's next authority await. */
export function ownSelectedProjectionReply(reply: unknown, scope: RuntimeScope): SelectedProjection {
  try {
    const r = plainData(reply, ["wireVersion", "status", "scope", "result"]);
    if (r.wireVersion !== RUNTIME_STORE_WIRE_VERSION || r.status !== "ok" || !same(runtimeScope(r.scope), scope)) return unavailable();
    return validateProjectionReply("read_selected_projection", r.result, {}, scope) as SelectedProjection;
  } catch { return unavailable(); }
}

/** Uses the attachment's catalog, exact reads, policy boundary and local-effect owner. */
export function createProjectionScopeAccess(hooks: {
  noteFailure?: ProjectionFailureNote;
  /** Legacy manifests bind a source graph, never the common owner graph. */
  legacyReplacement?: boolean;
  prepareOwnerContext?: () => Promise<(NonNullable<Awaited<ReturnType<typeof prepareSessionOwnerContext>>> & { checkpoint: ProcessingCheckpoint; replacementProof?: BoundedReplacementProofNotAttempted }) | undefined>;
  scope: Readonly<RuntimeScope>;
  revision: string;
  live(): void;
  supervise<T>(operation: () => Promise<T>): Promise<T>;
  readSelected(): Promise<SelectedProjection>;
  manifest(saved: SavedProjection): InputManifest;
  saveManifest(request: SaveProjection): InputManifest;
  commit(manifest: InputManifest, request: SaveProjection, check: () => Promise<void>,
    issued: () => void, receipt: (value: ProjectionSaveReceipt) => void): Promise<void>;
  readSaved(selectionId: string, expectedRequestDigest: string): Promise<SavedProjection | null>;
  capturedMemoryInput: (snapshot: CapturedMemoryInput["snapshot"]) => Promise<CapturedMemoryInput>;
  render(input: CapturedMemoryInput): Promise<CurrentMemoryRendering>;
  prepareProjectionMemory(): Promise<ProtectedProjectionMemory>;
  checkWindow(start: string): Promise<void>;
  prepareSource<M>(memory: M, state: Pick<ProjectionState, "checkpoint">, saved: ProjectionSourceBinding | undefined, check: () => Promise<void>, selectedTurnCount?: number): Promise<ProjectionSourcePreparation<M>>;
  expose<T>(manifest: InputManifest, digest: string, check: () => Promise<void>, consumer: () => T | Promise<T>): Promise<T>;
}): ProjectionScopeAccess {
  const ownerContext = hooks.prepareOwnerContext ? {
    prepareOwnerContext: () => hooks.supervise(async (): Promise<PreparedOwnerContext | undefined> => {
      const prepared = await hooks.prepareOwnerContext!(); hooks.live();
      if (!prepared) return undefined;
      const check = async () => { await hooks.checkWindow(prepared.checkpoint.start); await prepared.renew(); hooks.live(); };
      // Empty accepted coverage or known source incompatibility means no removal
      // proof, not no owner context. Invalid/denied reads still throw and fail raw.
      const source = prepared.replacementProof?.status === "bounded_proof_not_attempted" || prepared.checkpoint.current === prepared.checkpoint.start ? undefined
        : await hooks.prepareSource(prepared, { checkpoint: prepared.checkpoint }, undefined, check);
      await check(); hooks.live();
      return Object.freeze({ identity: prepared.identity,
        ...(prepared.replacementProof ? { replacementProof: prepared.replacementProof } : {}),
        ...(source?.status === "prepared" ? { correspondence: source.bundle.correspondence } : {}),
        expose: <T>(consumer: (text: string) => T) => hooks.supervise(async () => {
          await check(); hooks.live();
          const result = await hooks.expose(prepared.manifest, prepared.digest, check, () => {
            hooks.live(); return consumer(prepared.text);
          });
          await check(); hooks.live(); return result;
        }) });
    }),
  } : {};
  // Object identity belongs to this one scope invocation, not to the stored archive.
  const prepared = new WeakSet<PreparedSelectedProjection>();
  const candidates = new WeakSet<ProtectedProjectionMemory>();
  const sources = new WeakSet<PreparedProjectionSource<ProtectedProjectionMemory>>();
  const baselines = new WeakMap<SelectedProjectionPreparation, SelectedProjection>();
  async function prepareProjectionMemory(): Promise<ProtectedProjectionMemory> {
    hooks.live();
    if (hooks.legacyReplacement === false) return unavailable();
    return hooks.supervise(async () => {
      try {
        const value = await hooks.prepareProjectionMemory();
        const rendering = validateMemoryRendering(value.rendering, value.input);
        const memory = Object.freeze({ state: value.state, input: value.input, rendering });
        await hooks.checkWindow(memory.state.checkpoint.start);
        hooks.live(); candidates.add(memory); return memory;
      } catch { return unavailable(); }
    });
  }
  function prepareProjectionSource(memory: ProtectedProjectionMemory, selectedTurnCount?: number): Promise<ProjectionSourcePreparation<ProtectedProjectionMemory>> {
    hooks.live();
    if (!candidates.has(memory) || (selectedTurnCount !== undefined && (!Number.isInteger(selectedTurnCount) || selectedTurnCount < 1 || selectedTurnCount > 64))) return unavailable();
    return hooks.supervise(async () => {
      const result = await hooks.prepareSource(memory, memory.state, undefined, () => hooks.checkWindow(memory.state.checkpoint.start), selectedTurnCount);
      if (result.status === "prepared") sources.add(result.bundle);
      return result;
    });
  }
  function revalidateSelectedProjectionSource(memory: PreparedSelectedProjection): Promise<ProjectionSourcePreparation<PreparedSelectedProjection>> {
    hooks.live();
    if (!prepared.has(memory)) return unavailable();
    const state = memory.selected.manifest.state;
    return hooks.supervise(() => hooks.prepareSource(memory, state, memory.selected.manifest.source, async () => {
      await hooks.checkWindow(state.checkpoint.start);
      await check({ processingStart: state.checkpoint.start, selected: memory.selected });
    }));
  }
  async function selected(): Promise<SelectedProjection> {
    try {
      hooks.live();
      const reply = await hooks.readSelected();
      hooks.live();
      return reply;
    } catch { noteProjection(hooks.noteFailure, "SELECTED_READ"); return unavailable(); }
  }
  async function check(expected: SelectedProjection) {
    const latest = await selected();
    if (!same(latest, expected) || latest.selected?.manifest.policyBinding !== hooks.revision) {
      noteProjection(hooks.noteFailure, "SELECTED_CURRENT", "MISMATCH"); return unavailable();
    }
    hooks.live();
  }
  async function prepareSelectedProjection(): Promise<SelectedProjectionPreparation> {
    return hooks.supervise(async () => {
      let phase: ProjectionFailureSite = "SELECTED_READ";
      try {
        const captured = await selected(), saved = captured.selected;
        function own(value: SelectedProjectionPreparation): SelectedProjectionPreparation {
          baselines.set(value, captured); return value;
        }
        if (saved === null) return own(Object.freeze({ status: "no_selection" }));
        // Do not hydrate or reuse a source-scoped S1 in the owner-bound path,
        // even when its policy revision and native correspondence still match.
        if (hooks.legacyReplacement === false) return own(Object.freeze({ status: "unusable", reason: "legacy_memory" }));
        if (saved.manifest.policyBinding !== hooks.revision) return own(Object.freeze({ status: "unusable", reason: "policy_changed" }));
        // Validate the COMPLETE exposure inventory before issuing any body reads.
        phase = "MANIFEST"; hooks.manifest(saved);
        phase = "SAVED_BODY"; const input = await hooks.capturedMemoryInput(saved.manifest.state.snapshot);
        phase = "RENDER"; const rendering = validateMemoryRendering(await hooks.render(input), input);
        const expected = saved.manifest.rendering;
        if (expected.orderingVersion !== "source-end-creation-v1" || !same(rendering.selectedIds, expected.selectedIds)
          || rendering.rendererVersion !== expected.rendererVersion || rendering.estimatorVersion !== expected.estimatorVersion
          || rendering.textSha256 !== expected.textSha256 || rendering.emittedBytes !== expected.emittedBytes
          || rendering.estimatedTokens !== expected.estimatedTokens) return unavailable();
        // Independently bind the payload passed to policy and consumer.
        if (createHash("sha256").update(rendering.text).digest("hex") !== saved.manifest.rendering.textSha256) return unavailable();
        await check(captured);
        const memory = Object.freeze({ selected: saved, input, rendering });
        prepared.add(memory);
        return own(Object.freeze({ status: "prepared", memory }));
      } catch { noteProjection(hooks.noteFailure, phase); return unavailable(); }
    });
  }
  async function saveProjection(source: PreparedProjectionSource<ProtectedProjectionMemory>, baseline: SelectedProjectionPreparation): Promise<ProjectionSaveOutcome> {
    const failed = (effect: "not_issued" | "not_saved" | "saved" | "unknown"): ProjectionSaveOutcome => Object.freeze({ status: "unavailable", effect });
    try {
      hooks.live();
      const captured = baselines.get(baseline);
      // Identity tests precede input inspection and all authority/storage awaits.
      if (!sources.has(source) || !captured || !candidates.has(source.memory)
        || captured.processingStart !== source.memory.state.checkpoint.start) return failed("not_issued");
      const request = captureSaveProjection({ selectionId: randomUUID(), expectedPredecessor: captured.selected?.head ?? null,
        state: source.memory.state, bodies: source.memory.input.bodies, source: source.source, policyBinding: hooks.revision }, hooks.scope);
      const digest = projectionRequestDigest(request), manifest = hooks.saveManifest(request);
      return await hooks.supervise(async () => {
        let issued = false, receipt: ProjectionSaveReceipt | undefined;
        async function verify(head: ProjectionHead | null, saved = false) {
          await hooks.checkWindow(request.state.checkpoint.start);
          const latest = await selected();
          if (latest.processingStart !== request.state.checkpoint.start || !same(latest.selected?.head ?? null, head)
            || (saved && (latest.selected?.manifest.policyBinding !== hooks.revision || latest.selected.manifest.requestDigest !== digest))) return unavailable();
          hooks.live();
        }
        try {
          await verify(request.expectedPredecessor);
          await hooks.commit(manifest, request, () => verify(receipt?.head ?? request.expectedPredecessor, receipt !== undefined),
            () => { issued = true; }, value => { receipt = value; });
          if (!receipt) return unavailable();
          await verify(receipt.head, true);
          return Object.freeze({ status: "saved", head: receipt.head, requestDigest: digest });
        } catch {
          if (receipt) return failed("saved");
          if (!issued) return failed("not_issued");
          // commit joins its local effect, including a lost reply. Never retry the write.
          let saved: SavedProjection | null;
          try { saved = await hooks.readSaved(request.selectionId, digest); }
          catch { return failed("unknown"); }
          if (saved === null) return failed("not_saved");
          try {
            await verify(saved.head, true);
            if (saved.manifest.policyBinding !== hooks.revision) return failed("saved");
            return Object.freeze({ status: "saved", head: saved.head, requestDigest: digest });
          } catch { return failed("saved"); }
        }
      });
    } catch { return failed("not_issued"); }
  }
  function exposeSelectedProjection<T>(memory: PreparedSelectedProjection, consumer: (text: string) => T | Promise<T>): Promise<T> {
    hooks.live();
    if (!prepared.has(memory) || typeof consumer !== "function") return unavailable();
    return hooks.supervise(async () => {
      try {
        const expected = Object.freeze({ processingStart: memory.selected.manifest.state.checkpoint.start, selected: memory.selected });
        const verify = () => check(expected);
        await verify();
        const manifest = hooks.manifest(memory.selected), digest = memory.rendering.textSha256;
        const result = await hooks.expose(manifest, digest, verify, () => consumer(memory.rendering.text));
        await verify();
        return result;
      } catch { noteProjection(hooks.noteFailure, "EXPOSURE"); return unavailable(); }
    });
  }
  return Object.freeze({ ...ownerContext, scope: hooks.scope, prepareProjectionMemory, prepareSelectedProjection, prepareProjectionSource, revalidateSelectedProjectionSource, saveProjection, exposeSelectedProjection });
}
