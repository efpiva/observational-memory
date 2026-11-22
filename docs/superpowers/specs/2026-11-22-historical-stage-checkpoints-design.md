# Historical Observer/Reflector checkpoints

Status: implementation intent approved on 2026-11-22. The user confirmed runtime-owned observed/reflected checkpoints after successful persistence. This document records the implementation boundary; it does not claim historical ingestion or model qualification is complete.

## Outcome

Old and new session evidence use the same background Observer and Reflector, the same restricted ephemeral workers, and the same source/policy, recorder, prepared-input and clean-terminal checks. The runtime, not the model, marks processing complete. Observer outputs and its checkpoint commit together. Reflector outputs and its checkpoint commit together. Clean-empty examination advances its stage; missing input, incomplete work, errors and unconfirmed writes do not establish success. A later Reflector failure cannot undo a saved Observer result.

OM evidence remains in the session-scoped plugin database. No new markers are written into the native OpenClaw transcript, and historical messages are never fabricated as accepted-turn callbacks.

## Current evidence and boundaries

At source baseline `871fcab`, `store/progress.rs` prepares accepted deliveries using `AdmissionTarget`, `AcceptedOrigin`, capture revisions and processing windows. Its Observer/Reflector commits already implement independent atomic stage progress. Ordinary records immediately participate in birth-window membership, and ordinary recall/index/projection readers query those records. Merely marking an imported record inactive would not isolate an unvalidated import.

The public OpenClaw 2026.11.5 loader successfully exported a cold retained history and a much larger direct history from disposable full database copies. The protected originals were unchanged. Unique IDs and continuous parent chains establish the shape of those retained exports, not original-history completeness or successful historical turn acceptance. Some entries are custom notices, delivery copies or failed attempts; large tool payloads must not be silently truncated. Source selection is adapter policy, not a database inference from `stopReason` or role.

## Selected architecture

### One stage pipeline, a distinct historical origin

Keep the accepted-delivery path intact. Add a scope-local historical import namespace in the existing managed SQLite database. Import descriptors, source payloads, historical results and progress are not ordinary accepted sources, records, membership, vectors or projection manifests.

A historical descriptor identifies an exact OM scope, import ID, versioned source format/profile, immutable snapshot digest, entry count and byte count. The imported source is labelled `historical_snapshot` with `acceptance_unknown`. Its ordinal is snapshot order, not a fabricated native sequence or accepted revision. Native IDs, parent metadata and timestamps remain attached to the exact original bytes as adapter assertions, not authentication. The core owns content digests and exact binding checks. Citable IDs bind scope, import, snapshot, ordinal and event digest; native entry/parent IDs remain separate origin metadata, with `SourceReference.sequence` and `parent_entry_id` unset rather than implying native ancestry for these derived IDs.

Raw entries enter in bounded, contiguous pages. Identical explicit re-delivery is idempotent; conflicting bytes, metadata or ranges refuse. The snapshot digest and byte count cover each exact UTF-8 event followed by one LF byte, not arbitrary export-file framing. Seal streams and verifies that ordered input and saves sealed state within one existing-style SQLite transaction. It does not add an application lock or retry. Only a complete manifest whose bytes and digest match its descriptor can be sealed for processing. No source action is replayed. Publication checks the still-live managed scope in its transaction.

### Isolated results and progress

Historical results reuse `MemoryRecord`, `SourceReference`, classification and recorder validation, but live in import-keyed tables. Citations resolve only within the exact import and prepared batch. Reflector parents must be already committed historical observations from that import. Results never enter ordinary recall/search/orientation or native-prefix replacement as a side effect of saving.

Progress is import-local and stage-specific, not a modification of the live `processing_start` or `processed_through` fields. Each Observer commit covers a contiguous prepared source range and persists the per-entry disposition: examined evidence or an explicit supported exclusion. Excluded source is accounted for but never described as examined. Unknown or unsupported content stops the affected range. Every required part of an entry must be complete before an eventual fragmented path can advance past it; whole-entry-only preparation initially refuses an input that cannot fit.

Each Reflector commit covers a finite ordered page of committed observations. Reading or citing an observation alone does not mark it reflected. The same commit saves its examination checkpoint and each examined observation's first Reflector revision even when the model returns zero reflections. This write-once metadata lets exact reads validate older cuts rather than infer their examination state from the current frontier. Newer intake or unrelated live work does not stale a valid historical stage solely by changing the ordinary scope revision.

Historical result enumeration retains one finite cut across pages. A continuation must supply that cut and cannot include newer records or newer examination state. Header reads remain metadata-only. A separately authorized record-body read verifies the selected payload and bounded citation metadata without hydrating original source JSON; explicit source reads retain original-payload integrity verification. These are accepted HIST-001 through HIST-003 review repairs, not an expansion of reader authority.

For an uncertain database result, do not rerun inference or issue another write automatically. Read the exact saved batch/progress identity. A known saved result is preserved; unresolved outcomes remain labelled unconfirmed.

### Background execution and lifecycle

The OpenClaw adapter authorizes historical source access and model egress. Historical container, event and eventual fragment reads need their own exact-manifest authorization; accepted-delivery access does not authorize them. It constructs the candidate from exact saved source bytes, then calls the existing `runStage` worker. Reuse the existing per-session service/coordinator exclusion and capacity limit; do not introduce an import scheduler, actor lane, mutex, or synchronization queue. Reads and SQLite work remain bounded and off the Node event loop. SQLite's existing zero-wait transaction behavior remains unchanged.

A normal later wake can continue from durable import checkpoints. Worker failure publishes no draft. Source-session deletion revokes access, settles issued effects under the existing lifecycle, and removes import data with the rest of that exact locator. Best-effort reset retains historical evidence and does not relabel it as new live input. Reset and source-policy changes do not implicitly activate it in a successor context.

### Validation and same-session use

First validate the pipeline in isolated state with small supported synthetic inputs, then preserved real histories. Account for every selected source entry, explicit exclusions and unprocessed ranges. Separately assess factual fidelity, corrections, dates, decisions, unresolved work and provenance against originals. Complete source examination is not proof that every fact survived in the memory.

The migration endpoint includes validated use within the originating session. That integration must preserve historical origins and remain distinct from authority to remove native raw history. This first storage deliverable neither exposes nor adopts import results. The existing core tests and current worker qualification are reusable prerequisites, not evidence that this new path has run.

## Compatibility and operational constraints

- Preserve the nine scope dimensions, managed locator identity and retirement checks.
- Schema changes must refuse older databases without mutation. The initial historical schema was 13; the accepted examination-metadata repair advances development storage to 14 and refuses schemas 1–13 without migration. Do not upgrade or replace the existing Beacon OM database as part of source implementation. Use a new disposable test database for the new schema and preserve the old one.
- Do not change accepted-turn wire semantics, worker tools, fallback behavior, package versions or public releases merely to add storage.
- No source transcript mutation, private SDK imports, host patches, new credential routes, deleted archive restoration, cross-session memory or public publication.
- The approved targets remain the actual direct conversation and topics. A separately routed canonical-main group is not implicitly included.
- Parent owns design, coordination and validation. Subagents implement and report focused evidence. Each behavior-complete deliverable receives one independent review; individual tasks do not create review gates.
