# Session migration reconciliation and Responses-only direction

**Original requirement, controlling for installed recovery:** use the [checkpoint-and-redo contract](../../architecture.md#recovery-contract) for both historical and live input. A later ordinary wake can recompute unfinished work after exact durable readback. An abandoned attempt must not consume recovery permission; old completed deliveries must not exhaust a session-wide limit. No blind write retries or application locks. Older pilot launch restrictions apply to those operations, not to normal plugin wakes.

Status: parent-authored design reconciliation under the confirmed installed-plugin, configuration-enabled on-demand backfill objective. Eduardo clarified that each session already owns its observations/reflections and confirms backfill should work as if its retained history had originally been processed by OM, yielding rich session-local history. The historical/live integration below implements that requirement; it is not a new cross-session sharing feature or an outstanding product-approval gate. The concrete interfaces and implementation plan below passed independent Sol/xhigh review `700b1066-5706-420` with no material findings. Native qualification remains separate. Responses-only remains directed, and no private candidate-adoption workflow is approved. The original execution Goal was last verified paused at revision 11 after an advisor read-authority failure. Parent Plan/TODO/Goal reads now return `context_unavailable`; no Resume or canonical update is claimed. This coordination fault does not retract the user's objective. Old pilot runs and unknown-effect holds are not resumed by implication. Audit baseline: `f2b92783`; latest inspected implementation: `b2d66f9`. Preserve existing source edits, historical records and failed-run evidence.

## Required outcome

**User clarification:** migration must be ordinary installed-plugin behavior, enabled through plugin configuration permitting reprocessing/migration of existing OpenClaw sessions. There is nothing special about the Beacon run: it must test that production path, not a private importer, driver substitution or manual candidate-adoption workflow. Internal staging, if necessary, must be part of normal plugin operation rather than a test-specific product requirement.

Prove that enabling the plugin and its existing-session migration setting lets an existing session process its full retained eligible history through the intended prompts and native agent loops, maintain its observation/reflection memory under configured pressure/target rules, save recoverable progress, and continue with future interactions in the same session. One successful partial batch, an addon test, or a staged import is not this outcome.

The user explicitly selected lazy on-demand activation: plugin installation alone must not start a fleet migration; a normal message such as "hi" activates migration for its existing session when the setting permits it. The configuration section below selects `backfill.enabled: false` by default for initial processing and defines pause/resume behavior. Deliberate rebuilding of already-processed memory remains unsupported. A restart resumes saved progress rather than reprocessing completed history on every launch.

### Confirmed backfill behavior

- Process the retained eligible original sources in their validated source order, from the earliest retained evidence. Earlier committed memory supplies bounded orientation to later batches; do not generate isolated summaries with empty orientation or let future input leak into earlier processing.
- Use the ordinary Observer, Reflector, observation-maintenance and reflection-maintenance behavior as the history accumulates, including the same configured pressure/target rules. Preserve inactive records and provenance under the existing retention contract, rather than retaining only a final summary.
- Continue live accepted turns in that same exact session's memory. New arrivals can be durably captured while history drains, but the history/live cut and overlap must prevent double-processing or loss of source order.
- Preserve source-time chronology, corrections, qualifications, unresolved work and evidence links. Distinguish original event times from the present time at which backfilled records are generated; do not fabricate historical model execution or acceptance.
- Resume durable event/fragment and stage progress after restart. Do not rewind the existing unaccepted pilot or silently adopt its records.
- "As if originally processed" means the same incremental memory behavior, not identical nondeterministic model outputs, reconstructed missing originals, historical action replay or a guarantee of perfect fact retention. Validate examination, budgets and semantic fidelity separately.

Controlled Beacon acceptance requires all automatic cron scheduling disabled. Fresh container readback on 2026-11-24 UTC found `cron.enabled: false` in the rehearsal config, default config, and all inspected historical validation configs, and no OpenClaw/Node process under any UID. No cron mutation was necessary; definitions and prior evidence were preserved. Do not manually run jobs or enable scheduling for the acceptance test. These profiles currently have channels disconnected, so actual Telegram delivery must be enabled only on the exact controlled target without competing consumers.

Target ambiguity to resolve before a trigger: the preserved inventory's Telegram direct session (n129) has 35,789 events / 163,707,937 raw UTF-8 bytes (~156.12 MiB); canonical `agent:main:main` (n000) routes to group topic 1 and has 1,336 events / 8,689,159 bytes (~8.29 MiB). These are distinct retained sessions, not aliases. Counts come from the preserved inventory, not a new live database query; no SQL was opened by the cron check.

The original design already specifies:

- Lazy per-session historical activation and a finite retained-history target, not a fleet scan (sections 1 and 7).
- Observer and Reflector with bounded existing-memory orientation (Selected direction and section 4).
- Observation maintenance and reflection maintenance using the same scoped memory, provenance and soft-membership rules (sections 4 and 7).
- Shared rendered-memory pressure/target defaults of 12,000/8,000 estimated tokens. These are pressure rules, not independent per-kind hard caps or automatic truncation (section 9).
- Separate atomic stage checkpoints, clean-empty outcomes, source/fragment accounting and recovery from saved progress (sections 5–7).
- Same-session recall and context use after recovery; native raw-prefix replacement needs its own source correspondence, not merely a historical checkpoint (sections 4 and 6).

The historical persistence design dated 2026-11-22 intentionally introduced an isolated import as a first storage deliverable. It explicitly deferred ordinary-memory exposure and adoption. That was a staging boundary, not a replacement for the migration endpoint.

## Verified implementation split

`packages/openclaw/src/index.ts` constructs the normal `createMemoryDriver`: extraction followed by observation and reflection maintenance. Normal extraction in `stage-driver.ts` reads existing-memory orientation for both stages.

The private pilot uses `RegistrationDependencies.createDrive` to substitute `createHistoricalStageDriver`. That driver prepares one bounded historical Observer work unit and one Reflector page, saves their checkpoints, and yields. Both requests explicitly use `orientation: []`. It never invokes the normal budget-maintenance composition.

Historical persistence/access supports sealed sources, independent checkpoints, fragments and exact historical reads. Its current interface is not a drop-in `SessionScopeAccess` for maintenance: ordinary membership, active-memory accounting, vectors, provenance tools and selected projections target ordinary records. Calling the existing maintenance function after the historical driver would inspect the wrong memory set. This requires a common memory-store integration, not only one extra function call. The ownership boundary below is the implementation direction for the confirmed session-local requirement; it is not yet implemented.

The read-only contract audit (`18b45797`) found two additional concrete gaps, independently checked by the parent:

- `observer.batchMaxTokens` appears in configuration parsing/schema/tests but is never consumed by extraction. Historical preparation uses fixed16-event/2MiB raw and64KiB rendered-source bounds (`host/historical-access.ts:106–129`), not the configured source-token policy.
- At the audit baseline, live `readOrientation` used an all-or-refusal64record/64KiB read, stalling extraction before maintenance above that count. This defect is now repaired in `5e803064`: extraction reuses protected complete-memory accounting and the existing Rust whole-record orientation selector. The selected subset remains bounded to64records/64KiB. All72 focused tests and typecheck passed; independent review `931af7c2` found no material findings and parent accepted the local milestone. Historical orientation and runtime qualification remain unfinished.
- Historical empty orientation is enforced twice: the driver supplies it and Rust `stage_candidate.rs:221–225` rejects provenance-bearing candidates with nonempty orientation. Supporting historical orientation changes that explicit candidate contract and its tests.

| Requirement | Current state | Missing acceptance |
| --- | --- | --- |
| Native Observer/Reflector and durable stages | Implemented; real partial Beacon runs | Full finite-source run on one coherent build |
| Source fragments and restart | Implemented; focused synthetic/addon tests | Real oversized-event completion and resumed checkpoint |
| Active orientation | Live bounded selection repaired and reviewed in5e803064; historical still forbidden | Historical orientation over the same memory used for maintenance |
| Budget maintenance | Ordinary driver only; Responses accounting locally implemented and reviewed | Native Responses qualification and common historical/live integration |
| Observer source-token setting | Parsed but unused | Enforced source/orientation/output envelope |
| Migration trigger | Private intake/wake and driver override | Production per-session finite-history intake/drain |
| Historical recall/search/context | Deliberately isolated | Origin-preserving selection and same-session readers |
| Historical-to-live handoff | Separate paths | Explicit finite cut, overlap accounting and continued normal driving |

No unsupported navigation/media or oversized structured evidence should be silently skipped to claim full traversal. The n114 snapshot's parser compatibility is already established; larger direct-history source support remains to be demonstrated.

## Evidence boundaries

Real Beacon Observer/Reflector execution and saved checkpoint progress exist. The latest audited topic import has all 783 retained events staged, Observer progress through event134 (next135), Reflector revision9, and53 saved records:40observations and13reflections. The previous checkpoint had34observations/11reflections; the final bounded pass added6/2. These are record counts, not API-call counts. A separate earlier live-turn test saved4captures,7observations and1reflection; do not combine it with the topic counts.

Private evidence: `n114-resume-01-fidelity-review/verification.private.json`, `n114-single-pass-01-fidelity-review-v3/verification.private.json`, `n114-single-pass-proxmox-export/arrival-01/files/evidence/result.json`, and `beacon-worker-owned-871fcab-results/{summary.safe.json,verification.safe.json,results.md}` under the existing private migration root. The latter establishes the wake-turn provider/model, not a per-worker API-protocol receipt. Parent inspected the exact packet's `prepare.py:36,114–115`: it configures `github-copilot/gpt-6-luna`, no fallback and the native OpenClaw runtime for the dedicated worker. Existing receipts do not independently establish each historical worker's wire endpoint/API. Do not equate configuration, successful stage execution and provider-wire evidence.

This is partial processing and integrity evidence. All saved records remain unaccepted for normal use because reviews found material semantic losses.

The earlier worker refusal at event120 has no recoverable detailed cause. The later call processed events120–134 successfully. Improved diagnostics make a future failure more informative but do not retroactively diagnose or repair that earlier result.

Source selection and rendering preserved the reviewed missing qualifications in offline reconstructions. That narrows the fidelity issue but does not prove original provider consumption. A synthetic old/new prompt comparison showed no demonstrated improvement. Completing the full processing test and accepting semantic quality are separate milestones; existing quality findings must remain visible, not repeatedly gate every next batch.

The public/restricted alpha's canned-provider evidence must not be reported as real-model or full-maintenance qualification. API audit `8288ddda` confirms the Completions restriction was a parent-selected initial qualification profile, documented in original commit709f235 and implemented inb07adc0, then copied into the release rootb7adc03. The original `docs/reference/maintenance-worker-accounting-contract.md` explicitly narrows the target to a measured standard HTTP text/tool fixture. It does not record user approval of a Completions-only product. Parent independently read that contract and the production gates.

The native synthetic maintenance campaign exercised28selected checks with23canned HTTP model calls and3embedding requests. That showed restricted tool-loop/accounting behavior, not real Luna maintenance, maintenance publication/pressure dispatch, or full migration. Real Beacon historical runs exercised Observer/Reflector through the host native worker. There is no OM generation HTTP client that secretly converts all extraction into Completions.

Work so far produced real reusable components: packaged Rust/Node-API persistence, accepted-turn capture, restricted workers, checkpoint/restart behavior, historical decoding and fragments, and source-integrity checks. However, the effort repeatedly shifted into private operation/audit wrappers and partial fidelity experiments before connecting and exercising the whole migration product. That sequencing, plus accepting a narrow Completions test profile without qualifying the selected Responses route for maintenance, explains the current gap. It is an engineering delivery gap, not an absence of an original migration requirement.

Preservation checks for a future run must distinguish immutable transcript/source preservation from mutable host bookkeeping. Keep the prior strict audit and its unexplained control-row delta unchanged. Do not claim that result passed, but do not require solving an unrelated historical control-row cause as a universal precondition to a fresh isolated end-to-end migration test.

## Responses-only scope

Remove OM-owned positive Completions execution/qualification profiles and fixtures. All four OM model stages must use the host's supported Responses route with no Completions fallback. Retain the native OpenClaw agent loop, restricted stage tools, clean-terminal checks and atomic stage publication; do not build a parallel HTTP agent loop.

Migrate the API-specific acceptance contract, not just its name. At the audit baseline `f2b92783`, blockers were `maintenance-worker-input.ts:103–146` (API equality, text/tool-only messages, blanket diagnostic rejection), `:38–45,148–173` (strict40 IDs), and `maintenance-pass.ts:164–175` (the exact strict40 receipt profile). That baseline refused standard Responses text signatures, terminal diagnostic metadata and tool-identity forms. The local implementation milestone below replaces those restrictions and adds route evidence to both extraction and maintenance; it is not native qualification.

Use the native host's Responses implementation, including its reasoning/tool continuation behavior. Adapt OM's bounded tool-delivery/result validation and API evidence to the native representations; do not recreate transport or impose an arbitrary signature-free text-only protocol. Test ordinary reasoning/text-signature metadata, tool/result correlation, corrected tool arguments, usage availability, output/context bounds, incomplete/refused outputs and cancellation. Treat host hooks as observations, not proof of every serialized provider input or a pre-send gate. Bounded estimates, provider usage and actual bytes remain different quantities.

Convert positive `maintenance-worker-input.test.ts`, `maintenance-worker-test-fixture.ts`, worker/pass assertions, the alpha provider's `/v1/chat/completions`/chunk format and its request/preservation oracles to Responses. Retain negative refusal tests where useful. Core candidate/recorder/store contracts are transport-neutral; preserve historical source bytes that happen to name an older API and immutable prior evidence. Third-party host dependencies and the separate embeddings protocol are not Completions implementation to delete.

The concrete Responses worker plan is [2026-11-23-responses-workers.md](../plans/2026-11-23-responses-workers.md). Tasks 1–2 are committed as `4b9be0c5`, locally validated, independently reviewed without material findings, and parent-accepted. Task 3's canned Responses transport and wire oracles are committed as `b2d66f9`, with 13 focused tests and seven syntax checks passing. Independent review `9a52192a-4742-439` found no material findings, and parent accepted the local deliverable. All three local Responses tasks are complete. This does not establish native transport, real Luna maintenance or installed-plugin migration.

## Approaches considered

1. Continue the extraction-only pilot to event783. This answers whether two stages can traverse the history, but still does not test the budgeted migration product. Not recommended as the main next deliverable.
2. Complete one origin-aware memory pipeline for historical and live work, invoked by the installed plugin's migration configuration. Reuse existing core algorithms for orientation, maintenance, provenance, membership and rendering. Preserve historical provenance rather than fabricate accepted deliveries. Recommended direction: generalize the shared result engine while retaining separate historical/accepted raw-source stores. An internal workset is one storage option, not a requirement for a separate user-facing candidate-generation or approval process.
3. Build a second historical maintenance/activation engine. This duplicates behavior and qualification and is not recommended.

A fresh candidate rebuild from event0 is preferable for the completed-pipeline acceptance run. Preserve the current135-event import as evidence; do not rewind or rewrite it. Resuming at135 would omit the intended orientation/maintenance behavior for the first135 events and would not demonstrate a complete replay using one coherent pipeline.

## Common session-memory ownership: confirmed architectural direction

This section replaces the earlier private-candidate/selection proposal. That proposal was never approved. The installed plugin must not require manual adoption or a separate historical maintenance engine.

### Evidence and alternatives

Read-only Astra consultation `7fe59c17-28d2-4e3` compared common records within an existing source scope with a generation-independent memory owner. Parent verified the central claims directly against baseline `5e803064`:

- Accepted capture passes the host admission generation to `acquire` (`host/accepted-capture.ts:93–109`). Acquisition uses the existing managed-session lineage/epoch but includes the generation in the stored scope identity (`store/runtime.rs:347–370`). A null generation is distinct from every concrete generation, not a wildcard (`records.rs:5–18`).
- Ordinary records use `(scope, id)` and progress uses `(scope, processing_start, stage)` (`store.rs:873–883,937–954`). A generation change therefore creates a different record pool even when the exact session owner is unchanged.
- Source positions currently require accepted-delivery origins and segment 1 with no fragments (`store/progress.rs:866–909`). Rendering compares those capture coordinates with record creation revisions (`memory_render.rs:200–213`). These are accepted-source assumptions, not generic historical ordering.
- Observation-maintenance eligibility reads the ordinary Reflector frontier for the record's birth window (`store/membership.rs:798–821`). Historical eligibility instead depends on completed source events, including all fragments.
- Reset currently derives each processing window from its latest accepted capture (`store/runtime.rs:425–448`). Historical-only progress could change while that value remains zero.
- Projection currently requires generation-bearing accepted state (`store/projection.rs:92–110`). Sharing memory must not turn a historical examination checkpoint into native-prefix coverage.

**Alternative A: extend records within each existing source scope.** This can support both source types within one exact scope, but it does not provide one budget, membership state or consolidation graph across historical null-generation and live concrete-generation scopes. Unioning reads would leave those writes separate. Pinning one arbitrary source scope as a permanent destination would add routing associations while giving that source scope a second meaning.

**Selected direction: one automatic memory owner per exact managed session.** Use the existing managed-session identity, independent of source generation, for the common result store. Preserve the complete source scopes on every input association. This refactors internal persistence to fulfill the confirmed one-session/one-memory-pipeline requirement. It does not merge sessions, record kinds or authorization domains. Parent must settle and review the concrete interface and transition contract before implementation; no additional approval of session-local memory itself is required.

### Minimal ownership and flow

The memory owner is the existing persistence domain plus native session locator, lineage and plugin epoch:

`(persistence_domain, host_namespace, agent_id, native_store_id, session_key, session_id, lineage_id, plugin_scope_epoch)`

Create one common memory set for that owner. Its owning row supplies the identity; do not add a candidate catalog, user-selected worksets or a generic workspace framework. A replacement session ID or retired lineage cannot inherit the prior set merely by using the same key. This identity does not claim a host lifecycle discriminator that the public API lacks.

Keep `ScopeIdentity` unchanged for sources. Historical snapshots/events/fragments and accepted captures retain their exact nine-field scopes, distinct origins and independent checkpoints. A durable association links an authorized source to the exact memory owner and processing window. Equality of the owner never grants permission to read all its sources: body reads, model disclosure and publication still require operation-specific source and destination policy checks.

Generalize the existing record, provenance, membership, indexing, accounting and rendering implementation to that common owner. Do not copy records at completion or build a parallel historical maintenance implementation. Every successful Observer/Reflector stage atomically saves its common records or clean-empty result with its origin-specific checkpoint. Later stages failing cannot erase earlier saved progress.

Use three distinct coordinates:

1. Common record creation revision/ordinal for immutable ancestry and finite enumeration.
2. Typed source positions for historical snapshot/ordinal/fragment or accepted source-scope/capture/message order. Their durable ordering association is not native chronology, acceptance or overlap proof.
3. Source-specific examination evidence for maintenance eligibility. Partial historical events remain ineligible for Reflector until completion; later consolidation inherits the exact parents' examination evidence.

All four stages, bounded orientation and pressure accounting operate on this same memory set. Newly committed records can become progressively available through ordinary same-session policy; whole-history completion is not an exposure requirement. This ordinary same-session behavior does not accept the known-defective pilot records, which remain isolated and untouched.

### Source-backed interface map

The bounded read-only map at `b2d66f9` identifies the following coupling. These are implementation facts, not runtime qualification. Parent spot-checked `records.rs`, `store/runtime.rs`, `store/progress.rs` and `stage_candidate.rs` against the report.

| Current boundary | Invariant to preserve when separating memory ownership from sources |
| --- | --- |
| `crates/om-core/src/records.rs:5–18,73–103`: nine-field `ScopeIdentity`; bare `SourceReference`; records have no owner field | Keep the exact source identity. A common memory record must resolve each terminal citation through its actual source scope and origin, not infer them from its destination. |
| `crates/om-core/src/store.rs:124–155,417–508,869–934`: one handle/key governs records, sources and graph foreign keys | Use one exact managed-session owner for result records and memory-parent edges. Terminal source associations must remain explicit and verifiable in the same database. |
| `store/progress.rs:78–126,208–406`: accepted commits reconstruct the prepared input and atomically save records, positions and checkpoint | Add an explicit destination-owner/window binding without changing the source input or its checkpoint. Clean-empty commits and duplicate reconciliation retain the same guarantees. |
| `store/history/stages.rs:760–797,831–1019` and `store/history/fragment_stages.rs:429–529`: historical output is import-local | The production path must commit ordinary owner-bound results and the exact historical event/fragment checkpoint together. Preserve the old isolated pilot path as evidence, not automatically selected memory. |
| `stage_candidate.rs:44–77,188–240` and `recording.rs:25–43,195–257`: all evidence/orientation uses one source scope; historical orientation is explicitly rejected | Distinguish the invocation's memory owner from individually scoped source references. Supply bounded prior owner-memory as noncitable orientation; do not relabel old-generation records or invent a common source generation. |
| `store/membership.rs:291–417,798–972`: membership, pressure and examination are source-scope/window-local | One owner/window supplies active membership and pressure. Maintenance eligibility must still prove Reflector examination of the exact observation and its ancestry, including completion of fragmented source events. |
| `store/exact_read.rs:22–42,80–156`, `store/index.rs:7–180`, `memory_render.rs:24–48,144–214` | Preserve metadata-first body reads, header/payload binding, immutable vectors and complete-or-refusal accounting, now over the owner's one memory pool. |
| `recall-reader.ts:10–15,40–104`: recursive reads assume a single source scope and accepted-source body APIs | Resolve memory parents within the owner; authorize each terminal historical event/fragment or accepted delivery in its own exact source scope before reading its protected body/container. |
| `store/projection.rs:93–112,181–237`: native replacement requires accepted-source correspondence | A common result pool must not weaken this rule. Historical results may supply same-session memory, but their existence cannot advance an accepted-source checkpoint or authorize removing raw messages. |
| `packages/core/src/runtime-store-wire.ts:23–58`, `stage-store-wire.ts`, `historical-store-wire.ts`, `membership-store-wire.ts`, `vector-index-wire.ts` | Carry owner and source bindings explicitly across the Rust/Node/TypeScript boundary. Do not retain an outer `scope` field with two meanings or weaken strict shape checks to accept both implicitly. |

This map rules out a superficial change that merely passes historical access to the existing maintenance function. The result graph, not only the driver, needs the common owner. It also rules out placing history into fabricated accepted captures or treating a null source generation as a wildcard.

Existing focused evidence to reuse covers stage rollback/clean-empty/altered-input refusal (`stage_progress_contract.rs:590–708`), historical progress isolation and citation binding (`historical_progress_contract.rs:1070–1239`), and the current historical-orientation rejection (`stage_candidate_contract.rs:57–111`). The last test must change deliberately with the new candidate contract. The inspection ran no tests and establishes no provider delivery or memory fidelity.

### Concrete ownership rules for the implementation plan

These rules refine the confirmed architecture. The initial-history cut and overlap algorithm below are selected for implementation and focused qualification; they do not permit guessing source identity.

1. **Typed identities, not relaxed scopes.** Introduce a result-owner identity with the eight managed-session fields listed above. Resolve it from the stored managed-session association, not an arbitrary caller-supplied scope with its generation removed. Keep `ScopeIdentity` as the nine-field source identity. Result reads and writes take an owner; source reads take the exact source scope. Stage publication takes both explicitly. Store checks must prove their managed-session association inside the same transaction.
2. **Explicit terminal provenance.** Memory-parent references remain `(owner, record ID)` and must predate the child. Terminal source references additionally name their exact source scope and typed origin: accepted delivery, historical event or historical fragment. Keep the existing per-origin IDs, digests and raw-container checks. Native event IDs remain metadata. Recursive recall follows the type-specific source route and renews policy before each protected read, including any full capture/container needed for integrity verification. Sharing the owner does not grant source access.
3. **One result stream, independent source progress.** Give all common records immutable owner-level creation coordinates and an owner-level birth window. Observer publication atomically advances only its prepared origin's cursor and saves common records or a clean-empty result. The ordinary common Reflector cursor examines newly created eligible observations in order. A historical partial-event barrier prevents moving past its uncompleted observations; later source work cannot leapfrog that barrier. When the event completes, the same Reflector can process those observations and save its common checkpoint. Do not copy separate historical Reflector outputs into ordinary memory or run two Reflectors over the same observations. Legacy import-local cursors remain evidence for the isolated pilot, not automatic inputs to this new stream.
4. **Preserve removal eligibility.** An observation's presence, citation, source examination or appearance in orientation does not authorize removal. Require its completed-source eligibility and actual common Reflector examination, including a clean-empty pass. Consolidations retain the exact examined-parent witness. Pressure uses the complete current owner/window view; orientation is a separately bounded whole-record selection. Reads, search, restore, consolidation and rendering all use that same owner and window.
5. **No stronger synchronization contract.** Keep Rust's existing per-session coordinator and bounded native operations. Do not add a lock, actor/channel lane, cross-process lease, second scheduler or contention retry. SQLite stage transactions still provide atomic record/checkpoint persistence and immediate contention refusal. A new accepted capture must not stale a stage merely by changing an unrelated source frontier. Reset keeps its best-effort semantics and explicit deletion keeps its existing effect-join requirements.

A single common Reflector cursor is an internal simplification of the shared loop, not a merger of source-progress authority: historical event/fragment completion and accepted-delivery examination remain distinct. Any per-origin status is derived from bound source-to-record associations and the common cursor; it cannot report accepted/native coverage from historical progress.

### Reset, deletion and projection

Keep memory identity stable across a best-effort reset, archive the prior active window, and retain exact recall/provenance under existing same-session policy. Represent the new active window with an OM-owned boundary, not a capture revision or invented native generation. Source cuts remain attached to their windows. A late old-window stage can save only to that window and cannot move current pointers backward. This does not add a reset barrier, application lock, contention retry or claim perfect reset-race handling.

Explicit deletion retains its separate exact-session revocation and retirement path, extended to the associated common records. A restart, cleanup callback or source generation change is not deletion authority.

Same-session context use and authority to remove raw messages remain separate. Historical memory must retain `historical_snapshot/acceptance_unknown`. Raw-history replacement still requires the accepted-source checkpoint and fresh native correspondence for the exact replaceable messages. A common memory revision, render, or historical checkpoint cannot substitute for that evidence.

### Public history-reader findings

The second bounded map (`ebdde47e-058f-46e`) inspected the pinned installed OpenClaw 2026.11.5 declarations and docs. Parent verified the public reader declaration and documented current-turn fence directly:

- `loadTranscriptEvents({agentId?, env?, sessionId, sessionKey?, storePath?})` returns `Promise<SessionStoreTranscriptEvent[]>`, with the event type aliased to `unknown`. It has no public fence, cursor, upper-bound, cancellation or immutable-snapshot parameter, and no snapshot envelope in its result (`dist/config-contracts-DRtc9ppD.d.ts:20332–20342`). It materializes the full result.
- The documented current-turn fence covers admitted-turn `bootstrap`, maintenance and `assemble`. It is not a transferable public capability for a later service callback (`docs/plugins/sdk-runtime/agent.md:336–351`). Internal async-context inheritance is not such a contract. `agent_turn_prepare` has no established equivalent fence.
- The public visible-message reader has bounded pages and opaque generation-bound cursors, but returns projected messages rather than the complete retained-event source. It cannot replace the original-history reader simply to avoid full materialization. The raw delta reader remains private-local-only.
- Accepted delivery anchors include the admitted user entry ID, its effective predecessor, native generation and positions, and the terminal entry ID. There is no separate `before` object. Raw event `id` can be matched to the entry ID, but raw `parentId` cannot automatically be equated to an effective parent. The accepted body array does not expose intermediate native event IDs (`host/capture-data.ts:56–122`).
- Once the plugin has sealed exact events in its own historical storage, its descriptor and bounded headers/body reads support restart without rereading native history (`historical-store-wire.ts:13–47`, `host/historical-access.ts:65–101`). The native reader itself has no resume-the-same-snapshot handle.

These facts do not prove an impossible integration. They rule out carrying callback authority into service work, decoding cursors, or treating the asynchronous full-reader result as a generation-stamped immutable cut.

### Selected initial cut and history/live handoff

Read-only Astra assessment `45a950f0-8d7a-41d` found the anchor-selected prefix narrowly viable, but correctly rejected treating the first capture's arrival as source chronology. Parent selects the following fail-closed data mapping. This is an engineering choice under the confirmed requirement, not proof of native runtime compatibility.

**Initialization.** In the transaction that saves the first successful accepted capture for a new owner/window, also save its full immutable admission target as the initial-history boundary when backfill is enabled. Reconcile duplicate delivery normally. Verify no source examination or result records precede that initialization. Acknowledgment still follows durable capture, never history reading or model execution. While the boundary is unresolved, capture new accepted turns but do not begin ordinary extraction from them. Use the existing per-session worker and service scheduler, not a second synchronization mechanism.

**Service-owned acquisition.** First authorize a distinct native-history container read bound to the exact current agent/store/session, configured profile, saved boundary and operation limits. This grant permits the public full-session read, whose returned suffix may include newer messages; it is not an event-level model-disclosure grant. Call public `loadTranscriptEvents` in a supervised service callback, then recheck identity, configuration, policy and the OM window. Do not borrow callback authority or retain an async-local fence. The first activation turn may complete before initial intake begins. Existing pending work continues to wake at turn start.

**Prefix selection.** Strictly validate unique event IDs, the supported header exception, an explicit null first parent and the adjacent retained chain. Locate one message event matching the saved admission ID and role and compare its complete message value with the first delivered message using lossless canonical JSON, not text equality. Do not equate array ordinal with native raw sequence or raw parent with effective parent. Initially refuse branch controls, supersession, resets or other unqualified navigation rather than select an arbitrary path. Select all retained events strictly before that admission. Preserve informational custom notices; valid generated summaries receive explicit exclusions rather than pretending to be originals.

**Snapshot persistence.** Preserve the selected event representation with exact local LF framing, its digest, event count, ordered per-event metadata and the boundary binding. Returned JavaScript objects serialized by the plugin are a captured public-reader representation, not necessarily original transcript byte spelling. Use bounded appends and seal verification in the existing zero-wait transactions. An incomplete intake can resume exact saved event chunks only when a newly authorized reader result verifies the same frozen representation; otherwise retain it as incomplete and refuse. Once sealed, restart reads local headers/bodies and saved event/fragment checkpoints without resnapshotting native history. No models run against unsealed input.

**Drain order.** Process the historical source lane first, with ordinary bounded existing-memory orientation, common Reflector progress and both maintenance stages after each source unit. Then process the boundary turn and later accepted captures. The boundary turn itself is accepted-only. Logical ordering comes from the validated history ordinal/fragment and accepted source order, not source timestamps or generation strings. A later source generation retains its full identity; generation inequality alone proves neither continuation nor reset. Before processing a cross-generation continuation, require fresh lossless anchor/range correspondence to the already ordered source tail. Missing correspondence blocks that handoff, not storage of the new capture.

**Delayed overlap.** For a captured turn wholly before the boundary, require unique admission/terminal anchors and equality of the *entire* delivered message array with the ordered message interval in the sealed snapshot. The initial mapping profile accepts only an interval of directly corresponding native message events; an intervening generated/custom projection, changed annotation, partial match or duplicate ID refuses. It does not strip fields to force equality. Persist an exact overlap disposition referencing the snapshot interval. Keep the capture pending until every required event/fragment in that interval has completed. Then mark delivery scheduling as reconciled by history, without manufacturing an accepted clean-empty result or accepted-source examination receipt. Keep both the capture and historical provenance. Cross-cut, partially matching and out-of-order deliveries after an already processed frontier refuse affected progression. Never split an ID-less delivered array or process both versions.

**Separate frontiers.** Delivery scheduling may move past a verified overlap disposition; a frontier advertised as contiguous accepted-source examination may not. Raw-message replacement still requires accepted-source examination plus fresh native correspondence, so an overlap disposition cannot authorize deletion or be hidden inside a scalar coverage counter. The snapshot reader's lack of a generation token is disclosed, not filled from the accepted anchor. Historical progress remains `historical_snapshot/acceptance_unknown`.

**Limits and failures.** Full native acquisition still materializes all returned history. Downstream bounded stages do not make that call paginated or cancellable. The implementation must account for complete returned size and retain its worker slot until the read settles; reject oversized results before intake/model progress and measure peak memory/event-loop impact during qualification. A missing/ambiguous boundary, unsupported navigation, changed authority or conflicting persisted chunk refuses safely and retains captures. No automatic anchor replacement, history omission, model replay or contention retry. Native context/fallback remains available.

### Configuration, reset and compatibility

Add `backfill.enabled: boolean`, default `false`, alongside the existing eligibility and lookback settings. Explicit enablement opts a not-yet-examined owner into the lazy initial-history path; it does not scan the fleet or rebuild an already processed OM pool. An existing native session with no OM results is supported. Attempting to enable initial backfill after ordinary memory has already been processed reports a concrete unsupported-transition status and does not erase, rewind or silently mix that memory with a retrospective run. Deliberate rebuild is a separate transition, not restart behavior.

Freeze the lookback cutoff once at initial binding. Null means all eligible retained history; missing source timestamps are not exclusion grounds. Persist explicit time-cutoff exclusions separately from successful examination. Repeated enablement and restart resume the same descriptor/cursors. Disabling backfill pauses unfinished historical processing and retains incoming accepted captures; it must not skip the historical lane and feed newer memory into its remaining earlier batches. Re-enabling resumes the same work. Disabling the whole plugin retains its existing lifecycle behavior.

A current best-effort reset archives the old owner window and its unfinished history association, closes further dispatch for that window, and starts a fresh live window without automatically reimporting old history. Already issued old-window work can settle only into its original window, never change the active pointer. A reset notification does not wait for inference. Identical offline incarnation changes remain undetectable under the accepted best-effort contract. Explicit deletion still closes admission, joins issued effects and retires the exact owner's sources and results.

The result-owner change requires a new development schema and strict bridge/policy versions. Do not reinterpret old scope-keyed rows as common-owner records or perform an implicit destructive conversion. Refuse older database schemas without mutation and qualify using fresh disposable OM storage. Preserve the prior 135/783 import and 53 unaccepted records, their database and original readers, without replay or automatic attachment. This schema restriction must be visible in package/configuration instructions, not discovered only after installation.

The local Responses implementation and reviews are complete; native qualification remains separate. The parent-authored [implementation plan](../plans/2026-11-23-installed-session-backfill.md) passed independent Sol/xhigh review `700b1066-5706-420` with no material findings. Parent owns local implementation handoff and evidence verification. No renewed approval of session-local memory is needed. Ask only if implementation requires a materially different product, authority, destructive conversion or external operation. Existing shared pressure/target semantics and maintenance-only removal remain unchanged.

## Proposed acceptance sequence

1. Convert and qualify all four stages on Responses using the existing native worker. Use focused synthetic protocol tests and one controlled real-route pressure exercise, not another broad fixture campaign.
2. Integrate historical processing with bounded orientation, active membership, accounting and both maintenance stages through the existing service. Use common memory semantics rather than a second engine or a test-only generation lifecycle.
3. Ship a plugin configuration setting permitting existing-session migration/reprocessing. The production per-session activation path captures a finite history target and drains it from saved checkpoints. Historical-to-live ordering and exact overlap handling must be explicit. Test with the installed plugin and configuration only, not a private intake helper or createDrive override.
4. On an isolated OpenClaw test instance with preserved retained n114 history and fresh OM state, enable that configuration and process all 783 retained events. Verify every event/fragment disposition, both extraction frontiers, actual Responses maintenance effects at pressure, a stopped/reopened continuation and unchanged originals. Preserve the old pilot separately as evidence. Unknown effects require reconciliation, not blind inference replay. A safe no-progress maintenance outcome is not falsely reported as under budget.
5. Through normal plugin behavior, verify same-session exact recall and rendered context without unjustified native-history removal, then send a new turn and show that the same budgeted pipeline continues. No external manual adoption step. Assess source-grounded memory quality separately and keep material failures explicit.
6. Expand to the substantive direct conversation and remaining authorized topics only after the pilot's complete path works. Package/release coordination follows tested behavior and remains distinct from this design discussion.

Out of scope for this recovery plan: Pi integration, cross-session memory, host-source patches, broad provider/platform expansion, a new orchestration service, automatic oldest-first deletion, new generic backup/admin tooling, and repeated optional grouping experiments as a prerequisite to ordinary migration.
