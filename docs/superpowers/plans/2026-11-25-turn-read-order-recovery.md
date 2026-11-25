# Turn acknowledgement and read-order recovery implementation plan

**Goal:** Save and acknowledge an accepted turn, then process saved turns in the order OM reads them. Commit each stage’s result and checkpoint together. An intervening host bookkeeping entry is not a missing turn and does not require a host proof.

**Architecture:** Change the installed accepted-delivery selector, not OpenClaw. For an eligible scope/window, the existing durable read order is ascending capture `recorded_revision`. This orders *available OM input*, not native history or model-event time. Use the existing `(scope,pending,captured_revision)` index and immutable per-turn receipts. Historical backfill continues to consume its sealed source in event/fragment order before handoff. Both origins continue through the shared memory workers.

**Scope:** Direction approved by Eduardo; this document plans implementation, it does not activate it. Product baseline `8dd1042`, packaged fixture `48c2633`. No host changes, private APIs, new lock, lease, journal, retry service, raw-history scans on every turn, or production deployment. No change to authorization, session isolation, reset/deletion, provenance or disclosure. A receipt means *this input was processed*, not *every earlier native message was processed*.

## Independent plan review

Opus 5.5 reviewed the plan against `8dd1042`: **approved, no material findings**. It verified that pending-row selection handles older nonmonotonic receipts, route checks keep other scopes/windows out, and processing order does not authorize native-prefix removal. It recommended the existing pending index rather than a new journal or schema migration. After the independent cleanup audit, Opus 5.5 also reviewed the final amendments (single-turn integrity, sealed-prefix overlap, and removal inventory): approved with no new material findings. Both reviews were read-only; neither ran the product or activated a host.

## Exploration findings

- `packages/openclaw/src/host/accepted-capture.ts` and `crates/om-core/src/store/runtime.rs`: save the complete accepted callback under its advancement ID and digest before acknowledging. A duplicate can wake pending work; changing a payload under the same identity is a conflict. Preserve this contract. ACK does not wait for inference.
- `store/progress/installed/order.rs` selects by previous terminal ID; `successor()` requires equal generation, exact effective parent, raw sequence +1 and active-message position +1. `frontier.rs` duplicates endpoint coordinates and records conflicts across captures. This makes a host bookkeeping row look like a broken dependency. In the packaged restart, terminal 10, bookkeeping 11, and next turn 12–13 were all present; turn 12–13 was saved but never selected.
- `store/progress.rs`, `installed.rs`, and `installed/receipts.rs` already validate the selected capture, write owner observations, save a batch/receipt and update pending/progress inside the same SQLite transaction. Capture revision, examination ordinal and native entry number are distinct coordinates. Retain this distinction for existing data and mixed-source memory.
- The stopped package already demonstrated B1 history/live extraction and B2 pressure-worker execution. Offline B4 wire-content evidence is positive; B3 post-restart processing and B5 compaction were not passed by that run. No repeat of those old attempts or changes to their evidence.

### Worked examples and invariant

| Input available to OM | Expected behavior |
|---|---|
| Prior receipt through reply 10; next saved turn is user 12/reply 13 | Process the complete saved turn once; after successful Observer commit its receipt covers through 13. Never fetch or invent turn 11. |
| OM saves A, C, then B | Process pending captures in A, C, B read order; if B arrives after C committed, process it on a subsequent pass. Do not wait for an inferred B, rewrite C, or claim A,C is a native prefix. A *stored* pending turn must not be skipped. |
| Failure before commit, or reply lost after possible commit | On a later authorized wake, read the checkpoint and receipt. No commit: recompute. Matching commit: continue. Contradictory/unreadable durable evidence: report failure, do not assume success or blindly republish. |

### Deliverable 1: Read-order processing and removal of obsolete gates

**Acceptance:** Saved/acknowledged turns, including clean-empty results, progress across arbitrary inter-turn link and sequence gaps. Reprocessing computation is safe; a turn cannot produce two durable publications. Distinct scopes or windows never become eligible by comparing revision numbers.

#### Task 1: Replace cross-turn selection with indexed pending selection

- [x] In `crates/om-core/src/store/progress/installed/order.rs`, retain route/boundary and first-capture checks; on continuation select the oldest pending capture **within the exact authorized scope and active window** by capture revision (`ORDER BY captured_revision LIMIT 1`), not the capture whose parent equals the last terminal. Existing installed route is initial-window-only; do not broaden it. No pending eligible capture means no work for this route, not a claim that another generation or owner has drained. Verify callers distinguish unavailable routes and preserve newer wakes.
- [x] Verify selected metadata against `admission_targets` (same scope, advancement ID, revision, format and valid per-turn descriptor); verify the exact protected payload after authorization. At publication rederive the selection and check stage predecessor, exact input, clean worker completion and policy as today. Do not require consecutive capture revisions, native positions or native IDs across turns. No extra native reader required. Within-turn validation and initial history/live overlap checks are **not** cross-turn ordering and stay intact.
- [x] Use pending membership rather than `recorded_revision > last_receipt.captured_revision` alone. Existing schema-23 stores may have nonmonotonic receipt/capture order; never skip a lower pending capture or replay an already receipted higher one. Preserve receipt ordinal, exact batch readback and contiguous *processed capture* frontier semantics. Leave actual contradictions (e.g. receipt also pending, wrong capture digest) separate from obsolete cross-turn overlap flags.

- [x] Preserve the installed refusal for a selected turn whose admission and terminal are the same entry. The old capture-wide conflict flag mixes this malformed single-turn case with cross-turn overlap. Reject that unit at selection, not before capture/ACK and not by poisoning earlier valid work.
- [x] In history-first mode only, guard against double-examining a delayed delivery from the sealed pre-admission history. Check its own endpoint IDs against the bound historical scope/import's existing `historical_entries(scope,import_id,native_entry_id)` index. If either is in that prefix, leave the turn saved and pending with no new receipt or checkpoint. This is a possible overlap, not proof of duplication: `matchDelayedHistoryOverlap` is a pure candidate matcher, not an installed disposition. No previous-turn link check, source-body scan or new journal. Test a late entirely historical turn, a straddling turn, and an ordinary post-boundary turn with an unrelated parent. This fix does not resolve attribution of ambiguous overlaps.

#### Task 2: Simplify storage bookkeeping and protect independent consumers

- [x] In `store/progress/installed/frontier.rs`, `order.rs`, `receipts.rs`, `store/runtime.rs` and `store.rs`, remove the exact-successor search, pending-before-native-position veto and sticky cross-turn conflict decisions from the processing path. Keep only integrity checks with an actual consumer. Stop executing redundant cross-turn conflict scans on new captures. Preserve transactional capture registration and pending-to-processed transition. Existing schema-23 non-null columns may require compatibility writes; keep the minimal compatible row writer, with no new schema or migration just to remove unused columns/indexes. Document retained physical fields as compatibility residue, not active policy. Do not roll an older build back onto a store advanced under new semantics without demonstrating compatibility; use isolated stores for qualification.
- [x] Audit `store/progress.rs`, `installed/receipts.rs`, `packages/openclaw/src/host/{session-installed-extraction,projection-receipt-source,session-access}.ts` and source matching: receipt order is examination order, not proof of native chronology. Preserve ordered exact native correspondence, recent raw turns, authorization and complete carrier checks for **destructive raw removal**. For noncorresponding A,C,B receipts, retain raw history; deliver additive memory only if independently authorized and within budget. Keep exact provenance and stage-specific checkpoints for recall, Reflector and maintenance.
- [x] Correct `docs/architecture.md`, the live-ordering section of `2026-11-23-installed-session-backfill.md`, and the migration reconciliation spec. Replace contradictory executable tests, not the historical qualification receipts. Record separately any optional schema cleanup that would need migration/rollback design; do not broaden this fix into that work.

**Read-only cleanup audit (baseline `8dd1042`):**

| Remove from active processing | Keep, and why |
|---|---|
| `order::successor`, previous-terminal lookup, parent-index seek, redundant pending reread | `pending` index seek and exact receipt-existence check. If the selected row is both pending and receipted, refuse; never use a filter that silently skips it. |
| `frontier::{conflicted,reused,overlap,pending_not_after}` and duplicated coordinate-equality query | Reuse bounded `read_admission_row` validation plus capture-format check; authorize before exact body hydration. Do not substitute legacy `page_captures`, which reads bodies and starts after a scalar cursor. |
| Hex coordinate encoding if optional compatibility fields are left NULL; eight now-unused native ordering indexes are *physical cleanup candidates only* | Minimal schema-23 row: scope, locator, capture revision, real endpoint IDs, pending and neutral conflict. Keep PK/FKs and pending index; no conversion of old rows. |
| Tests that assert C must wait for B because native links say so | `save_receipt`, `reconcile_receipt`, `arrival_frontier`, `source_ordinal`, and receipt predecessor: the latter links OM commits, not native messages. Keep unsupported-route reporting for genuine boundary refusals. Verify one scope's drain never clears another's pending wake. |

Update the affected TS expectations in `installed-stage-addon.test.ts`, `session-history-intake.test.ts`, `projection-receipt-source.test.ts` and `session-projection-receipts.test.ts` under `packages/openclaw/src/host/`. Retain both a positive native-correspondence/removal example and the A,C,B mismatch/preserve-raw example. The audit checked callers and a small in-memory SQLite query plan; it did not run the product.

#### Task 3: Falsify the new behavior locally before repackaging

- [x] In `store/backfill/tests/selection/installed/{ordered,receipt_source}.rs` exercise 10→11→12; A,C,B; clean-empty; duplicate callback; reopen before commit; lost reply after commit; inconsistent receipt/pending state; and legacy out-of-order receipts with a lower pending capture. Reuse existing long-session and exact-source tests. Check *which turns* committed, their order and native bindings, not only counts. Start with `cargo +1.95.0 test --locked -p om-core --lib backfill::tests::selection::installed` (verify filter matches tests).
- [ ] Add the 10/11/12 restart case through normal registered service with actual addon and canned Responses. Check ACK/storage independently of inference, Observer then Reflector checkpointing, no prior-history redispatch, and raw preservation when examination order differs from the native view. Reuse the installed-registration and receipt-projection tests on Node 24.22.2, plus existing scope isolation and disclosure refusal cases. One independent review of the behavior-complete change; fix evidenced issues before freezing.

#### Local implementation evidence (Tasks 1–3, independent review pending)

Implemented in the existing qualification worktree from verified product base `8dd10428f304ce3e14ad8d08c5ca9ff81e38cd9f`. No schema/API change. The storage audit retained transactional capture/receipt publication, exact batch reconciliation and processed-capture frontier logic. The TS extraction/access/projection consumers require no policy change: fresh ordered native correspondence still gates removal, and unsupported routes/newer wakes keep their existing handling. Physical native-order indexes/columns remain compatibility residue. No older-build rollback is qualified.

Fresh local validation on Node 24.22.2 and Rust 1.95.0:

- `cargo +1.95.0 test --locked -p om-core --lib backfill::tests::selection::installed`: 74 passed. Includes 10/11/12 reopen, A,C,B including B arriving after C commits, clean-empty, duplicate callback, atomic rollback, lost reply, lower pending legacy capture, reopened nonmonotonic receipts, stale conflict flags, pending/receipt contradiction and metadata-only sealed-prefix overlap checks.
- `cargo +1.95.0 test --locked -p om-core --test stage_progress_contract --test coordinator_contract --test captured_input_contract --test projection_recovery`: 54 passed, including foreign/reset routing, newer/independent pending wakes, capture integrity and older-schema refusal.
- `cargo +1.95.0 build --locked -p om-node`: compiled the matching local debug addon. Tests explicitly used `OM_TEST_ADDON=/opt/edpiva/repos/om-beacon-qualification/target/debug/turn-read-order.node`, copied from that build's `libom_node.dylib`. Both SHA-256 values: `38fa2a775e18b9d2f1b10dcc76056f3f2ead6a05b403aaa7eb417e34b85d4d13`. This is not a packaged/release build or three-target qualification.
- `node --conditions=development --test` with `installed-stage-addon.test.ts`, `projection-receipt-source.test.ts` and `session-projection-receipts.test.ts`: 25 passed. Covers positive native correspondence/removal and A,C,B mismatch with all raw input retained and separately authorized additive context.
- Focused `session-history-intake.test.ts` pattern `shared installed accepted publication|protected accepted delivery|installed extraction callback|shared installed Observer|EXT-MODE-001`: 25 passed. Covers protected-body authorization, disclosure refusal, exact route/window refusal and resumed stage checkpoints.
- Focused `installed-registration.test.ts` pattern `terminal 10|model policy denial`: 7 tests/subtests passed. The normal registered service persists the first accepted receipt through terminal 10, stops before its Reflector commit, then reopens on saved user 12/reply 13 with bookkeeping 11 in the retained source. ACK/storage is checked before scheduler/inference, prior history is not redispatched, and Observer/Reflector receipts and both pressure stages complete. The public SDK and Responses transport are synthetic.
- `node --conditions=development --test` with `installed-extraction-driver.test.ts`, `history-correspondence.test.ts` and `history-delayed-overlap.test.ts`: 48 passed. Confirms finite driver/newer-wake handling, the closed retained-source profile and pure overlap candidate compatibility.
- `pnpm typecheck`: both packages passed. `git diff --check`: passed.

An initial combined unfiltered intake/registration command exceeded the 60-second foreground limit. It is not a passing full-suite result; the bounded selections above completed. Parent owns independent review, accepted repairs, release builds and Deliverable 2. No remote host, campaign, publication, deployment, agent or Shipyard changes occurred.

#### Accepted finding R1: prior Reflector work survives a unit-local hold

Repair against implementation `618d41f45d54c12714eef1cb69d25e08d08d0205`. The actual-addon/SessionAccess regression reproduced global refusal for malformed B and sealed-prefix overlap B while valid A already had durable Observer output and an eligible Reflector page.

The native selector now reuses the common authoritative Reflector metadata preparation only after proving one of those two same-scope unit holds. A nonempty eligible page yields the existing `pending_reflector` handoff status, without hydrating source/record bodies or authorizing B. Once A finishes, B is again `unsupported_pending_delivery`. No blanket acceptance of unsupported status, new durable state, schema change or wire/API change. Foreign-only pending, first-activation mismatch and wrong scope/window retain their earlier refusals. The TS verifier remains fail-closed, including fresh shared-driver maintenance checks.

Focused evidence:

- Before repair, both new extraction regressions failed with `OM_INSTALLED_EXTRACTION_REFUSED` using the matching baseline addon.
- Rebuilt with `cargo +1.95.0 build --locked -p om-node`. Explicit addon: `/opt/edpiva/repos/om-beacon-qualification/target/debug/turn-read-order-r1.node`; SHA-256 `d89cddec628645d7f4c3e74ad454fbd0cd7c4a04286e19ae8129d0d8d20a84c3`, identical to the just-built `libom_node.dylib`.
- Actual-addon `session-history-intake.test.ts` pattern `R1 .* driver|shared installed accepted publication|protected accepted delivery|installed extraction callback|shared installed Observer|EXT-MODE-001`: 31 passed. Six R1 cases cover malformed/overlap B and foreign-only refusal through both real extraction and shared-memory drivers with real SessionAccess, saved A, reopen, exactly one pending Reflector publication, subsequent refusal, no B/C inference/checkpoint, no maintenance bypass and no failure self-spin. Existing route, mode, owner/window and disclosure negatives remain passing.
- `cargo +1.95.0 test --locked -p om-core --lib backfill::tests::selection::installed`: 74 passed.
- `installed-extraction-driver.test.ts` and `installed-memory-driver.test.ts`: 40 passed.
- `pnpm typecheck`: both packages passed; `git diff --check`: passed.

Parent owns independent finding-only validation and qualification. No packaging, provider, Beacon or other workstream changes.

### Deliverable 2: Packaged restart and compaction evidence

**Acceptance:** The exact newly built archive completes the disposable Linux scenario that previously parked. No weakened settle assertions, additional synthetic user wakes to hide stalls, or offline evidence substituted for an unrun journey.

#### Task 4: Exercise the frozen package through the normal plugin entrypoint

- [ ] Build all three target addons from the reviewed head, verify source and archive digests, and install the exact archive on fresh guest-native Linux storage, pinned OpenClaw 2026.11.5, Node 24.22.2, cron off, loopback Responses. Use the verified fixture with the same-run temporal-context check.
- [ ] Verify the eight-event historical prefix/dispositions, first live turn and both pressure workers, then restart. Show the second accepted capture saved, its own receipt committed, Reflector caught up, historical checkpoint unchanged, and no duplicate publication. Verify complete additive payload with all raw originals and current turn, then run the previously unexercised native compaction and original-preservation checks. Distinguish native fallback from positive replacement and operational correctness from semantic quality. If blocked, retain exact evidence and report the first unconfirmed transition rather than polling longer.
- [ ] Only after this passes, return to the separately scoped Beacon pilot: fresh cron-off and target verification; preserve earlier partial import untouched. No Beacon run or publication is authorized by a plan review.
