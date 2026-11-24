# Task 2d: bounded Rust ordered-live storage

## Result and disposition

Implemented locally on `edpiva/beacon-om-migration` from base `306ae627ec93451dca2910f79f1677e52a8062b7`.

Source and focused SQLite tests: **`ea320bcd457bf53c5c970a39f6bdbb0bbc730317`**, `Support ordered accepted turns in common owner memory`.

Both startup modes now reach the same accepted Observer preparation/commit, common owner record graph, and common Reflector. Synthetic A,C,B arrivals process A, wait across reopen for B, then examine B and C exactly once. Parent acceptance remains outstanding. This is not plugin activation, an installation, or a full-history operational qualification.

## Implementation and material decisions

- `store/progress/installed/activation.rs` stores a positive immutable initial activation, bound to the exact owner/window, source scope, first actual capture, mode and saved setup. History-first references the existing saved backfill boundary. New Rust-only `MemoryStore::capture_turn_installed_live(...)` uses `capture_turn_inner` to bind a fresh live-only first capture in that same transaction, without creating or reading historical imports. Changed valid setup proposals cannot rewrite the saved mode or anchor. Unbound duplicates and prior examination, including legacy clean-empty examination, cannot become fresh activation.
- `store/progress/installed/receipts.rs` stores one immutable light examination receipt per accepted delivery, including clean-empty. It binds the capture ID, capture revision/digest, owner/window ordinal, predecessor ordinal, batch ID/digest and existing `StageCommitResult`. It stores no observation text or capture bodies and introduces no second processing checkpoint. Records, typed source links, output mappings, receipt, stage result and arrival frontier commit atomically. Readback before commit rejects ignored/missing output and receipt writes.
- `store/progress/installed/order.rs` selects a proven direct successor using validated admission/terminal metadata in the exact source generation. Parent identity, checked raw-sequence increment and checked active-message-position increment must agree. Distinct endpoint IDs, competing parents, overlapping ranges and late contradictory/incomparable evidence fail closed. Only a positively later comparable unrelated arrival is irrelevant to a valid join. Selection and exact selected capture reconstruction repeat under the existing write transaction.
- Candidate lookup uses an indexed, complete metadata domain capped at **256 captures for the selected scope**, including already examined captures. A 257th capture holds progression as `UnsupportedPendingDelivery`; it is not truncated into apparent completion. Bodies are fetched only for the selected delivery. The earlier capture-presence predicate initially referenced `messages_json`; it now uses indexed capture-format metadata and passes body-read denial tests.
- `SourcePosition.item` on the installed path is the proven receipt ordinal. `AcceptedOrigin.captured_revision` remains the original arrival revision. The Observer cursor identifies its last chronologically examined capture, while `scopes.processed_through` is the contiguous arrival frontier. B cannot move that scalar across an unexamined earlier-arriving C. Store-only revision gaps are not deliveries. Selection never uses that scalar as source-order authority.
- `store/owner_reflector.rs` caches accepted validation by `(source scope, original Observer batch revision)`. Installed readback validates each exact earlier/current receipt and complete output mapping, rather than `stage_revision == 1` or `last_result`. Frozen-cut pages remain valid across later accepted graph growth. Metadata-plus-body reservation and typed reference checks remain in the common Reflector. Its own commit replay policy is otherwise unchanged.
- Legacy APIs retain their ordinary destinations and replay policy. Installed reservations block legacy writes into the selected initial route, including after reset. A later deliberate legacy window still works. Archived legacy commits retain their existing ability to finish without modifying the active checkpoint. Retirement removes outputs, receipts and activation dependencies transactionally.
- Development schema is **19**. Existing version checks refuse older databases without migration. Current-version assertions were updated. The actual SQLite older-schema fixture now includes version 18, removes new schema objects in the fixture, and verifies unchanged database bytes on refusal.

## Focused evidence

All commands ran locally with `--offline`, using synthetic temporary SQLite databases.

| Command | Result |
| --- | --- |
| `cargo test --offline -p om-core --lib store::backfill::tests --no-fail-fast` | 59 passed, including existing history/Reflector/retirement compatibility tests and the new ordered cases. |
| `cargo test --offline -p om-core --test stage_progress_contract --test captured_input_contract --test historical_progress_contract --no-fail-fast` | Captured-input: 15 passed. Historical-progress: 29 passed. Its last combined invocation exposed the overbroad legacy archived-window row-count check described below; final targeted rerun passed all 17 stage-progress tests. |
| `cargo test --offline -p om-core --test historical_progress_contract older_schemas_including_eighteen --no-fail-fast` | 1 passed after fixing synthetic old-schema trigger teardown. Also passed in the later 29-test historical-progress run. |
| `cargo test --offline -p om-core --test stage_progress_contract --no-fail-fast` | Final source: 17 passed. |
| `cargo test --offline -p om-core --lib store::backfill::tests::selection::installed::accepted --no-fail-fast` | Final source: 19 passed. |
| `git diff --check` and `git diff --cached --check` | Passed before source commit. |

The two new journey tests use identical downstream calls for history-first and live-only. They assert zero live-only historical imports; A,C,B capture order; a pending gap after reopen; B clean-empty examination; no scalar advancement across C during B; C selected after B despite its lower capture revision; final drained state; older populated and clean-empty replay/conflict; stable accepted provenance; one payload per published record; lagging Reflector access to A and C; a frozen earlier page surviving later output; and retirement cleanup.

Additional cases cover late competing successors after prepare and after an earlier commit, reversed and incomparable late arrivals, reused endpoints, missing/gapped join coordinates, checked-add overflow, foreign-generation refusal, an unrelated proven future arrival, bounded-domain overflow without body reads, older output corruption, immutable mode/configuration, reset isolation, and byte-identical rollback for failed or ignored receipt/output/checkpoint writes. Existing metadata-only Reflector and exact final-page byte-budget tests also pass.

### Development failures resolved

- Initial compilation needed explicit visibility for the new internal submodules.
- An old synthetic “unrelated arrival” reused both native endpoints. It now supplies distinct, positively later coordinates, preserving rather than weakening the new ambiguity contract.
- The overflow test's body-read authorizer caught the metadata candidate query mentioning `messages_json`. Removing that column from the predicate repaired metadata-only lookup.
- Existing corruption and synthetic older-schema fixtures needed to remove the new capture immutability trigger before deliberate corruption/table removal.
- A new row-count assertion initially rejected legitimate archived legacy commits, which intentionally do not update the active checkpoint. The assertion is now limited to the active installed route. The final 17-test legacy stage suite passes, and the final 19 installed tests still pass, including ignored-checkpoint rollback.

## Reviewed diff and preserved work

Self-reviewed the schema, all three new installed helper modules, installed output validation, source coordinates, common Reflector batch caching, capture integration, lifecycle cleanup, and scoped tests against the brief. Source commit contains only `crates/om-core` changes. No independent review was launched, as instructed.

Preserved the pre-existing modified continuation/installed-session plans and migration-reconciliation specification, their unrelated untracked planning/specification files, and the old pilot. No coordination document was edited or staged. This report is the only additional task artifact.

## Limits and next owner

- This deliberately supports one fresh initial installed window and one positively bound capture scope. It does not widen reset/current-window rights or adopt old results.
- The 256-capture complete-domain cap is a development bound, not a production throughput claim. Larger scopes remain explicitly held. The implementation is conservative about incomplete or contradictory ranges; it does not resolve them, skip them, or replace raw history.
- Native range revalidation, pre-cut overlap dispositions, application scheduling, activation adapter wiring, packaging and rollout remain separate slices. There are no new locks, schedulers or retries.
- No nested agents, Shipyard, network, host/provider calls, installation, deployment, or real-history operations were performed. No full workspace/addon/TypeScript build or semantic-quality evaluation was run.
- **Next owner: parent.** Review and accept this bounded Rust deliverable, then continue the separately authorized adapter/operational work. No running mechanism or external work remains from this executor.
