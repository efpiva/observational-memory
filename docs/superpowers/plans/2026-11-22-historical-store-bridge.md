# Historical store bridge implementation plan

**Goal:** Make the reviewed isolated historical store usable through the existing asynchronous Node-API transport and strict TypeScript runtime-store facade, without granting source authority or running an importer.
**Architecture:** Add historical commands to the existing owned `runtimeStoreCommand` AsyncTask and `RuntimeStore` facade. Rust remains the persistence and digest owner. Reuse scope, source, record and decimal adapters, not accepted-delivery origins or progress.
**Global constraints:** Parent owns planning and validation; subagents implement. No application locks, queues, scheduler, retained native handles, retry loops, host/Beacon changes, source migration, package publication, model calls, adoption or native-history coverage. Existing Beacon schema12 data and qualified packages remain untouched. This is the next implementation slice under the approved shared background pipeline, not permission to treat historical events as accepted turns.

## Exploration findings

- Core baseline `fa59c65` exposes isolated historical intake, prepared inputs, atomic commits, dispositions and protected reads through `MemoryStore`. Schema14 adds first Reflector examination revision. Finding-only validation confirmed HIST-001..003 addressed with no material direct regression; parent accepted the local storage deliverable and recorded it in `bedb2c1`.
- `crates/om-node/src/runtime_store.rs` captures a bounded request string synchronously, then parses, opens, executes and serializes on `AsyncTask::compute`. Its 12 MiB wire ceiling is unchanged. `RoutedCommand` already separates membership and projection command modules.
- `stage_store_wire.rs` supplies canonical decimal-string conversions, `RecordIn`, output record conversion, and classification/source/time conversions via `recording_wire.rs`. Its accepted input/origin/position types cannot represent historical input and must remain unchanged.
- `packages/core/src/runtime-store-wire.ts` copies strict own data before native invocation, validates exact scope and operation on replies, and dispatches specialized command adapters. `runtime-store.ts` adds no scheduling or automatic retry. Both are the existing transport boundary.
- `packages/core/src/bridge.ts` still expects API24/schema12. The current addon has not been rebuilt for historical storage. All binding witnesses must be updated together before actual-addon validation.
- `scripts/native-build.mjs` builds only the current native target, verifies the binding and creates the native admission fixture. Use `CARGO_NET_OFFLINE=true` for local builds. No universal pack/release or host journey belongs here.
- `runtime-store-addon.test.ts` already uses separate-process SQLite fixtures and the actual addon. Do not load Node's independently bundled SQLite into the addon process. Existing core tests provide transaction correctness; new bridge tests target transport correspondence and refusal.

## Deliverables

### Deliverable 1: Protected historical persistence transport

**Behavior and acceptance criteria**

1. Typed TypeScript calls exercise all existing historical operations through the actual addon. Exact JSON bytes, nullable native metadata, timestamps, nine-dimensional scope, snapshot identity and independent progress survive transport and reopen.
2. The facade snapshots caller data before any await. Invalid fields, duplicate fields in native command envelopes, unknown variants, lossy numeric coordinates, missing explicit nulls, wrong operation/scope/import and malformed replies refuse. Raw event JSON is opaque source data, not a wire object to normalize or rewrite; this slice does not add a new interpretation rule for duplicate keys inside original events.
3. Rust validates nested descriptor scope against outer scope before opening the database. Historical operations open only the exact existing managed scope; they never acquire one implicitly. Metadata/body reads use read-only handles; mutation uses the existing zero-wait write path.
4. Observer/Reflector prepare and commit use historical types and preserve clean-empty, exact prepared-input binding, last-batch reconciliation, reset retention, retirement refusal and fixed-cut reads. Ordinary accepted progress/readers stay separate.
5. Responses and requests stay within existing bounded transport. Serialization refusal or lost replies never imply that a write did not occur, and never trigger automatic retry. No source/model authorization is inferred from a successful call.
6. API25/schema14 is built and verified locally, with existing wire versions unchanged. API25 here denotes historical transport in this branch, not the deferred operator-retry feature from a different workstream. This is local artifact evidence only.

**Non-goals**

No source reader/normalizer changes, fragmentation, worker/service integration, host policy extension, historical adoption, actor recall/search, migration of old databases, operator RPC, telemetry additions, provider access, Beacon installation, package version bump or publication.

#### Task 1: Native historical command adapter

- [ ] Add `crates/om-node/src/historical_store_wire.rs`; register in `lib.rs` and `runtime_store.rs::RoutedCommand`. Reuse existing AsyncTask; do not add an exported JS method or persistent handle.
- [ ] Add strict operation variants mapping one-to-one to the core methods below. Every command includes the existing outer `scope`; descriptor/input scopes must match it exactly.

| Operation | Extra fields | Core result |
| --- | --- | --- |
| `begin_historical_import` | `descriptor` | stored/duplicate outcome |
| `read_historical_import_status` | `importId` | status or null |
| `append_historical_entries` | `descriptor`, `startOrdinal`, `entries` | stored/duplicate outcome |
| `seal_historical_import` | `descriptor` | stored/duplicate outcome |
| `read_sealed_historical_entries` | `descriptor`, `startOrdinal`, `limit`, `maxBytes` | exact entry page |
| `read_historical_stage_progress` | `descriptor`, `stage` | independent stage progress |
| `prepare_historical_observer` | `descriptor`, `limit`, `maxBytes` | exact Observer input or null |
| `prepare_historical_reflector` | `descriptor`, `limit`, `maxBytes` | exact Reflector input or null |
| `commit_historical_observer` | `batchId`, `input`, `dispositions`, `records` | historical commit result |
| `commit_historical_reflector` | `batchId`, `input`, `records` | historical commit result |
| `read_historical_record_headers` | `descriptor`, `kind`, `cut`, `after`, `limit` | finite header page |
| `read_historical_record_body` | `descriptor`, `cut`, `header` | exact header-bound record |
| `read_historical_dispositions` | `descriptor`, `startOrdinal`, `limit` | explicit per-entry dispositions |

- [ ] Use camelCase field names, canonical decimal strings for all persisted u64/usize coordinates, revisions, counts and encoded-byte metadata. Request limits remain bounded JS numbers as in existing commands. Signed timestamp values remain canonical signed decimal strings. Use required explicit nulls for optional parents/cursors/cuts/batch state. Origin is exactly `{kind:"historical_snapshot",acceptance:"acceptance_unknown"}`; do not accept an accepted origin.
- [ ] Keep raw event strings byte-exact. Reuse the existing record and source wire types for nested payloads but not accepted origin/position parsers. Use bounded deserialization for entry/record/disposition arrays. The core limits remain authoritative: 16 entries, 2 MiB raw per source page; 64 records, 64 KiB added text, 512 KiB encoded outputs; 64 Reflector records/2 MiB core prepared input. Existing 12 MiB outer wire ceiling stays unchanged.
- [ ] Map errors through `stage_code` so invalid cursor, stale progress, batch conflict, retirement, schema and storage failures retain their established content-free codes. Source descriptor conflicts can remain INVALID_REQUEST; do not redesign the error taxonomy. Return outcomes only after core success. All output is bounded by existing `reply`.
- [ ] Raise `BINDING_API_VERSION` to25 and update binding/schema witnesses together in Task2 before building; leave actual JSON wire versions unchanged. No ordinary database schema changes beyond already reviewed14.

#### Task 2: Strict TypeScript facade and synchronized binding

- [ ] Add `packages/core/src/historical-store-wire.ts` containing historical interfaces, operation list, request field/capture functions and result validators. Extend `runtime-store-wire.ts` routing and `RuntimeStore`, add camelCase methods in `runtime-store.ts`, and re-export types there. No new package export path is needed.
- [ ] Reuse `plainData`, `counter`, IDs, array/string bounds, record/classification/source validators and canonical scope encoding. Reject caller accessors/proxies and preserve owned immutable request snapshots. Keep raw JSON as a protected bounded string; do not coerce, trim, parse-and-reserialize or infer role/acceptance.
- [ ] Validate descriptor equality on every descriptor-bearing reply, scope in both outer and nested objects, fixed origin, count/range limits, ordered coordinates and exact cuts. For entry-bearing replies and references available in captured Observer input, recompute event digests and historical IDs from the available exact raw JSON, ordinal and canonical scope tuple; check timestamps against the captured entry metadata and require parent/sequence unset. This checks transport correspondence, not native authority.
- [ ] For record-body and Reflector replies, validate descriptor/request binding, exact header and payload correspondence, historical source-ID/digest/timestamp syntax and unset parent/sequence. Their source references lack per-citation ordinals and original JSON: stored citation correspondence remains Rust-owned. Do not invent these fields, add sidecars or hydrate sources to duplicate that check.
- [ ] Validate historical record headers, payload digests/byte counts using the existing canonical core-record serialization helpers, matching body/header ID and kind, source-span bounds and no consolidated derivations. Do not fetch parent or source bodies during reply validation. Exclusions remain distinct from examination. Validate stage result revision as input revision+1, exact resulting cursor and record IDs; preserve valid clean-empty results and no-input null. Do not derive live scope revisions from historical commits.
- [ ] Keep core and wire byte bounds distinct: numeric strings and camelCase may change encoded size. Enforce the raw-page limit, core prepared/output budgets and 12 MiB wire limit without rounding through JS Number. Reuse existing decimal-aware canonical serialization helpers where applicable rather than a generic serialization framework.
- [ ] Synchronize `bridge.ts` to API25/schema14 and its loader rejection tests. Update exact old API/schema expectations in Rust tests and native build/contract/package smoke witnesses and binding mocks. Preserve intentional old-version negative fixtures. Do not alter product host-profile, npm versions or accepted alpha evidence. Do not mass-replace unrelated12/24 literals.

#### Task 3: Actual-addon transport evidence

- [ ] Add focused `historical-store-wire.test.ts` and `historical-store-addon.test.ts`. Use existing test style and disposable managed databases. Demonstrate begin/append/seal, exact bytes and metadata, source IDs, clean-empty and record-producing Observer/Reflector commits, reopen, exact replay/conflict, fixed-cut pagination and metadata/body binding. Show ordinary accepted/projection state unchanged and retired-scope refusal.
- [ ] Exercise raw native malformed/duplicate/unknown command fields and TypeScript caller mutation/malformed replies. Check all nine scope dimensions, explicit nulls, signed large timestamps and revisions beyond JS safe integers using existing separate-process fixture techniques where necessary. Reuse core evidence rather than duplicate its full corruption matrix.
- [ ] Verify no hidden source hydration through the bridge using one raw-only corruption check: historical record read succeeds at the valid header/cut while explicit source read refuses. Use the existing SQLite subprocess fixture, never in-process `node:sqlite` alongside the addon.
- [ ] After source is stable, run `CARGO_NET_OFFLINE=true pnpm native:build` once; this also rebuilds the admission fixture. Verify API25/schema14, addon hash and fresh-process reopening. This is only current macOS arm64 target evidence, not Linux/package qualification.
- [ ] Run `node --conditions=development --test packages/core/src/historical-store-wire.test.ts packages/core/src/historical-store-addon.test.ts packages/core/src/bridge.test.ts packages/core/src/runtime-store-addon.test.ts packages/core/src/stage-store-wire.test.ts` and `pnpm -r typecheck`. Run `node --test scripts/native-contract.test.mjs` for changed build-witness expectations. Use bg_run for builds/tests; broaden only for an actual new failure or risk. The prior69 core tests already cover unchanged persistence; no identical rerun is required solely for chronology.
- [ ] Self-review, commit only scoped source/tests/build-witness changes and report exact results. Parent verifies actual diff/evidence, then reviews this complete bridge deliverable once. Accepted repairs use finding-only validation.

## Completed local deliverable

Tasks 1–3 are complete in `0f84314` and `eabd2ad`. The parent verified the source diff, the offline macOS arm64 addon/admission-fixture build, 50 focused Node tests, two native-contract tests, and both package typechecks. The rebuilt addon reports API25/schema14, with existing wire versions unchanged. Its SHA-256 is `8e39d2401e546a2848c15c4b273c003c7dab6c302085be5156eb5a06ac8ce8b7`.

Independent whole-bridge review of `da68d17..eabd2ad` found no material issues. The parent accepted the local transport deliverable. Reports, corrected log locations and review are retained in `.superpowers/sdd/2026-11-22-historical-store-bridge/`. This does not qualify Linux packages, historical source policy, worker processing or migration. The two pre-existing worker-owned documents remain untouched.

## Continuation

This bridge carries protected evidence but authorizes nothing. Once accepted, the next brief must extend the existing historical source-policy and candidate preparation and reuse `runStage` and session scheduling. Whole-entry limits and real-history metadata interpretation still need explicit handling before sending historical sources to Luna. Retained source reader evidence alone does not establish complete or faithful backfill.
