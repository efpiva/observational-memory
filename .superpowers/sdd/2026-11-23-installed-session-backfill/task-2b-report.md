# Task 2b report

## Result

Implemented the bounded Rust storage slice on `edpiva/beacon-om-migration`, based on `18311ea701d878f0f3812e2ba5610f7fa9e4b0b7`. Parent verification and acceptance remain outstanding. This is not an installed worker, deployment, or completed migration.

## Actual scope

- Added `store/owner_reflector.rs` with `prepare_owner_reflector`, `read_owner_reflector_progress`, and `commit_owner_reflector`.
- Progress is keyed by the stored owner locator and birth window, independent of the source handle/generation. Initialization and reset create distinct empty checkpoints; retirement removes their dependencies.
- Preparation returns an opaque finite metadata page with immutable owner headers, a captured graph revision, and a separately captured historical Observer completion cut. Headers can be independently authorized and passed to the existing `read_owner_record_bound` API.
- Pages select original terminal-derived observations in creation order, bounded by count and by encoded header/page plus observation-body bytes. Added immutable `encoded_bytes` metadata to `historical_owner_outputs`, populated during its existing atomic publication, so preparation does not select observation payloads to measure them.
- Reused installed import/owner checks, historical source continuity and completion-at-cut, installed output validation, common graph header integrity, and `insert_owner_records`. Shared progress helpers supply page/output bounds, batch digests, and revision increments. Exact-last-batch replay/conflict and expected-predecessor semantics match `store/progress.rs`.
- An unfinished fragmented event stops the prefix at its first original observation. The page exposes blocked, page-limited, and end-of-cut frontiers separately. An eligible prefix before the barrier can commit.
- A clean-empty final fragment can release saved observations without a graph bump. Revalidation uses the prepared source cut, not current eligibility, so an older prepared prefix remains unchanged after that completion or unrelated graph growth.
- Commit atomically publishes page-local reflections, saves its exact cursor/result, and inserts immutable first-examination witnesses for every input, including uncited observations. Zero-output examination advances only Reflector progress/witnesses, not graph revision. Empty input is rejected without writes.
- Accepted graph-only originals and missing/dangling publication mappings fail closed. Reflections, maintenance consolidations, and private pilot records do not become new original work.
- Lifecycle/owner/window checks precede replay reconciliation. No source progress, native coverage, membership, projection selection, or deletion eligibility is advanced by the common Reflector.
- Schema version is now 17. This follows the repository's existing strict-version model; no automatic conversion from schema 16 was added or run.

## Focused validation

Installed toolchain: Rust `1.95.0-aarch64-apple-darwin`. All Cargo commands used `--offline`. All databases were synthetic temporary SQLite fixtures.

Final commands and results:

```text
cargo test --offline -p om-core store::backfill::tests::selection::installed --lib
15 passed, 0 failed

cargo test --offline -p om-core store::result_graph::tests --lib
6 passed, 0 failed

cargo check --offline -p om-core
passed

git diff --check
passed
```

Seven new focused tests cover:

1. Reopen after installed Observer publication, exactly-once reflection, uncited witnesses, exact replay after reopen, conflicts/stale submissions, maintenance exclusion, and generation-independent progress.
2. An eligible prefix before a real partial-fragment barrier, a clean-empty final fragment with no graph bump, and committing the unchanged older prefix after completion.
3. Blocked-first versus exhausted, with later graph work unable to pass the partial event.
4. Count/byte-bounded finite pages surviving newer arrivals, wrong-page citations, and Reflector revisions exceeding graph revisions after zero-output commits.
5. Injected checkpoint rollback of graph publication and witnesses, foreign-owner refusal, reset isolation, retired replay refusal, and immutable witness updates.
6. SQLite authorizer denial of accepted/historical source bodies and both common/private observation payloads during whole-event metadata preparation/progress reads.
7. Refusal of graph-only accepted and dangling publications, plus no adoption of private pilot work.

The first new-test run had two assertion mistakes: it compared complete pages after the source cut advanced while eligibility stayed unchanged, and it expected retirement to remove an independent foreign owner's checkpoint. Corrected those assertions to compare eligibility/frontier and owner-scoped cleanup. The focused run then passed. Later focused validation includes all final code changes.

Formatting was limited to changed Rust files with `rustfmt --edition 2021 --config skip_children=true`.

## Integration seams and limitations

- Only installed historical Observer publications are connected to common Reflector eligibility. Accepted-source common publication and common maintenance integration remain later slices. No graph-only or legacy accepted fallback was added.
- The prepared Rust page is opaque and can be retained across a store reopen or used through another handle for the same owner/window. It intentionally has no deserialization/wire reconstruction API. A lost uncommitted page can be prepared again from durable progress; no production worker lifecycle or cross-process page transport is implemented here.
- Bound-body policy authorization and worker success remain caller responsibilities. The storage API does not claim that preparing a page examines it; aborted/failed workers must not call commit.
- Fragment validation reuses existing plan/citation metadata checks, including existing SQL source length/type inspections. The strict body-denial test exercises whole-event metadata preparation; fragment-barrier tests exercise operational eligibility and frozen cuts, not an installed policy/host boundary.
- No Node/TypeScript, addon registration, host, credentials, provider, network, real data, publication, Shipyard, or other agents were used. No pilot database was opened or changed. Existing unrelated dirty documents were left out of the commit.
- No independent review, broad suite, semantic/prompt-quality evaluation, installed migration, or qualification is claimed. Parent owns verification, acceptance, and subsequent integration.
