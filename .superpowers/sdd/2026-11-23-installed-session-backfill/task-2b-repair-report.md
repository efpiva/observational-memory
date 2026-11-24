# Task 2b bounded repair report

Base: `50d19d21ef0edd0079d0286c55f7c92e6f62a456`. Parent owns reconciliation and acceptance.

## Repairs

- Updated eight stale schema assertions in seven integration targets to require schema 17. Updated the current-database pragma check accordingly. Production schema/version refusal code is unchanged; no migration was added.
- Retained schema-14 refusal and extended that existing case with an explicit synthetic schema-16 database lacking both Reflector tables and the new `encoded_bytes` column. Acquire, managed open, read-only open, reset, and retirement all refuse it; bytes and file count remain unchanged.
- Inspected version-related fixtures. Existing hardcoded future versions are 99 and 999, both still unsupported above 17; no stale future-version collision needed changing. Old-version refusal ranges and assertions were not removed or weakened.
- Fixed `owner_reflector::page()` to charge the final encoded page plus body bytes for exactly its returned headers. A larger blocked frontier can fall back to an honest `PageLimit` prefix. Oversized trailing candidates are removed in reverse order, with their reserved body bytes subtracted. If no nonempty prefix fits, the existing `RequestTooLarge` refusal remains.
- Preparation still sizes only immutable stored metadata. No source-access, checkpoint, replay, revocation, schema, synchronization, or retry machinery changed.

## Actual failing evidence before the fix

```text
cargo test --offline -p om-core --lib owner_reflector_partial_frontier_keeps_final_page_and_actual_bodies_within_budget
FAILED: final page and actual bodies use 3140 bytes with limit 3139

cargo test --offline -p om-core --test exact_read_contract schemas_one_through_nine_are_refused_without_mutation_or_migration -- --exact
FAILED at exact_read_contract.rs:893: left 17, right 16
```

The new regression uses the existing real partial-fragment fixture. It measures actual encoded observation bodies through bound headers before denying protected payload access. It checks exact fitting and one-byte-under limits, nonempty `PageLimit` fallback, unchanged fixed refusal when nothing fits, an honest blocked next frontier after committing the fitting prefix, and clean-empty final-fragment release without a graph bump or skipping the next original.

## Passing evidence

The new regression above passes after the fix, including its final no-skip/release assertions.

Each integration case below was run individually using:

```text
cargo test --offline -p om-core --test TARGET CASE -- --exact
```

| Target | Case | Result |
| --- | --- | --- |
| record_page_contract | schema_three_without_coordinates_is_refused_byte_for_byte_before_mutation | 1 passed |
| historical_progress_contract | schema_twelve_is_refused_without_mutating_existing_state | 1 passed |
| historical_progress_contract | schemas_fourteen_and_sixteen_are_refused_without_mutation_and_current_reopens | 1 passed |
| index_contract | old_schemas_are_refused_without_mutation_including_schema_nine | 1 passed |
| store_contract | schema_one_is_refused_without_changing_bytes_identity_or_metadata | 1 passed |
| maintenance_contract | retirement_schema_and_reserved_writer_boundaries | 1 passed |
| exact_read_contract | schemas_one_through_nine_are_refused_without_mutation_or_migration | 1 passed |
| projection_recovery | schemas_one_through_eleven_refuse_without_mutation | 1 passed |

Three directly affected existing unit cases also passed together, without running the full suite:

```text
cargo test --offline -p om-core --lib -- owner_reflector_fragment_barrier_and_frozen_prefix_survive_clean_empty_completion owner_reflector_finite_count_and_byte_pages_survive_new_arrivals_and_reject_wrong_citations owner_reflector_partial_first_is_blocked_not_exhausted_and_later_work_cannot_pass
3 passed, 0 failed
```

`git diff --check` passed. Tests compiled with the installed Rust toolchain, offline, using temporary synthetic SQLite databases only. Formatting was limited to changed Rust files.

## Limits

No broad suite or live-source integration was run. No host, network, provider, package installation, Shipyard, or other agents were used. Parent-owned plan/spec documents and unrelated dirty work were not edited or included. No old pilot database was accessed or changed. Parent retains verification, reconciliation, and acceptance ownership.
