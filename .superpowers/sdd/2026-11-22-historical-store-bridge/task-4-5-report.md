# Tasks 4–5 implementation report

**Status: DONE**

Implemented Deliverable2, metadata-first historical event reads, against base `8d347bb` on `edpiva/beacon-om-migration`. This report covers the complete deliverable criteria and both task briefs. Parent inspection and independent whole-deliverable review remain the next acceptance steps.

## Commits

- Task4: `1019db34c77bc24bf425bea69d900f76edd04c44` (`feat(core): add metadata-first historical source reads`).
- Task5: `209dac4126afeea0d1b5bd4789f374634630cd08` (`feat(bridge): expose exact historical source read boundary`).
- This report is retained in a separate documentation commit.

## Changes and material choices

- Added protected `HistoricalSourceHeader` and `HistoricalSourceHeaderPage` types. A focused `store/history/source_reads.rs` module keeps the existing intake and stage implementations unchanged.
- Header pages SELECT only bounded native metadata, digest/ID metadata, raw type and raw UTF-8 byte length. They validate descriptor identity, sealed horizon, contiguous ordinals, metadata, derived IDs and raw-byte budget. A first entry that cannot fit refuses. Only the sealed end permits an empty page. Byte-budget lookahead validates metadata without fetching raw JSON.
- Bound reads accept 1–16 contiguous captured headers, enforce the 2 MiB raw budget and 512 KiB complete core header encoding budget, and compare every selected stored header in one deferred read transaction before the first raw SELECT. They then hydrate only those exact ordinals through the existing integrity reader and verify complete header/body correspondence. Missing rows or header mismatch refuse; corrupt bodies retain integrity refusal. Neither read consults stage progress or advances a checkpoint.
- The TypeScript facade captures owned immutable requests, validates all header metadata and derived source IDs without claiming integrity of absent raw bodies, and reuses entry-bearing digest validation once bodies arrive. Bound replies must contain exactly the captured headers and exact end ordinal. Native requests retain strict bounded arrays, decimal strings and explicit nulls, with descriptor/outer-scope binding before database opening.
- Both commands use the existing `runtimeStoreCommand` AsyncTask and managed read-only opens. API26/schema14 witnesses are synchronized; runtime wire2 and all other wire versions remain unchanged. API25 was added to the loader's intentional old-version refusal fixtures.
- No schema column, application lock, synchronization queue, scheduler, retry, policy authority, source interpreter, prompt/candidate change, driver, adoption or migration was added. SQLite's ordinary read transaction supplies snapshot consistency. Computing byte length may inspect SQLite pages; this is not a zero-filesystem-read claim.

## Focused evidence

All log paths below are absolute and retained under this execution session. Commands ran from `/opt/edpiva/repos/observational-memory-beacon`.

### Task4

Command:

```sh
rustfmt +1.95.0 --edition 2021 --config skip_children=true \
  crates/om-core/src/store/history.rs \
  crates/om-core/src/store/history/source_reads.rs \
  crates/om-core/tests/historical_progress_contract.rs \
  crates/om-node/src/historical_store_wire.rs
cargo +1.95.0 test --locked --offline -p om-core --test historical_progress_contract
```

Result: exit0, **28 passed, 0 failed**, 0 ignored. Test execution took 0.81s. The three new tests cover exact Unicode/whitespace bytes and metadata, raw-byte boundary/oversized-first refusal, empty end, malformed/rebound headers, unsealed descriptor refusal, metadata-only success on same-length raw corruption, bound integrity refusal, all-headers-before-any-body ordering, no unrelated payload lookahead, unchanged ordinary/checkpoint state, fixed selection after Observer advancement, stale commit refusal, reopen, reset and retirement.

Log: `/opt/edpiva/repos/observational-memory-beacon/.pi/tasks/01a20500-0bfe-73dd-a4de-34c76c513fbe-42294/be4285f03.output`.

### Strict facade and package types

Command:

```sh
node --conditions=development --test packages/core/src/historical-store-wire.test.ts
pnpm -r typecheck
```

Result: exit0, **9 passed, 0 failed**, both `packages/core` and `packages/openclaw` typechecks passed. Tests cover immutable request ownership, malformed replies, swapped/noncontiguous headers, duplicate headers, decimal/raw-byte limits, derived-ID correspondence, explicit nulls and metadata/body distinction.

Log: `/opt/edpiva/repos/observational-memory-beacon/.pi/tasks/01a20500-0bfe-73dd-a4de-34c76c513fbe-42294/b1bafa769.output`.

### Final stable-source offline addon build and requested Node suite

Commands:

```sh
CARGO_NET_OFFLINE=true pnpm native:build
node --conditions=development --test \
  packages/core/src/historical-store-wire.test.ts \
  packages/core/src/historical-store-addon.test.ts \
  packages/core/src/bridge.test.ts \
  packages/core/src/runtime-store-addon.test.ts \
  packages/core/src/stage-store-wire.test.ts
```

Result: exit0, warning-free final native build, admission fixture rebuilt, **54 passed, 0 failed**, no skipped/cancelled tests. Node suite took 2957.806125ms. Actual-addon evidence includes separate-process SQLite corruption fixtures and fresh-process exact-body reopen; selected headers plus captured progress construct an existing Observer input with `limit = headers.length`, and later stale commit refuses without retargeting protected reads. Existing ordinary accepted/projection and stage tests also passed.

Log: `/opt/edpiva/repos/observational-memory-beacon/.pi/tasks/01a20500-0bfe-73dd-a4de-34c76c513fbe-42294/b28614fe9.output`.

Final artifact readback:

- Target: `darwin-arm64`, current local target only.
- API26, core0.1.0, schema14.
- Runtime-store wire2; admission, recording, JSON, source, stage, work and memory-view wires1.
- Addon SHA-256: `6d389864f0423f759a62076775a42925eebbc8abcb7781397a1cfb3e9562a153`.
- Final source SHA-256: `c9b9003aff1785fe3186b7dcb390156458f52db7c0dc82558541fbf72639ff91`.
- Native build recorded HEAD `1019db34c77bc24bf425bea69d900f76edd04c44` plus then-uncommitted Task5 source. That exact source was committed as `209dac4`; no implementation source changed after the final build.
- Mach-O arm64 linkage, private-path scan, Unicode operation and signing verification passed. Evidence artifact: `artifacts/native/darwin-arm64/build.json`.
- Fresh-process direct binding/hash readback and `sourceIdentity()` comparison confirmed the final working source matches the build evidence before the Task5 commit. These checks also passed after the report commit; only Git/documentation history changed.

### Native contract witnesses

Command: `node --test scripts/native-contract.test.mjs`.

Result: exit0, **2 passed, 0 failed**.

Log: `/opt/edpiva/repos/observational-memory-beacon/.pi/tasks/01a20500-0bfe-73dd-a4de-34c76c513fbe-42294/b857bd052.output`.

### Formatting and scope checks

`rustfmt +1.95.0 --edition 2021 --config skip_children=true --check` on the four changed Rust implementation/contract files and `git diff --check` passed before commits. Self-review checked the cumulative source changes against Deliverable2. No existing historical intake, prepare/commit implementation or ordinary persistence implementation changed. Mechanical version witnesses in existing tests/mocks were updated without running unrelated full suites.

## Intermediate failures and disposition

- Initial core command (`cargo +1.95.0 fmt --all && cargo +1.95.0 test --locked --offline -p om-core --test historical_progress_contract`) exited101: `encode(headers)` inferred an unsized slice against the existing sized serializer. Changed only the call to `encode(&headers)`; the corrected focused suite passed. The broad formatter also touched unrelated pre-existing formatting; those exact unrelated changes were restored, and final formatting was restricted to changed files.
  Log: `/opt/edpiva/repos/observational-memory-beacon/.pi/tasks/01a20500-0bfe-73dd-a4de-34c76c513fbe-42294/b5c9e39f8.output`.
- Initial facade/type command passed all9 tests but exited2 on readonly-property assignments in new test fixtures. Replaced assignments with altered object copies; both typechecks and the rerun passed. No production semantic repair was needed.
  Log: `/opt/edpiva/repos/observational-memory-beacon/.pi/tasks/01a20500-0bfe-73dd-a4de-34c76c513fbe-42294/bb527fb44.output`.
- Initial native build exited0 but emitted `private_interfaces` for new `SourceHeaderIn`. Aligned its visibility with the existing crate-visible command input types. This source edit required a final rebuild, so there were two build invocations, not one total. The final stable-source build above is the qualification witness and emitted no warning; both builds produced the same addon bytes.
  Initial-build log: `/opt/edpiva/repos/observational-memory-beacon/.pi/tasks/01a20500-0bfe-73dd-a4de-34c76c513fbe-42294/be726635a.output`.

## Boundaries and next owner

No Beacon/network/provider/model calls, host repository changes, installation, package version changes, packaging/publication, private API use, or canonical Plan/TODO/Goal edits occurred. Actual-addon SQLite corruption used the existing separate-process helper, never Node SQLite in the addon process. The two pre-existing untracked worker-owned documents remain untouched:

- `docs/superpowers/plans/2026-11-21-worker-owned-execution.md`
- `docs/superpowers/specs/2026-11-21-worker-owned-execution.md`

This is local protected-read capability evidence, not Linux/package qualification, source-policy authorization, historical backfill, model-processing fidelity or deployment. Parent owns final diff/log inspection and one independent whole-deliverable review before acceptance. No implementation blocker remains in this slice.
