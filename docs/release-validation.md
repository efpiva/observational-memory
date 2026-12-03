# Alpha package validation

## Alpha.2 cross-platform evidence

The alpha.2 release targets macOS arm64, Linux x64 and Linux arm64 on Node.js 24.22.2, with glibc 2.35+ on Linux. The release pipeline must build all three targets, assemble one pair of archives, and test those exact archives on every target before publication. Results belong to the exact source revision and archive hashes in the matching `verified-alpha-packages` CI artifact. A workflow definition or passing single-platform build is not cross-platform acceptance.

The alpha.1 record below remains unchanged historical evidence. It does not establish alpha.2 test results, successful npm publication, Linux host compatibility or real-model quality.

### Fixture failure timing

Blocked platform summaries include `failureTiming` when the journey retained a first-failure snapshot. `deadline` is `before`, `after` (including equality), or `unknown` relative to the unchanged shared 240-second fixture deadline. `gatewayTimer` is `fired` only if a gateway command's existing timeout callback was observed before that snapshot; otherwise it is `unknown`. A later shutdown or deadline crossing cannot update the first failure. These fields contain no timestamps, paths, errors or fixture content and apply outside A5 as well.

Whole verification-step duration includes preparation and is not proof of journey deadline exhaustion. Public-main run `46541595505` at `68861b7` retained no preparation/journey boundary, first-failure timing or gateway timer signal in its hosted log, annotations or artifact inventory. Its `deleted_recall/failed` receipt therefore does not establish deadline exhaustion or disclosure. The new timing fields discriminate future evidence; they do not diagnose or replace that original failed receipt, change acceptance, or authorize a retry.

At `reset_recall/exact_oracle`, `a5Failure.predicate` identifies the first exact recall assertion that failed, such as `record_exact` or `source_binding_exact`. It contains no compared values. If an input could not be read before the assertion, the field is absent. Neither case establishes the cause of an earlier run.

For a first failure specifically at `reset_recall/background_settlement`, blocked summaries also include `resetSettlementTiming`. Its preparation-done, A4-done and reset terminal-OK observations are monotonic elapsed ranges from the existing shared budget origin: `<60`, `60–119`, `120–179`, `180–209`, `210–239`, or `240+` seconds. Unreached or unavailable boundaries are `unknown`, not zero. `statusStarted` and `statusCompleted` count only the existing reset background-status calls, bounded at 12; until any call starts both are `unknown`. A started call with no returned result has zero completions. All fields are latched at the matching first failure, never updated by cleanup. No extra reads, calls, waits or timers are added. Successful receipts and A5/A6/A7 acceptance remain unchanged.

These observations separate pre-A5 budget use, successful reset terminal completion and status-call progress. They do not establish hosted timing distributions, prove background settlement, or diagnose an earlier run retroactively. A local journey that stops at A3 with safe raw fallback provides no hosted reset timing evidence.

For a first failure at A7 `uninstall`, after A6 passed and before A7 confirmation, blocked summaries may include `a7Uninstall`. It records the budget at entry (`entryDeadline` and the same coarse `entryElapsed` ranges), `spawnAdmission:refused_by_deadline_before_spawn` only when the command's pre-spawn budget check directly refuses an exhausted deadline (including equality), `spawnAdmission:attempted` only after admission and before the existing spawn call, `spawnReturn:returned` only after that call returns, and `osSpawn:confirmed` only from the OS spawn event. A returned child handle or an attempted call alone does not confirm launch. `processError:observed`, `commandTimer:fired` and `close:observed` require their actual events; `closeOutcome` classifies only the close event as `zero`, `nonzero`, `signal` or `unknown`, not whether a CLI launched. A zero close is not A7 success, particularly if its timer fired. Unobserved events remain `unknown`, not negative findings. The first-failure snapshot cannot acquire later close or cleanup observations. Only fixed categories are public, never identifiers, exit codes, signals, output, errors, paths or exact times. An exhausted shared budget now refuses with the existing `alpha_deadline` assertion before spawn, without an owned child or timer. Admitted commands retain supervision if synchronous spawn crosses the deadline: the existing command timer uses the earlier of the unchanged command-specific limit and absolute shared deadline, subtracts synchronous spawn time, and clamps an expired delay to zero without throwing. Command arguments, acceptance oracles, stages, deadlines, waits and retries are unchanged; no timer or retry is added. This repairs a fixture-owned lifecycle defect, not a proven cause of either CI failure. These observations diagnose future runs, not historical uninstall duration or cause.

## Alpha.1 recorded validation

These results apply to the first two-package alpha on OpenClaw 2026.11.5, Node.js 24.22.2 and macOS arm64. The native journey used fresh sessions, small nonsensitive text and canned loopback model responses. It did not use a real model or an existing user profile.

### Exact package artifacts

| Artifact | SHA-256 |
| --- | --- |
| `efpiva-observational-memory-0.1.0-alpha.1.tgz` | `15454e81b5b8997e0868aa2e46221860ef9168f601373ddb6a36c8b62508d3c2` |
| `efpiva-observational-memory-openclaw-0.1.0-alpha.1.tgz` | `75bef4d735decb823ec95a70cbfc4206f6e4f2598ea1ba95ad577a67a2167b85` |
| Native addon in both packages | `e104d20d75baa74a3b81537834314407371a134c2ac55a7f3183d4a9ad45bf04` |

Binding API 24, SQLite schema 12, runtime-store wire 2. These are internal protocol versions, not guarantees of a stable public API. CI builds may produce different native bytes; each build records and tests its own exact artifacts.

### Local validation

- Release native build, TypeScript builds and typechecks passed.
- The combined TypeScript suite ran 734 cases: 732 passed initially. A moved-module subprocess import and an outdated contention-test expectation were repaired. Both focused regressions passed, including a final strengthened refusal assertion. No test was skipped to make the split pass.
- Both actual tarballs passed scripts-disabled, offline installation outside the workspace. Tests imported every core export under normal and `development` conditions, loaded standalone and adapter-bundled addons, and performed an actual Unicode JSON operation.
- Package checks verified exact file inventories, emitted declarations, locked runtime dependencies, MIT and upstream notices, Unicode and SQLite notices, and the linked Rust standard-library notices.
- The addon has a neutral Mach-O identity and an ad-hoc signature. Embedded-string checks found no targeted private build paths. The core has no OpenClaw dependency.
- The Rust implementation is unchanged from the source baseline. Rust tests are included in GitHub CI; this local package-validation record does not claim a new Rust test run.

### Fresh OpenClaw journey

The exact OpenClaw archive above passed all seven exercised steps:

| Step | Result |
| --- | --- |
| A1 | Public archive install, configuration validation, production registration and native worker execution passed. |
| A2 | Accepted seed capture produced source-linked observations and reflections with persisted stage progress. Focused tests separately cover save-before-acknowledgment, refusal without acknowledgment/wake, and identical redelivery. |
| A3 | Manual compaction selected saved memory. The final provider request contained the complete exact carrier, omitted only the selected processed source messages, and retained the uncovered suffix, current exchange and all three unmatched runtime-context texts in order. All four audited original native messages remained unchanged. |
| A4 | Exact same-session record/provenance/source recall passed; a foreign session could not disclose the record. |
| A5 | Restart persistence, retained recall after best-effort reset, new processing-window progress and explicit deletion retirement passed. |
| A6 | Native fallback genuinely compacted when no OM range was eligible, without an engine exception or quarantine, while preserving the audited originals. The canned native summary was marked degraded. |
| A7 | Disable, configuration validation and uninstall passed. Uninstall retained the private archive as documented. |

Parent inspection matched all 87 recorded installed top-level production-file hashes and all 41 CLI-log hashes. The installed native hash matched the supplied archive. Both Gateway processes exited normally with code 0; no forced cleanup, remaining owned process groups or open fixture server were reported.

The compaction cost comparison fell from 5,202 to 2,610 encoded bytes, or 1,301 to 653 heuristic tokens. These are not measured provider token counts.

### Review and publication status

Independent release review and finding-only validation are complete. The sole finding, missing full Cargo fetch on clean runners, was repaired in both workflows and the clean-build instructions. Validation found no unresolved material issues and accepted this restricted-alpha delivery subject to current-head GitHub CI and npm authority. No registry publication or GitHub CI success is implied by this document. The machine journey report deliberately retains `qualified:false` and `fullD1:false`; the results above establish only this finite restricted-alpha path.

### Diagnostics and limits

Diagnostics were retained rather than suppressed: OpenClaw could not establish official provenance for the local archive, deferred removal of a loaded-module capture, warned about a deprecated SDK read, and reported degraded canned fallback-summary quality. Disable validation also noted remaining configuration for a disabled plugin. Normal cleanup and the functional steps passed; these results do not establish general resource or warning-free behavior.

See [alpha status](alpha-status.md) for unresolved real-model quality, historical backfill, large-input fragmentation, pressure-maintenance/search, provider/platform expansion, reset races and remote-cancellation limits. Raw fixture logs, local paths, configuration and session databases are intentionally not published.
