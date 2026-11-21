# Alpha status and limits

## Alpha.2 target matrix

- OpenClaw **2026.11.5** and Node.js **24.22.2**.
- **macOS arm64**, **Linux x64** and **Linux arm64**; Linux requires **glibc 2.35+**.
- Fresh sessions, small supported text inputs and nonsensitive synthetic data.
- Standalone classification mode **`not_configured`**.

Both packages carry all three binaries. Runtime selection refuses unsupported targets, including Intel Macs, Windows and musl Linux. No install-time compiler or download is required.

Each release requires exact-archive installation and canned-host results on all three targets. Consult the matching GitHub run's `verified-alpha-packages` artifact for source identity, package hashes and per-target results. The historical results below apply only to alpha.1 on macOS arm64; they are not Linux evidence or proof that alpha.2 has been published.

Other Node versions, platforms, provider routes, sensitive-data policies and host versions are not qualified by this alpha.

## Historical alpha.1 integration evidence

The original self-contained alpha passed a disposable canned-model journey covering:

- Installation, configuration and production plugin/native-worker registration.
- Accepted-source capture and Observer/Reflector publication.
- Compaction selection and exact saved-carrier delivery, with unmatched context and uncovered messages preserved.
- Exact same-session recall and foreign-session nondisclosure.
- Restart persistence, retained recall after best-effort reset, and explicit deletion.
- Genuine native fallback when OM has no eligible range.
- Disable/uninstall and normal shutdown.

An independent review found no material blockers for that original restricted target. The alpha.1 two-package distribution also passed its own offline package checks and one fresh OpenClaw journey through the seven steps above. See [exact artifacts and validation](release-validation.md). Independent release review and finding-only validation accepted this restricted delivery with no unresolved material findings; these results do not establish broader qualification or successful npm publication.

## Important limits

- Real-model semantic quality has not been evaluated. Canned responses test integration contracts, not whether a model preserves every important fact.
- No LongMemEval or other public benchmark score is claimed.
- Historical backfill, oversized-input fragmentation and complete pressure-maintenance/search qualification remain unfinished or unqualified.
- Existing maintenance/search/telemetry code is retained, but the narrow alpha journey does not qualify every feature or provider route.
- Reset handling is best effort. Delayed accepted deliveries can race with the new processing-window boundary.
- SQLite contention can refuse work without waiting. A refusal is not a successful checkpoint; later ordinary activity can recover pending captured work. Duplicate computation is possible.
- Exact recall is bounded by the host's public complete-result guard. An oversized record or unavailable budget refuses rather than returning truncated JSON.
- Native worker cancellation does not prove immediate remote-provider termination. Local late effects are fenced independently.
- No cross-session sharing, Pi adapter, imported legacy Pi history or managed deployment is provided.
- Installation enables access to conversation data only through explicit configuration. `not_configured` does not mean public, declassified or suitable for sensitive data.

Warnings are retained and assessed separately from functional results. Passing synthetic checks is not a claim of warning-free operation, general reliability or production readiness.
