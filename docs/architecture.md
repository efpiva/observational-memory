# Architecture

Observational Memory is an embedded library, not a daemon or hosted memory service. Host adapters own access to conversations, model execution and policy. The shared runtime owns memory state and deterministic operations.

## Boundaries

### `crates/om-core`

The Rust engine owns immutable records, scoped SQLite persistence, source and stage progress, provenance, active membership, deterministic rendering, cost comparison and bounded scheduling decisions. It has no OpenClaw or Pi SDK dependency.

Persistence operations and Node/runtime dependencies may synchronize internally. The project does not claim literal lock freedom. No application worker lock is held across model inference.

### `crates/om-node`

Node-API exposes the core through bounded, validated commands. The alpha uses binding API24, store schema12 and runtime-store wire2. Those internal versions are not npm package versions and do not imply a stable public API.

### `packages/core`

`@efpiva/observational-memory` provides the TypeScript/native interface, strict wire validation and the packaged native loader. The alpha.2 distribution carries three native builds:

```text
native/darwin-arm64/om-node.node
native/linux-x64-gnu/om-node.node
native/linux-arm64-gnu/om-node.node
```

The loader selects by the running OS and architecture, requiring glibc 2.35 or newer on Linux. It does not accept an operator or model override for packaged target selection. Missing or incompatible binaries and unsupported targets fail explicitly; loading never starts a build or download. The OpenClaw adapter independently checks its supported host, Node version, platform and required capabilities before registration.

CI builds each native target on a matching runner. One packaging job assembles both archives, and all three verification jobs consume those same archives. Platform support does not change the memory, persistence or policy contracts.

Core APIs are low-level embedding APIs. A scope or record ID is not authorization. Callers remain responsible for obtaining current host authority before protected reads, model input, persistence or disclosure.

### `packages/openclaw`

`@efpiva/observational-memory-openclaw` supplies version-specific accepted-turn capture, source correspondence, session authority, classification policy, restricted worker execution, service lifetime, context projection and actor recall. It bundles an exact-version core dependency for a self-contained install.

The plugin does not replace the native memory-provider slot. It registers a context engine and optional tools, and requires explicit conversation access and a dedicated worker configuration. Unsupported identity or source evidence preserves raw context or uses native fallback rather than claiming examination or safe replacement.

## Recovery contract

This is the original session-processing requirement, not an optional optimization. On a later ordinary wake, read each stage's durable checkpoint. If committed, continue from there. If not committed, redo the work from retained input under current authority. After a lost write reply, reconcile the exact checkpoint or batch first: matching commit means continue; confirmed absence once the write has settled means redo; unreadable or conflicting state means leave pending. Keep earlier successful stages. A committed no-progress maintenance result is complete for that input; a `started` or failed attempt is not.

Keep one worker per logical session in this runtime. New arrivals stay pending while it runs. Never self-spin on failure, but never require changed input, an operator retry, or a new session solely to recover unfinished work. Bound each read, not the lifetime of the session. Duplicate computation is acceptable; duplicate durable publication is not. No application locks, leases, second scheduler or exactly-once inference protocol. This does not relax per-turn integrity, historical event/fragment ordering, deletion, disclosure checks or raw-history preservation.

Review recovery changes against three outcomes: committed, confirmed absent, still unknown. Any proposed stronger coordination rule must identify the requirement it serves and be approved as a design change; a new test or implementation note cannot redefine the contract.

## Persistence and context

Each stage saves records with its own completion checkpoint. Later-stage failure does not erase earlier committed progress. Captured deliveries are not automatically proof of current native transcript coverage.

### Accepted turn read order

Save the complete accepted turn and its immutable identity/digest before acknowledging it. ACK does not wait for inference. After the initial activation checks, the installed Observer selects the oldest pending saved capture in the exact authorized scope and active window, using the existing `(scope,pending,captured_revision)` index. Capture revisions order available OM input, not native history. Receipt ordinals order committed examinations. A receipt means this turn was processed, not that every earlier native message was processed.

A receipt through native reply 10 does not require an accepted turn for bookkeeping entry 11 before processing saved user 12/reply 13. If OM saves A,C,B, it processes A,C,B. Later arrivals do not invalidate already prepared earlier work. Pending membership, not a scalar greater-than-last-receipt filter, also preserves lower pending captures in older schema-23 stores with nonmonotonic receipts. Publication rederives the exact selection and atomically saves records (or clean-empty output), receipt, pending transition and stage checkpoint. Exact batch readback reconciles a lost reply without a second publication.

Per-turn descriptor and payload integrity remain mandatory. A turn whose admission and terminal share one entry remains saved but cannot be examined. History-first processing drains its sealed historical event/fragment lane before accepted input. If either endpoint of a later selected turn belongs to that bound sealed prefix, leave it pending: a possible overlap is not an installed duplication disposition. A same-scope unit hold does not revoke earlier committed observations: selection reports `pending_reflector` only while the existing authoritative Reflector page has eligible work, then returns `unsupported_pending_delivery` once it finishes. The held unit receives no Observer inference, receipt or checkpoint, and does not permit skipping to later captures. Shared-driver maintenance keeps its fresh route checks and refuses once only unsupported input remains. Foreign generations and reset windows retain their existing route refusals.

Neither read order nor receipts authorize raw removal. Destructive projection still requires fresh, ordered, complete native correspondence for the exact accepted messages, current authority, recent-turn preservation and a complete replacement carrier within budget. A,C,B receipts against a native A,B,C view preserve all raw input; independently authorized additive memory may still fit.

Schema 23 and existing APIs remain unchanged. Optional native-order columns/indexes and the conflict flag are compatibility residue, not processing policy. New capture rows keep real endpoint IDs, NULL optional coordinates and a neutral conflict flag. Removing physical residue requires separate migration/rollback design. Do not roll an older native-successor build onto a store advanced under read-order semantics without demonstrating compatibility; qualify with isolated stores.

Compaction does not wait for background memory work. It selects a verified processed range using saved progress. The complete selected memory carrier and selected raw-message removals are returned together, so a later host assembly that ignores system-prompt additions cannot remove source context without its replacement. Unmatched messages and the current exchange retain their order and content.

Ordinary maintenance changes active membership without destroying the underlying record or provenance. Reset advances the processing window best effort and preserves same-session archived recall. Explicit deletion retires session evidence and revokes matching access. Known reset races remain part of the alpha's documented limits.

## Future Pi adapter

A future `packages/pi` adapter should consume the shared core and implement Pi-specific source, model, policy, lifecycle and context boundaries. It must not import `packages/openclaw` or assume that OpenClaw's acceptance or reset semantics apply to Pi.

This repository does not include a Pi adapter, a legacy Pi-ledger migration, cross-session memory, or a stable host-adapter SDK. Those require separate design and qualification. The package split makes that work possible without pretending it is complete.
