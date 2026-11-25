# Local public-entrypoint restart and receipt-order qualification

This source-only qualification integrates receipt-order commit
`38cd554950b19ab830559085476e1933d3f171ee` into qualification baseline
`a1e297851968567082d85d4f1b3e68b9203ef125` with ordinary merge `9be073a`.
The sole textual conflict was `packages/openclaw/src/host/session-access.ts`.
The follow-up repair and combined regression retain all three contracts below.

Explicit `backfill.enabled: true` remains available through the public
`registerCapturePlugin` entrypoint. Enablement and backfill remain default-off.
Supported-profile admission, source policy, worker disclosure permission and
lifecycle ownership are unchanged. This is not package, installed-host,
provider-wire, Linux or Beacon acceptance.

## Integrated context contract

- **Receipt-order removal proof:** capture bounded immutable accepted receipt
  metadata before collecting the complete protected owner cut. Read exact
  delivered bodies under separate per-capture grants. Preserve each capture's
  original revision even when receipt order differs from arrival order. Never
  substitute arrival pages or the arrival frontier for examination order.
- **Complete context, optional correspondence:** the carrier equals the complete
  canonical owner rendering, not bounded worker orientation. Fresh positive
  correspondence authorizes removal only. Empty accepted coverage, known missing
  transcript proof, an absent assembly prefix, or a prefix containing the current
  last input still permit independently authorized additive context. A proven
  installed examination count above the per-call receipt cap also permits this
  additive path without attempting replacement proof. All original messages
  remain raw and ordered in those cases.
- **Recent raw target:** validate complete correspondence first, then narrow
  removal to older whole examined turns using `context.recentTokens`. Keep the
  recent suffix, unmatched messages and current last input. A default recent
  target that retains all examined turns produces additive context, not raw-only
  output and not forced replacement.

Invalid or ambiguous state, unsupported content, unknown/insufficient actual
callback input budget, failed protected reads/exposure, stale sessions and disposal
remain raw-only. They never grant an additive or removal bypass. Same-owner-cut
attachments produce one carrier; different cuts or conflicting positive proofs
remain ambiguous. A positive proof retains its own attachment's exposure guard.
Compaction still delegates the original request without persisting an owner-context
replacement selection. Reassembly recomputes from durable input and fresh authorized
reads; retained-history intake is not repeated and existing carriers are not duplicated.
No schema, journal, lease, application lock or new persistence mechanism was added.

### Evidenced integration repair

The first registered restart run exposed `READ_BINDING_MISMATCH` when receipt
metadata was requested from the historical-only attachment. Its accepted checkpoint
is empty and it has no accepted-delivery route. The merged incoming early returns
would instead have withheld valid historical/additive owner context entirely.

The small repair reads receipt metadata only for nonempty accepted coverage, then
always prepares the independently protected complete owner context. Empty coverage
has no removal proof. Invalid or denied metadata reads for nonempty coverage still
fail closed. The existing public-registration historical-before-live and additive
regressions failed before this repair and pass afterward.

### R3: the receipt-work cap is not a memory lifetime limit

At baseline `b9e8ef5`, nonempty accepted coverage always enumerated receipts before
preparing owner context. The 65th successful examination exceeded the reader's
64-receipt per-call cap and incorrectly withheld independently authorized additive
memory. The new actual-addon regression first passed 64 examinations, then failed
at 65 with one raw current message instead of one complete carrier plus that raw
message.

Preparation now reads validated installed Observer progress under the exact source
scope, owner and initial installed window before receipt enumeration. The existing
native progress operation now proves the accepted activation and reads progress in
one SQLite snapshot. It rejects a legacy generation without that activation; a
legacy examination count cannot masquerade as an installed receipt count.

A proven count above 64 returns the invocation-local
`replacementProof: { status: "bounded_proof_not_attempted", reason:
"receipt_count_limit", acceptedExaminations }` disposition. No receipt enumeration,
accepted capture-body read, native transcript read or removal proof is issued.
The complete owner cut is still independently collected, rendered, bound to the
same owner/window and reauthorized at every exposure. It has no correspondence and
removes no raw input. Common context never falls back to the legacy arrival-page
reader when receipt proof is absent. Counts at or below 64 retain the existing
complete positive-proof path.

This change does not raise any limit or infer a distinct size disposition from a
generic `TOO_LARGE`. The existing reader supplies no successful metadata proving a
byte-limit-only disposition. Receipt byte failures, invalid/corrupt replies, wrong
scope/window, denied/stale access and read failures still fail raw-only, rather
than becoming missing proof. Complete owner/carrier/input size limits and actual
callback budget limits remain enforced. The actual-addon small-byte-limit check
verifies `TOO_LARGE` and refusal before capture-body/native reads. No partial receipt
coverage, new wire shape, schema, persistence, journal, application lock or scan was
added.

## Actual-addon evidence

The extended existing fixture
`packages/openclaw/src/host/session-projection-receipts.test.ts`:

1. Persists accepted arrivals **A,C,B**, examines **A,B**, disposes the attachment,
   then reopens. B's original capture revision is later than the arrival frontier;
   the receipt cut still proves A,B without reading arrival pages.
2. Verifies bounded authorized metadata, separate exact A/B body reads, original
   revision correspondence, revoked-callback refusal and invalid-metadata refusal.
3. Uses the real projection manager and addon/store to assemble **A,B,C,current**.
   A recent target removes only whole A, retaining B, unfinished C and current
   unchanged and ordered. The default target prepends one carrier and retains all
   raw messages. Session revocation after complete rendering produces raw only.
4. Resumes unfinished C, commits its receipt, and verifies persisted receipt order
   **A,B,C**. A minimal recent target now permits removing A/B/C but never current;
   the larger recent target still preserves whole B/C. No replacement selection
   is persisted and caller messages are never mutated.

The fixture's accepted messages use supported actor text content, rather than an
unsupported arbitrary top-level `opaque` property. It changes no product content
rules. Public transcript and host facades are synthetic; native storage, receipt
ordering, owner rendering and assembly composition are real.

The additional actual-addon fixture
`packages/openclaw/src/host/session-projection-lifetime.test.ts`:

1. Persists and reopens after 64, 65 and 66 installed examinations, including
   clean-empty results and owner records from the first and 66th examinations.
   One supported current message and ample callback budget produce exactly one
   complete canonical carrier plus every original message at each boundary.
2. At 64, verifies one complete receipt enumeration and 64 exact capture reads.
   At 65/66, verifies one validated progress read and zero receipt enumeration,
   native reads, capture-body reads or legacy reads. Checks the explicit bounded
   disposition, no correspondence, repeated exposure of the same cut, renewed
   membership checks and denied exposure without consumer execution.
3. Verifies invalid/foreign/wrong-window progress, generic size/corruption errors,
   arbitrary success payloads, read failure, policy denial and post-render session
   revocation remain raw-only. The native installed progress reader also rejects
   an actual legacy generation without an accepted activation.
4. Uses actual mixed installed/empty-legacy source-generation attachments: the same
   owner cut exposes one carrier; adding owner memory between the two preparations
   yields different cuts and raw-only ambiguity. Neither scope borrows legacy
   source proof or enumerates the over-cap receipt prefix.

The established public-registration fixture also uses the exported entrypoint,
actual addon/store and registered service/worker composition. It interrupts the
first Reflector after durable historical Observer publication, disposes/re-registers,
and resumes pending Reflector work before live Observer work. Historical receipt
identity and one-time intake are preserved; live payloads remain durably ordered;
all three Observer/Reflector pairs finish. Both maintenance kinds publish exact
`no_progress` receipts under pressure. This proves dispatch and durable outcomes,
not semantic consolidation or token reduction. Registered assembly checks complete
canonical owner rendering, positive/additive behavior and recent targets default,
1 and 50, including retained preactivation history, current input and failed authority.

## Rebuild and validation

Use local **Node.js 24.22.2**, **Rust 1.95.0**, and this checkout's rebuilt
**API-36, schema-23, runtime-wire-3** addon. No other checkout's artifact is used.
`node scripts/native-build.mjs` builds the actual darwin-arm64 release addon,
validates its wire versions, signs/verifies Mach-O, checks linkage/private paths,
checks Unicode operations, and builds the local Rust admission fixture. The
artifact is copied by that script to `.native/om-node.node`; its provenance is in
`artifacts/native/darwin-arm64/build.json`. These ignored local build artifacts
are not release packages.

Commands below passed after the repair. Registration commands are split to stay
within the foreground command deadline; the filters cover all four established
registration variants and their child tests.

```sh
node scripts/native-build.mjs

(cd packages/core && ./node_modules/.bin/tsc --noEmit)
(cd packages/openclaw && ./node_modules/.bin/tsc --noEmit)

node --conditions=development --test \
  packages/openclaw/src/host/session-projection-receipts.test.ts \
  packages/openclaw/src/host/session-projection-lifetime.test.ts \
  packages/openclaw/src/host/installed-stage-addon.test.ts

node --conditions=development --test \
  --test-name-pattern='installed public registration: restart.*default' \
  packages/openclaw/src/installed-registration.test.ts
node --conditions=development --test \
  --test-name-pattern='installed public registration:.*(target 1$|policy denial)' \
  packages/openclaw/src/installed-registration.test.ts
node --conditions=development --test \
  --test-name-pattern='installed public registration:.*target 50$' \
  packages/openclaw/src/installed-registration.test.ts

node --conditions=development --test \
  packages/openclaw/src/host/projection-access.test.ts \
  packages/openclaw/src/projection-engine.test.ts \
  packages/openclaw/src/host/projection-receipt-source.test.ts \
  packages/openclaw/src/host/projection-source.test.ts \
  packages/openclaw/src/host/projection-content.test.ts \
  packages/core/src/projection-store-addon.test.ts \
  scripts/native-contract.test.mjs

cargo +1.95.0 test --locked -p om-core --lib receipt_source
git diff --check
```

Exact passing counts:

| Check | Passed | Failed |
| --- | ---: | ---: |
| Actual-addon receipt/lifetime/assembly and installed-stage regressions | 23 | 0 |
| Public registration, default recent target | 7 | 0 |
| Public registration, recent target 1 and model-policy denial | 8 | 0 |
| Public registration, recent target 50 | 7 | 0 |
| Established projection/source/content/store/native-contract suites | 207 | 0 |
| **Selected JavaScript total** | **252** | **0** |
| Rust receipt-source tests | 2 | 0 |

Both package typechecks and whitespace validation passed. Counts include Node's
reported parent and child tests. No full-suite or JavaScript package-build result
is claimed. There is no actor provider-dispatch boundary in these fixtures, so
provider-wire preservation remains the parent's disposable-package journey gate.
No host install, live data, credentials, real model, network, publication or Beacon
mutation is part of these checks. The parent owns final review and eventual freeze.
