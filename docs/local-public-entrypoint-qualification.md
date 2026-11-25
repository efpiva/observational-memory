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
  last input still permit independently authorized additive context. All original
  messages remain raw and ordered in that case.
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
  packages/openclaw/src/host/session-projection-receipts.test.ts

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
| Combined actual-addon receipt/assembly regression | 1 | 0 |
| Public registration, default recent target | 7 | 0 |
| Public registration, recent target 1 and model-policy denial | 8 | 0 |
| Public registration, recent target 50 | 7 | 0 |
| Established projection/source/content/store/native-contract suites | 207 | 0 |
| **Selected JavaScript total** | **230** | **0** |
| Rust receipt-source tests | 2 | 0 |

Both package typechecks and whitespace validation passed. Counts include Node's
reported parent and child tests. No full-suite or JavaScript package-build result
is claimed. There is no actor provider-dispatch boundary in these fixtures, so
provider-wire preservation remains the parent's disposable-package journey gate.
No host install, live data, credentials, real model, network, publication or Beacon
mutation is part of these checks. The parent owns final review and eventual freeze.
