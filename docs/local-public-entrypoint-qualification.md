# Local public-entrypoint restart qualification

This source-only qualification enables explicit `backfill.enabled: true` through
`registerCapturePlugin` in `packages/openclaw/src/index.ts`. Enablement and backfill
remain default-off. Configuration, supported-profile admission, source policy,
worker disclosure permission and lifecycle ownership are unchanged. This is not
package, installed-host, provider-wire, Linux or Beacon acceptance.

## Regression and repair

The existing actual-addon synthetic registered fixture in
`packages/openclaw/src/installed-registration.test.ts` now calls the exported
public entrypoint, not `registerEnabledCapturePlugin` or an injected drive.
Before the admission change its restart case failed with
`Error: OM_BACKFILL_NOT_READY` at `index.ts`.

The qualified case seeds two retained preactivation events, commits an ordinary
accepted turn, and holds the first Reflector transport before publication. It
reads the durable historical Observer receipt and pending Reflector checkpoint,
stops/disposes the registered service, registers again against the same state,
and commits another ordinary accepted turn. The pending Reflector runs before
live Observer work. The exact historical receipt is unchanged, retained-history
intake runs once, both live payloads remain stored in order, and all three
Observer/Reflector pairs complete. Both maintenance kinds execute under pressure
and publish exact `no_progress` receipts. This proves pressure dispatch and durable
outcome handling, not semantic consolidation or a token reduction.

## Context behavior

The foreground path reads the existing accepted checkpoint before collecting a
complete protected owner cut. It reuses the existing authorized native transcript
reader, capture correspondence, continuation checks and exposure guard. Positive
correspondence is optional authority for **removal**, not a prerequisite for
additive access. The observable outcomes are distinct:

- **Positive replacement:** uniquely mapped, independently examined accepted
  positions are replaced by one carrier. Unmatched messages stay raw and ordered.
  The current last input is never removed.
- **Additive context:** when no eligible accepted prefix exists, one authorized
  carrier is prepended and **all** raw/current messages remain unchanged and
  ordered. This includes historical owner memory before any live accepted
  checkpoint, known missing transcript proof, an absent assembly prefix, and a
  prefix whose replacement would remove the current last input.
- **Raw fallback:** invalid or ambiguous state, unsupported content, unknown or
  insufficient budget, failed protected reads/exposure, stale sessions and
  disposal grant no additive or removal bypass.

Commit `b488b06` accidentally removed the additive branch present in `6b5fdd9`.
The localized repair restores `additiveProjectionMessageSnapshot`, makes fresh
correspondence optional, and keeps complete owner-cut, continuation, actual
callback-budget, policy and liveness checks. Attachments to the same owner cut
produce one carrier; different cuts or conflicting positive proofs remain
ambiguous. A positive proof stays paired with its own attachment's exposure guard.
The carrier equals the complete canonical owner rendering, not bounded worker
orientation. No matcher, selection, schema, journal, store, migration, lease or
application lock was added. Compaction still delegates the original request to
the native host.

The positive synthetic visible transcript is the complete accepted native prefix.
The ordinary real-history shape, with uncaptured retained entries before the first
capture, is tested separately as additive context with every raw/current message
preserved. The existing complete-prefix reconciler still cannot authorize removal
for that shape. This repair neither broadens removal nor qualifies positive
replacement for it.

Repeated assembly recomputes from durable input and fresh authorized reads;
retained-history **intake** is not repeated. Both positive and additive reassembly
preserve an existing carrier without inserting a second one.

Worker model-visible synthetic prompts are checked for historical-first ordering,
no historical redispatch, ordered live input and accumulated orientation. The
fixture checks the actor's assembled messages and complete carrier; it has no
actor provider-dispatch boundary. Actual provider-wire preservation remains the
parent's disposable-package journey gate.

## Focused checks

Use Node.js 24.22.2 and the qualification checkout's matching API-35, schema-23,
runtime-wire-3 addon. `loadNativeBinding` validates this contract before tests.

```sh
cd packages/openclaw
node --conditions=development --input-type=module -e \
  "import {loadNativeBinding} from '@efpiva/observational-memory/bridge'; console.log(loadNativeBinding(process.cwd()+'/../../.native/om-node.node').getBindingInfo())"
cd ../..
node --conditions=development --test \
  --test-name-pattern='installed public registration|opt-in common memory never hydrates|assembly refuses ambiguous mapping|complete catalog scanning|true public fence' \
  packages/openclaw/src/installed-registration.test.ts \
  packages/openclaw/src/host/projection-access.test.ts \
  packages/openclaw/src/projection-engine.test.ts
(cd packages/openclaw && ./node_modules/.bin/tsc --noEmit)
```

The additive regressions were run before implementation: all five new additive
cases failed because the carrier was absent, while the existing policy-denial
case and positive replacement assertions passed. After repair, the focused
command above passed all 12 tests, including legacy-selection refusal,
ambiguous-catalog/mapping and public-fence checks. The OpenClaw package typecheck
and `git diff --check` also passed. No full-suite or package-build result is
claimed.

No network, credential resolution, real model, host install, public release or
Beacon mutation is part of these checks.
