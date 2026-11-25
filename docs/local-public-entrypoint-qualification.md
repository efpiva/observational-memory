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
reader, capture correspondence, continuation checks and exposure guard. Assembly
removes only uniquely mapped, independently examined accepted positions. The
current last input and unmatched input remain raw and ordered. The carrier equals
the complete canonical owner rendering, not bounded worker orientation. No
selection, journal, store, migration, lease or application lock was added.
Compaction still delegates the original request to the native host.

Positive replacement is asserted separately from raw fallback. Missing budget,
missing transcript proof, ambiguous/current values, unsupported content, protected
read failures, stale sessions and disposal cannot be counted as positive
replacement. Repeated assembly recomputes from durable input and fresh authorized
reads; retained-history **intake** is not repeated.

The positive synthetic visible transcript is the complete accepted native prefix.
The retained preactivation events come from the separate history-intake facade.
A visible native transcript with leading uncaptured retained entries is explicitly
tested as raw fallback: the existing complete-prefix reconciler cannot prove its
accepted correspondence. Positive replacement for that shape is **not qualified**.
The smallest follow-up, if required, is bounded fresh correspondence that locates
accepted captures after those unmatched entries while retaining the unmatched
entries, not a saved selection or additional persistence.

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
  --test-name-pattern='installed public registration|live-only default|backfill opt-in|disabled nested|disabled and unsupported|opt-in common memory never hydrates' \
  packages/openclaw/src/installed-registration.test.ts packages/openclaw/src/index.test.ts \
  packages/openclaw/src/host/projection-access.test.ts
(cd packages/openclaw && ./node_modules/.bin/tsc --noEmit)
```

Result: 7 selected tests passed; the OpenClaw package typecheck and
`git diff --check` passed. No full-suite or package-build result is claimed.

No network, credential resolution, real model, host install, public release or
Beacon mutation is part of these checks.
