# Installed backfill scheduling repair

## Scope and cause

Baseline: clean `a6394d5f74af45b0021ec4c5cdd63e1990bf13e6` in
`/opt/edpiva/repos/om-beacon-qualification`.

`MemoryService.lookup` enqueued every discovered scope. Installed intake adds a
null-generation historical source alongside the capture scope. That source stays
readable, but it is not an installed extraction route. Enqueuing it created an
independent failed/pending task after the capture route had drained.

Registration already selects the installed memory driver when
`config.backfill.enabled` is true. The repair uses that discriminator to omit
null-generation sources from scheduling only. It retains every capture candidate;
the existing driver still verifies the exact saved owner, window, activation and
mode before effects. Binding errors, unsupported deliveries and missing boundaries
are not converted to idle. Legacy discovery, recall, multi-generation scheduling,
reset and invalidation are unchanged. No new state, schema, locks or retry loop.

## Regression evidence

The existing public-registration test now records real native coordinator wake
scopes and finish counts. Its store wrapper returns historical sources first to
reject positional routing. Counts reset at each coordinator creation, so a prior
service cannot supply a stale successful result for a restart.

The default ordered-stage scenario exercises first capture before history intake,
verified capture plus sealed historical discovery, interruption after durable
Observer publication, service restart, a second accepted turn, saved Observer and
Reflector progress, both maintenance kinds, additive owner context, and later
external wakes. Both accepted payloads and their ordered receipts remain durable.
The real coordinator reaches `0 live / 0 pending` before and after the final
restart. Policy-denied capture instead remains `0 live / 1 pending`.

Before the implementation change, the new default registration assertion failed:
`linked history is never a separate runnable route`. The pre-existing `.native`
addon was used for that initial RED observation. Final passing evidence below uses
the freshly matched addon.

Four additional service cases cover valid pre-intake routing, binding mismatch,
missing boundary and unsupported pending delivery. The latter three inject
metadata failures through the existing store seam. All retain genuine capture as
pending without automatic rearming. Existing native-backed alternate, null,
disabled-history, paused and uninstalled route refusals also pass.

## Exact validation

Node `v24.22.2`, darwin arm64. No Rust source changed. To establish addon/source
matching, ran:

```sh
cargo +1.95.0 build --locked -p om-node
cp target/debug/libom_node.dylib .native/om-node.node
shasum -a 256 .native/om-node.node
```

The successful current-source dev build and copied addon have SHA-256
`d89cddec628645d7f4c3e74ad454fbd0cd7c4a04286e19ae8129d0d8d20a84c3`.
The prior `.native` hash was
`9b4894ee3f3fb8efac1352e8bf25098ccbfb2b8673dd0a31c3f3d7368d48f487`;
this repair does not claim that prior binary matched the baseline. The ignored
release build record was older and was not used as current provenance.

Final commands, all successful:

```sh
node --conditions=development --test packages/openclaw/src/service.test.ts packages/openclaw/src/historical-service.test.ts packages/openclaw/src/installed-memory-driver.test.ts
# 66 tests passed, including legacy generations, new wakes, reset and invalidation.

node --conditions=development --test --test-name-pattern='installed extraction callback (alternate|null|disabled-history|paused|uninstalled):' packages/openclaw/src/host/session-history-intake.test.ts
# 5 route-refusal tests passed.

node --conditions=development --test --test-name-pattern='installed public registration: restart after Observer, ordered stages, pressure and recent target default' packages/openclaw/src/installed-registration.test.ts
# 7 tests passed, including nested additive-context checks.

node --conditions=development --test --test-name-pattern='installed public registration: model policy denial' packages/openclaw/src/installed-registration.test.ts
# 1 test passed; genuine blocked capture remains pending.

pnpm --filter @efpiva/observational-memory-openclaw typecheck
# tsc --noEmit passed.

git diff --check
# Passed.
```

## Limits and handoff

The regression uses the actual public registration composition, current native
addon and durable temporary SQLite stores. Host scheduling, transcript SDK and
model transport are synthetic. This is not a real host/provider run or a packaged
restart qualification. The full suite, other registration matrix variants and
release packaging were not run for this repair. No fixtures, real host data,
provider, product release, external service or Shipyard state changed.

The parent owns independent review, package construction and pilot qualification.
