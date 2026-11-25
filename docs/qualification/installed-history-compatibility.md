# Installed-history compatibility repair

## Scope and evidence

Base: `1cec093a69bf1171ff3027ce13bc61a411c4285e` on
`edpiva/beacon-qualification`. This repairs an offline-reproduced compatibility
refusal. It does **not** establish the historical runtime failure's cause or
qualify a new campaign. No host was launched or changed, and no package,
provider, Beacon, or campaign retry was performed.

Read-only evidence:

- `/opt/edpiva/artifacts/om-frozen-1cec093-HRqtDaPS/disposable-guestfs-FhvgE1hr/fixture-evidence.tar`
- Archive member `om-alpha-acceptance-MiHv6u/02-retained-audit.log` contains
  the first eight native events.
- The stopped fixture's `state/agents/main/agent/openclaw-agent.sqlite` and its
  WAL were copied to a disposable temporary directory. Reading `transcript_events`
  there, including decoding compressed bodies, recovered all 12 events. Only
  this synthetic copy was opened. The original archive was not modified.
- Installed producer files were read, not executed, under
  `/Users/edpiva/.nvm/versions/node/v24.22.2/lib/node_modules/openclaw/`.
  `package.json` reports `2026.11.5`; `dist/build-info.json` reports commit
  `e13cf15ece9bbd969b7362927c315362c90c97ff`, matching the qualification pin.

### Producer semantics

References are compiled `.mjs` line numbers below `dist/`:

- `session-manager-codec-32Iitesj.mjs:30-32` identifies model/thinking changes
  as session-context metadata.
- `session-manager-AidvNL7R.mjs:2435-2456` constructs the model/thinking entries.
- `replay-history-Cj-reW6H.mjs:479-510,845-850,908-912` reads model-snapshot
  replay state and appends `{timestamp, provider, modelApi, modelId}`.
- `session-prompt-state-Vw4iZbYr.mjs:104-110,129-176,309-315` constructs and
  persists tool-surface checkpoints with `routeKey`, nullable `historyId`,
  `toolPolicy`, and `tools`. Each tool contains `name`, `description`, and
  `parameters`. This is the observed tool-pin-only form, not a system notice.
- `prompt-image-preparation-Da8KSkHk.mjs:549-560` appends bootstrap completion
  with `{timestamp, runId, sessionId}` after a completed attempt.

These are runtime bookkeeping, not conversation or generated notices. In
particular, the other system-prompt forms at
`session-prompt-state-Vw4iZbYr.mjs:274-296` include restart/prefix state. They
are **not** silently accepted as the observed tool-pin checkpoint.

### Complete stopped synthetic inventory

All non-header events have `id`, adjacent `parentId`, and outer ISO `timestamp`.
The header is outside the chain. Nested message bodies and transport metadata
were read in full, not text-projected.

| Ordinal | Native event | Shape or handling |
| --- | --- | --- |
| 0 | session v4 | id, timestamp, cwd; existing header handling |
| 1 | model_change | provider, modelId; runtime bookkeeping |
| 2 | thinking_level_change | thinkingLevel; runtime bookkeeping |
| 3 | custom/model-snapshot | data: timestamp, provider, modelApi, modelId |
| 4 | message/user | content, timestamp, idempotencyKey, complete __openclaw sender/requester/projection metadata |
| 5 | custom/openclaw.system-prompt | data: routeKey, historyId=null, toolPolicy, tools=[] |
| 6 | message/assistant | text + textSignature, api/provider/model, usage, stopReason, timestamp, responseId/responseModel, diagnostics, __openclaw.runId |
| 7 | custom/openclaw:bootstrap-context:full | data: timestamp, runId, sessionId |
| 8 | message/user | exact first activation message; exclusive prefix boundary |
| 9 | custom/openclaw.system-prompt | same tool-pin shape, tools=[om_recall name/description/JSON parameters] |
| 10 | message/assistant | activation reply with the same full assistant field shape |
| 11 | custom/openclaw:bootstrap-context:full | activation completion, same closed data shape |

An offline call using those original 12 event objects, an independently
constructed synthetic capture descriptor anchored at event 8, and the local test
addon returned an eight-event prefix. Its canonical JSON/LF stream is 13,391
bytes with SHA-256:

`7ce5f0892467f714313f8d525752f85e5df12b40d1dee9f335bc0a054742447c`

Installed selection over this exact prefix returned `selected_fields` for
ordinals 0, 4, 6 and `proposed_exclusion(runtime_bookkeeping)` for 1, 2, 3, 5, 7.
This verifies preparation through installed eligibility, not acceptance or model
execution. The checked-in shape-preserving fixture shortens bodies, IDs and
times and explicitly maps its activation to the existing test capture.

## Implementation contract

- One closed structural validator recognizes model/thinking changes and only
  the three evidenced custom runtime forms. Intake validates them everywhere,
  including the live suffix, before returning any prefix.
- Installed eligibility repeats validation and checks every nested object in
  the original JSON with the native duplicate-key inspector, including tool
  parameter-schema objects. It returns only a content-free exclusion proposal.
- The existing installed disposition codecs and store accept/read back
  `runtime_bookkeeping` using the already-present disposition column value.
  No schema, lock, journal, capture order, or checkpoint design changed.
- Excluded events remain in the exact snapshot and raw-source store. They are
  absent from model source fields, are not examined conversation, and cannot
  ground observations. Existing headers, original messages, generated notices,
  summary exclusions, lookback checks and admission/overlap rules are retained.
- Snapshot preparation refusals preserve only a bounded `{stage, code}` cause
  through acquisition/storage/intake. Existing outer error messages stay the
  same. Arbitrary host errors, paths, metadata and source bytes are not retained
  as causes. Other failure categories remain intentionally generic.
- Unknown custom types, additional control/data/tool fields, malformed values,
  side appends, foreign bootstrap sessions, and unproven system-prompt variants
  still refuse. Broader producer support requires separate evidence.

## Validation

- RED: the new normal-installed-history test failed at intake on the unchanged
  base with `OM_HISTORY_INTAKE_UNAVAILABLE` before implementation.
- Focused source/intake/eligibility tests cover exact prefix digest/bytes,
  complete-suffix validation, malformed and unknown forms, native nested
  duplicate rejection, source preservation, no runtime-field disclosure,
  durable exclusion readback/reopen and refusal of citations to exclusions.
- Both workspace TypeScript typechecks pass.
- Local debug addon build only: `cargo build --locked -p om-node`, copied into
  this worktree's ignored `.native/om-node.node` for tests. No product packaging.
- Rust installed/backfill selection tests: 70 pass. Historical fragment progress:
  14 pass. Historical progress: 29 pass.
- Changed Rust files pass focused rustfmt checking with child traversal/module
  reordering disabled. Aggregate `cargo fmt --all -- --check` reports inherited
  formatting in `store/progress.rs`, `selection/installed/reflector.rs`, and the
  pre-existing module order in `selection/installed.rs`. Those were not repaired
  as part of this compatibility slice.
- An attempted full `session-history-intake.test.ts` run exceeded the 60-second
  foreground ceiling; it is not claimed as a complete suite pass. Focused
  installed intake, checkpoint/reopen, exclusions-only and storage/correspondence
  suites were run separately. Parent owns acceptance and independent review.
