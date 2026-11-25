# Local installed maintenance publication

This slice adds an unregistered, single-kind `publishInstalledMaintenance(scope, kind)` operation to trusted background SessionAccess composition. It requires the existing fixed installed worker and checked candidate/renderer, plus a matched pure comparison loader. Without these dependencies the operation is absent. Foreground attachments cannot acquire it.

The operation retains the original complete snapshot, bodies, pressure assessment and candidate. It starts an API-35 owner-maintenance attempt only under pressure and a separate, nonempty exact write commitment. The worker consumes its one-shot ticket and must complete the existing F1 cumulative handoff before the publisher accepts its draft, reads or delivery receipts.

Initial citable support comes from the checked initial prompt. Additional support comes only from the same worker's exact delivered full reads. The existing finalizer binds these references, classification admissions, confirmed attempt and issued record/batch IDs. It compares once and returns a frozen proposal. Publication submits that identical object and comparison digest, without rebuilding the snapshot.

Worker handoff does not authorize a write. Each write has its own exact commitment. Publication and failure handling reauthorize the cumulative initial and tool-delivery requests, including terminal-source grants at their original scopes. Earlier grant invalidation flags and the exact write fence remain live through issue. Source authority is not replaced with the owner record's scope or an empty manifest.

## Outcomes and uncertainty

- `skipped`: below pressure, or a batch already committed for this trigger.
- `saved` / `no_progress`: an exact validated batch receipt, directly or through one authorized exact batch/digest readback.
- `failed`: a known prepublication refusal followed by confirmed failure recording under current cumulative authority.
- `refused`: no ambiguous issued effect, but no authorized publication or confirmed failure recording.
- `unconfirmed`: an issued outcome cannot be established safely. No write retry or compensating failure follows an uncertain publication.

A lost begin may use one authorized exact attempt-ID read. Only a matching still-started attempt can continue with the original capture. A missing, denied or mismatched confirmation stays unconfirmed. A lost failure-recording receipt also stays unconfirmed. Session disposal joins the entire supervised operation and any issued effects; closure does not grant confirmation authority.

## Checkpoint and redo on a later wake

Under the [recovery contract](architecture.md#recovery-contract), only a committed maintenance batch consumes the automatic trigger. This includes a clean `no_progress` batch: continued pressure alone does not repeat it, and maintenance's own output does not advance the installed source frontier.

A `started` or `failed` attempt is not proof that publication is absent. If the stored attempt and an independent batch lookup agree that nothing committed, a later ordinary invocation may prepare fresh retained input, reauthorize it, check current pressure and begin again. It does not resume a stale draft or immediately retry the old write. The shipped legacy store path follows the same checkpoint rule.

Development schema 23 indexes committed batches by namespace, window, maintenance kind and trigger. Both installed and legacy maintenance check that index in the same transaction as the attempt lookup. A missing or contradictory attempt with an existing batch is a conflict: leave the batch intact and do not dispatch another worker. Only a confirmed unpublished slot may be replaced with a higher attempt revision; stale proposals cannot publish. Older schemas are refused without conversion. No application lock, lease or retry queue is required.

A denied, unreadable or malformed durable lookup cannot authorize replacement. Uncertain replies still allow only the existing exact readback in that invocation. Later recovery requires a successful authoritative store read under fresh authorization, not an assumption that an uncertain write failed. The operation does not schedule another wake itself.

## Evidence and limits

Synthetic tests in `packages/openclaw/src/host/session-owner-index.test.ts` use the actual retained API-35 addon with injected host/model execution. They cover both kinds through compare/save/reopen, dynamic inactive support, unchanged/no-pressure skips, refusal and late original-source revocation, exact write invalidation, uncertain begin/publication/failure, one-shot matching readback and closure joining. Existing installed worker and F1 handoff tests remain applicable.

Recovery tests also cover reopened synthetic Rust stores and later adapter invocations after abandoned begin, known failure, lost publication replies with committed or absent batches, and unreadable confirmation. They check stale-proposal fencing and single publication. Local validation uses locked offline Rust builds and a worktree-local test addon, not an installed host.

This maintenance-publication slice did not register a scheduler, tool, command or normal dispatch path. Subsequent [public-entrypoint local qualification](local-public-entrypoint-qualification.md) enables explicit backfill opt-in through the existing registered composition. No live data, provider calls, host installation or semantic-quality qualification are included.
