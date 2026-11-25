# Local installed maintenance publication

This slice adds an unregistered, single-kind `publishInstalledMaintenance(scope, kind)` operation to trusted background SessionAccess composition. It requires the existing fixed installed worker and checked candidate/renderer, plus a matched pure comparison loader. Without these dependencies the operation is absent. Foreground attachments cannot acquire it.

The operation retains the original complete snapshot, bodies, pressure assessment and candidate. It starts an API-35 owner-maintenance attempt only under pressure and a separate, nonempty exact write commitment. The worker consumes its one-shot ticket and must complete the existing F1 cumulative handoff before the publisher accepts its draft, reads or delivery receipts.

Initial citable support comes from the checked initial prompt. Additional support comes only from the same worker's exact delivered full reads. The existing finalizer binds these references, classification admissions, confirmed attempt and issued record/batch IDs. It compares once and returns a frozen proposal. Publication submits that identical object and comparison digest, without rebuilding the snapshot.

Worker handoff does not authorize a write. Each write has its own exact commitment. Publication and failure handling reauthorize the cumulative initial and tool-delivery requests, including terminal-source grants at their original scopes. Earlier grant invalidation flags and the exact write fence remain live through issue. Source authority is not replaced with the owner record's scope or an empty manifest.

## Recovery requirement versus this implementation snapshot

The authoritative [recovery contract](architecture.md#recovery-contract) permits recomputation on a later ordinary wake. At `5984c43` the store refuses even an abandoned or failed attempt for an unchanged trigger. That is a known implementation defect, not an admission requirement. The outcomes below describe this commit; `started` or `failed` is not a completed batch. A later wake does not require a new trigger fingerprint or operator intervention when durable readback establishes there is no committed result.

## Outcomes and uncertainty

- `skipped`: below pressure or the unchanged automatic trigger.
- `saved` / `no_progress`: an exact validated batch receipt, directly or through one authorized exact batch/digest readback.
- `failed`: a known prepublication refusal followed by confirmed failure recording under current cumulative authority.
- `refused`: no ambiguous issued effect, but no authorized publication or confirmed failure recording.
- `unconfirmed`: an issued outcome cannot be established safely. No write retry or compensating failure follows an uncertain publication.

A lost begin may use one authorized exact attempt-ID read. Only a matching still-started attempt can continue with the original capture. A missing, denied or mismatched confirmation stays unconfirmed. A lost failure-recording receipt also stays unconfirmed. Session disposal joins the entire supervised operation and any issued effects; closure does not grant confirmation authority.

## Checkpoint and redo on a later wake

Only a committed maintenance batch consumes the automatic trigger. This includes a clean `no_progress` batch: continued pressure alone does not repeat it, and maintenance's own output does not advance the installed source frontier.

An abandoned `started` attempt or a known `failed` attempt has no publication checkpoint. A later ordinary invocation may prepare fresh retained input, reauthorize it, check current pressure and begin again. It does not resume a stale draft or immediately retry the old write. The shipped legacy store path follows the same checkpoint rule.

The existing schema has one attempt slot per trigger. Begin validates the stored attempt and any terminal receipt, then atomically replaces only an unpublished slot with a fresh attempt ID and a higher latest-attempt revision. Committed attempts and batches remain intact. Exact readback of a reclaimed attempt ID returns absent; stale failure and publication requests fail the existing attempt fence. No schema change, lock, lease, retry queue or exactly-once computation is added.

A denied, unreadable or malformed durable lookup cannot authorize replacement. Uncertain replies still allow only the existing exact readback in that invocation. Later recovery requires a successful authoritative store read under fresh authorization, not an assumption that an uncertain write failed. The operation does not schedule another wake itself.

## Evidence and limits

Synthetic tests in `packages/openclaw/src/host/session-owner-index.test.ts` use the actual retained API-35 addon with injected host/model execution. They cover both kinds through compare/save/reopen, dynamic inactive support, unchanged/no-pressure skips, refusal and late original-source revocation, exact write invalidation, uncertain begin/publication/failure, one-shot matching readback and closure joining. Existing installed worker and F1 handoff tests remain applicable.

Recovery tests also cover reopened synthetic Rust stores and later adapter invocations after abandoned begin, known failure, lost publication replies with committed or absent batches, and unreadable confirmation. They check stale-proposal fencing and single publication. Local validation uses locked offline Rust builds and a worktree-local test addon, not an installed host.

This does not register a scheduler, tool, command or normal dispatch path. `OM_BACKFILL_NOT_READY` and normal dispatch remain unchanged. No live data, provider calls, host installation or semantic-quality qualification are included.
