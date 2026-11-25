//! Window-local structural persistence. No model/policy authority, leases or retries.
use super::*;
use crate::membership::*;
use exact_read::{encoded_size, guarded_text, load_header, validate_header, Work};
use serde::de::DeserializeOwned;
use std::collections::{BTreeMap, BTreeSet};

// JSON may escape each byte of a bounded ID/rationale into six bytes.
const MAX_ACTION_BYTES: usize = 1024 * 1024;

fn refusal() -> StoreError {
    invalid(ValidationError::InvalidMembership)
}
fn conflict() -> StoreError {
    invalid(ValidationError::MaintenanceConflict)
}
fn work(key: &str) -> Result<Work> {
    Work::with_limit(key, MAX_MEMBERSHIP_WORK_BYTES)
}
fn digest<T: Serialize>(domain: &[u8], value: &T) -> Result<String> {
    encoded_size(value, MAX_MEMBERSHIP_BYTES)?;
    Ok(progress::hash_fields(domain, &[encode(value)?.as_bytes()]))
}
/// Shared metadata commitment only, not freshness or store authority.
pub(crate) fn memory_snapshot_digest(snapshot: &ActiveMemorySnapshot) -> Result<String> {
    digest(b"om-maintenance-snapshot-v1", snapshot)
}
/// Canonical bounded request commitment for exact uncertain-write readback.
/// Computing it grants no read or publication authority.
pub fn maintenance_proposal_digest(proposal: &MaintenanceProposal) -> Result<String> {
    digest(b"om-maintenance-proposal-v1", proposal)
}
pub(super) fn valid_hash(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
pub(super) fn json_cell<T: DeserializeOwned + Serialize>(
    row: &rusqlite::Row<'_>,
    i: usize,
    max: usize,
    w: &mut Work,
) -> Result<T> {
    let s = guarded_text(row, i, max)?;
    w.charge(s.len().saturating_mul(2))?;
    let v: T = decode(s)?;
    if encode(&v)? != s {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(v)
}
fn coordinate(r: &PositionedRecord) -> CreationCoordinate {
    CreationCoordinate {
        revision: r.header.created_revision,
        ordinal: r.header.append_ordinal,
    }
}
fn kind_name(kind: RecordKind) -> i64 {
    kind_code(kind)
}
pub(crate) fn validate_action(a: &MembershipAction) -> Result<()> {
    let rationale = match a {
        MembershipAction::Restore { rationale } => rationale,
        MembershipAction::Remove {
            reason,
            rationale,
            replacements,
        } => {
            if replacements.len() > MAX_PARENTS
                || replacements.iter().any(|id| !valid_id(id))
                || replacements.iter().collect::<HashSet<_>>().len() != replacements.len()
                || (*reason != RemovalReason::LowValue && replacements.is_empty())
            {
                return Err(refusal());
            }
            rationale
        }
    };
    if rationale.trim().is_empty() || rationale.len() > 4096 {
        return Err(refusal());
    }
    Ok(())
}
fn check_window(c: &Connection, key: &str, window: u64, cut: u64) -> Result<()> {
    validate_admission_revision_input(window)?;
    validate_admission_revision_input(cut)?;
    if window > cut || cut > admission_revision(c, key)? {
        return Err(refusal());
    }
    progress::validate_window(c, key, window)?;
    let corrupt: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM membership_events WHERE scope=?1 AND processing_start=?2 AND (typeof(revision)!='integer' OR revision<=0 OR revision>?3 OR typeof(ordinal)!='integer' OR ordinal<0 OR ordinal>=64))", params![key,window as i64,admission_revision(c,key)? as i64], |r|r.get(0))?;
    if corrupt {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(())
}
fn positioned(
    c: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    id: &str,
    w: &mut Work,
) -> Result<PositionedRecord> {
    w.charge(encode(scope)?.len())?;
    let header =
        load_header(c, key, scope, id, admission_revision(c, key)?, w)?.ok_or_else(refusal)?;
    let (birth_window, bounds) =
        progress::read_position_with_work(c, key, id, w)?.ok_or_else(refusal)?;
    let origin: String = c.query_row("SELECT CASE WHEN typeof(origin)='text' AND length(CAST(origin AS BLOB))<=16 THEN origin END FROM record_positions WHERE scope=?1 AND id=?2",params![key,id],|r|r.get(0))?;
    let origin = match origin.as_str() {
        "observer" => CreationOrigin::Observer,
        "reflector" => CreationOrigin::Reflector,
        "maintenance" => CreationOrigin::Maintenance,
        _ => return Err(StoreError::InvalidStoredData),
    };
    if (origin == CreationOrigin::Observer && header.kind != RecordKind::Observation)
        || (origin == CreationOrigin::Reflector && header.kind != RecordKind::Reflection)
    {
        return Err(StoreError::InvalidStoredData);
    }
    w.charge(encode(&bounds)?.len() + 128)?;
    Ok(PositionedRecord {
        header,
        birth_window,
        bounds,
        origin,
    })
}
fn membership(
    c: &Connection,
    key: &str,
    window: u64,
    cut: u64,
    r: PositionedRecord,
    w: &mut Work,
) -> Result<RecordMembership> {
    let (state, event) = membership_at(
        c,
        key,
        window,
        cut,
        &r.header.id,
        r.header.kind,
        r.header.created_revision,
        r.birth_window,
        w,
        |c, key, window, id, w| {
            let b = read_batch(c, key, window, id, w)?.ok_or(StoreError::InvalidStoredData)?;
            Ok(BatchBinding {
                committed_revision: b.committed_revision,
                kind: b.attempt.kind,
                changes: b.changes,
            })
        },
    )?;
    Ok(RecordMembership {
        record: r,
        state,
        event,
    })
}
pub(super) struct BatchBinding {
    pub committed_revision: u64,
    pub kind: RecordKind,
    pub changes: Vec<MembershipChange>,
}
/// One latest-event-at-cut reducer for scope and owner namespaces. The caller
/// supplies a typed, namespace-bound batch decoder, never fabricated scope data.
#[allow(clippy::too_many_arguments)]
pub(super) fn membership_at(
    c: &Connection,
    key: &str,
    window: u64,
    cut: u64,
    id: &str,
    kind: RecordKind,
    created: u64,
    birth: u64,
    w: &mut Work,
    read: impl FnOnce(&Connection, &str, u64, &str, &mut Work) -> Result<BatchBinding>,
) -> Result<(MembershipState, Option<MembershipEvent>)> {
    if created > cut || birth > window {
        return Ok((MembershipState::NotYetInWindow, None));
    }
    let mut statement=c.prepare("SELECT CASE WHEN typeof(revision)='integer' THEN revision END,CASE WHEN typeof(ordinal)='integer' THEN ordinal END,typeof(batch_id),length(CAST(batch_id AS BLOB)),CASE WHEN typeof(batch_id)='text' AND length(CAST(batch_id AS BLOB))<=1024 THEN batch_id END,typeof(action),length(CAST(action AS BLOB)),CASE WHEN typeof(action)='text' AND length(CAST(action AS BLOB))<=1048576 THEN action END FROM membership_events WHERE scope=?1 AND processing_start=?2 AND record_id=?3 AND revision<=?4 ORDER BY revision DESC,ordinal DESC LIMIT 1")?;
    let mut rows = statement.query(params![key, window as i64, id, cut as i64])?;
    let event = if let Some(row) = rows.next()? {
        let revision: i64 = row.get(0)?;
        let ordinal: i64 = row.get(1)?;
        let batch_id = guarded_text(row, 2, MAX_ID_BYTES)?.to_owned();
        let action: MembershipAction = json_cell(row, 5, MAX_ACTION_BYTES, w)?;
        validate_action(&action).map_err(|_| StoreError::InvalidStoredData)?;
        if revision <= created as i64
            || ordinal < 0
            || ordinal >= MAX_MEMBERSHIP_CHANGES as i64
            || !valid_id(&batch_id)
        {
            return Err(StoreError::InvalidStoredData);
        }
        // Metadata binding to the immutable batch, without record/source bodies.
        let batch = read(c, key, window, &batch_id, w)?;
        if batch.committed_revision != revision as u64
            || batch.kind != kind
            || batch.changes.get(ordinal as usize)
                != Some(&MembershipChange {
                    record_id: id.to_owned(),
                    action: action.clone(),
                })
        {
            return Err(StoreError::InvalidStoredData);
        }
        Some(MembershipEvent {
            batch_id,
            revision: revision as u64,
            ordinal: ordinal as usize,
            action,
        })
    } else {
        None
    };
    let state = match event.as_ref().map(|e| &e.action) {
        Some(MembershipAction::Remove { .. }) => MembershipState::Removed,
        Some(MembershipAction::Restore { .. }) => MembershipState::Active,
        None if birth == window => MembershipState::Active,
        None => MembershipState::ArchivedByReset,
    };
    Ok((state, event))
}
// Finite candidate scan includes archived/removed metadata. Exhaustion refuses,
// including the lookahead, rather than silently returning an active prefix.
fn candidates(
    c: &Connection,
    key: &str,
    window: u64,
    _cut: u64,
    w: &mut Work,
) -> Result<Vec<String>> {
    // Legacy raw appends deliberately have no stage membership. Preserve that
    // contract; unlike owners, scope inventory includes non-stage records.
    scan_candidates(c,key,window,w,"SELECT typeof(r.id),length(CAST(r.id AS BLOB)),CASE WHEN typeof(r.id)='text' AND length(CAST(r.id AS BLOB))<=1024 THEN r.id END FROM records r JOIN record_positions p ON p.scope=r.scope AND p.id=r.id WHERE r.scope=?1 AND (p.processing_start<=?2 OR typeof(p.processing_start)!='integer' OR p.processing_start>=r.created_revision) ORDER BY r.created_revision,r.append_ordinal LIMIT ?3")
}
pub(super) fn owner_candidates(
    c: &Connection,
    key: &str,
    cut: u64,
    w: &mut Work,
) -> Result<Vec<String>> {
    // Owner records are the complete inventory. A missing position must refuse,
    // not disappear through an inner join, including archived/removed records.
    scan_candidates(c,key,cut,w,"SELECT typeof(id),length(CAST(id AS BLOB)),CASE WHEN typeof(id)='text' AND length(CAST(id AS BLOB))<=1024 THEN id END FROM records WHERE scope=?1 AND created_revision<=?2 ORDER BY created_revision,append_ordinal LIMIT ?3")
}
fn scan_candidates(
    c: &Connection,
    key: &str,
    bound: u64,
    w: &mut Work,
    sql: &str,
) -> Result<Vec<String>> {
    let mut statement = c.prepare(sql)?;
    let mut rows = statement.query(params![
        key,
        bound as i64,
        (MAX_MEMBERSHIP_NODES + 1) as i64
    ])?;
    let mut ids = Vec::new();
    while let Some(row) = rows.next()? {
        let id = guarded_text(row, 0, MAX_ID_BYTES)?;
        w.charge(id.len() + 64)?;
        if ids.len() == MAX_MEMBERSHIP_NODES || !valid_id(id) {
            return Err(invalid(ValidationError::RequestTooLarge));
        }
        ids.push(id.to_owned());
    }
    Ok(ids)
}
pub(super) fn view_version(c: &Connection, key: &str, window: u64, cut: u64) -> Result<u64> {
    let v:i64=c.query_row("SELECT max(coalesce((SELECT max(r.created_revision) FROM records r JOIN record_positions p ON p.scope=r.scope AND p.id=r.id WHERE r.scope=?1 AND p.processing_start=?2 AND r.created_revision<=?3),0),coalesce((SELECT max(revision) FROM membership_events WHERE scope=?1 AND processing_start=?2 AND revision<=?3),0))",params![key,window as i64,cut as i64],|r|r.get(0))?;
    if v < 0 || v as u64 > cut {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(v as u64)
}
pub(super) fn snapshot(
    c: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    window: u64,
    cut: u64,
    w: &mut Work,
) -> Result<ActiveMemorySnapshot> {
    check_window(c, key, window, cut)?;
    let mut active = Vec::new();
    let mut previous = None;
    for id in candidates(c, key, window, cut, w)? {
        let r = positioned(c, key, scope, &id, w)?;
        let coord = coordinate(&r);
        if previous.is_some_and(|p| p >= coord) {
            return Err(StoreError::InvalidStoredData);
        }
        previous = Some(coord);
        let m = membership(c, key, window, cut, r, w)?;
        if m.state == MembershipState::Active {
            if active.len() == MAX_ACTIVE_RECORDS {
                return Err(invalid(ValidationError::RequestTooLarge));
            }
            active.push(m.record);
        }
    }
    let result = ActiveMemorySnapshot {
        scope: scope.clone(),
        processing_start: window,
        cut,
        view_version: view_version(c, key, window, cut)?,
        active,
    };
    encoded_size(&result, MAX_MEMBERSHIP_BYTES)?;
    Ok(result)
}
pub(super) fn verify_snapshot(
    c: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    s: &ActiveMemorySnapshot,
    w: &mut Work,
) -> Result<()> {
    if s.scope != *scope || s.active.len() > MAX_ACTIVE_RECORDS {
        return Err(refusal());
    }
    encoded_size(s, MAX_MEMBERSHIP_BYTES)?;
    if snapshot(c, key, scope, s.processing_start, s.cut, w)? != *s {
        return Err(StoreError::ReadBindingMismatch);
    }
    let actual = admission_revision(c, key)?;
    let version = view_version(c, key, s.processing_start, actual)?;
    if version != s.view_version {
        return Err(StoreError::StaleRevision {
            expected: s.view_version,
            actual: version,
        });
    }
    // Same version must also represent the complete current active metadata.
    let current = snapshot(c, key, scope, s.processing_start, actual, w)?;
    if current.active != s.active {
        return Err(StoreError::ReadBindingMismatch);
    }
    Ok(())
}
impl MemoryStore {
    /// Complete protected metadata only. Not a rendered view or pressure estimate.
    pub fn read_active_memory_snapshot(&self, window: u64) -> Result<ActiveMemorySnapshot> {
        self.require_managed()?;
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, true)?;
        let result = snapshot(
            &tx,
            &self.scope_key,
            &self.scope,
            window,
            admission_revision(&tx, &self.scope_key)?,
            &mut work(&self.scope_key)?,
        )?;
        tx.commit()?;
        Ok(result)
    }
    /// Exact ordered membership at a finite cut, without payload/source/vector reads.
    pub fn read_memberships(
        &self,
        window: u64,
        cut: u64,
        headers: &[RecordHeader],
    ) -> Result<Vec<RecordMembership>> {
        self.require_managed()?;
        if headers.len() > MAX_MEMBERSHIP_INPUTS {
            return Err(invalid(ValidationError::RequestTooLarge));
        }
        encoded_size(&headers, MAX_MEMBERSHIP_BYTES)?;
        for h in headers {
            validate_header(h)?;
            if h.scope != self.scope {
                return Err(refusal());
            }
        }
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, true)?;
        check_window(&tx, &self.scope_key, window, cut)?;
        let mut w = work(&self.scope_key)?;
        let mut result = Vec::new();
        for h in headers {
            let r = positioned(&tx, &self.scope_key, &self.scope, &h.id, &mut w)?;
            if r.header != *h {
                return Err(StoreError::ReadBindingMismatch);
            }
            result.push(membership(&tx, &self.scope_key, window, cut, r, &mut w)?);
        }
        encoded_size(&result, MAX_MEMBERSHIP_BYTES)?;
        tx.commit()?;
        Ok(result)
    }
    /// Trusted-adapter assertions only. Only a published batch consumes its trigger.
    /// A later wake may replace an unpublished attempt using fresh authorized input.
    pub fn begin_maintenance(
        &mut self,
        s: &ActiveMemorySnapshot,
        kind: RecordKind,
        id: &str,
        identity: &MaintenanceIdentity,
    ) -> Result<MaintenanceAttempt> {
        self.require_managed()?;
        if !valid_id(id)
            || identity.target == 0
            || identity.target > identity.pressure
            || identity.pressure > i64::MAX as u64
            || [&identity.renderer, &identity.estimator, &identity.policy]
                .iter()
                .any(|v| !valid_id(v))
            || !optional_id(&identity.operator_retry)
        {
            return Err(refusal());
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        runtime::check_scope(&tx, &self.scope, true)?;
        let mut w = work(&self.scope_key)?;
        verify_snapshot(&tx, &self.scope_key, &self.scope, s, &mut w)?;
        let observer =
            progress::read_progress(&tx, &self.scope_key, s.processing_start, Stage::Observer)?;
        let reflector =
            progress::read_progress(&tx, &self.scope_key, s.processing_start, Stage::Reflector)?;
        let upper:i64=tx.query_row("SELECT coalesce(min(processing_start),?3) FROM stage_progress WHERE scope=?1 AND stage='observer' AND processing_start>?2",params![self.scope_key,s.processing_start as i64,admission_revision(&tx,&self.scope_key)? as i64],|r|r.get(0))?;
        let captured:i64=tx.query_row("SELECT coalesce(max(recorded_revision),?2) FROM admission_targets WHERE scope=?1 AND recorded_revision>?2 AND recorded_revision<=?3 AND capture_format IS NOT NULL AND messages_json IS NOT NULL",params![self.scope_key,s.processing_start as i64,upper],|r|r.get(0))?;
        if captured < 0 {
            return Err(StoreError::InvalidStoredData);
        }
        let trigger_digest = digest(
            b"om-maintenance-trigger-v1",
            &(
                kind,
                s.processing_start,
                captured,
                observer,
                reflector,
                identity,
            ),
        )?;
        let last = latest_progress(&tx, &self.scope_key, s.processing_start, kind, &mut w)?;
        let committed = batch_for_trigger(
            &tx,
            &self.scope_key,
            s.processing_start,
            kind,
            &trigger_digest,
        )?;
        if let Some(prior_id) = attempt_for_trigger(
            &tx,
            &self.scope_key,
            s.processing_start,
            kind,
            &trigger_digest,
        )? {
            let prior = lookup_attempt(
                &tx,
                &self.scope_key,
                s.processing_start,
                kind,
                &prior_id,
                &mut w,
            )?
            .ok_or(StoreError::InvalidStoredData)?;
            if prior.batch_id != committed {
                return Err(StoreError::InvalidStoredData);
            }
            if let Some(batch_id) = &prior.batch_id {
                let batch = read_batch(&tx, &self.scope_key, s.processing_start, batch_id, &mut w)?
                    .ok_or(StoreError::InvalidStoredData)?;
                if batch.attempt != prior.attempt || batch.outcome != prior.outcome {
                    return Err(StoreError::InvalidStoredData);
                }
                return Err(invalid(ValidationError::UnchangedMaintenanceTrigger));
            }
            // Reclaim the unique unpublished trigger slot, not its revision or
            // any committed receipt. Latest-attempt fencing rejects old proposals.
            tx.execute("DELETE FROM maintenance_attempts WHERE scope=?1 AND processing_start=?2 AND kind=?3 AND attempt_id=?4", params![self.scope_key, s.processing_start as i64, kind_name(kind), prior_id])?;
        }
        if committed.is_some() {
            return Err(StoreError::InvalidStoredData);
        }
        let attempt = MaintenanceAttempt {
            scope: self.scope.clone(),
            processing_start: s.processing_start,
            kind,
            id: id.into(),
            revision: progress::next_revision(last.map_or(0, |p| p.attempt.revision))?,
            trigger_digest,
            snapshot_digest: memory_snapshot_digest(s)?,
            view_version: s.view_version,
            cut: s.cut,
        };
        tx.execute("INSERT INTO maintenance_attempts(scope,processing_start,kind,attempt_id,attempt_revision,trigger_digest,descriptor,outcome) VALUES (?1,?2,?3,?4,?5,?6,?7,'started')",params![self.scope_key,s.processing_start as i64,kind_name(kind),id,attempt.revision as i64,attempt.trigger_digest,encode(&attempt)?])?;
        bump(&tx, &self.scope_key)?;
        tx.commit()?;
        Ok(attempt)
    }
    pub fn read_maintenance_progress(
        &self,
        window: u64,
        kind: RecordKind,
    ) -> Result<Option<MaintenanceProgress>> {
        self.require_managed()?;
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, true)?;
        progress::validate_window(&tx, &self.scope_key, window)?;
        let result = latest_progress(
            &tx,
            &self.scope_key,
            window,
            kind,
            &mut work(&self.scope_key)?,
        )?;
        tx.commit()?;
        Ok(result)
    }
    /// Reconcile even an uncertain begin by the caller's exact supplied ID.
    pub fn read_maintenance_attempt(
        &self,
        window: u64,
        kind: RecordKind,
        id: &str,
    ) -> Result<Option<MaintenanceProgress>> {
        self.require_managed()?;
        if !valid_id(id) {
            return Err(refusal());
        }
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, true)?;
        progress::validate_window(&tx, &self.scope_key, window)?;
        let result = lookup_attempt(
            &tx,
            &self.scope_key,
            window,
            kind,
            id,
            &mut work(&self.scope_key)?,
        )?;
        tx.commit()?;
        Ok(result)
    }
    /// Fixed terminal failure, no publication. Late completions cannot replace a newer begin.
    pub fn fail_maintenance(&mut self, a: &MaintenanceAttempt) -> Result<MaintenanceProgress> {
        self.require_managed()?;
        validate_attempt(a, &self.scope)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        runtime::check_scope(&tx, &self.scope, true)?;
        let mut w = work(&self.scope_key)?;
        let current = check_attempt(&tx, &self.scope_key, a, &mut w)?;
        if current.outcome == MaintenanceOutcome::Failed {
            return Ok(current);
        }
        if current.outcome != MaintenanceOutcome::Started {
            return Err(conflict());
        }
        tx.execute("UPDATE maintenance_attempts SET outcome='failed' WHERE scope=?1 AND processing_start=?2 AND kind=?3 AND attempt_id=?4",params![self.scope_key,a.processing_start as i64,kind_name(a.kind),a.id])?;
        bump(&tx, &self.scope_key)?;
        tx.commit()?;
        Ok(MaintenanceProgress {
            attempt: a.clone(),
            outcome: MaintenanceOutcome::Failed,
            batch_id: None,
        })
    }
    /// Exact identity/digest readback, not replay or inferred success after uncertainty.
    pub fn read_maintenance_batch(
        &self,
        window: u64,
        id: &str,
        expected_digest: &str,
    ) -> Result<Option<MaintenanceBatch>> {
        self.require_managed()?;
        if !valid_id(id) || !valid_hash(expected_digest) {
            return Err(refusal());
        }
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, true)?;
        progress::validate_window(&tx, &self.scope_key, window)?;
        let result = read_batch(
            &tx,
            &self.scope_key,
            window,
            id,
            &mut work(&self.scope_key)?,
        )?;
        if result.as_ref().is_some_and(|b| b.digest != expected_digest) {
            return Err(conflict());
        }
        tx.commit()?;
        Ok(result)
    }
}
fn outcome(s: &str) -> Result<MaintenanceOutcome> {
    match s {
        "started" => Ok(MaintenanceOutcome::Started),
        "failed" => Ok(MaintenanceOutcome::Failed),
        "no_progress" => Ok(MaintenanceOutcome::NoProgress),
        "completed" => Ok(MaintenanceOutcome::Completed),
        _ => Err(StoreError::InvalidStoredData),
    }
}
fn validate_attempt(a: &MaintenanceAttempt, scope: &ScopeIdentity) -> Result<()> {
    encoded_size(a, 32768)?;
    if a.scope != *scope
        || !valid_id(&a.id)
        || a.revision == 0
        || a.revision > i64::MAX as u64
        || a.cut > i64::MAX as u64
        || a.processing_start > a.cut
        || a.view_version > a.cut
        || !valid_hash(&a.trigger_digest)
        || !valid_hash(&a.snapshot_digest)
    {
        return Err(refusal());
    }
    Ok(())
}
const BATCH_FOR_TRIGGER_SQL: &str = "SELECT CASE WHEN typeof(batch_id)='text' AND length(CAST(batch_id AS BLOB))<=1024 THEN batch_id END FROM maintenance_batches INDEXED BY maintenance_batches_trigger WHERE scope=?1 AND processing_start=?2 AND json_extract(CASE WHEN json_valid(result) THEN result END,'$.attempt.kind')=json_extract(?3,'$') AND json_extract(CASE WHEN json_valid(result) THEN result END,'$.attempt.trigger_digest')=?4 LIMIT 1";

/// One indexed durable-result lookup, independent of the mutable attempt row.
/// The result envelope owns the caller-supplied batch ID; never derive it from
/// the trigger or attempt ID. The unique index also bounds this read to one row.
pub(super) fn batch_for_trigger(
    c: &Connection,
    key: &str,
    window: u64,
    kind: RecordKind,
    trigger: &str,
) -> Result<Option<String>> {
    let id: Option<String> = c
        .query_row(
            BATCH_FOR_TRIGGER_SQL,
            params![key, window as i64, encode(&kind)?, trigger],
            |r| r.get(0),
        )
        .optional()?;
    if id.as_ref().is_some_and(|id| !valid_id(id)) {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(id)
}

#[cfg(test)]
mod trigger_query_tests {
    use super::*;

    #[test]
    fn maintenance_batch_trigger_lookup_is_an_exact_index_search() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(SCHEMA).unwrap();
        let mut stmt = c
            .prepare(&format!("EXPLAIN QUERY PLAN {BATCH_FOR_TRIGGER_SQL}"))
            .unwrap();
        let plan: Vec<String> = stmt
            .query_map(
                params![
                    "scope",
                    0,
                    encode(&RecordKind::Reflection).unwrap(),
                    "trigger"
                ],
                |r| r.get(3),
            )
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(plan.len(), 1, "{plan:?}");
        assert!(plan[0].contains("SEARCH maintenance_batches USING INDEX maintenance_batches_trigger (scope=? AND processing_start=? AND <expr>=? AND <expr>=?)"), "{plan:?}");
    }
}

/// The schema has one slot per trigger. Resolve it through the typed attempt
/// reader before deciding whether it has a durable publication checkpoint.
pub(super) fn attempt_for_trigger(
    c: &Connection,
    key: &str,
    window: u64,
    kind: RecordKind,
    trigger: &str,
) -> Result<Option<String>> {
    let id: Option<String> = c.query_row(
        "SELECT CASE WHEN typeof(attempt_id)='text' AND length(CAST(attempt_id AS BLOB))<=1024 THEN attempt_id END FROM maintenance_attempts WHERE scope=?1 AND processing_start=?2 AND kind=?3 AND trigger_digest=?4",
        params![key, window as i64, kind_name(kind), trigger], |r| r.get(0),
    ).optional()?;
    if id.as_ref().is_some_and(|id| !valid_id(id)) {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(id)
}
const PROGRESS_SELECT:&str="SELECT typeof(descriptor),length(CAST(descriptor AS BLOB)),CASE WHEN typeof(descriptor)='text' AND length(CAST(descriptor AS BLOB))<=32768 THEN descriptor END,CASE WHEN typeof(outcome)='text' AND length(CAST(outcome AS BLOB))<=16 THEN outcome END,CASE WHEN batch_id IS NULL OR (typeof(batch_id)='text' AND length(CAST(batch_id AS BLOB))<=1024) THEN batch_id ELSE '' END,CASE WHEN typeof(attempt_revision)='integer' THEN attempt_revision END,CASE WHEN typeof(attempt_id)='text' AND length(CAST(attempt_id AS BLOB))<=1024 THEN attempt_id END,CASE WHEN typeof(trigger_digest)='text' AND length(CAST(trigger_digest AS BLOB))=64 THEN trigger_digest END FROM maintenance_attempts";
fn progress_row(row: &rusqlite::Row<'_>, w: &mut Work) -> Result<MaintenanceProgress> {
    let attempt: MaintenanceAttempt = json_cell(row, 0, 32768, w)?;
    validate_attempt(&attempt, &attempt.scope).map_err(|_| StoreError::InvalidStoredData)?;
    let state: String = row.get(3)?;
    let state = outcome(&state)?;
    let batch_id: Option<String> = row.get(4)?;
    let revision: i64 = row.get(5)?;
    // The duplicate scalar columns are bounded before hydration too.
    let id_value = row.get_ref(6)?;
    let id = id_value
        .as_str()
        .map_err(|_| StoreError::InvalidStoredData)?;
    let trigger_value = row.get_ref(7)?;
    let trigger = trigger_value
        .as_str()
        .map_err(|_| StoreError::InvalidStoredData)?;
    if revision <= 0
        || revision as u64 != attempt.revision
        || id != attempt.id
        || trigger != attempt.trigger_digest
        || batch_id.as_ref().is_some_and(|b| !valid_id(b))
        || matches!(
            state,
            MaintenanceOutcome::Completed | MaintenanceOutcome::NoProgress
        ) != batch_id.is_some()
    {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(MaintenanceProgress {
        attempt,
        outcome: state,
        batch_id,
    })
}
pub(super) fn latest_progress(
    c: &Connection,
    key: &str,
    window: u64,
    kind: RecordKind,
    w: &mut Work,
) -> Result<Option<MaintenanceProgress>> {
    let mut statement=c.prepare(&format!("{PROGRESS_SELECT} WHERE scope=?1 AND processing_start=?2 AND kind=?3 ORDER BY attempt_revision DESC LIMIT 1"))?;
    let mut rows = statement.query(params![key, window as i64, kind_name(kind)])?;
    let result = rows.next()?.map(|r| progress_row(r, w)).transpose()?;
    if result.as_ref().is_some_and(|p| {
        p.attempt.processing_start != window
            || p.attempt.kind != kind
            || scope_key(&p.attempt.scope).ok().as_deref() != Some(key)
    }) {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(result)
}
fn lookup_attempt(
    c: &Connection,
    key: &str,
    window: u64,
    kind: RecordKind,
    id: &str,
    w: &mut Work,
) -> Result<Option<MaintenanceProgress>> {
    let mut statement = c.prepare(&format!(
        "{PROGRESS_SELECT} WHERE scope=?1 AND processing_start=?2 AND kind=?3 AND attempt_id=?4"
    ))?;
    let mut rows = statement.query(params![key, window as i64, kind_name(kind), id])?;
    let result = rows.next()?.map(|r| progress_row(r, w)).transpose()?;
    if result.as_ref().is_some_and(|p| {
        p.attempt.processing_start != window
            || p.attempt.kind != kind
            || p.attempt.id != id
            || scope_key(&p.attempt.scope).ok().as_deref() != Some(key)
    }) {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(result)
}
fn exact_attempt(
    c: &Connection,
    key: &str,
    a: &MaintenanceAttempt,
    w: &mut Work,
) -> Result<MaintenanceProgress> {
    let result =
        lookup_attempt(c, key, a.processing_start, a.kind, &a.id, w)?.ok_or_else(conflict)?;
    if result.attempt != *a {
        return Err(conflict());
    }
    Ok(result)
}
fn check_attempt(
    c: &Connection,
    key: &str,
    a: &MaintenanceAttempt,
    w: &mut Work,
) -> Result<MaintenanceProgress> {
    let current = exact_attempt(c, key, a, w)?;
    if latest_progress(c, key, a.processing_start, a.kind, w)?.as_ref() != Some(&current) {
        return Err(conflict());
    }
    Ok(current)
}
fn bump(c: &Connection, key: &str) -> Result<u64> {
    let next = progress::next_revision(admission_revision(c, key)?)?;
    c.execute(
        "UPDATE scopes SET revision=?1 WHERE identity=?2",
        params![next as i64, key],
    )?;
    Ok(next)
}
fn read_batch(
    c: &Connection,
    key: &str,
    window: u64,
    id: &str,
    w: &mut Work,
) -> Result<Option<MaintenanceBatch>> {
    read_batch_in(
        c,
        key,
        window,
        id,
        admission_revision(c, key)?,
        w,
        |a: &MaintenanceAttempt| {
            validate_attempt(a, &a.scope).map_err(|_| StoreError::InvalidStoredData)?;
            if a.processing_start != window || scope_key(&a.scope)? != key {
                return Err(StoreError::InvalidStoredData);
            }
            Ok((a.view_version, a.cut))
        },
    )
}
#[allow(clippy::too_many_arguments)]
fn read_batch_in<A: Serialize + DeserializeOwned>(
    c: &Connection,
    key: &str,
    window: u64,
    id: &str,
    current: u64,
    w: &mut Work,
    validate: impl FnOnce(&A) -> Result<(u64, u64)>,
) -> Result<Option<MaintenanceBatch<A>>> {
    let mut statement=c.prepare("SELECT typeof(result),length(CAST(result AS BLOB)),CASE WHEN typeof(result)='text' AND length(CAST(result AS BLOB))<=8388608 THEN result END,CASE WHEN typeof(committed_revision)='integer' THEN committed_revision END,CASE WHEN typeof(digest)='text' AND length(CAST(digest AS BLOB))=64 THEN digest END FROM maintenance_batches WHERE scope=?1 AND processing_start=?2 AND batch_id=?3")?;
    let mut rows = statement.query(params![key, window as i64, id])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let b: MaintenanceBatch<A> = json_cell(row, 0, MAX_MEMBERSHIP_BYTES, w)?;
    let (version, cut) = validate(&b.attempt)?;
    let revision: i64 = row.get(3)?;
    let hash: String = row.get(4)?;
    if b.batch_id != id
        || revision <= 0
        || revision as u64 != b.committed_revision
        || b.committed_revision > current
        || b.committed_revision <= cut
        || b.digest != hash
        || !valid_hash(&hash)
        || b.added_ids.len() > MAX_APPEND_RECORDS
        || b.changes.len() > MAX_MEMBERSHIP_CHANGES
        || b.before_version != version
        || b.after_version > b.committed_revision
        || !matches!(
            b.outcome,
            MaintenanceOutcome::Completed | MaintenanceOutcome::NoProgress
        )
    {
        return Err(StoreError::InvalidStoredData);
    }
    if b.added_ids.iter().any(|id| !valid_id(id))
        || b.added_ids.iter().collect::<HashSet<_>>().len() != b.added_ids.len()
        || b.changes
            .iter()
            .any(|ch| !valid_id(&ch.record_id) || validate_action(&ch.action).is_err())
        || b.changes
            .iter()
            .map(|ch| &ch.record_id)
            .collect::<HashSet<_>>()
            .len()
            != b.changes.len()
    {
        return Err(StoreError::InvalidStoredData);
    }
    let empty = b.added_ids.is_empty() && b.changes.is_empty();
    if empty != (b.outcome == MaintenanceOutcome::NoProgress)
        || b.after_version
            != if empty {
                b.before_version
            } else {
                b.committed_revision
            }
    {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(Some(b))
}

/// Same batch envelope, distinct owner descriptor. No legacy scope coercion.
#[allow(clippy::too_many_arguments)]
pub(super) fn read_owner_batch_exact(
    c: &Connection,
    key: &str,
    owner: &MemoryOwnerIdentity,
    window: u64,
    id: &str,
    current: u64,
    w: &mut Work,
) -> Result<Option<OwnerMaintenanceBatch>> {
    let validate = |a: &OwnerMaintenanceAttempt| {
        a.owner
            .validate()
            .map_err(|_| StoreError::InvalidStoredData)?;
        if a.owner != *owner
            || a.window.get() != window
            || !valid_id(&a.id)
            || a.revision == 0
            || a.revision > i64::MAX as u64
            || a.cut > current
            || a.view_version > a.cut
            || !valid_hash(&a.trigger_digest)
            || !valid_hash(&a.snapshot_digest)
        {
            return Err(StoreError::InvalidStoredData);
        }
        let valid: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM maintenance_batches b JOIN record_namespaces n ON n.identity=b.scope WHERE b.scope=?1 AND b.processing_start=?2 AND b.batch_id=?3 AND n.kind=1 AND n.owner_locator=b.owner_locator)", params![key,window as i64,id], |r|r.get(0))?;
        if !valid {
            return Err(StoreError::InvalidStoredData);
        }
        Ok((a.view_version, a.cut))
    };
    let Some(b): Option<OwnerMaintenanceBatch> =
        read_batch_in(c, key, window, id, current, w, validate)?
    else {
        return Ok(None);
    };
    // Bind the terminal attempt and batch bidirectionally as well as action,
    // ordinal, kind and graph revision. No source or result bodies are read.
    let descriptor:String=c.query_row("SELECT CASE WHEN typeof(descriptor)='text' AND length(CAST(descriptor AS BLOB))<=32768 THEN descriptor END FROM maintenance_attempts WHERE scope=?1 AND processing_start=?2 AND kind=?3 AND attempt_id=?4 AND attempt_revision=?5 AND trigger_digest=?6 AND outcome=?7 AND batch_id=?8 AND owner_locator=(SELECT owner_locator FROM record_namespaces WHERE identity=?1)",params![key,window as i64,kind_code(b.attempt.kind),b.attempt.id,b.attempt.revision as i64,b.attempt.trigger_digest,match b.outcome {MaintenanceOutcome::Completed=>"completed",MaintenanceOutcome::NoProgress=>"no_progress",_=>return Err(StoreError::InvalidStoredData)},id],|r|r.get(0))?;
    w.charge(descriptor.len() * 2)?;
    if encode(&b.attempt)? != descriptor {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(Some(b))
}

pub(super) fn read_owner_batch(
    c: &Connection,
    key: &str,
    owner: &MemoryOwnerIdentity,
    window: u64,
    id: &str,
    current: u64,
    w: &mut Work,
) -> Result<BatchBinding> {
    let b = read_owner_batch_exact(c, key, owner, window, id, current, w)?
        .ok_or(StoreError::InvalidStoredData)?;
    Ok(BatchBinding {
        committed_revision: b.committed_revision,
        kind: b.attempt.kind,
        changes: b.changes,
    })
}

/// Immediate immutable parent metadata only. Every returned edge is committed,
/// ordered, same-kind and older than its child; no parent body is hydrated.
fn parents(c: &Connection, key: &str, r: &PositionedRecord, w: &mut Work) -> Result<Vec<String>> {
    let mut statement=c.prepare("SELECT CASE WHEN typeof(ordinal)='integer' THEN ordinal END,typeof(parent_id),length(CAST(parent_id AS BLOB)),CASE WHEN typeof(parent_id)='text' AND length(CAST(parent_id AS BLOB))<=1024 THEN parent_id END,source_id IS NULL FROM edges WHERE scope=?1 AND child=?2 ORDER BY ordinal LIMIT 129")?;
    let mut rows = statement.query(params![key, r.header.id])?;
    let mut ids = Vec::new();
    while let Some(row) = rows.next()? {
        let ordinal: i64 = row.get(0)?;
        let id = guarded_text(row, 1, MAX_ID_BYTES)?;
        let no_source: bool = row.get(4)?;
        if ids.len() == MAX_PARENTS
            || ordinal != ids.len() as i64
            || !no_source
            || !valid_id(id)
            || ids.iter().any(|s| s == id)
        {
            return Err(StoreError::InvalidStoredData);
        }
        w.charge(encode(&r.header.scope)?.len())?;
        let h = load_header(c, key, &r.header.scope, id, admission_revision(c, key)?, w)?
            .ok_or(StoreError::InvalidStoredData)?;
        if h.kind != r.header.kind || h.created_revision >= r.header.created_revision {
            return Err(StoreError::InvalidStoredData);
        }
        w.charge(id.len() + 64)?;
        ids.push(id.to_owned());
    }
    if ids.len() < 2 {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(ids)
}
// Used by the original position decoder only for explicitly maintenance-born
// records. No recursive decoder or body read: exact immediate bounds are enough
// here; observation examination separately traverses inherited evidence.
pub(super) fn validate_maintenance_position(
    c: &Connection,
    key: &str,
    id: &str,
    window: u64,
    bounds: &SourceBounds,
    w: &mut Work,
) -> Result<()> {
    let scope: ScopeIdentity = decode(key)?;
    let header = load_header(c, key, &scope, id, admission_revision(c, key)?, w)?
        .ok_or(StoreError::InvalidStoredData)?;
    let r = PositionedRecord {
        header,
        birth_window: window,
        bounds: bounds.clone(),
        origin: CreationOrigin::Maintenance,
    };
    let ids = parents(c, key, &r, w)?;
    let mut positions = Vec::new();
    for id in ids {
        let mut statement=c.prepare("SELECT CASE WHEN typeof(p.processing_start)='integer' THEN p.processing_start END,typeof(p.bounds),length(CAST(p.bounds AS BLOB)),CASE WHEN typeof(p.bounds)='text' AND length(CAST(p.bounds AS BLOB))<=1024 THEN p.bounds END,r.created_revision,CASE WHEN typeof(p.origin)='text' AND length(CAST(p.origin AS BLOB))<=16 THEN p.origin END FROM record_positions p JOIN records r ON r.scope=p.scope AND r.id=p.id WHERE p.scope=?1 AND p.id=?2")?;
        let mut rows = statement.query(params![key, id])?;
        let row = rows.next()?.ok_or(StoreError::InvalidStoredData)?;
        let birth: i64 = row.get(0)?;
        let b: SourceBounds = json_cell(row, 1, 1024, w)?;
        let parent_revision: i64 = row.get(4)?;
        let origin: String = row.get(5)?;
        if !matches!(origin.as_str(), "observer" | "reflector" | "maintenance")
            || parent_revision <= 0
            || b.end.item >= parent_revision as u64
            || (origin != "maintenance" && b.start.item <= birth as u64)
            || birth < 0
            || birth as u64 > window
            || b.start > b.end
            || b.start.segment != 1
            || b.end.segment != 1
            || b.start.item == 0
            || b.end.item >= r.header.created_revision
            || b.start.fragment != 0
            || b.end.fragment != 0
            || b.start.message >= MAX_CAPTURE_MESSAGES as u64
            || b.end.message >= MAX_CAPTURE_MESSAGES as u64
        {
            return Err(StoreError::InvalidStoredData);
        }
        positions.push(b);
    }
    if progress::union(&positions)? != *bounds {
        return Err(StoreError::InvalidStoredData);
    }
    let batch_id: String=c.query_row("SELECT CASE WHEN typeof(batch_id)='text' AND length(CAST(batch_id AS BLOB))<=1024 THEN batch_id END FROM maintenance_batches WHERE scope=?1 AND processing_start=?2 AND committed_revision=?3",params![key,window as i64,r.header.created_revision as i64],|row|row.get(0)).optional()?.ok_or(StoreError::InvalidStoredData)?;
    let batch = read_batch(c, key, window, &batch_id, w)?.ok_or(StoreError::InvalidStoredData)?;
    if batch.attempt.kind != r.header.kind
        || batch.added_ids.get(r.header.append_ordinal) != Some(&r.header.id)
    {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(())
}
fn observer_witness(
    c: &Connection,
    key: &str,
    r: &PositionedRecord,
    w: &mut Work,
) -> Result<ExaminationWitness> {
    if r.origin != CreationOrigin::Observer || r.header.kind != RecordKind::Observation {
        return Err(StoreError::InvalidStoredData);
    }
    let p = progress::read_progress(c, key, r.birth_window, Stage::Reflector)?;
    w.charge(encode(&p)?.len().saturating_mul(2))?;
    let StageCursor::Reflector {
        after: Some(frontier),
    } = p.cursor
    else {
        return Err(invalid(ValidationError::UnexaminedObservation));
    };
    if frontier < coordinate(r) {
        return Err(invalid(ValidationError::UnexaminedObservation));
    }
    Ok(ExaminationWitness::Observer {
        stage_revision: p.revision,
        frontier,
    })
}
fn inherited(
    c: &Connection,
    key: &str,
    r: &PositionedRecord,
    w: &mut Work,
) -> Result<(InheritedExamination, ExaminationWitness)> {
    let mut statement=c.prepare("SELECT typeof(evidence),length(CAST(evidence AS BLOB)),CASE WHEN typeof(evidence)='text' AND length(CAST(evidence AS BLOB))<=8388608 THEN evidence END,CASE WHEN typeof(batch_id)='text' AND length(CAST(batch_id AS BLOB))<=1024 THEN batch_id END,CASE WHEN typeof(processing_start)='integer' THEN processing_start END FROM maintenance_examination WHERE scope=?1 AND record_id=?2")?;
    let mut rows = statement.query(params![key, r.header.id])?;
    let row = rows.next()?.ok_or(StoreError::InvalidStoredData)?;
    let evidence: InheritedExamination = json_cell(row, 0, MAX_MEMBERSHIP_BYTES, w)?;
    let batch_id: String = row.get(3)?;
    let window: i64 = row.get(4)?;
    if window < 0
        || window as u64 != r.birth_window
        || evidence.record != *r
        || evidence.parents.len() < 2
        || evidence.parents.len() > MAX_PARENTS
    {
        return Err(StoreError::InvalidStoredData);
    }
    let batch =
        read_batch(c, key, r.birth_window, &batch_id, w)?.ok_or(StoreError::InvalidStoredData)?;
    if batch.committed_revision != r.header.created_revision
        || batch.attempt.kind != RecordKind::Observation
        || batch.added_ids.get(r.header.append_ordinal) != Some(&r.header.id)
    {
        return Err(StoreError::InvalidStoredData);
    }
    Ok((
        evidence,
        ExaminationWitness::Maintenance {
            batch_id,
            batch_digest: batch.digest,
        },
    ))
}
/// Bounded iterative ancestry, never Rust recursion on stored graphs. Witnesses
/// bind exact immutable headers, positions and immediate edge ordering.
fn examine(
    c: &Connection,
    key: &str,
    root: &PositionedRecord,
    w: &mut Work,
) -> Result<ExaminationWitness> {
    if root.header.kind != RecordKind::Observation {
        return Err(refusal());
    }
    let mut pending = vec![(root.clone(), None)];
    let mut seen = BTreeSet::new();
    let mut root_witness = None;
    let mut visits = 0;
    while let Some((r, expected)) = pending.pop() {
        visits += 1;
        w.charge(encode(&r)?.len() + 128)?;
        if visits > MAX_MEMBERSHIP_NODES {
            return Err(invalid(ValidationError::RequestTooLarge));
        }
        if positioned(c, key, &r.header.scope, &r.header.id, w)? != r {
            return Err(StoreError::InvalidStoredData);
        }
        let witness = match r.origin {
            CreationOrigin::Observer => observer_witness(c, key, &r, w)?,
            CreationOrigin::Maintenance => {
                let (evidence, witness) = inherited(c, key, &r, w)?;
                let ids = parents(c, key, &r, w)?;
                if ids.len() != evidence.parents.len() {
                    return Err(StoreError::InvalidStoredData);
                }
                for (id, p) in ids.iter().zip(&evidence.parents) {
                    if id != &p.record.header.id
                        || p.record.header.scope != r.header.scope
                        || p.record.header.kind != r.header.kind
                        || p.record.birth_window > r.birth_window
                        || p.record.header.created_revision >= r.header.created_revision
                    {
                        return Err(StoreError::InvalidStoredData);
                    }
                }
                if seen.insert(r.header.id.clone()) {
                    for p in evidence.parents {
                        pending.push((p.record, Some(p.witness)));
                    }
                }
                witness
            }
            CreationOrigin::Reflector => return Err(StoreError::InvalidStoredData),
        };
        if let Some(expected) = expected {
            match (&expected, &witness) {
                (
                    ExaminationWitness::Observer {
                        stage_revision: old,
                        frontier: before,
                    },
                    ExaminationWitness::Observer {
                        stage_revision: new,
                        frontier: after,
                    },
                ) if old > &0 && old <= new && before <= after && *before >= coordinate(&r) => {
                    let found: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM records r JOIN record_positions p ON p.scope=r.scope AND p.id=r.id WHERE r.scope=?1 AND r.created_revision=?2 AND r.append_ordinal=?3 AND r.kind=0 AND p.processing_start=?4 AND p.origin='observer')",params![key,before.revision as i64,before.ordinal as i64,r.birth_window as i64],|row|row.get(0))?;
                    if !found {
                        return Err(StoreError::InvalidStoredData);
                    }
                }
                _ if expected == witness => {}
                _ => return Err(StoreError::InvalidStoredData),
            }
        }
        if root_witness.is_none() {
            root_witness = Some(witness);
        }
    }
    root_witness.ok_or(StoreError::InvalidStoredData)
}
pub(crate) fn validate_proposal(p: &MaintenanceProposal, scope: &ScopeIdentity) -> Result<()> {
    if p.fully_read.len() > MAX_MEMBERSHIP_INPUTS
        || p.additions.len() > MAX_APPEND_RECORDS
        || p.changes.len() > MAX_MEMBERSHIP_CHANGES
    {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    encoded_size(p, MAX_MEMBERSHIP_BYTES)?;
    validate_attempt(&p.attempt, scope)?;
    if !valid_id(&p.batch_id)
        || p.snapshot.scope != *scope
        || p.snapshot.processing_start != p.attempt.processing_start
        || p.snapshot.cut != p.attempt.cut
        || p.snapshot.view_version != p.attempt.view_version
        || memory_snapshot_digest(&p.snapshot)? != p.attempt.snapshot_digest
    {
        return Err(refusal());
    }
    let mut ids = HashSet::new();
    for m in &p.fully_read {
        validate_header(&m.record.header)?;
        if m.record.header.scope != *scope
            || m.record.header.kind != p.attempt.kind
            || m.record.header.created_revision > p.snapshot.cut
            || m.record.birth_window > p.snapshot.processing_start
            || !ids.insert(&m.record.header.id)
        {
            return Err(refusal());
        }
    }
    let mut added = HashSet::new();
    let mut text = 0;
    let mut bytes = 0;
    for r in &p.additions {
        validate_record(r)?;
        if r.kind() != p.attempt.kind
            || !matches!(
                &r.derivation,
                Derivation::ConsolidatedObservation { .. }
                    | Derivation::ConsolidatedReflection { .. }
            )
            || ids.contains(&r.id)
            || !added.insert(&r.id)
        {
            return Err(refusal());
        }
        text += r.text.len();
        bytes += encoded_size(r, MAX_APPEND_ENCODED_BYTES)?;
    }
    if text > MAX_APPEND_TEXT_BYTES || bytes > MAX_APPEND_ENCODED_BYTES {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    let mut changed = HashSet::new();
    for ch in &p.changes {
        validate_action(&ch.action)?;
        if !valid_id(&ch.record_id)
            || !ids.contains(&ch.record_id)
            || !changed.insert(&ch.record_id)
            || added.contains(&ch.record_id)
        {
            return Err(refusal());
        }
    }
    Ok(())
}
/// All ordinary removed nodes with retained-representative claims must reach
/// active same-kind terminals. The whole hypothetical relation is checked.
pub(super) fn validate_relations(
    c: &Connection,
    key: &str,
    snapshot: &ActiveMemorySnapshot,
    cut: u64,
    additions: &[MemoryRecord],
    changes: &[MembershipChange],
    w: &mut Work,
) -> Result<()> {
    let scope = &snapshot.scope;
    let window = snapshot.processing_start;
    let mut graph: BTreeMap<String, (RecordKind, bool, Vec<String>)> = BTreeMap::new();
    for id in candidates(c, key, window, cut, w)? {
        let m = membership(c, key, window, cut, positioned(c, key, scope, &id, w)?, w)?;
        let replacements = match m.event.as_ref().map(|e| &e.action) {
            Some(MembershipAction::Remove { replacements, .. }) => replacements.clone(),
            _ => Vec::new(),
        };
        graph.insert(
            id,
            (
                m.record.header.kind,
                m.state == MembershipState::Active,
                replacements,
            ),
        );
    }
    for r in additions {
        graph.insert(r.id.clone(), (r.kind(), true, Vec::new()));
    }
    for ch in changes {
        let node = graph.get_mut(&ch.record_id).ok_or_else(refusal)?;
        match &ch.action {
            MembershipAction::Restore { .. } => {
                node.1 = true;
                node.2.clear();
            }
            MembershipAction::Remove { replacements, .. } => {
                node.1 = false;
                node.2 = replacements.clone();
            }
        }
    }
    validate_replacement_closure(&graph, w)
}

pub(super) fn validate_replacement_closure(
    graph: &BTreeMap<String, (RecordKind, bool, Vec<String>)>,
    w: &mut Work,
) -> Result<()> {
    if graph.len() > MAX_MEMBERSHIP_NODES {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    // Iterative DFS with enter/leave colors. Active nodes terminate old chains.
    let mut finished = BTreeSet::new();
    for (root, (_, active, edges)) in graph {
        if *active || edges.is_empty() || finished.contains(root) {
            continue;
        }
        let mut path = BTreeSet::new();
        let mut stack = vec![(root.clone(), false)];
        while let Some((id, leave)) = stack.pop() {
            w.charge(id.len() + 64)?;
            if leave {
                path.remove(&id);
                finished.insert(id);
                continue;
            }
            if finished.contains(&id) {
                continue;
            }
            if !path.insert(id.clone()) {
                return Err(refusal());
            }
            let (kind, active, edges) = graph.get(&id).ok_or_else(refusal)?;
            if *active {
                path.remove(&id);
                finished.insert(id);
                continue;
            }
            if edges.is_empty() {
                return Err(refusal());
            }
            stack.push((id, true));
            for next in edges.iter().rev() {
                if graph.get(next).is_none_or(|n| n.0 != *kind) {
                    return Err(refusal());
                }
                stack.push((next.clone(), false));
            }
        }
    }
    Ok(())
}
impl MemoryStore {
    /// Structural atomic publication only. Fully-read/classification/model/
    /// pressure/semantic acceptance assertions require the later policy adapter.
    pub fn publish_maintenance(&mut self, p: &MaintenanceProposal) -> Result<MaintenanceBatch> {
        self.require_managed()?;
        validate_proposal(p, &self.scope)?;
        let hash = maintenance_proposal_digest(p)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        runtime::check_scope(&tx, &self.scope, true)?;
        let mut w = work(&self.scope_key)?;
        if let Some(saved) = read_batch(
            &tx,
            &self.scope_key,
            p.attempt.processing_start,
            &p.batch_id,
            &mut w,
        )? {
            if saved.digest != hash {
                return Err(conflict());
            }
            tx.commit()?;
            return Ok(saved);
        }
        if check_attempt(&tx, &self.scope_key, &p.attempt, &mut w)?.outcome
            != MaintenanceOutcome::Started
        {
            return Err(conflict());
        }
        verify_snapshot(&tx, &self.scope_key, &self.scope, &p.snapshot, &mut w)?;
        let cut = admission_revision(&tx, &self.scope_key)?;
        let window = p.attempt.processing_start;
        let mut inventory = BTreeMap::new();
        for expected in &p.fully_read {
            let actual = membership(
                &tx,
                &self.scope_key,
                window,
                cut,
                positioned(
                    &tx,
                    &self.scope_key,
                    &self.scope,
                    &expected.record.header.id,
                    &mut w,
                )?,
                &mut w,
            )?;
            if actual != *expected {
                return Err(StoreError::ReadBindingMismatch);
            }
            inventory.insert(actual.record.header.id.clone(), actual);
        }
        let mut used = BTreeSet::new();
        let mut positions = Vec::new();
        let mut examination = Vec::new();
        for r in &p.additions {
            let (ids, kind) = memory_parents(&r.derivation).ok_or_else(refusal)?;
            if kind != p.attempt.kind {
                return Err(refusal());
            }
            let mut bounds = Vec::new();
            let mut examined = Vec::new();
            for id in ids {
                let parent = inventory.get(id).ok_or_else(refusal)?;
                if parent.state == MembershipState::NotYetInWindow {
                    return Err(refusal());
                }
                used.insert(id.clone());
                bounds.push(parent.record.bounds.clone());
                if kind == RecordKind::Observation {
                    examined.push(ExaminedParent {
                        record: parent.record.clone(),
                        witness: examine(&tx, &self.scope_key, &parent.record, &mut w)?,
                    });
                }
            }
            positions.push(progress::union(&bounds)?);
            examination.push(examined);
        }
        let added_ids: BTreeSet<_> = p.additions.iter().map(|r| r.id.clone()).collect();
        for ch in &p.changes {
            let m = inventory.get(&ch.record_id).ok_or_else(refusal)?;
            used.insert(ch.record_id.clone());
            match &ch.action {
                MembershipAction::Remove { replacements, .. } => {
                    if m.state != MembershipState::Active {
                        return Err(refusal());
                    }
                    if p.attempt.kind == RecordKind::Observation {
                        examine(&tx, &self.scope_key, &m.record, &mut w)?;
                    }
                    for id in replacements {
                        if !added_ids.contains(id) {
                            if !inventory.contains_key(id) {
                                return Err(refusal());
                            }
                            used.insert(id.clone());
                        }
                    }
                }
                MembershipAction::Restore { .. } => {
                    if !matches!(
                        m.state,
                        MembershipState::Removed | MembershipState::ArchivedByReset
                    ) {
                        return Err(refusal());
                    }
                }
            }
        }
        if used.len() != inventory.len() {
            return Err(refusal());
        }
        validate_relations(
            &tx,
            &self.scope_key,
            &p.snapshot,
            cut,
            &p.additions,
            &p.changes,
            &mut w,
        )?;
        let next = progress::next_revision(cut)?;
        let empty = p.additions.is_empty() && p.changes.is_empty();
        let batch = MaintenanceBatch {
            batch_id: p.batch_id.clone(),
            digest: hash,
            attempt: p.attempt.clone(),
            before_version: p.snapshot.view_version,
            after_version: if empty { p.snapshot.view_version } else { next },
            committed_revision: next,
            added_ids: p.additions.iter().map(|r| r.id.clone()).collect(),
            changes: p.changes.clone(),
            outcome: if empty {
                MaintenanceOutcome::NoProgress
            } else {
                MaintenanceOutcome::Completed
            },
        };
        encoded_size(&batch, MAX_MEMBERSHIP_BYTES)?;
        // Everything above is validation. All effects below commit together.
        insert_records(&tx, &self.scope_key, next, &p.additions)?;
        tx.execute("INSERT INTO maintenance_batches(scope,processing_start,batch_id,committed_revision,digest,result) VALUES (?1,?2,?3,?4,?5,?6)",params![self.scope_key,window as i64,batch.batch_id,next as i64,batch.digest,encode(&batch)?])?;
        for ((r, bounds), parents) in p.additions.iter().zip(&positions).zip(examination) {
            tx.execute("INSERT INTO record_positions(scope,id,processing_start,bounds,origin) VALUES (?1,?2,?3,?4,'maintenance')",params![self.scope_key,r.id,window as i64,encode(bounds)?])?;
            if r.kind() == RecordKind::Observation {
                // Header decoder requires the creation revision to be visible
                // inside this transaction, before immutable evidence is formed.
                tx.execute(
                    "UPDATE scopes SET revision=?1 WHERE identity=?2",
                    params![next as i64, self.scope_key],
                )?;
                let header = load_header(&tx, &self.scope_key, &self.scope, &r.id, next, &mut w)?
                    .ok_or(StoreError::InvalidStoredData)?;
                let evidence = InheritedExamination {
                    record: PositionedRecord {
                        header,
                        birth_window: window,
                        bounds: bounds.clone(),
                        origin: CreationOrigin::Maintenance,
                    },
                    parents,
                };
                encoded_size(&evidence, MAX_MEMBERSHIP_BYTES)?;
                tx.execute("INSERT INTO maintenance_examination(scope,record_id,processing_start,batch_id,evidence) VALUES (?1,?2,?3,?4,?5)",params![self.scope_key,r.id,window as i64,batch.batch_id,encode(&evidence)?])?;
            }
        }
        for (ordinal, ch) in p.changes.iter().enumerate() {
            tx.execute("INSERT INTO membership_events(scope,processing_start,record_id,revision,ordinal,batch_id,action) VALUES (?1,?2,?3,?4,?5,?6,?7)",params![self.scope_key,window as i64,ch.record_id,next as i64,ordinal as i64,batch.batch_id,encode(&ch.action)?])?;
        }
        tx.execute("UPDATE maintenance_attempts SET outcome=?1,batch_id=?2 WHERE scope=?3 AND processing_start=?4 AND kind=?5 AND attempt_id=?6",params![if empty {"no_progress"} else {"completed"},batch.batch_id,self.scope_key,window as i64,kind_name(p.attempt.kind),p.attempt.id])?;
        tx.execute(
            "UPDATE scopes SET revision=?1 WHERE identity=?2",
            params![next as i64, self.scope_key],
        )?;
        tx.commit()?;
        Ok(batch)
    }
}
