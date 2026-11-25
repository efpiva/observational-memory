//! Installed owner-bound structural maintenance. No pressure, delivery, model,
//! classification or semantic authority is established by these operations.
use super::*;
use crate::{
    membership::*,
    memory_render::{owner_maintenance_proposal_digest, OwnerMaintenanceProposal},
};
use membership::{json_cell, valid_hash};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

type Work = exact_read::Work;
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnerMaintenanceProgress {
    pub attempt: OwnerMaintenanceAttempt,
    pub outcome: MaintenanceOutcome,
    pub batch_id: Option<String>,
}
fn refusal() -> StoreError {
    invalid(ValidationError::InvalidMembership)
}
fn conflict() -> StoreError {
    invalid(ValidationError::MaintenanceConflict)
}
fn work(graph: &str) -> Result<Work> {
    Work::with_limit(graph, MAX_MEMBERSHIP_WORK_BYTES)
}
pub(super) fn context(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    owner: &MemoryOwnerIdentity,
    window: MemoryWindowId,
) -> Result<(MemoryOwnerBinding, String, String, u64)> {
    let result = result_graph::context(c, scope, key, owner)?;
    if result.0.active_window != window {
        return Err(StoreError::ReadBindingMismatch);
    }
    // Only the existing positive installed CAPTURE route may write. A history
    // scope that can read the common graph is not a maintenance writer.
    progress::installed::route(c, scope, key, &result.0, 0)?;
    Ok(result)
}
fn check_read_window(c: &Connection, locator: &str, window: MemoryWindowId) -> Result<()> {
    let exists: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM memory_windows WHERE locator=?1 AND id=?2)",
        params![locator, window.get() as i64],
        |r| r.get(0),
    )?;
    if !exists {
        return Err(StoreError::ReadBindingMismatch);
    }
    Ok(())
}
fn validate_attempt(a: &OwnerMaintenanceAttempt) -> Result<()> {
    encoded_size(a, 32768)?;
    a.owner.validate()?;
    if !valid_id(&a.id)
        || a.revision == 0
        || a.revision > i64::MAX as u64
        || a.cut > i64::MAX as u64
        || a.view_version > a.cut
        || !valid_hash(&a.trigger_digest)
        || !valid_hash(&a.snapshot_digest)
    {
        return Err(refusal());
    }
    Ok(())
}
fn verify_snapshot(
    c: &Connection,
    locator: &str,
    graph: &str,
    current: u64,
    s: &OwnerActiveMemorySnapshot,
    w: &mut Work,
) -> Result<()> {
    if s.active.len() > MAX_ACTIVE_RECORDS {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    encoded_size(s, MAX_MEMBERSHIP_BYTES)?;
    if result_graph::owner_snapshot(c, locator, graph, &s.owner, s.window, s.cut, current, w)? != *s
    {
        return Err(StoreError::ReadBindingMismatch);
    }
    let now =
        result_graph::owner_snapshot(c, locator, graph, &s.owner, s.window, current, current, w)?;
    if now.view_version != s.view_version || now.active != s.active {
        return Err(StoreError::ReadBindingMismatch);
    }
    Ok(())
}
fn lookup(
    c: &Connection,
    graph: &str,
    owner: &MemoryOwnerIdentity,
    window: MemoryWindowId,
    kind: RecordKind,
    id: Option<&str>,
    w: &mut Work,
) -> Result<Option<OwnerMaintenanceProgress>> {
    let mut stmt = c.prepare("SELECT typeof(descriptor),length(CAST(descriptor AS BLOB)),CASE WHEN typeof(descriptor)='text' AND length(CAST(descriptor AS BLOB))<=32768 THEN descriptor END,attempt_id,attempt_revision,trigger_digest,outcome,batch_id FROM maintenance_attempts WHERE scope=?1 AND processing_start=?2 AND kind=?3 AND (?4 IS NULL OR attempt_id=?4) AND owner_locator=(SELECT owner_locator FROM record_namespaces WHERE identity=?1 AND kind=1) ORDER BY attempt_revision DESC LIMIT 1")?;
    let mut rows = stmt.query(params![graph, window.get() as i64, kind_code(kind), id])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let a: OwnerMaintenanceAttempt = json_cell(row, 0, 32768, w)?;
    validate_attempt(&a).map_err(|_| StoreError::InvalidStoredData)?;
    let outcome = match row
        .get_ref(6)?
        .as_str()
        .map_err(|_| StoreError::InvalidStoredData)?
    {
        "started" => MaintenanceOutcome::Started,
        "failed" => MaintenanceOutcome::Failed,
        "completed" => MaintenanceOutcome::Completed,
        "no_progress" => MaintenanceOutcome::NoProgress,
        _ => return Err(StoreError::InvalidStoredData),
    };
    let batch = row.get_ref(7)?;
    let batch_id = match batch {
        rusqlite::types::ValueRef::Null => None,
        rusqlite::types::ValueRef::Text(s) if s.len() <= MAX_ID_BYTES => Some(
            std::str::from_utf8(s)
                .map_err(|_| StoreError::InvalidStoredData)?
                .to_owned(),
        ),
        _ => return Err(StoreError::InvalidStoredData),
    };
    if a.owner != *owner
        || a.window != window
        || a.kind != kind
        || row.get_ref(3)?.as_str().ok() != Some(a.id.as_str())
        || row.get::<_, u64>(4)? != a.revision
        || row.get_ref(5)?.as_str().ok() != Some(a.trigger_digest.as_str())
        || id.is_some_and(|id| id != a.id)
        || batch_id.as_ref().is_some_and(|id| !valid_id(id))
        || matches!(
            outcome,
            MaintenanceOutcome::Completed | MaintenanceOutcome::NoProgress
        ) != batch_id.is_some()
    {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(Some(OwnerMaintenanceProgress {
        attempt: a,
        outcome,
        batch_id,
    }))
}
fn current_attempt(
    c: &Connection,
    graph: &str,
    a: &OwnerMaintenanceAttempt,
    w: &mut Work,
) -> Result<OwnerMaintenanceProgress> {
    let saved = lookup(c, graph, &a.owner, a.window, a.kind, None, w)?.ok_or_else(conflict)?;
    if saved.attempt != *a {
        return Err(conflict());
    }
    Ok(saved)
}
fn read_batch(
    c: &Connection,
    graph: &str,
    owner: &MemoryOwnerIdentity,
    window: MemoryWindowId,
    id: &str,
    current: u64,
    w: &mut Work,
) -> Result<Option<OwnerMaintenanceBatch>> {
    membership::read_owner_batch_exact(c, graph, owner, window.get(), id, current, w)
}

impl MemoryStore {
    /// Call only after a protected adapter confirms pressure and effective policy.
    /// Only a published batch consumes its source trigger, including no-progress.
    /// A later ordinary wake may replace an unpublished attempt using fresh input.
    pub fn begin_owner_maintenance(
        &mut self,
        s: &OwnerActiveMemorySnapshot,
        kind: RecordKind,
        id: &str,
        identity: &MaintenanceIdentity,
    ) -> Result<OwnerMaintenanceAttempt> {
        self.require_managed()?;
        if !valid_id(id)
            || identity.target == 0
            || identity.target > identity.pressure
            || identity.pressure > i64::MAX as u64
            || identity.operator_retry.is_some()
            || [&identity.renderer, &identity.estimator, &identity.policy]
                .iter()
                .any(|v| !valid_id(v))
        {
            return Err(refusal());
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (binding, locator, graph, current) =
            context(&tx, &self.scope, &self.scope_key, &s.owner, s.window)?;
        let mut w = work(&graph)?;
        verify_snapshot(&tx, &locator, &graph, current, s, &mut w)?;
        let frontier = owner_reflector::maintenance_frontier(
            &tx,
            &self.scope,
            &self.scope_key,
            &binding,
            &locator,
            current,
        )?;
        // Pressure is an assertion, not effective policy identity: changing the
        // rendered size after our own output must not rearm the same source cut.
        let trigger = progress::hash_fields(
            b"om-owner-maintenance-trigger-v1",
            &[encode(&(
                kind,
                &s.owner,
                s.window,
                frontier,
                identity.target,
                &identity.renderer,
                &identity.estimator,
                &identity.policy,
            ))?
            .as_bytes()],
        );
        let last = lookup(&tx, &graph, &s.owner, s.window, kind, None, &mut w)?;
        let committed = membership::batch_for_trigger(&tx, &graph, s.window.get(), kind, &trigger)?;
        if let Some(prior_id) =
            membership::attempt_for_trigger(&tx, &graph, s.window.get(), kind, &trigger)?
        {
            let prior = lookup(
                &tx,
                &graph,
                &s.owner,
                s.window,
                kind,
                Some(&prior_id),
                &mut w,
            )?
            .ok_or(StoreError::InvalidStoredData)?;
            if prior.batch_id != committed {
                return Err(StoreError::InvalidStoredData);
            }
            if let Some(batch_id) = &prior.batch_id {
                let batch = read_batch(&tx, &graph, &s.owner, s.window, batch_id, current, &mut w)?
                    .ok_or(StoreError::InvalidStoredData)?;
                if batch.attempt != prior.attempt || batch.outcome != prior.outcome {
                    return Err(StoreError::InvalidStoredData);
                }
                return Err(invalid(ValidationError::UnchangedMaintenanceTrigger));
            }
            // The trigger is unique in the shipped schema. Reclaim only its
            // unpublished slot; retain terminal receipts. Read the latest revision
            // before deletion so even a same-trigger redo fences every old proposal.
            tx.execute("DELETE FROM maintenance_attempts WHERE scope=?1 AND processing_start=?2 AND kind=?3 AND attempt_id=?4", params![graph, s.window.get() as i64, kind_code(kind), prior_id])?;
        }
        if committed.is_some() {
            return Err(StoreError::InvalidStoredData);
        }
        let a = OwnerMaintenanceAttempt {
            owner: s.owner.clone(),
            window: s.window,
            kind,
            id: id.into(),
            revision: progress::next_revision(last.map_or(0, |p| p.attempt.revision))?,
            trigger_digest: trigger,
            snapshot_digest: owner_snapshot_digest(s)?,
            view_version: s.view_version,
            cut: s.cut,
        };
        tx.execute("INSERT INTO maintenance_attempts(scope,processing_start,kind,attempt_id,attempt_revision,trigger_digest,descriptor,outcome,owner_locator) VALUES (?1,?2,?3,?4,?5,?6,?7,'started',?8)",params![graph,s.window.get() as i64,kind_code(kind),id,a.revision as i64,a.trigger_digest,encode(&a)?,locator])?;
        tx.commit()?;
        Ok(a)
    }
    /// Exact ID readback for an uncertain begin, until a later wake replaces an
    /// unpublished slot. Committed attempts remain available with their receipts.
    pub fn read_owner_maintenance_attempt(
        &self,
        owner: &MemoryOwnerIdentity,
        window: MemoryWindowId,
        kind: RecordKind,
        id: &str,
    ) -> Result<Option<OwnerMaintenanceProgress>> {
        self.require_managed()?;
        if !valid_id(id) {
            return Err(refusal());
        }
        let tx = self.connection.unchecked_transaction()?;
        let (_, locator, graph, _) =
            result_graph::context(&tx, &self.scope, &self.scope_key, owner)?;
        check_read_window(&tx, &locator, window)?;
        let result = lookup(
            &tx,
            &graph,
            owner,
            window,
            kind,
            Some(id),
            &mut work(&graph)?,
        )?;
        tx.commit()?;
        Ok(result)
    }
    pub fn fail_owner_maintenance(
        &mut self,
        a: &OwnerMaintenanceAttempt,
    ) -> Result<OwnerMaintenanceProgress> {
        self.require_managed()?;
        validate_attempt(a)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (_, _, graph, _) = context(&tx, &self.scope, &self.scope_key, &a.owner, a.window)?;
        let mut p = current_attempt(&tx, &graph, a, &mut work(&graph)?)?;
        if p.outcome == MaintenanceOutcome::Failed {
            tx.commit()?;
            return Ok(p);
        }
        if p.outcome != MaintenanceOutcome::Started {
            return Err(conflict());
        }
        tx.execute("UPDATE maintenance_attempts SET outcome='failed' WHERE scope=?1 AND processing_start=?2 AND kind=?3 AND attempt_id=?4",params![graph,a.window.get() as i64,kind_code(a.kind),a.id])?;
        p.outcome = MaintenanceOutcome::Failed;
        tx.commit()?;
        Ok(p)
    }
    /// Exact receipt/digest readback, not a replay or a publication permission.
    pub fn read_owner_maintenance_batch(
        &self,
        owner: &MemoryOwnerIdentity,
        window: MemoryWindowId,
        id: &str,
        expected_digest: &str,
    ) -> Result<Option<OwnerMaintenanceBatch>> {
        self.require_managed()?;
        if !valid_id(id) || !valid_hash(expected_digest) {
            return Err(refusal());
        }
        let tx = self.connection.unchecked_transaction()?;
        let (_, locator, graph, current) =
            result_graph::context(&tx, &self.scope, &self.scope_key, owner)?;
        check_read_window(&tx, &locator, window)?;
        let saved = read_batch(&tx, &graph, owner, window, id, current, &mut work(&graph)?)?;
        if saved.as_ref().is_some_and(|b| b.digest != expected_digest) {
            return Err(conflict());
        }
        tx.commit()?;
        Ok(saved)
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "origin", rename_all = "snake_case", deny_unknown_fields)]
enum Witness {
    Observer {
        first_revision: u64,
        coordinate: CreationCoordinate,
    },
    Maintenance {
        batch_id: String,
        batch_digest: String,
    },
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Examined {
    record: EvidenceRecord,
    witness: Witness,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Evidence {
    record: EvidenceRecord,
    parents: Vec<Examined>,
}
/// Compact exact metadata commitment. Resolve through the authoritative typed
/// header/position reader before using it, never deserialize or hydrate terminal
/// source containers merely to prove inherited examination.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EvidenceRecord {
    id: String,
    birth_window: MemoryWindowId,
    coordinate: CreationCoordinate,
    header_digest: String,
    position_digest: String,
}
impl From<&PositionedOwnerRecord> for EvidenceRecord {
    fn from(r: &PositionedOwnerRecord) -> Self {
        Self {
            id: r.header.id.clone(),
            birth_window: r.header.birth_window,
            coordinate: CreationCoordinate {
                revision: r.header.created_revision,
                ordinal: r.header.append_ordinal,
            },
            header_digest: r.header.integrity_digest.clone(),
            position_digest: r.position_digest.clone(),
        }
    }
}

/// Iterative bounded ancestry. Every stored evidence record binds immutable
/// position/header/lineage, exact first examination, and the producing batch.
fn examine(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    binding: &MemoryOwnerBinding,
    graph: &str,
    current: u64,
    root: &PositionedOwnerRecord,
    w: &mut Work,
) -> Result<Witness> {
    let mut pending = vec![(root.clone(), None)];
    let mut seen = BTreeSet::new();
    let mut visits = 0;
    let mut result = None;
    while let Some((r, expected)) = pending.pop() {
        visits += 1;
        w.charge(encoded_size(&r, MAX_OWNER_HEADER_BYTES)? + 128)?;
        if visits > MAX_MEMBERSHIP_NODES {
            return Err(invalid(ValidationError::RequestTooLarge));
        }
        if r.header.kind != RecordKind::Observation
            || result_graph::positioned_owner(c, graph, &binding.owner, &r.header.id, current, w)?
                != r
        {
            return Err(StoreError::ReadBindingMismatch);
        }
        let witness = match r.origin {
            CreationOrigin::Observer => Witness::Observer {
                first_revision: owner_reflector::maintenance_examination(
                    c, scope, key, binding, graph, current, &r.header,
                )?,
                coordinate: CreationCoordinate {
                    revision: r.header.created_revision,
                    ordinal: r.header.append_ordinal,
                },
            },
            CreationOrigin::Maintenance => {
                let mut stmt = c.prepare("SELECT typeof(evidence),length(CAST(evidence AS BLOB)),CASE WHEN typeof(evidence)='text' AND length(CAST(evidence AS BLOB))<=8388608 THEN evidence END,CASE WHEN typeof(batch_id)='text' AND length(CAST(batch_id AS BLOB))<=1024 THEN batch_id END,processing_start FROM maintenance_examination WHERE scope=?1 AND record_id=?2")?;
                let mut rows = stmt.query(params![graph, r.header.id])?;
                let row = rows.next()?.ok_or(StoreError::InvalidStoredData)?;
                let e: Evidence = json_cell(row, 0, MAX_MEMBERSHIP_BYTES, w)?;
                let batch_id: String = row.get(3)?;
                if e.record != EvidenceRecord::from(&r)
                    || row.get::<_, u64>(4)? != r.header.birth_window.get()
                    || e.parents.len() < 2
                    || e.parents.len() != r.header.lineage.len()
                    || !valid_id(&batch_id)
                {
                    return Err(StoreError::InvalidStoredData);
                }
                let batch = read_batch(
                    c,
                    graph,
                    &binding.owner,
                    r.header.birth_window,
                    &batch_id,
                    current,
                    w,
                )?
                .ok_or(StoreError::InvalidStoredData)?;
                if batch.committed_revision != r.header.created_revision
                    || batch.attempt.kind != RecordKind::Observation
                    || batch.added_ids.get(r.header.append_ordinal) != Some(&r.header.id)
                {
                    return Err(StoreError::InvalidStoredData);
                }
                let mut start = None;
                let mut end = None;
                let mut parents = Vec::new();
                for (p, edge) in e.parents.iter().zip(&r.header.lineage) {
                    if !valid_id(&p.record.id)
                        || !matches!(edge, OwnerRecordEdge::Memory { id, record_kind: RecordKind::Observation, created_revision, append_ordinal } if id == &p.record.id && *created_revision == p.record.coordinate.revision && *append_ordinal == p.record.coordinate.ordinal && *created_revision < r.header.created_revision)
                        || p.record.birth_window > r.header.birth_window
                    {
                        return Err(StoreError::InvalidStoredData);
                    }
                    let actual = result_graph::positioned_owner(
                        c,
                        graph,
                        &binding.owner,
                        &p.record.id,
                        current,
                        w,
                    )?;
                    if EvidenceRecord::from(&actual) != p.record {
                        return Err(StoreError::InvalidStoredData);
                    }
                    start = Some(start.map_or(actual.bounds.start, |s: OwnerSourcePosition| {
                        s.min(actual.bounds.start)
                    }));
                    end = Some(end.map_or(actual.bounds.end, |s: OwnerSourcePosition| {
                        s.max(actual.bounds.end)
                    }));
                    parents.push((actual, Some(p.witness.clone())));
                }
                if start != Some(r.bounds.start) || end != Some(r.bounds.end) {
                    return Err(StoreError::InvalidStoredData);
                }
                if seen.insert(r.header.id.clone()) {
                    pending.extend(parents);
                }
                Witness::Maintenance {
                    batch_id,
                    batch_digest: batch.digest,
                }
            }
            _ => return Err(refusal()),
        };
        if expected.is_some_and(|e| e != witness) {
            return Err(StoreError::InvalidStoredData);
        }
        if result.is_none() {
            result = Some(witness);
        }
    }
    result.ok_or(StoreError::InvalidStoredData)
}

fn validate_proposal(p: &OwnerMaintenanceProposal) -> Result<()> {
    validate_attempt(&p.attempt)?;
    if p.fully_read.len() > MAX_MEMBERSHIP_INPUTS
        || p.additions.len() > MAX_APPEND_RECORDS
        || p.changes.len() > MAX_MEMBERSHIP_CHANGES
    {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    encoded_size(p, MAX_MEMBERSHIP_BYTES)?;
    let a = &p.attempt;
    if !valid_id(&p.batch_id)
        || p.snapshot.owner != a.owner
        || p.snapshot.window != a.window
        || p.snapshot.cut != a.cut
        || p.snapshot.view_version != a.view_version
        || owner_snapshot_digest(&p.snapshot)? != a.snapshot_digest
    {
        return Err(refusal());
    }
    let mut ids = BTreeSet::new();
    for m in &p.fully_read {
        if m.record.header.owner != a.owner
            || m.record.header.kind != a.kind
            || m.record.header.created_revision > a.cut
            || m.record.header.birth_window > a.window
            || !ids.insert(&m.record.header.id)
        {
            return Err(refusal());
        }
    }
    let mut added = BTreeSet::new();
    let mut text = 0;
    let mut bytes = 0;
    for r in &p.additions {
        validate_record(r)?;
        text += r.text.len();
        bytes += encoded_size(r, MAX_APPEND_ENCODED_BYTES)?;
        if r.kind() != a.kind
            || !matches!(
                r.derivation,
                Derivation::ConsolidatedObservation { .. }
                    | Derivation::ConsolidatedReflection { .. }
            )
            || ids.contains(&r.id)
            || !added.insert(&r.id)
        {
            return Err(refusal());
        }
    }
    if text > MAX_APPEND_TEXT_BYTES || bytes > MAX_APPEND_ENCODED_BYTES {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    let mut changed = BTreeSet::new();
    for ch in &p.changes {
        membership::validate_action(&ch.action)?;
        if !ids.contains(&ch.record_id)
            || !changed.insert(&ch.record_id)
            || added.contains(&ch.record_id)
        {
            return Err(refusal());
        }
    }
    Ok(())
}

impl MemoryStore {
    /// Atomic structural publication only. The future protected adapter must
    /// independently enforce pressure/no-worse, policy, output classification,
    /// full-read delivery, and semantic acceptance. A digest proves none of them.
    pub fn publish_owner_maintenance(
        &mut self,
        p: &OwnerMaintenanceProposal,
        expected_compared_digest: &str,
    ) -> Result<OwnerMaintenanceBatch> {
        self.require_managed()?;
        validate_proposal(p)?;
        let hash = owner_maintenance_proposal_digest(p).map_err(|_| refusal())?;
        if hash != expected_compared_digest {
            return Err(conflict());
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let a = &p.attempt;
        let (binding, locator, graph, current) =
            context(&tx, &self.scope, &self.scope_key, &a.owner, a.window)?;
        let mut w = work(&graph)?;
        if let Some(saved) = read_batch(
            &tx,
            &graph,
            &a.owner,
            a.window,
            &p.batch_id,
            current,
            &mut w,
        )? {
            if saved.digest != hash || saved.attempt != *a {
                return Err(conflict());
            }
            tx.commit()?;
            return Ok(saved);
        }
        if current_attempt(&tx, &graph, a, &mut w)?.outcome != MaintenanceOutcome::Started {
            return Err(conflict());
        }
        verify_snapshot(&tx, &locator, &graph, current, &p.snapshot, &mut w)?;
        let mut inventory = BTreeMap::new();
        for expected in &p.fully_read {
            let pos = result_graph::positioned_owner(
                &tx,
                &graph,
                &a.owner,
                &expected.record.header.id,
                current,
                &mut w,
            )?;
            let actual = result_graph::owner_membership(
                &tx, &graph, &a.owner, a.window, current, current, pos, &mut w,
            )?;
            if actual != *expected {
                return Err(StoreError::ReadBindingMismatch);
            }
            inventory.insert(actual.record.header.id.clone(), actual);
        }
        let mut used = BTreeSet::new();
        let mut examination = Vec::new();
        for r in &p.additions {
            let (parents, kind) = memory_parents(&r.derivation).ok_or_else(refusal)?;
            let mut examined = Vec::new();
            for id in parents {
                let parent = inventory.get(id).ok_or_else(refusal)?;
                if parent.state == MembershipState::NotYetInWindow {
                    return Err(refusal());
                }
                used.insert(id.clone());
                if kind == RecordKind::Observation {
                    examined.push(Examined {
                        record: EvidenceRecord::from(&parent.record),
                        witness: examine(
                            &tx,
                            &self.scope,
                            &self.scope_key,
                            &binding,
                            &graph,
                            current,
                            &parent.record,
                            &mut w,
                        )?,
                    });
                }
            }
            examination.push(examined);
        }
        let added: BTreeSet<_> = p.additions.iter().map(|r| r.id.as_str()).collect();
        for ch in &p.changes {
            let m = inventory.get(&ch.record_id).ok_or_else(refusal)?;
            used.insert(ch.record_id.clone());
            match &ch.action {
                MembershipAction::Remove { replacements, .. } => {
                    if m.state != MembershipState::Active {
                        return Err(refusal());
                    }
                    if a.kind == RecordKind::Observation {
                        examine(
                            &tx,
                            &self.scope,
                            &self.scope_key,
                            &binding,
                            &graph,
                            current,
                            &m.record,
                            &mut w,
                        )?;
                    }
                    for id in replacements {
                        if !added.contains(id.as_str()) {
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
                    // Restored consolidated observations must retain valid
                    // inherited examination, even though no source is reexamined.
                    if a.kind == RecordKind::Observation
                        && m.record.origin == CreationOrigin::Maintenance
                    {
                        examine(
                            &tx,
                            &self.scope,
                            &self.scope_key,
                            &binding,
                            &graph,
                            current,
                            &m.record,
                            &mut w,
                        )?;
                    }
                }
            }
        }
        if used.len() != inventory.len() {
            return Err(refusal());
        }
        let mut relations = BTreeMap::new();
        for id in membership::owner_candidates(&tx, &graph, current, &mut w)? {
            let pos = result_graph::positioned_owner(&tx, &graph, &a.owner, &id, current, &mut w)?;
            let m = result_graph::owner_membership(
                &tx, &graph, &a.owner, a.window, current, current, pos, &mut w,
            )?;
            let replacements = match m.event.map(|e| e.action) {
                Some(MembershipAction::Remove { replacements, .. }) => replacements,
                _ => vec![],
            };
            relations.insert(
                id,
                (
                    m.record.header.kind,
                    m.state == MembershipState::Active,
                    replacements,
                ),
            );
        }
        for r in &p.additions {
            if relations
                .insert(r.id.clone(), (r.kind(), true, vec![]))
                .is_some()
            {
                return Err(refusal());
            }
        }
        for ch in &p.changes {
            let node = relations.get_mut(&ch.record_id).ok_or_else(refusal)?;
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
        membership::validate_replacement_closure(&relations, &mut w)?;
        let next = progress::next_revision(current)?;
        let empty = p.additions.is_empty() && p.changes.is_empty();
        let batch = OwnerMaintenanceBatch {
            batch_id: p.batch_id.clone(),
            digest: hash,
            attempt: a.clone(),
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
        let inserted = result_graph::insert_owner_records(
            &tx,
            &self.scope,
            &self.scope_key,
            &a.owner,
            a.window,
            current,
            &p.additions,
            &vec![vec![]; p.additions.len()],
        )?;
        if !p.additions.is_empty() && inserted != next {
            return Err(StoreError::InvalidStoredData);
        }
        result_graph::inherit_positions(&tx, &graph, &a.owner, inserted, &p.additions)?;
        // Membership-only and no-progress results still need a journal revision.
        // No source or Reflector progress is changed; empty results keep view_version.
        tx.execute(
            "UPDATE memory_owners SET graph_revision=?1 WHERE locator=?2",
            params![next as i64, locator],
        )?;
        tx.execute("INSERT INTO maintenance_batches(scope,processing_start,batch_id,committed_revision,digest,result,owner_locator) VALUES (?1,?2,?3,?4,?5,?6,?7)",params![graph,a.window.get() as i64,batch.batch_id,next as i64,batch.digest,encode(&batch)?,locator])?;
        for (r, parents) in p.additions.iter().zip(examination) {
            if r.kind() == RecordKind::Observation {
                let record =
                    result_graph::positioned_owner(&tx, &graph, &a.owner, &r.id, next, &mut w)?;
                let e = Evidence {
                    record: EvidenceRecord::from(&record),
                    parents,
                };
                encoded_size(&e, MAX_MEMBERSHIP_BYTES)?;
                tx.execute("INSERT INTO maintenance_examination(scope,record_id,processing_start,batch_id,evidence) VALUES (?1,?2,?3,?4,?5)",params![graph,r.id,a.window.get() as i64,batch.batch_id,encode(&e)?])?;
            }
        }
        for (ordinal, ch) in p.changes.iter().enumerate() {
            tx.execute("INSERT INTO membership_events(scope,processing_start,record_id,revision,ordinal,batch_id,action) VALUES (?1,?2,?3,?4,?5,?6,?7)",params![graph,a.window.get() as i64,ch.record_id,next as i64,ordinal as i64,batch.batch_id,encode(&ch.action)?])?;
        }
        tx.execute("UPDATE maintenance_attempts SET outcome=?1,batch_id=?2 WHERE scope=?3 AND processing_start=?4 AND kind=?5 AND attempt_id=?6",params![if empty {"no_progress"} else {"completed"},batch.batch_id,graph,a.window.get() as i64,kind_code(a.kind),a.id])?;
        // Exercise the same exact receipt decoder before committing any effect.
        if read_batch(
            &tx,
            &graph,
            &a.owner,
            a.window,
            &batch.batch_id,
            next,
            &mut w,
        )?
        .as_ref()
            != Some(&batch)
        {
            return Err(StoreError::InvalidStoredData);
        }
        tx.commit()?;
        Ok(batch)
    }
}
