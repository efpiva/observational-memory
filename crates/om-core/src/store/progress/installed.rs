//! Ordered accepted examination in the common owner/window destination.
use super::*;
mod activation;
mod frontier;
mod order;
mod receipts;
pub(in crate::store) use activation::{bind_history, bind_live, LiveRequest};
pub(in crate::store) use activation::{destination, route, Activation, Route};
pub(in crate::store) use frontier::record_delivery;
pub(super) use receipts::{
    arrival_frontier, read_receipt, reconcile_receipt, save_receipt, source_ordinal,
};
pub use receipts::{AcceptedReceiptMetadata, AcceptedReceiptSource};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InstalledObserverPreparation {
    PendingHistory,
    PendingReflector,
    UnsupportedPendingDelivery,
    Drained,
    Ready(ObserverInput),
}

/// Protected store metadata, not permission to read or disclose a capture.
/// Deliberately excludes mutable scope/graph tips: benign suffix growth is allowed.
#[derive(Clone, PartialEq, Eq)]
pub struct InstalledObserverBinding {
    pub owner: MemoryOwnerBinding,
    pub scope: ScopeIdentity,
    pub processing_start: u64,
    pub expected_stage_revision: u64,
    pub after_revision: u64,
    pub captured_revision: u64,
    pub target: AdmissionTarget,
    pub capture_format: String,
}
impl fmt::Debug for InstalledObserverBinding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("InstalledObserverBinding(<protected>)")
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InstalledObserverSelection {
    PendingHistory,
    PendingReflector,
    UnsupportedPendingDelivery,
    Drained,
    Ready(InstalledObserverBinding),
}
impl InstalledObserverSelection {
    fn hydrate(
        self,
        c: &Connection,
        key: &str,
        max_bytes: usize,
    ) -> Result<InstalledObserverPreparation> {
        Ok(match self {
            Self::PendingHistory => InstalledObserverPreparation::PendingHistory,
            Self::PendingReflector => InstalledObserverPreparation::PendingReflector,
            Self::UnsupportedPendingDelivery => {
                InstalledObserverPreparation::UnsupportedPendingDelivery
            }
            Self::Drained => InstalledObserverPreparation::Drained,
            Self::Ready(binding) => {
                InstalledObserverPreparation::Ready(order::hydrate(c, key, &binding, max_bytes)?)
            }
        })
    }
}

pub(super) fn require_legacy(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    window: u64,
) -> Result<()> {
    let expected = owner::read_binding(c, scope, key)?;
    let locator = NativeSessionLocator::from_scope(scope).key()?;
    let bound: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM accepted_activations WHERE locator=?1 AND (?3=0 OR window=?2)) OR EXISTS(SELECT 1 FROM backfill_boundaries WHERE locator=?1 AND (?3=0 OR window=?2))",
        params![locator, expected.active_window.get() as i64, window as i64], |r| r.get(0),
    )?;
    if bound {
        return Err(StoreError::ReadBindingMismatch);
    }
    Ok(())
}

fn pending(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    expected: &MemoryOwnerBinding,
    route: &Route,
) -> Result<Option<InstalledObserverSelection>> {
    if !route.boundary.history {
        return Ok(None);
    }
    let Some(link) = &route.history else {
        return Ok(Some(InstalledObserverSelection::PendingHistory));
    };
    if !link.storage.sealed {
        return Ok(Some(InstalledObserverSelection::PendingHistory));
    }
    let d = &link.storage.descriptor;
    let historical_key = scope_key(&d.scope)?;
    let (p, _) =
        history::stages::checked_observer(c, &historical_key, d, &d.scope, Some(expected))?;
    if p.cursor
        != (HistoricalCursor::Observer {
            next_ordinal: d.expected_event_count,
            fragment: None,
        })
    {
        return Ok(Some(InstalledObserverSelection::PendingHistory));
    }
    if !owner_reflector::history_drained(c, scope, key, expected)? {
        return Ok(Some(InstalledObserverSelection::PendingReflector));
    }
    Ok(None)
}

fn selection(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    expected: &MemoryOwnerBinding,
    route: &Route,
    p: &StageProgress,
) -> Result<InstalledObserverSelection> {
    if p.revision == 0 {
        if let Some(wait) = pending(c, scope, key, expected, route)? {
            return Ok(wait);
        }
    }
    order::select(c, key, route, p)
}

pub(super) fn input(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    expected: &MemoryOwnerBinding,
    route: &Route,
    p: &StageProgress,
    max_bytes: usize,
) -> Result<InstalledObserverPreparation> {
    selection(c, scope, key, expected, route, p)?.hydrate(c, key, max_bytes)
}

impl MemoryStore {
    /// Exact installed owner/window progress, never a legacy examination count.
    /// Prove the accepted activation and read progress in one SQLite snapshot.
    pub fn read_installed_observer_progress(
        &self,
        expected: &MemoryOwnerBinding,
    ) -> Result<StageProgress> {
        self.require_managed()?;
        let tx = self.connection.unchecked_transaction()?;
        route(&tx, &self.scope, &self.scope_key, expected, 0)?;
        let out = read_progress(&tx, &self.scope_key, 0, Stage::Observer)?;
        tx.commit()?;
        Ok(out)
    }

    /// Select bounded store metadata without reading source or memory payload
    /// columns, including at historical fragment barriers. No body-read authority
    /// is granted; bound preparation must reprove this selection.
    pub fn select_installed_observer(
        &self,
        expected: &MemoryOwnerBinding,
    ) -> Result<InstalledObserverSelection> {
        self.require_managed()?;
        let tx = self.connection.unchecked_transaction()?;
        let route = route(&tx, &self.scope, &self.scope_key, expected, 0)?;
        let p = read_progress(&tx, &self.scope_key, 0, Stage::Observer)?;
        let out = selection(&tx, &self.scope, &self.scope_key, expected, &route, &p)?;
        tx.commit()?;
        Ok(out)
    }

    /// Reprove and compare the entire selected container before reading messages,
    /// in the same SQLite snapshot. No retries, writes, or later-input substitution.
    pub fn prepare_installed_observer_bound(
        &self,
        binding: &InstalledObserverBinding,
        max_bytes: usize,
    ) -> Result<ObserverInput> {
        self.require_managed()?;
        input_bytes(max_bytes, MAX_STAGE_INPUT_BYTES)?;
        let tx = self.connection.unchecked_transaction()?;
        let route = route(&tx, &self.scope, &self.scope_key, &binding.owner, 0)?;
        let p = read_progress(&tx, &self.scope_key, 0, Stage::Observer)?;
        let InstalledObserverSelection::Ready(current) = selection(
            &tx,
            &self.scope,
            &self.scope_key,
            &binding.owner,
            &route,
            &p,
        )?
        else {
            return Err(StoreError::ReadBindingMismatch);
        };
        if current != *binding {
            return Err(StoreError::ReadBindingMismatch);
        }
        let out = order::hydrate(&tx, &self.scope_key, &current, max_bytes)?;
        tx.commit()?;
        Ok(out)
    }

    /// Both startup modes share this positive, checkpoint-driven source path.
    /// Saved input uses OM read order. Sealed-history overlap, malformed turns
    /// and foreign generations remain pending, never silently drained.
    pub fn prepare_installed_observer(
        &self,
        expected: &MemoryOwnerBinding,
        max_bytes: usize,
    ) -> Result<InstalledObserverPreparation> {
        self.require_managed()?;
        input_bytes(max_bytes, MAX_STAGE_INPUT_BYTES)?;
        let tx = self.connection.unchecked_transaction()?;
        let route = route(&tx, &self.scope, &self.scope_key, expected, 0)?;
        let p = read_progress(&tx, &self.scope_key, 0, Stage::Observer)?;
        let out = input(
            &tx,
            &self.scope,
            &self.scope_key,
            expected,
            &route,
            &p,
            max_bytes,
        )?;
        tx.commit()?;
        Ok(out)
    }
}

pub(super) fn publish(
    tx: &rusqlite::Transaction<'_>,
    key: &str,
    route: &Route,
    p: &StageProgress,
    source_revision: u64,
    records: &[MemoryRecord],
    positions: &[SourceBounds],
    verified: &VerifiedAccepted<'_>,
) -> Result<()> {
    let b = &route.boundary;
    let locator = NativeSessionLocator::from_scope(&b.capture_scope).key()?;
    let (_, _, graph, current) = result_graph::context(tx, &b.capture_scope, key, &b.owner)?;
    let lineage = records
        .iter()
        .map(|r| {
            let Derivation::Observation { sources } = &r.derivation else {
                return Err(invalid(ValidationError::WrongParentKind));
            };
            sources
                .iter()
                .map(|s| verified.reference(s))
                .collect::<Result<Vec<_>>>()
        })
        .collect::<Result<Vec<_>>>()?;
    let graph_revision = result_graph::insert_accepted_owner_records(
        tx,
        &b.capture_scope,
        key,
        &b.owner,
        b.window,
        current,
        records,
        &lineage,
        verified,
    )?;
    let mut work = exact_read::Work::with_limit(&graph, MAX_EXACT_READ_WORK_BYTES)?;
    for (ordinal, (record, bounds)) in records.iter().zip(positions).enumerate() {
        tx.execute("INSERT INTO accepted_owner_outputs(scope,processing_start,observer_revision,source_revision,captured_revision,append_ordinal,owner_locator,window,graph_scope,id,graph_revision,bounds,encoded_bytes) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)", params![key,p.processing_start as i64,next_revision(p.revision)? as i64,source_revision as i64,verified.0.captured_revision as i64,ordinal as i64,locator,b.window.get() as i64,graph,record.id,graph_revision as i64,encode(bounds)?,encode(record)?.len() as i64])?;
        let h = result_graph::load_owner_header(
            tx,
            &graph,
            &b.owner,
            &record.id,
            graph_revision,
            &mut work,
        )?
        .ok_or(StoreError::InvalidStoredData)?;
        let position = |pos: SourcePosition| -> Result<OwnerSourcePosition> {
            // Ordered examination, not the capture-arrival revision. The exact
            // receipt is saved and independently validated in this transaction.
            if pos.segment != 1
                || pos.item != next_revision(p.revision)?
                || pos.fragment != 0
                || pos.message >= MAX_CAPTURE_MESSAGES as u64
            {
                return Err(StoreError::InvalidStoredData);
            }
            Ok(OwnerSourcePosition {
                window: b.window,
                segment: OwnerSourceSegment::Accepted,
                item: pos.item,
                message: pos.message,
                fragment: None,
            })
        };
        result_graph::bind_position(
            tx,
            &graph,
            h,
            OwnerSourceBounds {
                start: position(bounds.start)?,
                end: position(bounds.end)?,
            },
            crate::membership::CreationOrigin::Observer,
        )?;
    }
    Ok(())
}

/// Payload-free validation by exact immutable examination, not latest result.
pub(in crate::store) fn validate_outputs(
    c: &Connection,
    key: &str,
    saved: &StageCommitResult,
    stage_revision: u64,
) -> Result<()> {
    let b = destination(c, key, 0)?.ok_or(StoreError::InvalidStoredData)?;
    let expected = MemoryOwnerBinding {
        owner: b.owner.clone(),
        active_window: b.window,
    };
    let route = route(c, &b.capture_scope, key, &expected, 0)?;
    if b.history
        && !route
            .history
            .as_ref()
            .is_some_and(|link| link.storage.sealed)
    {
        return Err(StoreError::InvalidStoredData);
    }
    let receipt = read_receipt(c, key, stage_revision)?;
    if receipt.result != *saved {
        return Err(StoreError::InvalidStoredData);
    }
    let (_, locator, graph, current) = result_graph::context(c, &b.capture_scope, key, &b.owner)?;
    let mut work = exact_read::Work::with_limit(&graph, MAX_EXACT_READ_WORK_BYTES)?;
    let mut stmt = c.prepare("SELECT append_ordinal,CASE WHEN typeof(id)='text' AND length(CAST(id AS BLOB))<=1024 THEN id END,source_revision,captured_revision,window,graph_revision,CASE WHEN typeof(bounds)='text' AND length(CAST(bounds AS BLOB))<=1024 THEN bounds END,encoded_bytes,owner_locator,graph_scope FROM accepted_owner_outputs WHERE scope=?1 AND processing_start=0 AND observer_revision=?2 ORDER BY append_ordinal LIMIT 65")?;
    let mut rows = stmt.query(params![key, stage_revision as i64])?;
    let mut index = 0;
    let mut batch_revision = None;
    while let Some(row) = rows.next()? {
        let id: String = row.get(1)?;
        let h = result_graph::load_owner_header(c, &graph, &b.owner, &id, current, &mut work)?
            .ok_or(StoreError::InvalidStoredData)?;
        let bytes: i64 = row.get(7)?;
        if saved.record_ids.get(index) != Some(&id)
            || row.get::<_, i64>(0)? != index as i64
            || row.get::<_, i64>(2)? != saved.scope_revision as i64
            || row.get::<_, i64>(3)? != receipt.captured_revision as i64
            || row.get::<_, i64>(4)? != b.window.get() as i64
            || row.get::<_, i64>(5)? != h.created_revision as i64
            || row.get::<_, String>(8)? != locator
            || row.get::<_, String>(9)? != graph
            || h.kind != RecordKind::Observation
            || h.birth_window != b.window
            || h.append_ordinal != index
            || bytes <= 0
            || bytes > MAX_APPEND_ENCODED_BYTES as i64
            || batch_revision.is_some_and(|r| r != h.created_revision)
        {
            return Err(StoreError::InvalidStoredData);
        }
        batch_revision = Some(h.created_revision);
        let mut positions = Vec::new();
        for edge in &h.lineage {
            let OwnerRecordEdge::Terminal { reference: r } = edge else {
                return Err(StoreError::InvalidStoredData);
            };
            let TerminalSourceOrigin::Accepted { delivery } = &r.origin else {
                return Err(StoreError::InvalidStoredData);
            };
            let AcceptedOrigin::AcceptedDelivery {
                advancement_id,
                captured_revision,
                ..
            } = delivery;
            let stored: String = c.query_row("SELECT CASE WHEN typeof(origin)='text' AND length(CAST(origin AS BLOB))<=16384 THEN origin END FROM source_bindings WHERE scope=?1 AND id=?2", params![key,r.source.entry_id], |r| r.get(0))?;
            if r.scope != b.capture_scope
                || *advancement_id != receipt.target.advancement_id
                || *captured_revision != receipt.captured_revision
                || decode::<AcceptedOrigin>(&stored)? != *delivery
            {
                return Err(StoreError::InvalidStoredData);
            }
            let pos = persisted_source_position_in(c, key, &r.source, Some(&b))?;
            positions.push(SourceBounds {
                start: pos,
                end: pos,
            });
        }
        if decode::<SourceBounds>(&row.get::<_, String>(6)?)? != union(&positions)? {
            return Err(StoreError::InvalidStoredData);
        }
        index += 1;
    }
    if index != saved.record_ids.len() {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(())
}

pub(in crate::store) fn reflector_bytes(
    c: &Connection,
    graph: &str,
    h: &OwnerRecordHeader,
    validated: &mut HashSet<(String, u64)>,
) -> Result<usize> {
    let (key, ordinal, bytes): (String, u64, usize) = c.query_row("SELECT CASE WHEN typeof(scope)='text' AND length(CAST(scope AS BLOB))<=16384 THEN scope END,observer_revision,encoded_bytes FROM accepted_owner_outputs WHERE graph_scope=?1 AND id=?2 AND window=?3",params![graph,h.id,h.birth_window.get() as i64],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    if validated.insert((key.clone(), ordinal)) {
        let receipt = read_receipt(c, &key, ordinal)?;
        if !receipt.result.record_ids.contains(&h.id) {
            return Err(StoreError::InvalidStoredData);
        }
        validate_outputs(c, &key, &receipt.result, ordinal)?;
    }
    Ok(bytes)
}
