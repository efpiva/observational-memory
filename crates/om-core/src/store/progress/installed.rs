//! First saved accepted boundary only. General delivery sequencing is not inferred.
use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InstalledObserverPreparation {
    PendingHistory,
    PendingReflector,
    UnsupportedPendingDelivery,
    Drained,
    Ready(ObserverInput),
}

pub(super) fn require_legacy(c: &Connection, scope: &ScopeIdentity, key: &str) -> Result<()> {
    let expected = owner::read_binding(c, scope, key)?;
    let locator = NativeSessionLocator::from_scope(scope).key()?;
    // Any saved opt-in for this active owner/window reserves the common route,
    // including the interval before the import association or seal exists.
    let bound: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM backfill_boundaries WHERE locator=?1 AND window=?2)",
        params![locator, expected.active_window.get() as i64],
        |r| r.get(0),
    )?;
    if bound {
        return Err(StoreError::ReadBindingMismatch);
    }
    Ok(())
}

pub(super) fn route(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    expected: &MemoryOwnerBinding,
    window: u64,
) -> Result<BackfillImportBinding> {
    let link =
        backfill::owner_link(c, scope, key, expected)?.ok_or(StoreError::ReadBindingMismatch)?;
    if window != 0
        || link.boundary.capture_scope != *scope
        || link.boundary.owner != expected.owner
        || link.boundary.window != expected.active_window
    {
        return Err(StoreError::ReadBindingMismatch);
    }
    Ok(link)
}

fn pending(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    expected: &MemoryOwnerBinding,
    link: &BackfillImportBinding,
) -> Result<Option<InstalledObserverPreparation>> {
    if !link.storage.sealed {
        return Ok(Some(InstalledObserverPreparation::PendingHistory));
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
        return Ok(Some(InstalledObserverPreparation::PendingHistory));
    }
    if !owner_reflector::history_drained(c, scope, key, expected)? {
        return Ok(Some(InstalledObserverPreparation::PendingReflector));
    }
    Ok(None)
}
pub(super) fn ready(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    expected: &MemoryOwnerBinding,
    link: &BackfillImportBinding,
) -> Result<()> {
    if pending(c, scope, key, expected, link)?.is_some() {
        return Err(StoreError::InvalidCursor);
    }
    Ok(())
}
pub(super) fn check_first(
    p: &StageProgress,
    input: &ObserverInput,
    link: &BackfillImportBinding,
) -> Result<()> {
    let b = &link.boundary;
    if p.revision != 0
        || input.processing_start != 0
        || input.after_revision != 0
        || input.scope != b.capture_scope
        || input.captured_revision != b.recorded_revision
        || input.target != b.target
    {
        return Err(StoreError::InvalidCursor);
    }
    Ok(())
}

impl MemoryStore {
    /// A pending historical barrier or unsupported later capture is not no work.
    /// This route only selects the one delivery whose identity is already saved.
    pub fn prepare_installed_observer(
        &self,
        expected: &MemoryOwnerBinding,
        max_bytes: usize,
    ) -> Result<InstalledObserverPreparation> {
        self.require_managed()?;
        input_bytes(max_bytes, MAX_STAGE_INPUT_BYTES)?;
        let tx = self.connection.unchecked_transaction()?;
        let actual = owner::read_binding(&tx, &self.scope, &self.scope_key)?;
        if actual != *expected {
            return Err(StoreError::ReadBindingMismatch);
        }
        let link = backfill::owner_link(&tx, &self.scope, &self.scope_key, expected)?;
        let Some(link) = link else {
            // Require a genuine boundary, not an ordinary unbound live scope.
            let locator = NativeSessionLocator::from_scope(&self.scope).key()?;
            let boundary = backfill::read(&tx, &locator, &expected.owner, expected.active_window)?
                .ok_or(StoreError::ReadBindingMismatch)?;
            if boundary.capture_scope != self.scope {
                return Err(StoreError::ReadBindingMismatch);
            }
            tx.commit()?;
            return Ok(InstalledObserverPreparation::PendingHistory);
        };
        if link.boundary.capture_scope != self.scope {
            return Err(StoreError::ReadBindingMismatch);
        }
        let p = read_progress(&tx, &self.scope_key, 0, Stage::Observer)?;
        let wait = if p.revision == 0 {
            pending(&tx, &self.scope, &self.scope_key, expected, &link)?
        } else {
            None
        };
        let out = if let Some(wait) = wait {
            wait
        } else if let Some(input) =
            observer_input(&tx, &self.scope_key, &self.scope, &p, max_bytes)?
        {
            if check_first(&p, &input, &link).is_ok() {
                InstalledObserverPreparation::Ready(input)
            } else {
                InstalledObserverPreparation::UnsupportedPendingDelivery
            }
        } else {
            // Do not call the owner caught up while another source generation
            // has retained accepted input whose correspondence is not established.
            let locator = NativeSessionLocator::from_scope(&self.scope).key()?;
            let later: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM scopes s JOIN admission_targets a ON a.scope=s.identity WHERE s.managed_locator=?1 AND a.capture_format IS NOT NULL AND a.recorded_revision>s.processed_through)", [locator], |r| r.get(0))?;
            if later {
                InstalledObserverPreparation::UnsupportedPendingDelivery
            } else {
                InstalledObserverPreparation::Drained
            }
        };
        tx.commit()?;
        Ok(out)
    }
}

pub(super) fn publish(
    tx: &rusqlite::Transaction<'_>,
    key: &str,
    link: &BackfillImportBinding,
    p: &StageProgress,
    source_revision: u64,
    records: &[MemoryRecord],
    positions: &[SourceBounds],
    verified: &VerifiedAccepted<'_>,
) -> Result<()> {
    let b = &link.boundary;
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
    for (ordinal, (record, bounds)) in records.iter().zip(positions).enumerate() {
        tx.execute("INSERT INTO accepted_owner_outputs(scope,processing_start,observer_revision,source_revision,captured_revision,append_ordinal,owner_locator,window,graph_scope,id,graph_revision,bounds,encoded_bytes) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)", params![key,p.processing_start as i64,next_revision(p.revision)? as i64,source_revision as i64,b.recorded_revision as i64,ordinal as i64,locator,b.window.get() as i64,graph,record.id,graph_revision as i64,encode(bounds)?,encode(record)?.len() as i64])?;
    }
    Ok(())
}

/// Select the saved destination positively, independently of record existence.
pub(super) fn destination(
    c: &Connection,
    key: &str,
    window: u64,
) -> Result<Option<BackfillBoundary>> {
    if window != 0 {
        return Ok(None);
    }
    let scope: ScopeIdentity = decode(key)?;
    let expected = owner::read_binding(c, &scope, key)?;
    let locator = NativeSessionLocator::from_scope(&scope).key()?;
    Ok(
        backfill::read(c, &locator, &expected.owner, MemoryWindowId::INITIAL)?
            .filter(|b| b.capture_scope == scope),
    )
}

/// Payload-free validation of the accepted examination's exact destination,
/// positions and immutable typed message bindings. No namespace fallback.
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
    let link = route(c, &b.capture_scope, key, &expected, 0)?;
    if !link.storage.sealed {
        return Err(StoreError::InvalidStoredData);
    }
    if stage_revision != 1
        || saved.cursor
            != (StageCursor::Observer {
                captured_revision: b.recorded_revision,
            })
        || saved.scope_revision <= b.recorded_revision
    {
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
            || row.get::<_, i64>(3)? != b.recorded_revision as i64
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
                || *advancement_id != b.target.advancement_id
                || *captured_revision != b.recorded_revision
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

/// A common Reflector original must belong to this exact accepted checkpoint.
pub(in crate::store) fn reflector_bytes(
    c: &Connection,
    graph: &str,
    h: &OwnerRecordHeader,
    validated: &mut HashSet<String>,
) -> Result<usize> {
    let (key, bytes): (String, usize) = c.query_row("SELECT CASE WHEN typeof(scope)='text' AND length(CAST(scope AS BLOB))<=16384 THEN scope END,encoded_bytes FROM accepted_owner_outputs WHERE graph_scope=?1 AND id=?2 AND window=?3",params![graph,h.id,h.birth_window.get() as i64],|r|Ok((r.get(0)?,r.get(1)?)))?;
    // A first-boundary source has exactly one output batch. Validate its full
    // bounded metadata once per page, not once for every record in that batch.
    if validated.insert(key.clone()) {
        let p = read_progress(c, &key, 0, Stage::Observer)?;
        let saved = p
            .last_result
            .as_ref()
            .ok_or(StoreError::InvalidStoredData)?;
        if !saved.record_ids.contains(&h.id) {
            return Err(StoreError::InvalidStoredData);
        }
    }
    Ok(bytes)
}
