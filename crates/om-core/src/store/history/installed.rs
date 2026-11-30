//! Installed historical Observer destination only. No per-import production Reflector.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InstalledHistoricalExclusion {
    GeneratedSummary,
    RuntimeBookkeeping,
    BeforeLookback,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum InstalledHistoricalDisposition {
    Examined,
    Excluded {
        reason: InstalledHistoricalExclusion,
    },
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstalledHistoricalEntryDisposition {
    pub ordinal: u64,
    pub disposition: InstalledHistoricalDisposition,
}

pub(super) fn require_pilot(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
) -> Result<()> {
    if import_destination(c, key, d)? != ImportDestination::Pilot {
        return Err(StoreError::ReadBindingMismatch);
    }
    let linked: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM backfill_import_bindings WHERE scope=?1 AND import_id=?2)",
        params![key, d.import_id],
        |r| r.get(0),
    )?;
    if linked {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(())
}
pub(super) fn binding(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    expected: &MemoryOwnerBinding,
) -> Result<BackfillImportBinding> {
    if import_destination(c, key, d)? != ImportDestination::Installed {
        return Err(StoreError::ReadBindingMismatch);
    }
    let binding = backfill::checked_import(c, &d.scope, key, expected, d)?;
    let private: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM historical_records WHERE scope=?1 AND import_id=?2)",
        params![key, d.import_id],
        |r| r.get(0),
    )?;
    if private {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(binding)
}
pub(super) fn before_lookback(time: &EvidenceTime, cutoff: Option<i64>) -> bool {
    matches!((time, cutoff), (EvidenceTime::UnixMillis(t), Some(c)) if *t < c)
}

/// Recheck source-only exclusions using bounded stored native metadata, not raw JSON.
pub(super) fn validate_exclusions(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    cutoff: Option<i64>,
) -> Result<()> {
    let mut stmt = c.prepare("SELECT e.ordinal,CASE WHEN typeof(e.native_metadata)='text' AND length(CAST(e.native_metadata AS BLOB))<=16384 THEN e.native_metadata END,e.native_entry_id,e.event_digest,e.source_id FROM historical_entries e JOIN historical_dispositions a ON a.scope=e.scope AND a.import_id=e.import_id AND a.ordinal=e.ordinal WHERE e.scope=?1 AND e.import_id=?2 AND a.disposition='before_lookback'")?;
    let mut rows = stmt.query(params![key, d.import_id])?;
    while let Some(row) = rows.next()? {
        let ordinal: i64 = row.get(0)?;
        let native: HistoricalNativeMetadata = decode(
            &row.get::<_, String>(1)
                .map_err(|_| StoreError::InvalidStoredData)?,
        )?;
        validate_native(&native).map_err(|_| StoreError::InvalidStoredData)?;
        // Bound each independent string before allocation, including corrupt rows.
        for (i, max) in [(2, MAX_ID_BYTES), (3, 64), (4, 75)] {
            match row.get_ref(i)? {
                rusqlite::types::ValueRef::Text(s) if s.len() <= max => (),
                _ => return Err(StoreError::InvalidStoredData),
            }
        }
        let native_id: String = row.get(2)?;
        let digest: String = row.get(3)?;
        let source_id: String = row.get(4)?;
        if ordinal < 0
            || ordinal as u64 >= d.expected_event_count
            || native_id != native.entry_id
            || !digest_valid(&digest)
            || source_reference_from_digest(d, ordinal as u64, digest, &native)?.entry_id
                != source_id
            || !before_lookback(&native.timestamp, cutoff)
        {
            return Err(StoreError::InvalidStoredData);
        }
    }
    Ok(())
}

pub(super) fn publish(
    tx: &rusqlite::Transaction<'_>,
    key: &str,
    d: &HistoricalImportDescriptor,
    binding: &BackfillImportBinding,
    revision: u64,
    records: &[MemoryRecord],
    spans: &[HistoricalSpan],
    lineage: &[Vec<TerminalSourceReference>],
    fragment_index: Option<usize>,
) -> Result<()> {
    let locator = NativeSessionLocator::from_scope(&d.scope).key()?;
    let current: i64 = tx.query_row(
        "SELECT graph_revision FROM memory_owners WHERE locator=?1",
        [&locator],
        |r| r.get(0),
    )?;
    let current = u64::try_from(current).map_err(|_| StoreError::InvalidStoredData)?;
    let graph_revision = result_graph::insert_owner_records(
        tx,
        &d.scope,
        key,
        &binding.boundary.owner,
        binding.boundary.window,
        current,
        records,
        lineage,
    )?;
    if records.len() != spans.len() {
        return Err(StoreError::InvalidStoredData);
    }
    let graph = format!("owner:{locator}");
    let mut work = exact_read::Work::with_limit(&graph, MAX_EXACT_READ_WORK_BYTES)?;
    for (ordinal, (record, span)) in records.iter().zip(spans).enumerate() {
        if tx.execute("INSERT INTO historical_owner_outputs(scope,import_id,observer_revision,append_ordinal,owner_locator,window,graph_scope,id,graph_revision,graph_ordinal,start_ordinal,end_ordinal,fragment_index,encoded_bytes) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?4,?10,?11,?12,?13)",params![key,d.import_id,revision as i64,ordinal as i64,locator,binding.boundary.window.get() as i64,format!("owner:{locator}"),record.id,graph_revision as i64,span.start_ordinal as i64,span.end_ordinal as i64,fragment_index.map(|i|i as i64),encode(record)?.len() as i64])?!=1 { return Err(StoreError::InvalidStoredData); }
        let h = result_graph::load_owner_header(
            tx,
            &graph,
            &binding.boundary.owner,
            &record.id,
            graph_revision,
            &mut work,
        )?
        .ok_or(StoreError::InvalidStoredData)?;
        let positions = lineage[ordinal]
            .iter()
            .map(|r| {
                let (item, fragment) = match &r.origin {
                    TerminalSourceOrigin::HistoricalEvent { ordinal, .. } => (*ordinal, None),
                    TerminalSourceOrigin::HistoricalFragment {
                        ordinal,
                        fragment_index,
                        ..
                    } => (*ordinal, Some(*fragment_index)),
                    _ => return Err(StoreError::InvalidStoredData),
                };
                Ok(OwnerSourcePosition {
                    window: binding.boundary.window,
                    segment: OwnerSourceSegment::History,
                    item,
                    message: 0,
                    fragment,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let bounds = OwnerSourceBounds {
            start: *positions
                .iter()
                .min()
                .ok_or(StoreError::InvalidStoredData)?,
            end: *positions
                .iter()
                .max()
                .ok_or(StoreError::InvalidStoredData)?,
        };
        if bounds.start.item != span.start_ordinal
            || bounds.end.item != span.end_ordinal
            || bounds.start.fragment != fragment_index
            || bounds.end.fragment != fragment_index
        {
            return Err(StoreError::InvalidStoredData);
        }
        result_graph::bind_position(
            tx,
            &graph,
            h,
            bounds,
            crate::membership::CreationOrigin::Observer,
        )?;
    }
    Ok(())
}
pub(super) fn reference(
    d: &HistoricalImportDescriptor,
    source: &SourceReference,
    ordinal: u64,
    fragment: Option<(&str, usize)>,
) -> TerminalSourceReference {
    TerminalSourceReference {
        scope: d.scope.clone(),
        source: source.clone(),
        origin: match fragment {
            None => TerminalSourceOrigin::HistoricalEvent {
                import_id: d.import_id.clone(),
                snapshot_digest: d.snapshot_digest.clone(),
                ordinal,
            },
            Some((manifest_digest, fragment_index)) => TerminalSourceOrigin::HistoricalFragment {
                import_id: d.import_id.clone(),
                snapshot_digest: d.snapshot_digest.clone(),
                ordinal,
                manifest_digest: manifest_digest.into(),
                fragment_index,
            },
        },
    }
}

/// Exact last-result reconciliation validates positions and typed lineage without
/// resolving IDs against pilot payloads or requiring a private Reflector witness.
pub(in crate::store) fn validate_outputs(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    revision: u64,
    ids: &[String],
) -> Result<()> {
    let expected = owner::read_binding(c, &d.scope, key)?;
    let binding = binding(c, key, d, &expected)?;
    let locator = NativeSessionLocator::from_scope(&d.scope).key()?;
    let graph = format!("owner:{locator}");
    let current: i64 = c.query_row(
        "SELECT graph_revision FROM memory_owners WHERE locator=?1",
        [&locator],
        |r| r.get(0),
    )?;
    let current = u64::try_from(current).map_err(|_| StoreError::InvalidStoredData)?;
    let mut work = exact_read::Work::with_limit(&graph, MAX_EXACT_READ_WORK_BYTES)?;
    let mut stmt=c.prepare("SELECT append_ordinal,CASE WHEN typeof(id)='text' AND length(CAST(id AS BLOB))<=1024 THEN id END,window,graph_revision,graph_ordinal,start_ordinal,end_ordinal,fragment_index,CASE WHEN typeof(owner_locator)='text' AND length(CAST(owner_locator AS BLOB))<=16384 THEN owner_locator END,CASE WHEN typeof(graph_scope)='text' AND length(CAST(graph_scope AS BLOB))<=16390 THEN graph_scope END FROM historical_owner_outputs WHERE scope=?1 AND import_id=?2 AND observer_revision=?3 ORDER BY append_ordinal LIMIT 65")?;
    let mut rows = stmt.query(params![key, d.import_id, revision as i64])?;
    let mut index = 0;
    let mut batch_revision = None;
    while let Some(row) = rows.next()? {
        let id: String = row.get(1).map_err(|_| StoreError::InvalidStoredData)?;
        let fragment: Option<i64> = row.get(7)?;
        let h =
            result_graph::load_owner_header(c, &graph, &expected.owner, &id, current, &mut work)?
                .ok_or(StoreError::InvalidStoredData)?;
        if ids.get(index) != Some(&id)
            || row.get::<_, i64>(0)? != index as i64
            || h.kind != RecordKind::Observation
            || h.birth_window != binding.boundary.window
            || row.get::<_, i64>(2)? != h.birth_window.get() as i64
            || row.get::<_, i64>(3)? != h.created_revision as i64
            || row.get::<_, i64>(4)? != h.append_ordinal as i64
            || h.append_ordinal != index
            || row.get::<_, String>(8)? != locator
            || row.get::<_, String>(9)? != graph
        {
            return Err(StoreError::InvalidStoredData);
        }
        if batch_revision.is_some_and(|r| r != h.created_revision) {
            return Err(StoreError::InvalidStoredData);
        }
        batch_revision = Some(h.created_revision);
        let mut spans = Vec::new();
        for edge in &h.lineage {
            let OwnerRecordEdge::Terminal { reference: r } = edge else {
                return Err(StoreError::InvalidStoredData);
            };
            let ordinal = citation_ordinal(c, key, d, revision, &r.source)?;
            let f = match (&r.origin, fragment) {
                (TerminalSourceOrigin::HistoricalEvent { .. }, None) => None,
                (
                    TerminalSourceOrigin::HistoricalFragment {
                        manifest_digest,
                        fragment_index,
                        ..
                    },
                    Some(i),
                ) if i >= 0 && i as usize == *fragment_index => {
                    Some((manifest_digest.as_str(), *fragment_index))
                }
                _ => return Err(StoreError::InvalidStoredData),
            };
            if reference(d, &r.source, ordinal, f) != *r {
                return Err(StoreError::InvalidStoredData);
            }
            if let Some((manifest, index)) = f {
                let plan = fragment_stages::read_plan(c, key, d, ordinal)?
                    .ok_or(StoreError::InvalidStoredData)?;
                if plan.manifest_digest != manifest
                    || fragment_stages::source(&plan, index)? != r.source
                {
                    return Err(StoreError::InvalidStoredData);
                }
            }
            spans.push(HistoricalSpan {
                start_ordinal: ordinal,
                end_ordinal: ordinal,
            });
        }
        let span = union(&spans)?;
        if row.get::<_, i64>(5)? != span.start_ordinal as i64
            || row.get::<_, i64>(6)? != span.end_ordinal as i64
        {
            return Err(StoreError::InvalidStoredData);
        }
        index += 1;
    }
    if index != ids.len() {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(())
}

impl MemoryStore {
    pub fn read_installed_historical_observer_progress(
        &self,
        expected: &MemoryOwnerBinding,
        d: &HistoricalImportDescriptor,
    ) -> Result<HistoricalStageProgress> {
        self.require_managed()?;
        validate_descriptor(d, &self.scope)?;
        let tx = self.connection.unchecked_transaction()?;
        let (o, _) = checked_observer(&tx, &self.scope_key, d, &self.scope, Some(expected))?;
        tx.commit()?;
        Ok(o)
    }
    pub fn prepare_installed_historical_observer(
        &self,
        expected: &MemoryOwnerBinding,
        d: &HistoricalImportDescriptor,
        limit: usize,
        max_bytes: usize,
    ) -> Result<Option<HistoricalObserverInput>> {
        self.require_managed()?;
        validate_descriptor(d, &self.scope)?;
        page_limits(limit, max_bytes)?;
        let tx = self.connection.unchecked_transaction()?;
        let (o, _) = checked_observer(&tx, &self.scope_key, d, &self.scope, Some(expected))?;
        let input = observer_input(&tx, &self.scope_key, d, &o, limit, max_bytes)?;
        tx.commit()?;
        Ok(input)
    }
    pub fn read_installed_historical_dispositions(
        &self,
        expected: &MemoryOwnerBinding,
        d: &HistoricalImportDescriptor,
        start: u64,
        limit: usize,
    ) -> Result<Vec<InstalledHistoricalEntryDisposition>> {
        self.require_managed()?;
        validate_descriptor(d, &self.scope)?;
        page_limits(limit, MAX_HISTORICAL_PAGE_BYTES)?;
        let tx = self.connection.unchecked_transaction()?;
        let (o, _) = checked_observer(&tx, &self.scope_key, d, &self.scope, Some(expected))?;
        let HistoricalCursor::Observer { next_ordinal, .. } = o.cursor else {
            return Err(StoreError::InvalidStoredData);
        };
        if start > next_ordinal {
            return Err(StoreError::InvalidCursor);
        }
        let mut out = Vec::new();
        {
            let mut stmt=tx.prepare("SELECT ordinal,disposition FROM historical_dispositions WHERE scope=?1 AND import_id=?2 AND ordinal>=?3 ORDER BY ordinal LIMIT ?4")?;
            let mut rows = stmt.query(params![
                self.scope_key,
                d.import_id,
                start as i64,
                limit as i64
            ])?;
            while let Some(row) = rows.next()? {
                let ordinal: i64 = row.get(0)?;
                let value = match row.get_ref(1)? {
                    rusqlite::types::ValueRef::Text(s) if s.len() <= 32 => {
                        std::str::from_utf8(s).map_err(|_| StoreError::InvalidStoredData)?
                    }
                    _ => return Err(StoreError::InvalidStoredData),
                };
                let disposition = match value {
                    "examined" => InstalledHistoricalDisposition::Examined,
                    "generated_summary" => InstalledHistoricalDisposition::Excluded {
                        reason: InstalledHistoricalExclusion::GeneratedSummary,
                    },
                    "runtime_bookkeeping" => InstalledHistoricalDisposition::Excluded {
                        reason: InstalledHistoricalExclusion::RuntimeBookkeeping,
                    },
                    "before_lookback" => InstalledHistoricalDisposition::Excluded {
                        reason: InstalledHistoricalExclusion::BeforeLookback,
                    },
                    _ => return Err(StoreError::InvalidStoredData),
                };
                if ordinal < 0
                    || ordinal as u64 != start + out.len() as u64
                    || ordinal as u64 >= next_ordinal
                {
                    return Err(StoreError::InvalidStoredData);
                }
                out.push(InstalledHistoricalEntryDisposition {
                    ordinal: ordinal as u64,
                    disposition,
                });
            }
        }
        tx.commit()?;
        Ok(out)
    }
    pub fn commit_installed_historical_observer(
        &mut self,
        expected: &MemoryOwnerBinding,
        batch: &str,
        input: &HistoricalObserverInput,
        dispositions: &[InstalledHistoricalEntryDisposition],
        records: &[MemoryRecord],
    ) -> Result<HistoricalCommitResult> {
        let mapped = dispositions
            .iter()
            .map(|a| {
                (
                    a.ordinal,
                    match a.disposition {
                        InstalledHistoricalDisposition::Examined => "examined",
                        InstalledHistoricalDisposition::Excluded {
                            reason: InstalledHistoricalExclusion::GeneratedSummary,
                        } => "generated_summary",
                        InstalledHistoricalDisposition::Excluded {
                            reason: InstalledHistoricalExclusion::BeforeLookback,
                        } => "before_lookback",
                        InstalledHistoricalDisposition::Excluded {
                            reason: InstalledHistoricalExclusion::RuntimeBookkeeping,
                        } => "runtime_bookkeeping",
                    },
                )
            })
            .collect::<Vec<_>>();
        self.commit_historical_observer_to(
            Some(expected),
            batch,
            input,
            &mapped,
            &encode(&dispositions)?,
            records,
        )
    }
    pub fn commit_installed_historical_observer_fragment(
        &mut self,
        expected: &MemoryOwnerBinding,
        batch: &str,
        input: &HistoricalFragmentObserverInput,
        records: &[MemoryRecord],
    ) -> Result<HistoricalCommitResult> {
        self.commit_historical_observer_fragment_to(Some(expected), batch, input, records)
    }
}
