//! Atomic fragment examination with one source cursor and closed destinations.
use super::*;
use crate::{source_json::PathPart, source_prepare::SourceFields};

const MAX_PLAN_BYTES: usize = fragments::MAX_MANIFEST_BYTES + 256 * 1024;
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalFragmentObserverInput {
    pub descriptor: HistoricalImportDescriptor,
    pub expected_stage_revision: u64,
    pub entry: HistoricalEntry,
    pub plan: HistoricalFragmentPlan,
    pub fragment_index: usize,
}
protected_debug!(HistoricalFragmentObserverInput);

pub(in crate::store::history) fn source(
    plan: &HistoricalFragmentPlan,
    index: usize,
) -> Result<SourceReference> {
    let f = plan.fragments.get(index).ok_or(StoreError::InvalidCursor)?;
    Ok(SourceReference {
        entry_id: f.fragment_id.clone(),
        content_digest: f.body_digest.clone(),
        parent_entry_id: None,
        sequence: None,
        timestamp: plan.manifest.parent.source.timestamp.clone(),
    })
}
fn path_valid(path: &[PathPart]) -> bool {
    path.len() <= 16
        && path.iter().all(|p| match p {
            PathPart::Key(k) => !k.is_empty() && k.len() <= 1024,
            PathPart::Index(_) => true,
        })
}
/// Structural validation and canonical identity only. No source body access.
fn metadata(plan: &HistoricalFragmentPlan, d: &HistoricalImportDescriptor) -> Result<String> {
    let m = &plan.manifest;
    if m.descriptor != *d
        || m.format != "om-historical-fragment-plan-v1"
        || m.selection_profile != HISTORICAL_FRAGMENT_SELECTION_PROFILE
        || m.fragmentation_profile != "raw-json-string-v1"
        || m.body_limit != MAX_HISTORICAL_FRAGMENT_BODY_BYTES
        || m.parent.ordinal >= d.expected_event_count
        || m.parent.origin != ORIGIN
        || m.parent.encoded_bytes > MAX_HISTORICAL_PAGE_BYTES
        || m.parent.encoded_bytes < 2
        || m.parent.encoded_bytes as u64 + 1 > d.expected_encoded_bytes
        || m.fields.is_empty()
        || m.fields.len() + m.object_paths.len() + m.excluded_paths.len() > 512
        || m.context_field_indices.len() > 32
        || m.coverage_parts.is_empty()
        || m.coverage_parts.len() > fragments::MAX_PARTS
        || plan.fragments.is_empty()
        || plan.fragments.len() > fragments::MAX_FRAGMENTS
        || m.fragment_ranges.len() != plan.fragments.len()
        || !digest_valid(&plan.manifest_digest)
    {
        return Err(StoreError::ReadBindingMismatch);
    }
    validate_native(&m.parent.native)?;
    if source_reference_from_digest(
        d,
        m.parent.ordinal,
        m.parent.source.content_digest.clone(),
        &m.parent.native,
    )? != m.parent.source
        || !digest_valid(&m.parent.source.content_digest)
        || m.object_paths
            .iter()
            .chain(&m.excluded_paths)
            .any(|p| !path_valid(p))
        || m.fields.iter().any(|f| {
            !path_valid(&f.path)
                || !digest_valid(&f.field_digest)
                || f.raw_value_bytes == 0
                || f.raw_value_bytes > MAX_HISTORICAL_PAGE_BYTES
        })
        || m.context_field_indices.iter().any(|&i| i >= m.fields.len())
        || m.context_field_indices.iter().collect::<HashSet<_>>().len()
            != m.context_field_indices.len()
    {
        return Err(StoreError::ReadBindingMismatch);
    }
    let partition: Vec<_> = m
        .fields
        .iter()
        .map(|f| &f.path)
        .chain(&m.excluded_paths)
        .collect();
    for (i, path) in partition.iter().enumerate() {
        if path.is_empty()
            || partition[..i]
                .iter()
                .any(|other| path.starts_with(other) || other.starts_with(path))
        {
            return Err(StoreError::ReadBindingMismatch);
        }
    }
    let mut field = 0;
    let mut slice_at = 0;
    for part in &m.coverage_parts {
        match *part {
            HistoricalCoveragePart::WholeJson { field_index } => {
                if field_index != field || slice_at != 0 {
                    return Err(StoreError::ReadBindingMismatch);
                }
                field += 1;
            }
            HistoricalCoveragePart::JsonStringSlice {
                field_index,
                start,
                end,
                total,
                ref slice_digest,
            } => {
                if field_index != field
                    || field >= m.fields.len()
                    || start != slice_at
                    || end <= start
                    || end > total
                    || total.checked_add(2) != Some(m.fields[field].raw_value_bytes)
                    || !digest_valid(slice_digest)
                {
                    return Err(StoreError::ReadBindingMismatch);
                }
                slice_at = end;
                if end == total {
                    field += 1;
                    slice_at = 0;
                }
            }
        }
    }
    if field != m.fields.len() || slice_at != 0 {
        return Err(StoreError::ReadBindingMismatch);
    }
    let mut end = 0;
    for range in &m.fragment_ranges {
        if range.start != end || range.end <= end || range.end > m.coverage_parts.len() {
            return Err(StoreError::ReadBindingMismatch);
        }
        end = range.end;
    }
    if end != m.coverage_parts.len() {
        return Err(StoreError::ReadBindingMismatch);
    }
    let canonical = fragments::bounded_json(m, fragments::MAX_MANIFEST_BYTES)?;
    if fragments::digest(
        b"om-historical-fragment-manifest-v1\0",
        canonical.as_bytes(),
    ) != plan.manifest_digest
    {
        return Err(StoreError::ReadBindingMismatch);
    }
    for (i, f) in plan.fragments.iter().enumerate() {
        let id = format!(
            "historical-fragment:{}",
            fragments::digest(
                b"om-historical-fragment-id-v1\0",
                encode(&(&plan.manifest_digest, i))?.as_bytes()
            )
        );
        if f.fragment_id != id
            || !digest_valid(&f.body_digest)
            || f.body_bytes == 0
            || f.body_bytes > MAX_HISTORICAL_FRAGMENT_BODY_BYTES
        {
            return Err(StoreError::ReadBindingMismatch);
        }
    }
    fragments::bounded_json(plan, MAX_PLAN_BYTES)
}
fn prepare(input: &HistoricalFragmentObserverInput) -> Result<(String, SourceReference)> {
    let payload = metadata(&input.plan, &input.descriptor)?;
    let m = &input.plan.manifest;
    if m.parent != source_reads::source_header(&input.entry) {
        return Err(StoreError::ReadBindingMismatch);
    }
    let selection = SourceFields {
        source_id: input.entry.source.entry_id.clone(),
        captured_json: input.entry.raw_json.clone(),
        object_paths: m.object_paths.clone(),
        value_paths: m.fields.iter().map(|f| f.path.clone()).collect(),
        excluded_paths: m.excluded_paths.clone(),
    };
    let contexts: Vec<_> = m
        .context_field_indices
        .iter()
        .map(|&i| m.fields[i].path.clone())
        .collect();
    render_historical_fragment(
        &input.descriptor,
        &input.entry,
        &selection,
        &m.selection_profile,
        &contexts,
        &input.plan,
        input.fragment_index,
    )?;
    Ok((payload, source(&input.plan, input.fragment_index)?))
}
pub(in crate::store::history) fn read_plan(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    ordinal: u64,
) -> Result<Option<HistoricalFragmentPlan>> {
    let row: Option<(Option<String>, String, i64)> = c.query_row(
        "SELECT CASE WHEN typeof(payload)='text' AND length(CAST(payload AS BLOB))<=2359296 THEN payload END, CASE WHEN typeof(manifest_digest)='text' AND length(CAST(manifest_digest AS BLOB))=64 THEN manifest_digest END,fragment_count FROM historical_fragment_plans WHERE scope=?1 AND import_id=?2 AND ordinal=?3",
        params![key,d.import_id,ordinal as i64], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
    let Some((payload, digest, count)) = row else {
        return Ok(None);
    };
    let payload = payload.ok_or(StoreError::InvalidStoredData)?;
    let plan: HistoricalFragmentPlan = decode(&payload)?;
    if metadata(&plan, d).map_err(|_| StoreError::InvalidStoredData)? != payload {
        return Err(StoreError::InvalidStoredData);
    }
    if plan.manifest.parent.ordinal != ordinal
        || digest != plan.manifest_digest
        || count != plan.fragments.len() as i64
    {
        return Err(StoreError::InvalidStoredData);
    }
    let mut stmt = c.prepare(&format!(
        "{} WHERE scope=?1 AND import_id=?2 AND ordinal=?3",
        source_reads::HEADER_SELECT
    ))?;
    let mut rows = stmt.query(params![key, d.import_id, ordinal as i64])?;
    if source_reads::header_row(rows.next()?.ok_or(StoreError::InvalidStoredData)?, d)?
        != plan.manifest.parent
    {
        return Err(StoreError::InvalidStoredData);
    }
    let mut stmt=c.prepare("SELECT fragment_index,CASE WHEN typeof(source_id)='text' AND length(CAST(source_id AS BLOB))=84 THEN source_id END,CASE WHEN typeof(body_digest)='text' AND length(CAST(body_digest AS BLOB))=64 THEN body_digest END,body_bytes,observer_revision FROM historical_fragments WHERE scope=?1 AND import_id=?2 AND ordinal=?3 ORDER BY fragment_index LIMIT 1025")?;
    let mut rows = stmt.query(params![key, d.import_id, ordinal as i64])?;
    let mut index = 0;
    while let Some(row) = rows.next()? {
        let i: i64 = row.get(0)?;
        let f = plan
            .fragments
            .get(index)
            .ok_or(StoreError::InvalidStoredData)?;
        let id: Option<String> = row.get(1)?;
        let digest: Option<String> = row.get(2)?;
        let bytes: i64 = row.get(3)?;
        let rev: Option<i64> = row.get(4)?;
        if i != index as i64
            || id.as_deref() != Some(&f.fragment_id)
            || digest.as_deref() != Some(&f.body_digest)
            || bytes != f.body_bytes as i64
            || rev.is_some_and(|r| r <= 0)
        {
            return Err(StoreError::InvalidStoredData);
        }
        index += 1;
    }
    if index != plan.fragments.len() {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(Some(plan))
}

pub(super) fn citation_ordinal(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    revision: u64,
    citation: &SourceReference,
) -> Result<u64> {
    // Exact correspondence selects only bounded metadata. No original JSON or record payload.
    let ordinal: Option<i64> = c.query_row("SELECT ordinal FROM historical_fragments WHERE scope=?1 AND import_id=?2 AND source_id=?3 AND observer_revision=?4",params![key,d.import_id,citation.entry_id,revision as i64],|r|r.get(0)).optional()?;
    let ordinal = ordinal
        .filter(|&n| n >= 0 && (n as u64) < d.expected_event_count)
        .ok_or(StoreError::InvalidStoredData)? as u64;
    let plan = read_plan(c, key, d, ordinal)?.ok_or(StoreError::InvalidStoredData)?;
    let i = plan
        .fragments
        .iter()
        .position(|f| f.fragment_id == citation.entry_id)
        .ok_or(StoreError::InvalidStoredData)?;
    if source(&plan, i)? != *citation {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(ordinal)
}

/// Scalar continuity and revision ownership. Never hydrate plans or source bodies.
pub(super) fn validate_continuity(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    revision: u64,
    next: u64,
    cursor: Option<&HistoricalFragmentCursor>,
    installed: bool,
) -> Result<()> {
    if next > d.expected_event_count || revision > i64::MAX as u64 {
        return Err(StoreError::InvalidStoredData);
    }
    let (count,min,max,bad):(i64,Option<i64>,Option<i64>,bool)=c.query_row("SELECT count(*),min(ordinal),max(ordinal),coalesce(max(disposition NOT IN ('examined','generated_summary','runtime_bookkeeping','before_lookback') OR (?4=0 AND disposition='before_lookback') OR (?4=1 AND disposition='runtime_bookkeeping') OR observer_revision<=0 OR observer_revision>?3),0) FROM historical_dispositions WHERE scope=?1 AND import_id=?2",params![key,d.import_id,revision as i64,installed],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
    if bad || count as u64 != next || (count > 0 && (min != Some(0) || max != Some(count - 1))) {
        return Err(StoreError::InvalidStoredData);
    }
    // Every plan has a nonempty examined prefix, consecutive in both index and revision.
    // A completed plan has exactly its final-fragment completion; an incomplete one has none.
    let bad: bool = c.query_row(
        "
        SELECT EXISTS(SELECT 1 FROM historical_fragment_plans p
        LEFT JOIN (
            SELECT ordinal,count(*) AS n,min(fragment_index) AS lo,max(fragment_index) AS hi,
                   count(observer_revision) AS examined,
                   min(CASE WHEN observer_revision IS NOT NULL THEN fragment_index END) AS first,
                   max(CASE WHEN observer_revision IS NOT NULL THEN fragment_index END) AS last,
                   min(observer_revision) AS first_rev,max(observer_revision) AS last_rev
            FROM historical_fragments WHERE scope=?1 AND import_id=?2 GROUP BY ordinal
        ) f ON f.ordinal=p.ordinal
        LEFT JOIN historical_dispositions a
            ON a.scope=p.scope AND a.import_id=p.import_id AND a.ordinal=p.ordinal
        WHERE p.scope=?1 AND p.import_id=?2 AND (
            p.ordinal<0 OR p.ordinal>?4 OR p.fragment_count<=0 OR p.fragment_count>1024
            OR f.n IS NULL OR f.n!=p.fragment_count OR f.lo!=0 OR f.hi!=p.fragment_count-1
            OR f.examined<=0 OR f.first!=0 OR f.last!=f.examined-1
            OR f.first_rev<=0 OR f.last_rev>?3 OR f.last_rev-f.first_rev!=f.examined-1
            OR (f.examined=p.fragment_count AND (
                a.ordinal IS NULL OR a.disposition!='examined'
                OR a.observer_revision!=f.last_rev OR p.ordinal>=?4
            ))
            OR (f.examined<p.fragment_count AND (a.ordinal IS NOT NULL OR p.ordinal!=?4))
        ))",
        params![key, d.import_id, revision as i64, next as i64],
        |r| r.get(0),
    )?;
    let bad_order:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM (SELECT fragment_index,observer_revision,lag(observer_revision) OVER(PARTITION BY ordinal ORDER BY fragment_index) AS previous FROM historical_fragments WHERE scope=?1 AND import_id=?2 AND observer_revision IS NOT NULL) WHERE previous IS NOT NULL AND observer_revision!=previous+1) OR EXISTS(SELECT 1 FROM historical_fragments f LEFT JOIN historical_fragment_plans p ON p.scope=f.scope AND p.import_id=f.import_id AND p.ordinal=f.ordinal WHERE f.scope=?1 AND f.import_id=?2 AND p.ordinal IS NULL)",params![key,d.import_id],|r|r.get(0))?;
    if bad || bad_order {
        return Err(StoreError::InvalidStoredData);
    }
    // An examined revision is either one whole batch or one fragment. The sole
    // permitted overlap is a final fragment plus its one parent disposition.
    let sql = "
        WITH owners AS (
            SELECT observer_revision AS rev,ordinal,0 AS fragment
            FROM historical_dispositions WHERE scope=?1 AND import_id=?2
            UNION ALL
            SELECT observer_revision,ordinal,1 FROM historical_fragments
            WHERE scope=?1 AND import_id=?2 AND observer_revision IS NOT NULL
        ), groups AS (
            SELECT rev,min(ordinal) AS lo,max(ordinal) AS hi,
                   sum(fragment) AS fs,count(*)-sum(fragment) AS ds
            FROM owners GROUP BY rev
        ), ordered AS (
            SELECT *,lag(hi) OVER(ORDER BY rev) AS previous,
                   lag(fs) OVER(ORDER BY rev) AS previous_fs FROM groups
        )
        SELECT count(*),min(rev),max(rev),coalesce(max(
            rev<=0 OR rev>?3 OR fs>1
            OR (fs=1 AND (lo!=hi OR ds>1))
            OR (fs=0 AND ds!=hi-lo+1)
            OR (previous IS NULL AND lo!=0)
            OR (previous IS NOT NULL AND NOT(
                lo=previous+1 OR (lo=previous AND fs=1 AND previous_fs=1)
            ))
        ),0) FROM ordered";
    let (n, lo, hi, bad): (i64, Option<i64>, Option<i64>, bool) =
        c.query_row(sql, params![key, d.import_id, revision as i64], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
        })?;
    // Check overlapping disposition ownership, not merely union revision counts.
    let overlap:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM historical_fragments f JOIN historical_dispositions a ON a.scope=f.scope AND a.import_id=f.import_id AND a.observer_revision=f.observer_revision JOIN historical_fragment_plans p ON p.scope=f.scope AND p.import_id=f.import_id AND p.ordinal=f.ordinal WHERE f.scope=?1 AND f.import_id=?2 AND (a.ordinal!=f.ordinal OR a.disposition!='examined' OR f.fragment_index!=p.fragment_count-1))",params![key,d.import_id],|r|r.get(0))?;
    if bad
        || overlap
        || n as u64 != revision
        || (n > 0 && (lo != Some(1) || hi != Some(revision as i64)))
    {
        return Err(StoreError::InvalidStoredData);
    }
    let mut stmt=c.prepare("SELECT CASE WHEN typeof(p.manifest_digest)='text' AND length(CAST(p.manifest_digest AS BLOB))=64 THEN p.manifest_digest END,count(f.observer_revision),p.fragment_count FROM historical_fragment_plans p JOIN historical_fragments f ON f.scope=p.scope AND f.import_id=p.import_id AND f.ordinal=p.ordinal WHERE p.scope=?1 AND p.import_id=?2 GROUP BY p.ordinal HAVING count(f.observer_revision)<p.fragment_count LIMIT 2")?;
    let mut rows = stmt.query(params![key, d.import_id])?;
    match (cursor, rows.next()?) {
        (None, None) => {}
        (Some(cursor), Some(row)) => {
            let digest: String = row
                .get::<_, Option<String>>(0)?
                .ok_or(StoreError::InvalidStoredData)?;
            let examined: i64 = row.get(1)?;
            let total: i64 = row.get(2)?;
            if !digest_valid(&digest)
                || cursor.manifest_digest != digest
                || cursor.next_fragment != examined as usize
                || examined <= 0
                || examined >= total
                || rows.next()?.is_some()
            {
                return Err(StoreError::InvalidStoredData);
            }
        }
        _ => return Err(StoreError::InvalidStoredData),
    }
    Ok(())
}

impl MemoryStore {
    pub fn read_historical_fragment_plan(
        &self,
        d: &HistoricalImportDescriptor,
        ordinal: u64,
    ) -> Result<Option<HistoricalFragmentPlan>> {
        self.require_managed()?;
        validate_descriptor(d, &self.scope)?;
        if ordinal >= d.expected_event_count {
            return Err(StoreError::InvalidCursor);
        }
        let tx = self.connection.unchecked_transaction()?;
        check_scope(&tx, &self.scope, &self.scope_key)?;
        match import_destination(&tx, &self.scope_key, d)? {
            ImportDestination::Pilot => {
                checked(&tx, &self.scope_key, d, &self.scope)?;
            }
            ImportDestination::Installed => {
                // Source-only plan metadata, also for an authorized archive read.
                // A sealed plan is not examination or active publication authority.
                source_reads::require_sealed(&tx, &self.scope_key, d, &self.scope)?;
            }
        }
        let plan = read_plan(&tx, &self.scope_key, d, ordinal)?;
        tx.commit()?;
        Ok(plan)
    }
    pub fn commit_historical_observer_fragment(
        &mut self,
        batch: &str,
        input: &HistoricalFragmentObserverInput,
        records: &[MemoryRecord],
    ) -> Result<HistoricalCommitResult> {
        self.commit_historical_observer_fragment_to(None, batch, input, records)
    }
    pub(in crate::store::history) fn commit_historical_observer_fragment_to(
        &mut self,
        expected: Option<&MemoryOwnerBinding>,
        batch: &str,
        input: &HistoricalFragmentObserverInput,
        records: &[MemoryRecord],
    ) -> Result<HistoricalCommitResult> {
        self.require_managed()?;
        validate_descriptor(&input.descriptor, &self.scope)?;
        let (plan_payload, citation) = prepare(input)?;
        let payloads = validate_batch(batch, records)?;
        for record in records {
            let Derivation::Observation { sources } = &record.derivation else {
                return Err(invalid(ValidationError::WrongParentKind));
            };
            if sources.as_slice() != std::slice::from_ref(&citation) {
                return Err(invalid(ValidationError::InvalidSource));
            }
        }
        let encoded_input = fragments::bounded_json(
            input,
            MAX_PLAN_BYTES + 2 * MAX_HISTORICAL_PAGE_BYTES + MAX_DESCRIPTOR_BYTES,
        )?;
        let digest = progress::hash_fields(
            b"om-historical-stage-batch-v1",
            &[
                b"observer_fragment",
                encoded_input.as_bytes(),
                encode(&records)?.as_bytes(),
            ],
        );
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (o, destination) = checked_observer(
            &tx,
            &self.scope_key,
            &input.descriptor,
            &self.scope,
            expected,
        )?;
        if let Some(saved) = reconcile(&o, batch, &digest, input.expected_stage_revision)? {
            tx.commit()?;
            return Ok(saved);
        }
        let HistoricalCursor::Observer {
            next_ordinal,
            ref fragment,
        } = o.cursor
        else {
            return Err(StoreError::InvalidStoredData);
        };
        if next_ordinal != input.entry.ordinal
            || read_entry(&tx, &self.scope_key, &input.descriptor, next_ordinal)? != input.entry
        {
            return Err(StoreError::ReadBindingMismatch);
        }
        match fragment {
            None => {
                if input.fragment_index != 0
                    || read_plan(&tx, &self.scope_key, &input.descriptor, next_ordinal)?.is_some()
                {
                    return Err(StoreError::InvalidCursor);
                }
                if tx.execute("INSERT INTO historical_fragment_plans(scope,import_id,ordinal,payload,manifest_digest,fragment_count) VALUES (?1,?2,?3,?4,?5,?6)",params![self.scope_key,input.descriptor.import_id,next_ordinal as i64,plan_payload,input.plan.manifest_digest,input.plan.fragments.len() as i64])?!=1 { return Err(StoreError::InvalidStoredData); }
                for (i, f) in input.plan.fragments.iter().enumerate() {
                    if tx.execute("INSERT INTO historical_fragments(scope,import_id,ordinal,fragment_index,source_id,body_digest,body_bytes) VALUES (?1,?2,?3,?4,?5,?6,?7)",params![self.scope_key,input.descriptor.import_id,next_ordinal as i64,i as i64,f.fragment_id,f.body_digest,f.body_bytes as i64])?!=1 { return Err(StoreError::InvalidStoredData); }
                }
            }
            Some(cursor) => {
                if cursor.next_fragment != input.fragment_index
                    || cursor.manifest_digest != input.plan.manifest_digest
                    || read_plan(&tx, &self.scope_key, &input.descriptor, next_ordinal)?.as_ref()
                        != Some(&input.plan)
                {
                    return Err(StoreError::ReadBindingMismatch);
                }
            }
        }
        let revision = next_revision(o.revision)?;
        if tx.execute("UPDATE historical_fragments SET observer_revision=?1 WHERE scope=?2 AND import_id=?3 AND ordinal=?4 AND fragment_index=?5 AND observer_revision IS NULL",params![revision as i64,self.scope_key,input.descriptor.import_id,next_ordinal as i64,input.fragment_index as i64])?!=1 { return Err(StoreError::InvalidStoredData); }
        let final_fragment = input.fragment_index + 1 == input.plan.fragments.len();
        if final_fragment && tx.execute("INSERT INTO historical_dispositions(scope,import_id,ordinal,observer_revision,disposition) VALUES (?1,?2,?3,?4,'examined')",params![self.scope_key,input.descriptor.import_id,next_ordinal as i64,revision as i64])?!=1 { return Err(StoreError::InvalidStoredData); }
        let span = HistoricalSpan {
            start_ordinal: next_ordinal,
            end_ordinal: next_ordinal,
        };
        if let Some(binding) = destination {
            let reference = installed::reference(
                &input.descriptor,
                &citation,
                next_ordinal,
                Some((&input.plan.manifest_digest, input.fragment_index)),
            );
            installed::publish(
                &tx,
                &self.scope_key,
                &input.descriptor,
                &binding,
                revision,
                records,
                &vec![span; records.len()],
                &vec![vec![reference]; records.len()],
                Some(input.fragment_index),
            )?;
        } else {
            save_records(
                &tx,
                &self.scope_key,
                &input.descriptor,
                &o,
                records,
                &payloads,
                &vec![span; records.len()],
            )?;
        }
        let cursor = HistoricalCursor::Observer {
            next_ordinal: next_ordinal + u64::from(final_fragment),
            fragment: if final_fragment {
                None
            } else {
                Some(HistoricalFragmentCursor {
                    manifest_digest: input.plan.manifest_digest.clone(),
                    next_fragment: input.fragment_index + 1,
                })
            },
        };
        let result = save(
            &tx,
            &self.scope_key,
            &input.descriptor,
            &o,
            batch,
            &digest,
            cursor,
            records,
        )?;
        tx.commit()?;
        Ok(result)
    }
}
