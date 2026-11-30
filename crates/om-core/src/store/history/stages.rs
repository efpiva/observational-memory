//! Historical source stage persistence. Checkpoints confer no worker authority.
use super::*;
#[path = "fragment_stages.rs"]
pub(super) mod fragment_stages;
pub use fragment_stages::HistoricalFragmentObserverInput;
#[path = "installed.rs"]
pub(in crate::store) mod installed;
pub use installed::{
    InstalledHistoricalDisposition, InstalledHistoricalEntryDisposition,
    InstalledHistoricalExclusion,
};

pub(in crate::store) fn eligible_observer_revision(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    upper: u64,
) -> Result<u64> {
    let revision: i64 = c.query_row("SELECT coalesce(max(observer_revision),0) FROM historical_dispositions WHERE scope=?1 AND import_id=?2 AND observer_revision<=?3", params![key,d.import_id,upper as i64], |r| r.get(0))?;
    if revision < 0 {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(revision as u64)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalCoordinate {
    pub stage_revision: u64,
    pub append_ordinal: usize,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalSpan {
    /// Inclusive snapshot ordinals, never accepted SourcePosition coordinates.
    pub start_ordinal: u64,
    pub end_ordinal: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "stage", rename_all = "snake_case", deny_unknown_fields)]
pub enum HistoricalCursor {
    Observer {
        next_ordinal: u64,
        fragment: Option<HistoricalFragmentCursor>,
    },
    Reflector {
        after: Option<HistoricalCoordinate>,
    },
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalFragmentCursor {
    pub manifest_digest: String,
    pub next_fragment: usize,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalCommitResult {
    pub stage_revision: u64,
    pub cursor: HistoricalCursor,
    pub record_ids: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalStageProgress {
    pub stage: Stage,
    pub revision: u64,
    pub cursor: HistoricalCursor,
    pub last_batch_id: Option<String>,
    pub last_batch_digest: Option<String>,
    pub last_result: Option<HistoricalCommitResult>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoricalExclusion {
    GeneratedSummary,
    RuntimeBookkeeping,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum HistoricalDisposition {
    Examined,
    Excluded { reason: HistoricalExclusion },
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalEntryDisposition {
    pub ordinal: u64,
    pub disposition: HistoricalDisposition,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalObserverInput {
    pub descriptor: HistoricalImportDescriptor,
    pub expected_stage_revision: u64,
    pub start_ordinal: u64,
    pub end_ordinal: u64, // Exclusive.
    pub entries: Vec<HistoricalEntry>,
    pub limit: usize,
    pub max_bytes: usize,
}
/// A finite, immutable stage cut. Later Observer commits do not change this cut.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalRecordCut {
    pub observer_revision: u64,
    pub reflector_revision: u64,
    pub reflected_after: Option<HistoricalCoordinate>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalRecordHeader {
    pub id: String,
    pub kind: RecordKind,
    pub coordinate: HistoricalCoordinate,
    pub span: HistoricalSpan,
    pub payload_digest: String,
    pub encoded_bytes: usize,
    pub origin: HistoricalOrigin,
    /// Observer records only: examination by Reflector at the captured cut.
    pub reflected: bool,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalRecord {
    pub header: HistoricalRecordHeader,
    pub record: MemoryRecord,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalReflectorInput {
    pub descriptor: HistoricalImportDescriptor,
    pub expected_stage_revision: u64,
    pub after: Option<HistoricalCoordinate>,
    pub upper_observer_revision: u64,
    pub limit: usize,
    pub max_bytes: usize,
    pub observations: Vec<HistoricalRecord>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HistoricalRecordPage {
    pub descriptor: HistoricalImportDescriptor,
    pub cut: HistoricalRecordCut,
    /// Completion-derived E(cut.observer_revision), not durable record inventory.
    pub eligible_observer_revision: u64,
    pub kind: RecordKind,
    pub headers: Vec<HistoricalRecordHeader>,
    pub next: Option<HistoricalCoordinate>,
}
protected_debug!(
    HistoricalObserverInput,
    HistoricalRecord,
    HistoricalReflectorInput
);

fn name(stage: Stage) -> &'static str {
    match stage {
        Stage::Observer => "observer",
        Stage::Reflector => "reflector",
    }
}
fn kind_number(kind: RecordKind) -> i64 {
    match kind {
        RecordKind::Observation => 0,
        RecordKind::Reflection => 1,
    }
}
fn coordinate_valid(p: HistoricalCoordinate) -> bool {
    p.stage_revision > 0
        && p.stage_revision <= i64::MAX as u64
        && p.append_ordinal < MAX_APPEND_RECORDS
}
fn digest_valid(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn limits(limit: usize, bytes: usize) -> Result<()> {
    if limit == 0 || limit > MAX_APPEND_RECORDS || bytes == 0 || bytes > MAX_REFLECTOR_INPUT_BYTES {
        return Err(invalid(ValidationError::InvalidPageLimit));
    }
    Ok(())
}
fn bounded<T: Serialize + ?Sized>(value: &T, max: usize) -> Result<String> {
    let s = serde_json::to_string(value).map_err(|_| StoreError::Encoding)?;
    if s.len() > max {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    Ok(s)
}
pub(super) fn initialize(c: &Connection, key: &str, d: &HistoricalImportDescriptor) -> Result<()> {
    for (stage, cursor) in [
        (
            Stage::Observer,
            HistoricalCursor::Observer {
                next_ordinal: 0,
                fragment: None,
            },
        ),
        (
            Stage::Reflector,
            HistoricalCursor::Reflector { after: None },
        ),
    ] {
        if c.execute("INSERT INTO historical_progress(scope,import_id,stage,revision,cursor) VALUES (?1,?2,?3,0,?4)", params![key,d.import_id,name(stage),encode(&cursor)?])? != 1 {
            return Err(StoreError::InvalidStoredData);
        }
    }
    Ok(())
}
fn read_progress(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    stage: Stage,
) -> Result<HistoricalStageProgress> {
    read_progress_to(c, key, d, stage, false)
}
fn read_progress_to(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    stage: Stage,
    installed: bool,
) -> Result<HistoricalStageProgress> {
    if installed && stage != Stage::Observer {
        return Err(StoreError::ReadBindingMismatch);
    }
    let row: Option<(i64, Option<String>, Option<String>, Option<String>, Option<String>, bool)> = c.query_row(
        "SELECT revision, CASE WHEN typeof(cursor)='text' AND length(CAST(cursor AS BLOB))<=1024 THEN cursor END, CASE WHEN typeof(last_batch_id)='text' AND length(CAST(last_batch_id AS BLOB))<=1024 THEN last_batch_id END, CASE WHEN typeof(last_batch_digest)='text' AND length(CAST(last_batch_digest AS BLOB))=64 THEN last_batch_digest END, CASE WHEN typeof(last_result)='text' AND length(CAST(last_result AS BLOB))<=131072 THEN last_result END, last_batch_id IS NULL AND last_batch_digest IS NULL AND last_result IS NULL FROM historical_progress WHERE scope=?1 AND import_id=?2 AND stage=?3",
        params![key,d.import_id,name(stage)], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional()?;
    let (rev, cursor, id, digest, result, nulls) = row.ok_or(StoreError::InvalidStoredData)?;
    if rev < 0 {
        return Err(StoreError::InvalidStoredData);
    }
    let cursor: HistoricalCursor = decode(&cursor.ok_or(StoreError::InvalidStoredData)?)?;
    let result: Option<HistoricalCommitResult> = result.map(|v| decode(&v)).transpose()?;
    if rev == 0 {
        if !nulls {
            return Err(StoreError::InvalidStoredData);
        }
    } else {
        let saved = result.as_ref().ok_or(StoreError::InvalidStoredData)?;
        if !id.as_deref().is_some_and(valid_id)
            || !digest.as_deref().is_some_and(digest_valid)
            || saved.stage_revision != rev as u64
            || saved.cursor != cursor
            || saved.record_ids.len() > MAX_APPEND_RECORDS
            || saved.record_ids.iter().any(|id| !valid_id(id))
            || saved.record_ids.iter().collect::<HashSet<_>>().len() != saved.record_ids.len()
        {
            return Err(StoreError::InvalidStoredData);
        }
        if installed {
            installed::validate_outputs(c, key, d, rev as u64, &saved.record_ids)?;
        } else {
            let mut stmt = c.prepare("SELECT CASE WHEN typeof(id)='text' AND length(CAST(id AS BLOB))<=1024 THEN id END FROM historical_records WHERE scope=?1 AND import_id=?2 AND kind=?3 AND stage_revision=?4 ORDER BY append_ordinal LIMIT 65")?;
            let ids = stmt
                .query_map(
                    params![
                        key,
                        d.import_id,
                        if stage == Stage::Observer { 0 } else { 1 },
                        rev
                    ],
                    |r| r.get::<_, String>(0),
                )?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            if ids != saved.record_ids {
                return Err(StoreError::InvalidStoredData);
            }
        }
    }
    match (&cursor, stage) {
        (
            HistoricalCursor::Observer {
                next_ordinal,
                fragment,
            },
            Stage::Observer,
        ) => {
            fragment_stages::validate_continuity(
                c,
                key,
                d,
                rev as u64,
                *next_ordinal,
                fragment.as_ref(),
                installed,
            )?;
        }
        (HistoricalCursor::Reflector { after }, Stage::Reflector) => {
            if (rev == 0) != after.is_none() {
                return Err(StoreError::InvalidStoredData);
            }
            if let Some(p) = after {
                if !coordinate_valid(*p) {
                    return Err(StoreError::InvalidStoredData);
                }
            }
            // Examination revisions form a nonempty, ordered prefix per commit.
            // Aggregate scalar metadata, never hydrate the observation inventory.
            let (groups, min, max, bad): (i64, Option<i64>, Option<i64>, bool) = c.query_row(
                "SELECT count(DISTINCT first_reflector_revision),min(first_reflector_revision),max(first_reflector_revision),coalesce(max(first_reflector_revision IS NOT NULL AND (kind!=0 OR typeof(first_reflector_revision)!='integer' OR first_reflector_revision<=0 OR first_reflector_revision>?3)),0) FROM historical_records WHERE scope=?1 AND import_id=?2",
                params![key,d.import_id,rev], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
            let disorder: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM (SELECT coalesce(first_reflector_revision,9223372036854775807) AS examination,lag(coalesce(first_reflector_revision,9223372036854775807)) OVER (ORDER BY stage_revision,append_ordinal) AS previous FROM historical_records WHERE scope=?1 AND import_id=?2 AND kind=0) WHERE previous>examination)",
                params![key,d.import_id], |r| r.get(0))?;
            if bad
                || disorder
                || groups != rev
                || (rev > 0 && (min != Some(1) || max != Some(rev)))
                || examined_terminal(c, key, d, rev as u64)? != *after
            {
                return Err(StoreError::InvalidStoredData);
            }
        }
        _ => return Err(StoreError::InvalidStoredData),
    }
    Ok(HistoricalStageProgress {
        stage,
        revision: rev as u64,
        cursor,
        last_batch_id: id,
        last_batch_digest: digest,
        last_result: result,
    })
}
pub(super) fn read_progress_pair(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
) -> Result<(HistoricalStageProgress, HistoricalStageProgress)> {
    installed::require_pilot(c, key, d)?;
    let o = read_progress(c, key, d, Stage::Observer)?;
    let r = read_progress(c, key, d, Stage::Reflector)?;
    if let HistoricalCursor::Reflector { after: Some(p) } = r.cursor {
        if p.stage_revision > eligible_observer_revision(c, key, d, o.revision)? {
            return Err(StoreError::InvalidStoredData);
        }
    }
    let bad: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM historical_records WHERE scope=?1 AND import_id=?2 AND (stage_revision>CASE kind WHEN 0 THEN ?3 ELSE ?4 END OR end_ordinal>=?5))",params![key,d.import_id,o.revision as i64,r.revision as i64,d.expected_event_count as i64],|row|row.get(0))?;
    if bad {
        return Err(StoreError::InvalidStoredData);
    }
    Ok((o, r))
}
fn checked(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    scope: &ScopeIdentity,
) -> Result<(HistoricalStageProgress, HistoricalStageProgress)> {
    check_scope(c, scope, key)?;
    let status = required_status(c, key, d, scope)?;
    if !status.sealed {
        return Err(invalid(ValidationError::InvalidSource));
    }
    read_progress_pair(c, key, d)
}
pub(in crate::store) fn checked_observer(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    scope: &ScopeIdentity,
    expected: Option<&MemoryOwnerBinding>,
) -> Result<(HistoricalStageProgress, Option<BackfillImportBinding>)> {
    match expected {
        None => checked(c, key, d, scope).map(|(o, _)| (o, None)),
        Some(expected) => {
            check_scope(c, scope, key)?;
            let binding = installed::binding(c, key, d, expected)?;
            let o = read_progress_to(c, key, d, Stage::Observer, true)?;
            let future:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM historical_owner_outputs WHERE scope=?1 AND import_id=?2 AND (observer_revision>?3 OR end_ordinal>=?4 OR window!=?5))",params![key,d.import_id,o.revision as i64,d.expected_event_count as i64,expected.active_window.get() as i64],|r|r.get(0))?;
            if future {
                return Err(StoreError::InvalidStoredData);
            }
            installed::validate_exclusions(c, key, d, binding.boundary.setup.lookback_cutoff_ms)?;
            Ok((o, Some(binding)))
        }
    }
}
fn cut(o: &HistoricalStageProgress, r: &HistoricalStageProgress) -> HistoricalRecordCut {
    let HistoricalCursor::Reflector { after } = r.cursor else {
        unreachable!()
    };
    HistoricalRecordCut {
        observer_revision: o.revision,
        reflector_revision: r.revision,
        reflected_after: after,
    }
}
fn examined_terminal(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    revision: u64,
) -> Result<Option<HistoricalCoordinate>> {
    let row: Option<(i64, i64)> = c.query_row(
        "SELECT stage_revision,append_ordinal FROM historical_records WHERE scope=?1 AND import_id=?2 AND kind=0 AND first_reflector_revision<=?3 ORDER BY stage_revision DESC,append_ordinal DESC LIMIT 1",
        params![key,d.import_id,revision as i64], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    row.map(|(rev, ordinal)| {
        let p = HistoricalCoordinate {
            stage_revision: rev as u64,
            append_ordinal: ordinal as usize,
        };
        if rev <= 0 || ordinal < 0 || !coordinate_valid(p) {
            return Err(StoreError::InvalidStoredData);
        }
        Ok(p)
    })
    .transpose()
}
fn validate_cut(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    cut: &HistoricalRecordCut,
    o: &HistoricalStageProgress,
    r: &HistoricalStageProgress,
) -> Result<()> {
    if cut.observer_revision > o.revision
        || cut.reflector_revision > r.revision
        || (cut.reflector_revision == 0) != cut.reflected_after.is_none()
    {
        return Err(StoreError::ReadBindingMismatch);
    }
    if examined_terminal(c, key, d, cut.reflector_revision)? != cut.reflected_after {
        return Err(StoreError::ReadBindingMismatch);
    }
    if let Some(p) = cut.reflected_after {
        if !coordinate_valid(p)
            || p.stage_revision > eligible_observer_revision(c, key, d, cut.observer_revision)?
        {
            return Err(StoreError::ReadBindingMismatch);
        }
        let present: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM historical_records WHERE scope=?1 AND import_id=?2 AND kind=0 AND stage_revision=?3 AND append_ordinal=?4)",params![key,d.import_id,p.stage_revision as i64,p.append_ordinal as i64],|r|r.get(0))?;
        if !present {
            return Err(StoreError::InvalidStoredData);
        }
    }
    Ok(())
}
fn observer_input(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    o: &HistoricalStageProgress,
    limit: usize,
    max_bytes: usize,
) -> Result<Option<HistoricalObserverInput>> {
    let HistoricalCursor::Observer {
        next_ordinal,
        ref fragment,
    } = o.cursor
    else {
        return Err(StoreError::InvalidStoredData);
    };
    if fragment.is_some() {
        return Err(StoreError::InvalidCursor);
    }
    let page = sealed_page(c, key, d, &d.scope, next_ordinal, limit, max_bytes)?;
    if page.entries.is_empty() {
        return Ok(None);
    }
    let input = HistoricalObserverInput {
        descriptor: d.clone(),
        expected_stage_revision: o.revision,
        start_ordinal: next_ordinal,
        end_ordinal: page.next_ordinal,
        entries: page.entries,
        limit,
        max_bytes,
    };
    // Exact prepared encoding, including escaped raw input, is bounded too.
    bounded(&input, MAX_STAGE_INPUT_BYTES)?;
    Ok(Some(input))
}
// Headers intentionally do not select payload, sources, parent lists, or classification.
const HEADER_SELECT: &str = "SELECT CASE WHEN typeof(id)='text' AND length(CAST(id AS BLOB))<=1024 THEN id END,kind,stage_revision,append_ordinal,start_ordinal,end_ordinal,CASE WHEN typeof(payload_digest)='text' AND length(CAST(payload_digest AS BLOB))<=128 THEN payload_digest END,length(CAST(payload AS BLOB)),typeof(payload)='text',first_reflector_revision FROM historical_records";
fn header_row(
    row: &rusqlite::Row<'_>,
    d: &HistoricalImportDescriptor,
    cut: &HistoricalRecordCut,
) -> Result<HistoricalRecordHeader> {
    let id: String = row
        .get::<_, Option<String>>(0)?
        .ok_or(StoreError::InvalidStoredData)?;
    let kind: i64 = row.get(1)?;
    let rev: i64 = row.get(2)?;
    let ordinal: i64 = row.get(3)?;
    let start: i64 = row.get(4)?;
    let end: i64 = row.get(5)?;
    let digest: String = row
        .get::<_, Option<String>>(6)?
        .ok_or(StoreError::InvalidStoredData)?;
    let bytes: i64 = row.get(7)?;
    let text: bool = row.get(8)?;
    let first_reflector_revision: Option<i64> = row.get(9)?;
    let upper = if kind == 0 {
        cut.observer_revision
    } else {
        cut.reflector_revision
    };
    if !valid_id(&id)
        || ![0, 1].contains(&kind)
        || rev <= 0
        || rev as u64 > upper
        || ordinal < 0
        || ordinal >= 64
        || start < 0
        || end < start
        || end as u64 >= d.expected_event_count
        || !exact_read::valid_record_payload_digest(&digest)
        || !text
        || bytes <= 0
        || bytes > MAX_APPEND_ENCODED_BYTES as i64
        || first_reflector_revision.is_some_and(|r| kind != 0 || r <= 0)
    {
        return Err(StoreError::InvalidStoredData);
    }
    let coordinate = HistoricalCoordinate {
        stage_revision: rev as u64,
        append_ordinal: ordinal as usize,
    };
    Ok(HistoricalRecordHeader {
        id,
        kind: if kind == 0 {
            RecordKind::Observation
        } else {
            RecordKind::Reflection
        },
        coordinate,
        span: HistoricalSpan {
            start_ordinal: start as u64,
            end_ordinal: end as u64,
        },
        payload_digest: digest,
        encoded_bytes: bytes as usize,
        origin: ORIGIN,
        reflected: kind == 0
            && first_reflector_revision.is_some_and(|r| r as u64 <= cut.reflector_revision),
    })
}
fn headers(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    cut: &HistoricalRecordCut,
    kind: RecordKind,
    after: Option<HistoricalCoordinate>,
    limit: usize,
) -> Result<Vec<HistoricalRecordHeader>> {
    if after.is_some_and(|p| !coordinate_valid(p)) {
        return Err(StoreError::InvalidCursor);
    }
    let upper = if kind == RecordKind::Observation {
        cut.observer_revision
    } else {
        cut.reflector_revision
    };
    let (rev, ord) = after
        .map(|p| (p.stage_revision as i64, p.append_ordinal as i64))
        .unwrap_or((0, -1));
    let mut stmt=c.prepare(&format!("{HEADER_SELECT} WHERE scope=?1 AND import_id=?2 AND kind=?3 AND stage_revision<=?4 AND (stage_revision>?5 OR (stage_revision=?5 AND append_ordinal>?6)) ORDER BY stage_revision,append_ordinal LIMIT ?7"))?;
    let mut rows = stmt.query(params![
        key,
        d.import_id,
        kind_number(kind),
        upper as i64,
        rev,
        ord,
        limit as i64
    ])?;
    let mut out = Vec::new();
    while let Some(row) = rows.next()? {
        out.push(header_row(row, d, cut)?);
    }
    Ok(out)
}
fn exact_header(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    cut: &HistoricalRecordCut,
    id: &str,
) -> Result<HistoricalRecordHeader> {
    if !valid_id(id) {
        return Err(invalid(ValidationError::InvalidId));
    }
    let mut stmt = c.prepare(&format!(
        "{HEADER_SELECT} WHERE scope=?1 AND import_id=?2 AND id=?3"
    ))?;
    let mut rows = stmt.query(params![key, d.import_id, id])?;
    header_row(rows.next()?.ok_or(StoreError::ReadBindingMismatch)?, d, cut)
}
fn union(spans: &[HistoricalSpan]) -> Result<HistoricalSpan> {
    Ok(HistoricalSpan {
        start_ordinal: spans
            .iter()
            .map(|s| s.start_ordinal)
            .min()
            .ok_or_else(|| invalid(ValidationError::InvalidParentCount))?,
        end_ordinal: spans
            .iter()
            .map(|s| s.end_ordinal)
            .max()
            .ok_or_else(|| invalid(ValidationError::InvalidParentCount))?,
    })
}
// Citation checks have source-reference authority only, never original-body access.
fn citation_ordinal(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    observer_revision: u64,
    source: &SourceReference,
) -> Result<u64> {
    if source.entry_id.starts_with("historical-fragment:") {
        return fragment_stages::citation_ordinal(c, key, d, observer_revision, source);
    }
    let row: Option<(i64, Option<String>, Option<String>, Option<String>, Option<String>)> = c.query_row(
        "SELECT e.ordinal, CASE WHEN typeof(e.native_metadata)='text' AND length(CAST(e.native_metadata AS BLOB))<=16384 THEN e.native_metadata END, CASE WHEN typeof(e.native_entry_id)='text' AND length(CAST(e.native_entry_id AS BLOB))<=1024 THEN e.native_entry_id END, CASE WHEN typeof(e.event_digest)='text' AND length(CAST(e.event_digest AS BLOB))=64 THEN e.event_digest END, CASE WHEN typeof(e.source_id)='text' AND length(CAST(e.source_id AS BLOB))=75 THEN e.source_id END FROM historical_entries e JOIN historical_dispositions a ON a.scope=e.scope AND a.import_id=e.import_id AND a.ordinal=e.ordinal WHERE e.scope=?1 AND e.import_id=?2 AND e.source_id=?3 AND a.disposition='examined' AND a.observer_revision=?4",
        params![key,d.import_id,source.entry_id,observer_revision as i64],
        |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)),
    ).optional()?;
    let (ordinal, native, native_id, digest, source_id) =
        row.ok_or(StoreError::InvalidStoredData)?;
    let native: HistoricalNativeMetadata = decode(&native.ok_or(StoreError::InvalidStoredData)?)?;
    validate_native(&native).map_err(|_| StoreError::InvalidStoredData)?;
    let digest = digest.ok_or(StoreError::InvalidStoredData)?;
    if ordinal < 0
        || ordinal as u64 >= d.expected_event_count
        || native_id.as_deref() != Some(&native.entry_id)
        || !digest_valid(&digest)
    {
        return Err(StoreError::InvalidStoredData);
    }
    let expected = source_reference_from_digest(d, ordinal as u64, digest, &native)?;
    if source_id.as_deref() != Some(&expected.entry_id) || expected != *source {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(ordinal as u64)
}
fn body(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    cut: &HistoricalRecordCut,
    h: &HistoricalRecordHeader,
) -> Result<HistoricalRecord> {
    if exact_header(c, key, d, cut, &h.id)? != *h {
        return Err(StoreError::ReadBindingMismatch);
    }
    let payload:Option<String>=c.query_row("SELECT CASE WHEN typeof(payload)='text' AND length(CAST(payload AS BLOB))<=524288 THEN payload END FROM historical_records WHERE scope=?1 AND import_id=?2 AND id=?3",params![key,d.import_id,h.id],|r|r.get(0))?;
    let payload = payload.ok_or(StoreError::InvalidStoredData)?;
    if payload.len() != h.encoded_bytes || record_payload_digest(&payload) != h.payload_digest {
        return Err(StoreError::InvalidStoredData);
    }
    let record: MemoryRecord = decode(&payload)?;
    validate_record(&record).map_err(|_| StoreError::InvalidStoredData)?;
    if record.id != h.id || record.kind() != h.kind || record.text.len() > MAX_APPEND_TEXT_BYTES {
        return Err(StoreError::InvalidStoredData);
    }
    let mut spans = Vec::new();
    match &record.derivation {
        Derivation::Observation { sources } => {
            for source in sources {
                let ordinal = citation_ordinal(c, key, d, h.coordinate.stage_revision, source)?;
                spans.push(HistoricalSpan {
                    start_ordinal: ordinal,
                    end_ordinal: ordinal,
                });
            }
        }
        Derivation::Reflection { observation_ids } => {
            for id in observation_ids {
                let parent = exact_header(c, key, d, cut, id)?;
                if parent.kind != RecordKind::Observation {
                    return Err(StoreError::InvalidStoredData);
                }
                spans.push(parent.span);
            }
        }
        _ => return Err(StoreError::InvalidStoredData),
    }
    if union(&spans)? != h.span {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(HistoricalRecord {
        header: h.clone(),
        record,
    })
}
fn reflector_input(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    r: &HistoricalStageProgress,
    upper: u64,
    limit: usize,
    max_bytes: usize,
) -> Result<Option<HistoricalReflectorInput>> {
    limits(limit, max_bytes)?;
    let HistoricalCursor::Reflector { after } = r.cursor else {
        return Err(StoreError::InvalidStoredData);
    };
    let cut = HistoricalRecordCut {
        observer_revision: upper,
        reflector_revision: r.revision,
        reflected_after: after,
    };
    let mut input = HistoricalReflectorInput {
        descriptor: d.clone(),
        expected_stage_revision: r.revision,
        after,
        upper_observer_revision: upper,
        limit,
        max_bytes,
        observations: Vec::new(),
    };
    let eligible_cut = HistoricalRecordCut {
        observer_revision: eligible_observer_revision(c, key, d, upper)?,
        ..cut.clone()
    };
    if after.is_some_and(|p| p.stage_revision > eligible_cut.observer_revision) {
        return Err(StoreError::InvalidCursor);
    }
    for h in headers(
        c,
        key,
        d,
        &eligible_cut,
        RecordKind::Observation,
        after,
        limit,
    )? {
        let value = body(c, key, d, &cut, &h)?;
        input.observations.push(value);
        if encode(&input)?.len() > max_bytes {
            input.observations.pop();
            if input.observations.is_empty() {
                return Err(invalid(ValidationError::RequestTooLarge));
            }
            break;
        }
    }
    if input.observations.is_empty() {
        Ok(None)
    } else {
        Ok(Some(input))
    }
}
fn validate_batch(id: &str, records: &[MemoryRecord]) -> Result<Vec<String>> {
    if !valid_id(id) {
        return Err(invalid(ValidationError::InvalidId));
    }
    if records.len() > MAX_APPEND_RECORDS {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    let mut payloads = Vec::new();
    let mut bytes = 0;
    let mut text = 0;
    let mut ids = HashSet::new();
    for r in records {
        validate_record(r)?;
        if !ids.insert(&r.id) {
            return Err(invalid(ValidationError::DuplicateRecord));
        }
        let p = bounded(r, MAX_APPEND_ENCODED_BYTES)?;
        bytes += p.len();
        text += r.text.len();
        if bytes > MAX_APPEND_ENCODED_BYTES || text > MAX_APPEND_TEXT_BYTES {
            return Err(invalid(ValidationError::RequestTooLarge));
        }
        payloads.push(p);
    }
    Ok(payloads)
}
fn reconcile(
    p: &HistoricalStageProgress,
    batch: &str,
    digest: &str,
    expected: u64,
) -> Result<Option<HistoricalCommitResult>> {
    if p.last_batch_id.as_deref() == Some(batch) {
        if p.last_batch_digest.as_deref() != Some(digest) {
            return Err(invalid(ValidationError::AdmissionConflict));
        }
        return p
            .last_result
            .clone()
            .map(Some)
            .ok_or(StoreError::InvalidStoredData);
    }
    if p.revision != expected {
        return Err(StoreError::StaleRevision {
            expected,
            actual: p.revision,
        });
    }
    Ok(None)
}
fn save_records(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    p: &HistoricalStageProgress,
    records: &[MemoryRecord],
    payloads: &[String],
    spans: &[HistoricalSpan],
) -> Result<()> {
    let rev = next_revision(p.revision)?;
    for (ordinal, ((r, payload), span)) in records.iter().zip(payloads).zip(spans).enumerate() {
        let exists:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM historical_records WHERE scope=?1 AND import_id=?2 AND id=?3)",params![key,d.import_id,r.id],|r|r.get(0))?;
        if exists {
            return Err(invalid(ValidationError::DuplicateRecord));
        }
        if c.execute("INSERT INTO historical_records(scope,import_id,id,kind,stage_revision,append_ordinal,start_ordinal,end_ordinal,payload,payload_digest) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",params![key,d.import_id,r.id,kind_number(r.kind()),rev as i64,ordinal as i64,span.start_ordinal as i64,span.end_ordinal as i64,payload,record_payload_digest(payload)])?!=1 {return Err(StoreError::InvalidStoredData);}
    }
    Ok(())
}
fn save(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    p: &HistoricalStageProgress,
    batch: &str,
    digest: &str,
    cursor: HistoricalCursor,
    records: &[MemoryRecord],
) -> Result<HistoricalCommitResult> {
    let result = HistoricalCommitResult {
        stage_revision: next_revision(p.revision)?,
        cursor: cursor.clone(),
        record_ids: records.iter().map(|r| r.id.clone()).collect(),
    };
    let payload = bounded(&result, 131072)?;
    if c.execute("UPDATE historical_progress SET revision=?1,cursor=?2,last_batch_id=?3,last_batch_digest=?4,last_result=?5 WHERE scope=?6 AND import_id=?7 AND stage=?8 AND revision=?9",params![result.stage_revision as i64,encode(&cursor)?,batch,digest,payload,key,d.import_id,name(p.stage),p.revision as i64])?!=1 {return Err(StoreError::InvalidStoredData);}
    Ok(result)
}
impl MemoryStore {
    pub fn read_historical_stage_progress(
        &self,
        d: &HistoricalImportDescriptor,
        stage: Stage,
    ) -> Result<HistoricalStageProgress> {
        self.require_managed()?;
        validate_descriptor(d, &self.scope)?;
        let tx = self.connection.unchecked_transaction()?;
        check_scope(&tx, &self.scope, &self.scope_key)?;
        required_status(&tx, &self.scope_key, d, &self.scope)?;
        let (o, r) = read_progress_pair(&tx, &self.scope_key, d)?;
        tx.commit()?;
        Ok(if stage == Stage::Observer { o } else { r })
    }
    pub fn prepare_historical_observer(
        &self,
        d: &HistoricalImportDescriptor,
        limit: usize,
        max_bytes: usize,
    ) -> Result<Option<HistoricalObserverInput>> {
        self.require_managed()?;
        validate_descriptor(d, &self.scope)?;
        page_limits(limit, max_bytes)?;
        let tx = self.connection.unchecked_transaction()?;
        let (o, _) = checked(&tx, &self.scope_key, d, &self.scope)?;
        let input = observer_input(&tx, &self.scope_key, d, &o, limit, max_bytes)?;
        tx.commit()?;
        Ok(input)
    }
    pub fn commit_historical_observer(
        &mut self,
        batch: &str,
        input: &HistoricalObserverInput,
        dispositions: &[HistoricalEntryDisposition],
        records: &[MemoryRecord],
    ) -> Result<HistoricalCommitResult> {
        let mapped = dispositions
            .iter()
            .map(|a| {
                (
                    a.ordinal,
                    match a.disposition {
                        HistoricalDisposition::Examined => "examined",
                        HistoricalDisposition::Excluded {
                            reason: HistoricalExclusion::GeneratedSummary,
                        } => "generated_summary",
                        HistoricalDisposition::Excluded {
                            reason: HistoricalExclusion::RuntimeBookkeeping,
                        } => "runtime_bookkeeping",
                    },
                )
            })
            .collect::<Vec<_>>();
        self.commit_historical_observer_to(
            None,
            batch,
            input,
            &mapped,
            &encode(&dispositions)?,
            records,
        )
    }
    fn commit_historical_observer_to(
        &mut self,
        expected: Option<&MemoryOwnerBinding>,
        batch: &str,
        input: &HistoricalObserverInput,
        dispositions: &[(u64, &str)],
        encoded_dispositions: &str,
        records: &[MemoryRecord],
    ) -> Result<HistoricalCommitResult> {
        self.require_managed()?;
        validate_descriptor(&input.descriptor, &self.scope)?;
        page_limits(input.limit, input.max_bytes)?;
        if input.entries.len() > MAX_HISTORICAL_PAGE_ENTRIES
            || dispositions.len() != input.entries.len()
        {
            return Err(invalid(ValidationError::InvalidSource));
        }
        bounded(input, MAX_STAGE_INPUT_BYTES)?;
        let payloads = validate_batch(batch, records)?;
        let digest = progress::hash_fields(
            b"om-historical-stage-batch-v1",
            &[
                b"observer",
                encode(input)?.as_bytes(),
                encoded_dispositions.as_bytes(),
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
        if observer_input(
            &tx,
            &self.scope_key,
            &input.descriptor,
            &o,
            input.limit,
            input.max_bytes,
        )?
        .as_ref()
            != Some(input)
        {
            return Err(StoreError::InvalidCursor);
        }
        for (e, a) in input.entries.iter().zip(dispositions) {
            if e.ordinal != a.0
                || (a.1 == "before_lookback"
                    && !destination.as_ref().is_some_and(|b| {
                        installed::before_lookback(
                            &e.native.timestamp,
                            b.boundary.setup.lookback_cutoff_ms,
                        )
                    }))
            {
                return Err(invalid(ValidationError::InvalidSource));
            }
        }
        let mut spans = Vec::new();
        let mut lineage = Vec::new();
        for r in records {
            let Derivation::Observation { sources } = &r.derivation else {
                return Err(invalid(ValidationError::WrongParentKind));
            };
            let mut cited = Vec::new();
            let mut typed = Vec::new();
            for source in sources {
                let (e, _) = input
                    .entries
                    .iter()
                    .zip(dispositions)
                    .find(|(e, a)| e.source == *source && a.1 == "examined")
                    .ok_or_else(|| invalid(ValidationError::InvalidSource))?;
                cited.push(HistoricalSpan {
                    start_ordinal: e.ordinal,
                    end_ordinal: e.ordinal,
                });
                typed.push(installed::reference(
                    &input.descriptor,
                    source,
                    e.ordinal,
                    None,
                ));
            }
            spans.push(union(&cited)?);
            lineage.push(typed);
        }
        for &(ordinal, value) in dispositions {
            if tx.execute("INSERT INTO historical_dispositions(scope,import_id,ordinal,observer_revision,disposition) VALUES (?1,?2,?3,?4,?5)",params![self.scope_key,input.descriptor.import_id,ordinal as i64,next_revision(o.revision)? as i64,value])?!=1 {return Err(StoreError::InvalidStoredData);}
        }
        if let Some(binding) = destination {
            installed::publish(
                &tx,
                &self.scope_key,
                &input.descriptor,
                &binding,
                next_revision(o.revision)?,
                records,
                &spans,
                &lineage,
                None,
            )?;
        } else {
            save_records(
                &tx,
                &self.scope_key,
                &input.descriptor,
                &o,
                records,
                &payloads,
                &spans,
            )?;
        }
        let result = save(
            &tx,
            &self.scope_key,
            &input.descriptor,
            &o,
            batch,
            &digest,
            HistoricalCursor::Observer {
                next_ordinal: input.end_ordinal,
                fragment: None,
            },
            records,
        )?;
        tx.commit()?;
        Ok(result)
    }
    pub fn prepare_historical_reflector(
        &self,
        d: &HistoricalImportDescriptor,
        limit: usize,
        max_bytes: usize,
    ) -> Result<Option<HistoricalReflectorInput>> {
        self.require_managed()?;
        validate_descriptor(d, &self.scope)?;
        limits(limit, max_bytes)?;
        let tx = self.connection.unchecked_transaction()?;
        let (o, r) = checked(&tx, &self.scope_key, d, &self.scope)?;
        let input = reflector_input(&tx, &self.scope_key, d, &r, o.revision, limit, max_bytes)?;
        tx.commit()?;
        Ok(input)
    }
    pub fn commit_historical_reflector(
        &mut self,
        batch: &str,
        input: &HistoricalReflectorInput,
        records: &[MemoryRecord],
    ) -> Result<HistoricalCommitResult> {
        self.require_managed()?;
        validate_descriptor(&input.descriptor, &self.scope)?;
        limits(input.limit, input.max_bytes)?;
        if input.observations.is_empty() || input.observations.len() > input.limit {
            return Err(StoreError::InvalidCursor);
        }
        bounded(input, input.max_bytes)?;
        let payloads = validate_batch(batch, records)?;
        let digest = progress::hash_fields(
            b"om-historical-stage-batch-v1",
            &[
                b"reflector",
                encode(input)?.as_bytes(),
                encode(&records)?.as_bytes(),
            ],
        );
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (o, r) = checked(&tx, &self.scope_key, &input.descriptor, &self.scope)?;
        if let Some(saved) = reconcile(&r, batch, &digest, input.expected_stage_revision)? {
            tx.commit()?;
            return Ok(saved);
        }
        if input.upper_observer_revision > o.revision
            || reflector_input(
                &tx,
                &self.scope_key,
                &input.descriptor,
                &r,
                input.upper_observer_revision,
                input.limit,
                input.max_bytes,
            )?
            .as_ref()
                != Some(input)
        {
            return Err(StoreError::InvalidCursor);
        }
        let mut spans = Vec::new();
        for record in records {
            let Derivation::Reflection { observation_ids } = &record.derivation else {
                return Err(invalid(ValidationError::WrongParentKind));
            };
            let mut cited = Vec::new();
            for id in observation_ids {
                let parent = input
                    .observations
                    .iter()
                    .find(|p| p.record.id == *id)
                    .ok_or_else(|| invalid(ValidationError::MissingParent))?;
                cited.push(parent.header.span);
            }
            spans.push(union(&cited)?);
        }
        save_records(
            &tx,
            &self.scope_key,
            &input.descriptor,
            &r,
            records,
            &payloads,
            &spans,
        )?;
        let revision = next_revision(r.revision)?;
        for observation in &input.observations {
            let h = &observation.header;
            if tx.execute(
                "UPDATE historical_records SET first_reflector_revision=?1 WHERE scope=?2 AND import_id=?3 AND kind=0 AND id=?4 AND stage_revision=?5 AND append_ordinal=?6 AND first_reflector_revision IS NULL",
                params![revision as i64,self.scope_key,input.descriptor.import_id,h.id,h.coordinate.stage_revision as i64,h.coordinate.append_ordinal as i64],
            )? != 1 {
                return Err(StoreError::InvalidStoredData);
            }
        }
        let result = save(
            &tx,
            &self.scope_key,
            &input.descriptor,
            &r,
            batch,
            &digest,
            HistoricalCursor::Reflector {
                after: Some(
                    input
                        .observations
                        .last()
                        .ok_or(StoreError::InvalidCursor)?
                        .header
                        .coordinate,
                ),
            },
            records,
        )?;
        tx.commit()?;
        Ok(result)
    }
    /// Metadata-only finite page, including its immutable stage cut.
    pub fn read_historical_record_headers(
        &self,
        d: &HistoricalImportDescriptor,
        kind: RecordKind,
        supplied_cut: Option<&HistoricalRecordCut>,
        after: Option<HistoricalCoordinate>,
        limit: usize,
    ) -> Result<HistoricalRecordPage> {
        self.require_managed()?;
        validate_descriptor(d, &self.scope)?;
        limits(limit, MAX_REFLECTOR_INPUT_BYTES)?;
        let tx = self.connection.unchecked_transaction()?;
        let (o, r) = checked(&tx, &self.scope_key, d, &self.scope)?;
        if after.is_some() && supplied_cut.is_none() {
            return Err(StoreError::InvalidCursor);
        }
        let cut = supplied_cut.cloned().unwrap_or_else(|| cut(&o, &r));
        validate_cut(&tx, &self.scope_key, d, &cut, &o, &r)?;
        if let Some(p) = after {
            let upper = if kind == RecordKind::Observation {
                cut.observer_revision
            } else {
                cut.reflector_revision
            };
            if !coordinate_valid(p) || p.stage_revision > upper {
                return Err(StoreError::InvalidCursor);
            }
            let present: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM historical_records WHERE scope=?1 AND import_id=?2 AND kind=?3 AND stage_revision=?4 AND append_ordinal=?5)",
                params![self.scope_key,d.import_id,kind_number(kind),p.stage_revision as i64,p.append_ordinal as i64], |r| r.get(0))?;
            if !present {
                return Err(StoreError::InvalidCursor);
            }
        }
        let headers = headers(&tx, &self.scope_key, d, &cut, kind, after, limit)?;
        let next = headers.last().map(|h| h.coordinate);
        let eligible_observer_revision =
            eligible_observer_revision(&tx, &self.scope_key, d, cut.observer_revision)?;
        tx.commit()?;
        Ok(HistoricalRecordPage {
            descriptor: d.clone(),
            cut,
            eligible_observer_revision,
            kind,
            headers,
            next,
        })
    }
    /// Protected payload. Requires the exact metadata header at the supplied cut.
    pub fn read_historical_record_body(
        &self,
        d: &HistoricalImportDescriptor,
        cut: &HistoricalRecordCut,
        header: &HistoricalRecordHeader,
    ) -> Result<HistoricalRecord> {
        self.require_managed()?;
        validate_descriptor(d, &self.scope)?;
        let tx = self.connection.unchecked_transaction()?;
        let (o, r) = checked(&tx, &self.scope_key, d, &self.scope)?;
        validate_cut(&tx, &self.scope_key, d, cut, &o, &r)?;
        let value = body(&tx, &self.scope_key, d, cut, header)?;
        tx.commit()?;
        Ok(value)
    }
    /// Explicit accounting only, not an inference that excluded input was examined.
    pub fn read_historical_dispositions(
        &self,
        d: &HistoricalImportDescriptor,
        start: u64,
        limit: usize,
    ) -> Result<Vec<HistoricalEntryDisposition>> {
        self.require_managed()?;
        validate_descriptor(d, &self.scope)?;
        page_limits(limit, MAX_HISTORICAL_PAGE_BYTES)?;
        let tx = self.connection.unchecked_transaction()?;
        let (o, _) = checked(&tx, &self.scope_key, d, &self.scope)?;
        let HistoricalCursor::Observer { next_ordinal, .. } = o.cursor else {
            unreachable!()
        };
        if start > next_ordinal {
            return Err(StoreError::InvalidCursor);
        }
        let mut out = Vec::new();
        {
            let mut stmt=tx.prepare("SELECT ordinal,CASE WHEN typeof(disposition)='text' AND length(CAST(disposition AS BLOB))<=32 THEN disposition END FROM historical_dispositions WHERE scope=?1 AND import_id=?2 AND ordinal>=?3 ORDER BY ordinal LIMIT ?4")?;
            let mut rows = stmt.query(params![
                self.scope_key,
                d.import_id,
                start as i64,
                limit as i64
            ])?;
            while let Some(row) = rows.next()? {
                let ordinal: i64 = row.get(0)?;
                let value: String = row.get(1)?;
                let disposition = match value.as_str() {
                    "examined" => HistoricalDisposition::Examined,
                    "generated_summary" => HistoricalDisposition::Excluded {
                        reason: HistoricalExclusion::GeneratedSummary,
                    },
                    "runtime_bookkeeping" => HistoricalDisposition::Excluded {
                        reason: HistoricalExclusion::RuntimeBookkeeping,
                    },
                    _ => return Err(StoreError::InvalidStoredData),
                };
                out.push(HistoricalEntryDisposition {
                    ordinal: ordinal as u64,
                    disposition,
                });
            }
        }
        tx.commit()?;
        Ok(out)
    }
}
