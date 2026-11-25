//! One managed owner's common graph. Read bindings are not policy authority.
//! Publication is a transaction primitive only, not a stage or bridge capability.
use super::*;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::HashMap;

pub const MAX_OWNER_LINEAGE_BYTES: usize = 512 * 1024;
pub const MAX_OWNER_HEADER_BYTES: usize = 1024 * 1024;
pub const MAX_OWNER_BODY_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_OWNER_PAGE_BYTES: usize = 2 * 1024 * 1024;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum OwnerRecordEdge {
    Terminal {
        reference: TerminalSourceReference,
    },
    Memory {
        id: String,
        record_kind: RecordKind,
        created_revision: u64,
        append_ordinal: usize,
    },
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnerRecordHeader {
    pub owner: MemoryOwnerIdentity,
    pub birth_window: MemoryWindowId,
    /// Actual local graph creation time, not source/event time.
    pub created_at_ms: i64,
    pub id: String,
    pub kind: RecordKind,
    pub created_revision: u64,
    pub append_ordinal: usize,
    pub admitted_classification: Classification,
    pub payload_digest: String,
    pub lineage: Vec<OwnerRecordEdge>,
    pub integrity_digest: String,
}
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct OwnerRecordLookup {
    pub upper_revision: u64,
    pub header: Option<OwnerRecordHeader>,
}
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct BoundOwnerRecord {
    pub header: OwnerRecordHeader,
    pub record: MemoryRecord,
}
/// Private, handle-bound continuation under a fixed owner cut. No progress claim.
#[derive(Clone)]
pub struct OwnerRecordCursor {
    handle: Arc<()>,
    owner: MemoryOwnerIdentity,
    upper: u64,
    revision: u64,
    ordinal: usize,
    id: String,
}
pub struct OwnerRecordPage {
    pub upper_revision: u64,
    pub headers: Vec<OwnerRecordHeader>,
    pub next_cursor: Option<OwnerRecordCursor>,
}
macro_rules! protected_debug { ($($t:ty),+) => { $(impl fmt::Debug for $t {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(concat!(stringify!($t), "(<protected>)"))
    }
})+ }; }
protected_debug!(
    OwnerRecordEdge,
    OwnerRecordHeader,
    OwnerRecordLookup,
    BoundOwnerRecord,
    OwnerRecordCursor,
    OwnerRecordPage
);

mod active;
pub use active::*;
pub(in crate::store) use active::{
    bind_position, inherit_positions, membership as owner_membership,
    positioned as positioned_owner, snapshot as owner_snapshot,
};
pub(crate) use active::{owner_snapshot_digest, validate_position as validate_owner_position};

fn namespace(locator: &str) -> String {
    format!("owner:{locator}")
}
pub(super) fn context(
    c: &Connection,
    scope: &ScopeIdentity,
    source_key: &str,
    expected: &MemoryOwnerIdentity,
) -> Result<(MemoryOwnerBinding, String, String, u64)> {
    expected.validate()?;
    let binding = owner::read_binding(c, scope, source_key)?;
    if binding.owner != *expected {
        return Err(StoreError::ReadBindingMismatch);
    }
    let locator = NativeSessionLocator::from_scope(scope).key()?;
    let key = namespace(&locator);
    let valid: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM record_namespaces WHERE identity=?1 AND kind=1 AND source_scope IS NULL AND owner_locator=?2)", params![key, locator], |r| r.get(0))?;
    if !valid {
        return Err(StoreError::InvalidStoredData);
    }
    let rev: i64 = c.query_row(
        "SELECT graph_revision FROM memory_owners WHERE locator=?1",
        [&locator],
        |r| r.get(0),
    )?;
    let rev = u64::try_from(rev).map_err(|_| StoreError::InvalidStoredData)?;
    crate::record_page::validate_coordinates(c, &key, rev)?;
    Ok((binding, locator, key, rev))
}
fn bound(bytes: usize, ceiling: usize) -> Result<()> {
    if bytes == 0 || bytes > ceiling {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    Ok(())
}
pub(crate) fn owner_record_integrity_digest(header: &OwnerRecordHeader) -> Result<String> {
    digest(header)
}
fn digest(header: &OwnerRecordHeader) -> Result<String> {
    // Distinct domain, leaving every existing payload digest domain unchanged.
    let mut unsigned = header.clone();
    unsigned.integrity_digest.clear();
    encoded_size(&unsigned, MAX_OWNER_HEADER_BYTES)?;
    let mut hash = Sha256::new();
    hash.update(b"om-owner-record-integrity-v1\0");
    hash.update(encode(&unsigned)?.as_bytes());
    Ok(format!("{:x}", hash.finalize()))
}

/// Private namespace context, never accepted as public authority.
pub(super) struct OwnerBatch<'a> {
    owner: &'a MemoryOwnerIdentity,
    pub locator: String,
    pub window: MemoryWindowId,
    pub created_at_ms: i64,
    pub lineage: HashMap<&'a str, &'a [TerminalSourceReference]>,
    edges: HashMap<&'a str, Vec<OwnerRecordEdge>>,
}
pub(super) fn integrity_for(
    next: u64,
    ordinal: usize,
    record: &MemoryRecord,
    batch: &OwnerBatch<'_>,
) -> Result<String> {
    digest(&OwnerRecordHeader {
        owner: batch.owner.clone(),
        birth_window: batch.window,
        created_at_ms: batch.created_at_ms,
        id: record.id.clone(),
        kind: record.kind(),
        created_revision: next,
        append_ordinal: ordinal,
        admitted_classification: record.metadata.admitted_classification.clone(),
        payload_digest: record_payload_digest(&encode(record)?),
        lineage: batch.edges[record.id.as_str()].clone(),
        integrity_digest: String::new(),
    })
}

/// Caller owns the effect transaction and must later commit the real checkpoint
/// in that SAME transaction. This function neither accepts nor updates a cursor.
/// Installed historical publication uses this primitive with its source checkpoint;
/// it does not activate a bridge or authorize a worker.
pub(super) fn insert_owner_records(
    c: &rusqlite::Transaction<'_>,
    scope: &ScopeIdentity,
    source_key: &str,
    expected: &MemoryOwnerIdentity,
    window: MemoryWindowId,
    expected_revision: u64,
    records: &[MemoryRecord],
    lineage: &[Vec<TerminalSourceReference>],
) -> Result<u64> {
    insert_owner_records_grounded(
        c,
        scope,
        source_key,
        expected,
        window,
        expected_revision,
        records,
        lineage,
        None,
    )
}

/// The private verified delivery is only constructed by the accepted stage after
/// exact reconstruction in this effect transaction. Direct consumers retain the
/// independent capture lookup below.
pub(super) fn insert_accepted_owner_records(
    c: &rusqlite::Transaction<'_>,
    scope: &ScopeIdentity,
    source_key: &str,
    expected: &MemoryOwnerIdentity,
    window: MemoryWindowId,
    expected_revision: u64,
    records: &[MemoryRecord],
    lineage: &[Vec<TerminalSourceReference>],
    accepted: &progress::VerifiedAccepted<'_>,
) -> Result<u64> {
    insert_owner_records_grounded(
        c,
        scope,
        source_key,
        expected,
        window,
        expected_revision,
        records,
        lineage,
        Some(accepted),
    )
}
fn insert_owner_records_grounded(
    c: &rusqlite::Transaction<'_>,
    scope: &ScopeIdentity,
    source_key: &str,
    expected: &MemoryOwnerIdentity,
    window: MemoryWindowId,
    expected_revision: u64,
    records: &[MemoryRecord],
    lineage: &[Vec<TerminalSourceReference>],
    accepted: Option<&progress::VerifiedAccepted<'_>>,
) -> Result<u64> {
    let (binding, locator, key, actual) = context(c, scope, source_key, expected)?;
    if window != binding.active_window {
        return Err(StoreError::ReadBindingMismatch);
    }
    if actual != expected_revision {
        return Err(StoreError::StaleRevision {
            expected: expected_revision,
            actual,
        });
    }
    if records.len() > MAX_APPEND_RECORDS || records.len() != lineage.len() {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    // One aggregate charge for ALL typed bindings, not a per-edge allocation cap.
    encoded_size(&lineage, MAX_OWNER_LINEAGE_BYTES)?;
    if records.is_empty() {
        return Ok(actual);
    }
    let next = actual
        .checked_add(1)
        .filter(|n| *n <= i64::MAX as u64)
        .ok_or(StoreError::RevisionExhausted)?;
    let created_at_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_millis()).ok())
        .ok_or(StoreError::InvalidStoredData)?;
    let mut batch = OwnerBatch {
        owner: expected,
        locator,
        window,
        created_at_ms,
        lineage: HashMap::new(),
        edges: HashMap::new(),
    };
    let mut work = exact_read::Work::with_limit(&key, MAX_EXACT_READ_WORK_BYTES)?;
    for (record, typed) in records.iter().zip(lineage) {
        validate_record(record)?;
        let edges = match &record.derivation {
            Derivation::Observation { sources } => {
                if sources.len() != typed.len()
                    || !sources.iter().zip(typed).all(|(s, r)| s == &r.source)
                {
                    return Err(invalid(ValidationError::InvalidSource));
                }
                for r in typed {
                    ground_terminal(c, expected, r, accepted)?;
                }
                batch.lineage.insert(&record.id, typed);
                typed
                    .iter()
                    .cloned()
                    .map(|reference| OwnerRecordEdge::Terminal { reference })
                    .collect()
            }
            other => {
                if !typed.is_empty() {
                    return Err(invalid(ValidationError::InvalidSource));
                }
                let (parents, kind) = memory_parents(other).ok_or(StoreError::InvalidStoredData)?;
                let mut edges = Vec::with_capacity(parents.len());
                for id in parents {
                    // Preserve the shared validator's in-batch prohibition even
                    // before deriving the parent's immutable metadata binding.
                    if records.iter().any(|r| r.id == *id) {
                        return Err(invalid(ValidationError::UncommittedParent));
                    }
                    edges.push(memory_edge(c, &key, id, kind, next, &mut work)?);
                }
                edges
            }
        };
        batch.edges.insert(&record.id, edges);
    }
    insert_records_in(c, &key, next, records, Some(&batch))?;
    if c.execute(
        "UPDATE memory_owners SET graph_revision=?1 WHERE locator=?2 AND graph_revision=?3",
        params![next as i64, batch.locator, actual as i64],
    )? != 1
    {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(next)
}

fn ground_terminal(
    c: &Connection,
    owner: &MemoryOwnerIdentity,
    r: &TerminalSourceReference,
    accepted: Option<&progress::VerifiedAccepted<'_>>,
) -> Result<()> {
    terminal_source::request(&r.scope, owner, r)?;
    let key = scope_key(&r.scope)?;
    if owner::read_binding(c, &r.scope, &key)?.owner != *owner {
        return Err(StoreError::ReadBindingMismatch);
    }
    match &r.origin {
        TerminalSourceOrigin::Accepted { .. } if accepted.is_some() => {
            accepted
                .ok_or(StoreError::InvalidStoredData)?
                .ground_terminal(c, r)?;
        }
        TerminalSourceOrigin::Accepted { delivery } => {
            // An exact saved capture is independent evidence even when no legacy
            // observation or normalized binding exists. Rederive, then compare.
            let AcceptedOrigin::AcceptedDelivery {
                advancement_id,
                captured_revision,
                message_index,
                ..
            } = delivery;
            let capture = runtime::captured_exact(
                c,
                &key,
                &r.scope,
                advancement_id,
                admission_revision(c, &key)?,
            )?
            .ok_or_else(|| invalid(ValidationError::InvalidSource))?;
            if capture.recorded_revision != *captured_revision {
                return Err(StoreError::ReadBindingMismatch);
            }
            let messages: Vec<&serde_json::value::RawValue> =
                serde_json::from_str(&capture.messages_json)
                    .map_err(|_| StoreError::InvalidStoredData)?;
            let raw = messages
                .get(*message_index as usize)
                .ok_or_else(|| invalid(ValidationError::InvalidSource))?;
            let actual =
                progress::accepted_message(&r.scope, &capture, *message_index as usize, raw)?;
            if actual.binding.source != r.source || actual.binding.origin != *delivery {
                return Err(StoreError::ReadBindingMismatch);
            }
            progress::insert_accepted_binding(c, &key, &actual.binding)?;
        }
        _ => {
            // Sealed event descriptor or installed fragment-plan metadata only.
            terminal_source::load(c, &key, &r.scope, owner, r)?
                .ok_or_else(|| invalid(ValidationError::InvalidSource))?;
            insert_source_reference(c, &key, &r.source)?;
        }
    }
    let encoded = encode(r)?;
    let existing: Option<String> = c.query_row("SELECT CASE WHEN typeof(reference)='text' AND length(CAST(reference AS BLOB))<=?3 THEN reference END FROM terminal_bindings WHERE scope=?1 AND id=?2", params![key,r.source.entry_id,MAX_TERMINAL_REFERENCE_BYTES as i64], |r| r.get(0)).optional()?;
    if let Some(existing) = existing {
        if existing != encoded {
            return Err(invalid(ValidationError::SourceConflict));
        }
    } else {
        c.execute(
            "INSERT INTO terminal_bindings(scope,id,reference) VALUES (?1,?2,?3)",
            params![key, r.source.entry_id, encoded],
        )?;
    }
    Ok(())
}
fn memory_edge(
    c: &Connection,
    key: &str,
    id: &str,
    kind: RecordKind,
    before: u64,
    work: &mut exact_read::Work,
) -> Result<OwnerRecordEdge> {
    let parent = exact_read::load_header_fields(c, key, id, before, work)?
        .ok_or_else(|| invalid(ValidationError::MissingParent))?;
    if parent.kind != kind {
        return Err(invalid(ValidationError::WrongParentKind));
    }
    if parent.created_revision >= before {
        return Err(invalid(ValidationError::UncommittedParent));
    }
    Ok(OwnerRecordEdge::Memory {
        id: parent.id,
        record_kind: kind,
        created_revision: parent.created_revision,
        append_ordinal: parent.append_ordinal,
    })
}

fn load_lineage(
    c: &Connection,
    key: &str,
    owner: &MemoryOwnerIdentity,
    id: &str,
    kind: RecordKind,
    before: u64,
    work: &mut exact_read::Work,
) -> Result<Vec<OwnerRecordEdge>> {
    let mut statement = c.prepare("SELECT ordinal,source_id,parent_id,source_scope,CASE WHEN typeof(terminal_reference)='text' AND length(CAST(terminal_reference AS BLOB))<=?3 THEN terminal_reference END,CASE WHEN typeof(owner_locator)='text' AND length(CAST(owner_locator AS BLOB))<=16384 THEN owner_locator END FROM edges WHERE scope=?1 AND child=?2 ORDER BY ordinal LIMIT ?4")?;
    let mut rows = statement.query(params![
        key,
        id,
        MAX_OWNER_LINEAGE_BYTES as i64,
        (MAX_PARENTS + 1) as i64
    ])?;
    let mut result = Vec::new();
    let mut typed_bytes = 0usize;
    while let Some(row) = rows.next()? {
        if result.len() >= MAX_PARENTS || row.get::<_, i64>(0)? != result.len() as i64 {
            return Err(StoreError::InvalidStoredData);
        }
        let locator: String = row.get(5)?;
        if namespace(&locator) != key {
            return Err(StoreError::InvalidStoredData);
        }
        work.charge(locator.len())?;
        // Bound all independently stored identifiers before allocating them.
        for column in [1, 2, 3] {
            match row.get_ref(column)? {
                rusqlite::types::ValueRef::Null => (),
                rusqlite::types::ValueRef::Text(s)
                    if s.len()
                        <= if column == 3 {
                            MAX_SCOPE_BYTES
                        } else {
                            MAX_ID_BYTES
                        } =>
                {
                    ()
                }
                _ => return Err(StoreError::InvalidStoredData),
            }
        }
        let source: Option<String> = row.get(1)?;
        let parent: Option<String> = row.get(2)?;
        let source_key: Option<String> = row.get(3)?;
        let terminal: Option<String> = row.get(4)?;
        let edge = match (source, parent, source_key, terminal) {
            (Some(source), None, Some(source_key), Some(terminal)) => {
                typed_bytes = typed_bytes
                    .checked_add(terminal.len())
                    .filter(|n| *n <= MAX_OWNER_LINEAGE_BYTES)
                    .ok_or_else(|| invalid(ValidationError::RequestTooLarge))?;
                work.charge(
                    terminal.len()
                        + source_key.len()
                        + source.len()
                        + std::mem::size_of::<OwnerRecordEdge>(),
                )?;
                let r: TerminalSourceReference = decode(&terminal)?;
                terminal_source::request(&r.scope, owner, &r)
                    .map_err(|_| StoreError::InvalidStoredData)?;
                if encode(&r)? != terminal
                    || scope_key(&r.scope)? != source_key
                    || r.source.entry_id != source
                    || owner::read_binding(c, &r.scope, &source_key)?.owner != *owner
                {
                    return Err(StoreError::InvalidStoredData);
                }
                // Metadata only. No terminal capture, event, fragment or parent body.
                let stored: String = c.query_row("SELECT CASE WHEN typeof(binding)='text' AND length(CAST(binding AS BLOB))<=?3 THEN binding END FROM sources WHERE scope=?1 AND id=?2", params![source_key, source, MAX_OWNER_LINEAGE_BYTES as i64], |r| r.get(0))?;
                work.charge(stored.len())?;
                if decode::<SourceReference>(&stored)? != r.source {
                    return Err(StoreError::InvalidStoredData);
                }
                let binding: String = c.query_row("SELECT CASE WHEN typeof(reference)='text' AND length(CAST(reference AS BLOB))<=?3 THEN reference END FROM terminal_bindings WHERE scope=?1 AND id=?2",params![source_key,source,MAX_TERMINAL_REFERENCE_BYTES as i64],|r| r.get(0))?;
                work.charge(binding.len())?;
                if binding != terminal {
                    return Err(StoreError::InvalidStoredData);
                }
                OwnerRecordEdge::Terminal { reference: r }
            }
            (None, Some(parent), None, None) => {
                let parent_kind: i64 = c.query_row(
                    "SELECT kind FROM records WHERE scope=?1 AND id=?2",
                    params![key, parent],
                    |r| r.get(0),
                )?;
                let parent_kind = match parent_kind {
                    0 => RecordKind::Observation,
                    1 => RecordKind::Reflection,
                    _ => return Err(StoreError::InvalidStoredData),
                };
                if kind == RecordKind::Observation && parent_kind != RecordKind::Observation {
                    return Err(StoreError::InvalidStoredData);
                }
                memory_edge(c, key, &parent, parent_kind, before, work)?
            }
            _ => return Err(StoreError::InvalidStoredData),
        };
        result.push(edge);
    }
    if result.is_empty()
        || (result
            .iter()
            .any(|e| matches!(e, OwnerRecordEdge::Terminal { .. }))
            && result
                .iter()
                .any(|e| matches!(e, OwnerRecordEdge::Memory { .. })))
        || (kind == RecordKind::Reflection
            && result
                .iter()
                .any(|e| matches!(e, OwnerRecordEdge::Terminal { .. })))
    {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(result)
}
pub(super) fn load_owner_header(
    c: &Connection,
    key: &str,
    owner: &MemoryOwnerIdentity,
    id: &str,
    current: u64,
    work: &mut exact_read::Work,
) -> Result<Option<OwnerRecordHeader>> {
    load_header(c, key, owner, id, current, work)
}
fn load_header(
    c: &Connection,
    key: &str,
    owner: &MemoryOwnerIdentity,
    id: &str,
    current: u64,
    work: &mut exact_read::Work,
) -> Result<Option<OwnerRecordHeader>> {
    let Some(h) = exact_read::load_header_fields(c, key, id, current, work)? else {
        return Ok(None);
    };
    let (window, created_at_ms, integrity): (i64, i64, String) = c.query_row("SELECT birth_window,created_at_ms,CASE WHEN typeof(owner_integrity)='text' AND length(CAST(owner_integrity AS BLOB))=64 THEN owner_integrity END FROM records WHERE scope=?1 AND id=?2 AND owner_locator=(SELECT owner_locator FROM record_namespaces WHERE identity=?1)", params![key,id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    let birth_window = u64::try_from(window)
        .ok()
        .and_then(|w| MemoryWindowId::try_from(w).ok())
        .ok_or(StoreError::InvalidStoredData)?;
    let window_exists: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM memory_windows WHERE locator=(SELECT owner_locator FROM record_namespaces WHERE identity=?1) AND id=?2)", params![key,window], |r| r.get(0))?;
    if !window_exists || created_at_ms < 0 {
        return Err(StoreError::InvalidStoredData);
    }
    let lineage = load_lineage(c, key, owner, id, h.kind, h.created_revision, work)?;
    let header = OwnerRecordHeader {
        owner: owner.clone(),
        birth_window,
        created_at_ms,
        id: h.id,
        kind: h.kind,
        created_revision: h.created_revision,
        append_ordinal: h.append_ordinal,
        admitted_classification: h.admitted_classification,
        payload_digest: h.payload_digest,
        lineage,
        integrity_digest: integrity,
    };
    if digest(&header)? != header.integrity_digest {
        return Err(StoreError::InvalidStoredData);
    }
    encoded_size(&header, MAX_OWNER_HEADER_BYTES)?;
    Ok(Some(header))
}
pub(crate) fn matches_owner_lineage(record: &MemoryRecord, edges: &[OwnerRecordEdge]) -> bool {
    match &record.derivation {
        Derivation::Observation { sources } => sources.len() == edges.len() && sources.iter().zip(edges).all(|(s,e)| matches!(e, OwnerRecordEdge::Terminal { reference } if reference.source == *s)),
        other => memory_parents(other).is_some_and(|(ids,kind)| ids.len() == edges.len() && ids.iter().zip(edges).all(|(id,e)| matches!(e, OwnerRecordEdge::Memory { id: actual, record_kind, .. } if actual == id && *record_kind == kind))),
    }
}
impl MemoryStore {
    /// Metadata-first exact selection. The owner identity is checked in this cut.
    pub fn read_owner_record_header(
        &self,
        owner: &MemoryOwnerIdentity,
        id: &str,
        upper: Option<u64>,
        max_bytes: usize,
    ) -> Result<OwnerRecordLookup> {
        self.require_managed()?;
        if !valid_id(id) {
            return Err(invalid(ValidationError::InvalidId));
        }
        bound(max_bytes, MAX_OWNER_HEADER_BYTES)?;
        let tx = self.connection.unchecked_transaction()?;
        let (_, _, key, current) = context(&tx, &self.scope, &self.scope_key, owner)?;
        let cut = exact_read::checked_cut(upper, current)?;
        let mut work = exact_read::Work::with_limit(&key, MAX_EXACT_READ_WORK_BYTES)?;
        let header = load_header(&tx, &key, owner, id, current, &mut work)?
            .filter(|h| h.created_revision <= cut);
        let result = OwnerRecordLookup {
            upper_revision: cut,
            header,
        };
        encoded_size(&result, max_bytes)?;
        tx.commit()?;
        Ok(result)
    }
    /// Caller separately authorizes this exact protected header first. Does not
    /// read any source container or parent record body, nor advance any progress.
    pub fn read_owner_record_bound(
        &self,
        expected: &OwnerRecordHeader,
        upper: u64,
        max_bytes: usize,
    ) -> Result<Option<BoundOwnerRecord>> {
        self.require_managed()?;
        bound(max_bytes, MAX_OWNER_BODY_BYTES)?;
        encoded_size(expected, MAX_OWNER_HEADER_BYTES)?;
        if !valid_id(&expected.id) || digest(expected)? != expected.integrity_digest {
            return Err(StoreError::ReadBindingMismatch);
        }
        let tx = self.connection.unchecked_transaction()?;
        let (_, _, key, current) = context(&tx, &self.scope, &self.scope_key, &expected.owner)?;
        exact_read::checked_cut(Some(upper), current)?;
        let mut work = exact_read::Work::with_limit(&key, MAX_EXACT_READ_WORK_BYTES)?;
        let header = load_header(&tx, &key, &expected.owner, &expected.id, current, &mut work)?
            .filter(|h| h.created_revision <= upper);
        let Some(header) = header else {
            encoded_size(&Option::<BoundOwnerRecord>::None, max_bytes)?;
            tx.commit()?;
            return Ok(None);
        };
        if header != *expected {
            return Err(StoreError::ReadBindingMismatch);
        }
        // No payload SELECT until header, lineage and cut have matched.
        let record = {
            let mut statement = tx.prepare("SELECT typeof(payload),length(CAST(payload AS BLOB)),CASE WHEN typeof(payload)='text' AND length(CAST(payload AS BLOB))<=?3 THEN payload END FROM records WHERE scope=?1 AND id=?2")?;
            let mut rows =
                statement.query(params![key, header.id, MAX_APPEND_ENCODED_BYTES as i64])?;
            let row = rows.next()?.ok_or(StoreError::InvalidStoredData)?;
            let payload = exact_read::guarded_text(row, 0, MAX_APPEND_ENCODED_BYTES)?;
            work.charge(payload.len())?;
            if record_payload_digest(payload) != header.payload_digest {
                return Err(StoreError::InvalidStoredData);
            }
            let record: MemoryRecord = decode(payload)?;
            exact_read::charge_vectors(&mut work, &record)?;
            validate_record(&record).map_err(|_| StoreError::InvalidStoredData)?;
            if record.id != header.id
                || record.kind() != header.kind
                || record.metadata.admitted_classification != header.admitted_classification
                || record.text.len() > MAX_APPEND_TEXT_BYTES
                || encode(&record)? != payload
                || !matches_owner_lineage(&record, &header.lineage)
            {
                return Err(StoreError::InvalidStoredData);
            }
            record
        };
        let result = BoundOwnerRecord { header, record };
        encoded_size(&result, max_bytes)?;
        tx.commit()?;
        Ok(Some(result))
    }
    /// Finite ordered metadata only, fixed at the first page's owner-local cut.
    /// The private cursor cannot be supplied by another handle or owner.
    pub fn list_owner_record_headers(
        &self,
        owner: &MemoryOwnerIdentity,
        cursor: Option<&OwnerRecordCursor>,
        limit: usize,
    ) -> Result<OwnerRecordPage> {
        self.require_managed()?;
        if limit == 0 || limit > crate::record_page::MAX_RECORD_PAGE_ITEMS {
            return Err(invalid(ValidationError::InvalidPageLimit));
        }
        if cursor
            .is_some_and(|p| !Arc::ptr_eq(&p.handle, &self.record_page_owner) || p.owner != *owner)
        {
            return Err(StoreError::InvalidCursor);
        }
        let tx = self.connection.unchecked_transaction()?;
        let (_, _, key, current) = context(&tx, &self.scope, &self.scope_key, owner)?;
        let upper = exact_read::checked_cut(cursor.map(|p| p.upper), current)?;
        if let Some(p) = cursor {
            let valid: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM records WHERE scope=?1 AND id=?2 AND created_revision=?3 AND append_ordinal=?4)", params![key,p.id,p.revision as i64,p.ordinal as i64], |r| r.get(0))?;
            if !valid {
                return Err(StoreError::InvalidCursor);
            }
        }
        let mut headers = Vec::with_capacity(limit);
        let mut more = false;
        let after = cursor.map_or((0, 0), |p| (p.revision as i64, p.ordinal as i64));
        let mut work = exact_read::Work::with_limit(&key, MAX_OWNER_PAGE_BYTES)?;
        for header in header_range(&tx, &key, owner, current, upper, after, limit, &mut work)? {
            if headers.len() == limit {
                more = true;
            } else {
                headers.push(header);
            }
        }
        let next_cursor = if more {
            let last = headers.last().ok_or(StoreError::InvalidStoredData)?;
            Some(OwnerRecordCursor {
                handle: Arc::clone(&self.record_page_owner),
                owner: owner.clone(),
                upper,
                revision: last.created_revision,
                ordinal: last.append_ordinal,
                id: last.id.clone(),
            })
        } else {
            None
        };
        #[derive(Serialize)]
        struct CursorMeasurement<'a> {
            owner: &'a MemoryOwnerIdentity,
            upper_revision: u64,
            created_revision: u64,
            append_ordinal: usize,
            id: &'a str,
        }
        #[derive(Serialize)]
        struct PageMeasurement<'a> {
            upper_revision: u64,
            headers: &'a [OwnerRecordHeader],
            next_cursor: Option<CursorMeasurement<'a>>,
        }
        let measurement = PageMeasurement {
            upper_revision: upper,
            headers: &headers,
            next_cursor: next_cursor.as_ref().map(|p| CursorMeasurement {
                owner: &p.owner,
                upper_revision: p.upper,
                created_revision: p.revision,
                append_ordinal: p.ordinal,
                id: &p.id,
            }),
        };
        encoded_size(&measurement, MAX_OWNER_PAGE_BYTES)?;
        tx.commit()?;
        Ok(OwnerRecordPage {
            upper_revision: upper,
            headers,
            next_cursor,
        })
    }
}

/// Shared finite metadata query. The probe is decoded and charged too.
#[allow(clippy::too_many_arguments)]
pub(super) fn header_range(
    c: &Connection,
    key: &str,
    owner: &MemoryOwnerIdentity,
    current: u64,
    upper: u64,
    after: (i64, i64),
    limit: usize,
    work: &mut exact_read::Work,
) -> Result<Vec<OwnerRecordHeader>> {
    let mut statement = c.prepare("SELECT typeof(id),length(CAST(id AS BLOB)),CASE WHEN typeof(id)='text' AND length(CAST(id AS BLOB))<=?5 THEN id END FROM records WHERE scope=?1 AND (created_revision,append_ordinal)>(?2,?3) AND created_revision<=?4 ORDER BY created_revision,append_ordinal LIMIT ?6")?;
    let mut rows = statement.query(params![
        key,
        after.0,
        after.1,
        upper as i64,
        MAX_ID_BYTES as i64,
        (limit + 1) as i64
    ])?;
    let mut headers = Vec::with_capacity(limit + 1);
    let mut previous = after;
    while let Some(row) = rows.next()? {
        let id = exact_read::guarded_text(row, 0, MAX_ID_BYTES)?;
        let header =
            load_header(c, key, owner, id, current, work)?.ok_or(StoreError::InvalidStoredData)?;
        work.charge(encoded_size(&header, MAX_OWNER_HEADER_BYTES)?)?;
        let coordinate = (header.created_revision as i64, header.append_ordinal as i64);
        if coordinate <= previous || header.created_revision > upper {
            return Err(StoreError::InvalidStoredData);
        }
        previous = coordinate;
        headers.push(header);
    }
    Ok(headers)
}

#[cfg(test)]
mod tests;
