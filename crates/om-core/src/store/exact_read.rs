//! Protected exact reads. Header possession and consistency are not authorization.
use super::*;
use rusqlite::{types::ValueRef, Row};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{io, mem::size_of};

pub const MAX_RECORD_HEADER_BYTES: usize = 1024 * 1024;
pub const MAX_BOUND_RECORD_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_EXACT_READ_WORK_BYTES: usize = 2 * 1024 * 1024;
const DIGEST_PREFIX: &str = "om-record-payload-v1-sha256:";

/// Commits to the exact stored UTF-8 serialization, not the existing window or
/// Reflector digest domains. This commitment confers no authority.
pub fn record_payload_digest(payload: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(b"om-record-payload-v1\0");
    hash.update(payload.as_bytes());
    format!("{DIGEST_PREFIX}{:x}", hash.finalize())
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordHeader {
    pub scope: ScopeIdentity,
    pub id: String,
    pub kind: RecordKind,
    pub created_revision: u64,
    pub append_ordinal: usize,
    pub admitted_classification: Classification,
    pub payload_digest: String,
}
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct RecordHeaderLookup {
    pub upper_revision: u64,
    pub header: Option<RecordHeader>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BoundRecord {
    pub header: RecordHeader,
    pub record: MemoryRecord,
}
macro_rules! protected_debug {
    ($($name:ty),+) => {$(impl fmt::Debug for $name {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(concat!(stringify!($name), "(<protected>)"))
        }
    })+};
}
protected_debug!(RecordHeader, RecordHeaderLookup, BoundRecord);

impl MemoryStore {
    /// A short snapshot read of metadata only, never payloads or captures.
    pub fn read_record_header(
        &self,
        id: &str,
        upper_revision: Option<u64>,
        max_bytes: usize,
    ) -> Result<RecordHeaderLookup> {
        request(id, upper_revision, max_bytes, MAX_RECORD_HEADER_BYTES)?;
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, self.managed)?;
        let current = admission_revision(&tx, &self.scope_key)?;
        let cut = checked_cut(upper_revision, current)?;
        let mut work = Work::new(&self.scope_key)?;
        let header = load_header(&tx, &self.scope_key, &self.scope, id, current, &mut work)?
            .filter(|header| header.created_revision <= cut);
        let result = RecordHeaderLookup {
            upper_revision: cut,
            header,
        };
        encoded_size(&result, max_bytes)?;
        tx.commit()?;
        Ok(result)
    }

    /// The caller must independently obtain operation-specific policy/host
    /// permission. Matching a protected header does not establish that permission.
    pub fn read_record_bound(
        &self,
        expected_header: &RecordHeader,
        upper_revision: u64,
        max_bytes: usize,
    ) -> Result<Option<BoundRecord>> {
        request(
            &expected_header.id,
            Some(upper_revision),
            max_bytes,
            MAX_BOUND_RECORD_BYTES,
        )?;
        if expected_header.scope != self.scope {
            return Err(invalid(ValidationError::InvalidScope));
        }
        encoded_size(expected_header, MAX_RECORD_HEADER_BYTES)?;
        encoded_size(
            &expected_header.admitted_classification,
            MAX_APPEND_ENCODED_BYTES,
        )?;
        validate_header(expected_header).map_err(|_| invalid(ValidationError::InvalidRecord))?;
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, self.managed)?;
        let current = admission_revision(&tx, &self.scope_key)?;
        checked_cut(Some(upper_revision), current)?;
        let mut work = Work::new(&self.scope_key)?;
        let header = load_header(
            &tx,
            &self.scope_key,
            &self.scope,
            &expected_header.id,
            current,
            &mut work,
        )?;
        let Some(header) = header.filter(|header| header.created_revision <= upper_revision) else {
            encoded_size(&Option::<BoundRecord>::None, max_bytes)?;
            tx.commit()?;
            return Ok(None);
        };
        if header != *expected_header {
            return Err(StoreError::ReadBindingMismatch);
        }
        // Payload is not selected until the exact header matches in this snapshot.
        let record = {
            let mut statement = tx.prepare("SELECT typeof(payload),length(CAST(payload AS BLOB)), CASE WHEN typeof(payload)='text' AND length(CAST(payload AS BLOB))<=?3 THEN payload END FROM records WHERE scope=?1 AND id=?2")?;
            let mut rows = statement.query(params![
                self.scope_key,
                header.id,
                MAX_APPEND_ENCODED_BYTES as i64
            ])?;
            let row = rows.next()?.ok_or(StoreError::InvalidStoredData)?;
            let payload = guarded_text(row, 0, MAX_APPEND_ENCODED_BYTES)?;
            work.charge(payload.len() + size_of::<MemoryRecord>())?;
            if record_payload_digest(payload) != header.payload_digest {
                return Err(StoreError::InvalidStoredData);
            }
            let record: MemoryRecord = decode(payload)?;
            validate_record(&record).map_err(|_| StoreError::InvalidStoredData)?;
            if record.id != header.id
                || record.kind() != header.kind
                || record.metadata.admitted_classification != header.admitted_classification
                || record.text.len() > MAX_APPEND_TEXT_BYTES
                || encode(&record)? != payload
            {
                return Err(StoreError::InvalidStoredData);
            }
            charge_vectors(&mut work, &record)?;
            record
        };
        validate_edges(&tx, &self.scope_key, &header, &record, &mut work)?;
        let result = BoundRecord { header, record };
        encoded_size(&result, max_bytes)?;
        tx.commit()?;
        Ok(Some(result))
    }
}

fn request(id: &str, cut: Option<u64>, bytes: usize, ceiling: usize) -> Result<()> {
    if !valid_id(id) {
        return Err(invalid(ValidationError::InvalidId));
    }
    if bytes == 0 || bytes > ceiling {
        return Err(too_large());
    }
    if let Some(cut) = cut {
        validate_admission_revision_input(cut)?;
    }
    Ok(())
}
pub(super) fn checked_cut(cut: Option<u64>, current: u64) -> Result<u64> {
    let cut = cut.unwrap_or(current);
    if cut > current {
        return Err(invalid(ValidationError::InvalidRevision));
    }
    Ok(cut)
}
pub(super) fn valid_record_payload_digest(digest: &str) -> bool {
    digest.strip_prefix(DIGEST_PREFIX).is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}
pub(crate) fn validate_header(header: &RecordHeader) -> Result<()> {
    scope_key(&header.scope)?;
    if !valid_id(&header.id)
        || header.created_revision == 0
        || header.created_revision > i64::MAX as u64
        || header.append_ordinal >= MAX_APPEND_RECORDS
        || !valid_record_payload_digest(&header.payload_digest)
    {
        return Err(StoreError::InvalidStoredData);
    }
    validate_classification(&header.admitted_classification)
        .map_err(|_| StoreError::InvalidStoredData)
}

// No payload column occurs in this query. SQL guards prevent oversized TEXT/BLOB
// materialization, including corrupt storage classes and coordinates.
const HEADER_QUERY: &str = "SELECT
 typeof(id),length(CAST(id AS BLOB)),CASE WHEN typeof(id)='text' AND length(CAST(id AS BLOB))<=?3 THEN id END,
 CASE WHEN typeof(kind)='integer' THEN kind END,
 CASE WHEN typeof(created_revision)='integer' THEN created_revision END,
 CASE WHEN typeof(append_ordinal)='integer' THEN append_ordinal END,
 typeof(admitted_classification),length(CAST(admitted_classification AS BLOB)),CASE WHEN typeof(admitted_classification)='text' AND length(CAST(admitted_classification AS BLOB))<=?4 THEN admitted_classification END,
 typeof(payload_digest),length(CAST(payload_digest AS BLOB)),CASE WHEN typeof(payload_digest)='text' AND length(CAST(payload_digest AS BLOB))<=?5 THEN payload_digest END
 FROM records WHERE scope=?1 AND id=?2";
pub(super) fn load_header(
    c: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    id: &str,
    current: u64,
    work: &mut Work,
) -> Result<Option<RecordHeader>> {
    scope_key(scope)?;
    let fields = load_header_fields(c, key, id, current, work)?;
    Ok(fields.map(|h| RecordHeader {
        scope: scope.clone(),
        id: h.id,
        kind: h.kind,
        created_revision: h.created_revision,
        append_ordinal: h.append_ordinal,
        admitted_classification: h.admitted_classification,
        payload_digest: h.payload_digest,
    }))
}

pub(super) struct HeaderFields {
    pub id: String,
    pub kind: RecordKind,
    pub created_revision: u64,
    pub append_ordinal: usize,
    pub admitted_classification: Classification,
    pub payload_digest: String,
}

pub(super) fn load_header_fields(
    c: &Connection,
    key: &str,
    id: &str,
    current: u64,
    work: &mut Work,
) -> Result<Option<HeaderFields>> {
    let mut statement = c.prepare(HEADER_QUERY)?;
    let mut rows = statement.query(params![
        key,
        id,
        MAX_ID_BYTES as i64,
        MAX_APPEND_ENCODED_BYTES as i64,
        (DIGEST_PREFIX.len() + 64) as i64
    ])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let row_id = guarded_text(row, 0, MAX_ID_BYTES)?;
    let classification = guarded_text(row, 6, MAX_APPEND_ENCODED_BYTES)?;
    let digest = guarded_text(row, 9, DIGEST_PREFIX.len() + 64)?;
    work.charge(row_id.len() + classification.len() + digest.len() + size_of::<RecordHeader>())?;
    let admitted_classification: Classification = decode(classification)?;
    if encode(&admitted_classification)? != classification {
        return Err(StoreError::InvalidStoredData);
    }
    let header = HeaderFields {
        id: row_id.into(),
        kind: kind(row, 3)?,
        created_revision: positive(row, 4)?,
        append_ordinal: ordinal(row, 5)?,
        admitted_classification,
        payload_digest: digest.into(),
    };
    validate_classification(&header.admitted_classification)
        .map_err(|_| StoreError::InvalidStoredData)?;
    if !valid_id(&header.id)
        || !valid_record_payload_digest(&header.payload_digest)
        || header.id != id
        || header.created_revision > current
    {
        return Err(StoreError::InvalidStoredData);
    }
    charge_classification(work, &header.admitted_classification)?;
    Ok(Some(header))
}

fn validate_edges(
    c: &Connection,
    key: &str,
    header: &RecordHeader,
    record: &MemoryRecord,
    work: &mut Work,
) -> Result<()> {
    let mut statement = c.prepare("SELECT CASE WHEN typeof(ordinal)='integer' THEN ordinal END,
        typeof(source_id),length(CAST(source_id AS BLOB)),CASE WHEN typeof(source_id)='text' AND length(CAST(source_id AS BLOB))<=?3 THEN source_id END,
        typeof(parent_id),length(CAST(parent_id AS BLOB)),CASE WHEN typeof(parent_id)='text' AND length(CAST(parent_id AS BLOB))<=?3 THEN parent_id END
        FROM edges WHERE scope=?1 AND child=?2 ORDER BY ordinal LIMIT ?4")?;
    let mut rows = statement.query(params![
        key,
        header.id,
        MAX_ID_BYTES as i64,
        (MAX_PARENTS + 1) as i64
    ])?;
    let expected_count = match &record.derivation {
        Derivation::Observation { sources } => sources.len(),
        other => memory_parents(other)
            .ok_or(StoreError::InvalidStoredData)?
            .0
            .len(),
    };
    let mut count = 0;
    while let Some(row) = rows.next()? {
        if count >= expected_count || integer(row, 0)? != count as i64 {
            return Err(StoreError::InvalidStoredData);
        }
        let source = optional_guarded_text(row, 1, MAX_ID_BYTES)?;
        let parent = optional_guarded_text(row, 4, MAX_ID_BYTES)?;
        work.charge(
            size_of::<SourceReference>() + source.map_or(0, str::len) + parent.map_or(0, str::len),
        )?;
        match &record.derivation {
            Derivation::Observation { sources } => {
                let expected = &sources[count];
                if source != Some(expected.entry_id.as_str()) || parent.is_some() {
                    return Err(StoreError::InvalidStoredData);
                }
                // sources.binding contains reference metadata only. In particular,
                // do not call get_source_binding, which hydrates accepted captures.
                let mut statement = c.prepare("SELECT typeof(binding),length(CAST(binding AS BLOB)),CASE WHEN typeof(binding)='text' AND length(CAST(binding AS BLOB))<=?3 THEN binding END FROM sources WHERE scope=?1 AND id=?2")?;
                let mut rows = statement.query(params![
                    key,
                    expected.entry_id,
                    MAX_APPEND_ENCODED_BYTES as i64
                ])?;
                let row = rows.next()?.ok_or(StoreError::InvalidStoredData)?;
                let binding = guarded_text(row, 0, MAX_APPEND_ENCODED_BYTES)?;
                work.charge(binding.len() + size_of::<SourceReference>())?;
                let actual: SourceReference = decode(binding)?;
                if actual != *expected || encode(&actual)? != binding {
                    return Err(StoreError::InvalidStoredData);
                }
            }
            derivation => {
                let (parents, expected_kind) =
                    memory_parents(derivation).ok_or(StoreError::InvalidStoredData)?;
                if parent != Some(parents[count].as_str()) || source.is_some() {
                    return Err(StoreError::InvalidStoredData);
                }
                // Identity, kind and coordinates only: no parent body, classification,
                // digest or ancestry is needed to validate this immediate edge.
                let mut statement = c.prepare("SELECT typeof(id),length(CAST(id AS BLOB)),CASE WHEN typeof(id)='text' AND length(CAST(id AS BLOB))<=?3 THEN id END,CASE WHEN typeof(kind)='integer' THEN kind END,CASE WHEN typeof(created_revision)='integer' THEN created_revision END,CASE WHEN typeof(append_ordinal)='integer' THEN append_ordinal END FROM records WHERE scope=?1 AND id=?2")?;
                let mut rows =
                    statement.query(params![key, parents[count], MAX_ID_BYTES as i64])?;
                let row = rows.next()?.ok_or(StoreError::InvalidStoredData)?;
                let id = guarded_text(row, 0, MAX_ID_BYTES)?;
                work.charge(id.len() + 3 * size_of::<i64>())?;
                if id != parents[count]
                    || kind(row, 3)? != expected_kind
                    || positive(row, 4)? >= header.created_revision
                    || ordinal(row, 5)? >= MAX_APPEND_RECORDS
                {
                    return Err(StoreError::InvalidStoredData);
                }
            }
        }
        count += 1;
    }
    if count != expected_count {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(())
}
fn integer(row: &Row<'_>, i: usize) -> Result<i64> {
    row.get_ref(i)?
        .as_i64()
        .map_err(|_| StoreError::InvalidStoredData)
}
fn positive(row: &Row<'_>, i: usize) -> Result<u64> {
    let value = integer(row, i)?;
    if value <= 0 {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(value as u64)
}
fn ordinal(row: &Row<'_>, i: usize) -> Result<usize> {
    let value = integer(row, i)?;
    if value < 0 || value >= MAX_APPEND_RECORDS as i64 {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(value as usize)
}
fn kind(row: &Row<'_>, i: usize) -> Result<RecordKind> {
    match integer(row, i)? {
        0 => Ok(RecordKind::Observation),
        1 => Ok(RecordKind::Reflection),
        _ => Err(StoreError::InvalidStoredData),
    }
}
pub(super) fn guarded_text<'a>(row: &'a Row<'_>, i: usize, max: usize) -> Result<&'a str> {
    if row.get_ref(i)?.as_str().ok() != Some("text") {
        return Err(StoreError::InvalidStoredData);
    }
    let len = integer(row, i + 1)?;
    if len < 0 {
        return Err(StoreError::InvalidStoredData);
    }
    if len as u64 > max as u64 {
        return Err(too_large());
    }
    match row.get_ref(i + 2)? {
        ValueRef::Text(bytes) if bytes.len() == len as usize => {
            std::str::from_utf8(bytes).map_err(|_| StoreError::InvalidStoredData)
        }
        _ => Err(StoreError::InvalidStoredData),
    }
}
fn optional_guarded_text<'a>(row: &'a Row<'_>, i: usize, max: usize) -> Result<Option<&'a str>> {
    if row.get_ref(i)?.as_str().ok() == Some("null") {
        return Ok(None);
    }
    guarded_text(row, i, max).map(Some)
}
fn too_large() -> StoreError {
    invalid(ValidationError::RequestTooLarge)
}
pub(super) struct Work {
    used: usize,
    max: usize,
}
impl Work {
    fn new(key: &str) -> Result<Self> {
        Self::with_limit(key, MAX_EXACT_READ_WORK_BYTES)
    }
    pub(super) fn with_limit(key: &str, max: usize) -> Result<Self> {
        let mut work = Self { used: 0, max };
        work.charge(key.len())?;
        Ok(work)
    }
    pub(super) fn charge(&mut self, n: usize) -> Result<()> {
        self.used = self
            .used
            .checked_add(n)
            .filter(|n| *n <= self.max)
            .ok_or_else(too_large)?;
        Ok(())
    }
}
fn charge_classification(work: &mut Work, value: &Classification) -> Result<()> {
    match value {
        Classification::Classified { label_ids, .. }
        | Classification::Uncertain { label_ids, .. } => {
            work.charge(label_ids.capacity().saturating_mul(size_of::<String>()))
        }
        Classification::NotConfigured => Ok(()),
    }
}
pub(super) fn charge_vectors(work: &mut Work, record: &MemoryRecord) -> Result<()> {
    charge_classification(work, &record.metadata.proposed_classification)?;
    charge_classification(work, &record.metadata.admitted_classification)?;
    let bytes = match &record.derivation {
        Derivation::Observation { sources } => sources
            .capacity()
            .saturating_mul(size_of::<SourceReference>()),
        other => memory_parents(other)
            .ok_or(StoreError::InvalidStoredData)?
            .0
            .len()
            .saturating_mul(size_of::<String>()),
    };
    work.charge(bytes)
}
// Count full result encoding without allocating a second unbounded buffer.
pub(crate) fn encoded_size(value: &impl Serialize, max: usize) -> Result<usize> {
    let mut counter = Counter { used: 0, max };
    serde_json::to_writer(&mut counter, value).map_err(|_| too_large())?;
    Ok(counter.used)
}
struct Counter {
    used: usize,
    max: usize,
}
impl io::Write for Counter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.used = self
            .used
            .checked_add(bytes.len())
            .filter(|n| *n <= self.max)
            .ok_or_else(|| io::Error::other("exact read bound"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
