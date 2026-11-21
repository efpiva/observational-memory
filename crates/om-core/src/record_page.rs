//! Protected finite enumeration in immutable creation order. Neither a work queue
//! nor a policy/membership verdict. Continuations belong to one open store handle.

use crate::{
    records::*,
    store::{
        kind_code, valid_id, validate_record, StoreError, ValidationError,
        MAX_APPEND_ENCODED_BYTES, MAX_APPEND_RECORDS, MAX_ID_BYTES,
    },
};
use rusqlite::{params, types::ValueRef, OptionalExtension, Row, Transaction};
use serde::Serialize;
use std::{fmt, io, mem::size_of, sync::Arc};

pub const MAX_RECORD_PAGE_ITEMS: usize = 64;
pub const MAX_RECORD_PAGE_DECODED_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_RECORD_PAGE_ENCODED_BYTES: usize = 2 * 1024 * 1024;
type Result<T> = std::result::Result<T, StoreError>;

/// Private ownership and position, not a serializable or durable snapshot token.
/// Cloning/reusing a cursor does not advance any hidden state.
#[derive(Clone)]
pub struct RecordCursor {
    owner: Arc<()>,
    upper_revision: u64,
    created_revision: u64,
    append_ordinal: usize,
    id: String,
}
impl fmt::Debug for RecordCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RecordCursor(<protected>)")
    }
}

/// Store-owned metadata wraps the unchanged immutable payload.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct OrderedRecord {
    pub created_revision: u64,
    pub append_ordinal: usize,
    pub record: MemoryRecord,
}
impl fmt::Debug for OrderedRecord {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OrderedRecord(<protected>)")
    }
}

pub struct RecordPage {
    pub upper_revision: u64,
    pub records: Vec<OrderedRecord>,
    pub has_more: bool,
    pub next_cursor: Option<RecordCursor>,
}
impl fmt::Debug for RecordPage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RecordPage")
            .field("record_count", &self.records.len())
            .field("has_more", &self.has_more)
            .finish_non_exhaustive()
    }
}

pub(crate) fn validate_request(
    owner: &Arc<()>,
    cursor: Option<&RecordCursor>,
    limit: usize,
) -> Result<()> {
    // Ownership is checked before any DB read, including for the same file/scope.
    if cursor.is_some_and(|cursor| !Arc::ptr_eq(owner, &cursor.owner)) {
        return Err(StoreError::InvalidCursor);
    }
    if !(1..=MAX_RECORD_PAGE_ITEMS).contains(&limit) {
        return Err(StoreError::Validation(ValidationError::InvalidPageLimit));
    }
    Ok(())
}

pub(crate) fn read(
    tx: &Transaction<'_>,
    scope: &str,
    owner: &Arc<()>,
    cursor: Option<&RecordCursor>,
    limit: usize,
) -> Result<RecordPage> {
    // First SELECT fixes this page's short read snapshot.
    let actual = {
        let mut statement = tx.prepare("SELECT revision FROM scopes WHERE identity=?1")?;
        let mut rows = statement.query([scope])?;
        let row = rows.next()?.ok_or(StoreError::InvalidStoredData)?;
        match row.get_ref(0)? {
            ValueRef::Integer(value) if value >= 0 => value as u64,
            _ => return Err(StoreError::InvalidStoredData),
        }
    };
    let upper_revision = cursor.map_or(actual, |cursor| cursor.upper_revision);
    if actual < upper_revision {
        return Err(StoreError::InvalidCursor);
    }
    if let Some(cursor) = cursor {
        let anchor: Option<i64> = tx.query_row(
            "SELECT 1 FROM records WHERE scope=?1 AND created_revision=?2 AND append_ordinal=?3 AND id=?4",
            params![scope, cursor.created_revision as i64, cursor.append_ordinal as i64, cursor.id],
            |row| row.get(0),
        ).optional()?;
        if anchor.is_none() {
            return Err(StoreError::InvalidCursor);
        }
    }
    validate_coordinates(tx, scope, actual)?;
    let after = cursor.map_or((0, 0), |cursor| {
        (cursor.created_revision as i64, cursor.append_ordinal as i64)
    });
    read_page(tx, scope, owner, cursor, limit, upper_revision, after)
}

/// Indexed scalar probes only. Shared by metadata ranges without loading bodies.
pub(crate) fn validate_coordinates(
    tx: &rusqlite::Connection,
    scope: &str,
    actual: u64,
) -> Result<()> {
    // Indexed scalar boundary probes include coordinates outside the selected
    // page/cut, without acquiring any protected text or scanning record payloads.
    let invalid_coordinate: Option<i64> = tx.query_row(
        "SELECT 1 FROM records INDEXED BY records_invalid_coordinates WHERE scope=?1 AND (
            typeof(created_revision)!='integer' OR created_revision<=0
            OR typeof(append_ordinal)!='integer' OR append_ordinal<0 OR append_ordinal>=64) LIMIT 1",
        [scope], |row| row.get(0),
    ).optional()?;
    if invalid_coordinate.is_some() {
        return Err(StoreError::InvalidStoredData);
    }
    {
        let mut statement = tx.prepare(
            "SELECT created_revision FROM records WHERE scope=?1 ORDER BY created_revision DESC,append_ordinal DESC LIMIT 1",
        )?;
        let mut rows = statement.query([scope])?;
        if let Some(row) = rows.next()? {
            positive_revision(row, 0, actual)?;
        }
    }
    Ok(())
}

fn read_page(
    tx: &Transaction<'_>,
    scope: &str,
    owner: &Arc<()>,
    cursor: Option<&RecordCursor>,
    limit: usize,
    upper_revision: u64,
    after: (i64, i64),
) -> Result<RecordPage> {
    let mut page = RecordPage {
        upper_revision,
        records: Vec::with_capacity(limit),
        has_more: false,
        next_cursor: None,
    };
    let mut decoded_bytes = size_of::<RecordPage>() + size_of::<RecordCursor>();
    // Charge input/output continuation ID storage too, independently of row work.
    if let Some(cursor) = cursor {
        charge(&mut decoded_bytes, cursor.id.len())?;
    }
    let mut statement = tx.prepare(PAGE_QUERY)?;
    let mut rows = statement.query(params![
        scope,
        after.0,
        after.1,
        upper_revision as i64,
        MAX_ID_BYTES as i64,
        MAX_APPEND_ENCODED_BYTES as i64,
        (limit + 1) as i64,
    ])?;
    let mut previous = after;
    while let Some(row) = rows.next()? {
        let record = read_row(row, upper_revision, &mut decoded_bytes)?;
        let coordinate = (record.created_revision as i64, record.append_ordinal as i64);
        if coordinate <= previous {
            return Err(StoreError::InvalidStoredData);
        }
        previous = coordinate;
        if page.records.len() == limit {
            page.has_more = true;
        } else {
            page.records.push(record);
        }
    }
    if page.has_more {
        let last = page.records.last().ok_or(StoreError::InvalidStoredData)?;
        charge(&mut decoded_bytes, last.record.id.len())?;
        page.next_cursor = Some(RecordCursor {
            owner: Arc::clone(owner),
            upper_revision,
            created_revision: last.created_revision,
            append_ordinal: last.append_ordinal,
            id: last.record.id.clone(),
        });
    }
    measure_encoded(&page, MAX_RECORD_PAGE_ENCODED_BYTES)?;
    Ok(page)
}

fn read_row(row: &Row<'_>, upper: u64, decoded_bytes: &mut usize) -> Result<OrderedRecord> {
    read_validated_row(row, upper, Some(decoded_bytes))
}

/// Shared immutable validation, without imposing page-specific allocation limits
/// on complete-window orientation. Every individual payload is still bounded.
pub(crate) fn read_immutable_row(row: &Row<'_>, upper: u64) -> Result<OrderedRecord> {
    read_validated_row(row, upper, None)
}

fn read_validated_row(
    row: &Row<'_>,
    upper: u64,
    mut decoded_bytes: Option<&mut usize>,
) -> Result<OrderedRecord> {
    let created_revision = positive_revision(row, 0, upper)?;
    let append_ordinal = match row.get_ref(1)? {
        ValueRef::Integer(value) if value >= 0 && value < MAX_APPEND_RECORDS as i64 => {
            value as usize
        }
        _ => return Err(StoreError::InvalidStoredData),
    };
    let id = bounded_text(row, 2, MAX_ID_BYTES)?;
    if !valid_id(id) {
        return Err(StoreError::InvalidStoredData);
    }
    let kind = match row.get_ref(3)? {
        ValueRef::Integer(value) if value == 0 || value == 1 => value,
        _ => return Err(StoreError::InvalidStoredData),
    };
    // SQL CASE guards acquisition; borrowed bytes are rechecked before decoding.
    let payload = bounded_text(row, 4, MAX_APPEND_ENCODED_BYTES)?;
    if let Some(total) = decoded_bytes.as_deref_mut() {
        charge(total, payload.len())?;
        charge(total, id.len() + size_of::<OrderedRecord>())?;
    }
    let record: MemoryRecord =
        serde_json::from_str(payload).map_err(|_| StoreError::InvalidStoredData)?;
    if let Some(total) = decoded_bytes {
        charge(total, vector_overhead(&record))?;
    }
    validate_record(&record).map_err(|_| StoreError::InvalidStoredData)?;
    if record.id != id || kind_code(record.kind()) != kind {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(OrderedRecord {
        created_revision,
        append_ordinal,
        record,
    })
}

fn positive_revision(row: &Row<'_>, column: usize, upper: u64) -> Result<u64> {
    match row.get_ref(column)? {
        ValueRef::Integer(value) if value > 0 && value as u64 <= upper => Ok(value as u64),
        _ => Err(StoreError::InvalidStoredData),
    }
}
fn bounded_text<'a>(row: &'a Row<'_>, column: usize, max: usize) -> Result<&'a str> {
    match row.get_ref(column)? {
        ValueRef::Text(value) if value.len() <= max => {
            std::str::from_utf8(value).map_err(|_| StoreError::InvalidStoredData)
        }
        _ => Err(StoreError::InvalidStoredData),
    }
}
fn charge(total: &mut usize, bytes: usize) -> Result<()> {
    *total = total
        .checked_add(bytes)
        .filter(|value| *value <= MAX_RECORD_PAGE_DECODED_BYTES)
        .ok_or(StoreError::Validation(ValidationError::RequestTooLarge))?;
    Ok(())
}
fn vector_overhead(record: &MemoryRecord) -> usize {
    fn labels(value: &Classification) -> usize {
        match value {
            Classification::Classified { label_ids, .. }
            | Classification::Uncertain { label_ids, .. } => label_ids.len() * size_of::<String>(),
            Classification::NotConfigured => 0,
        }
    }
    let parents = match &record.derivation {
        Derivation::Observation { sources } => sources.len() * size_of::<SourceReference>(),
        Derivation::ConsolidatedObservation { observation_ids }
        | Derivation::Reflection { observation_ids } => observation_ids.len() * size_of::<String>(),
        Derivation::ConsolidatedReflection { reflection_ids } => {
            reflection_ids.len() * size_of::<String>()
        }
    };
    parents
        + labels(&record.metadata.proposed_classification)
        + labels(&record.metadata.admitted_classification)
}

// Internal measurement views only. RecordCursor itself has no serde interface,
// and the private ownership allocation is deliberately not part of this encoding.
#[derive(Serialize)]
struct CursorMeasurement<'a> {
    upper_revision: u64,
    created_revision: u64,
    append_ordinal: usize,
    id: &'a str,
}
#[derive(Serialize)]
struct PageMeasurement<'a> {
    upper_revision: u64,
    records: &'a [OrderedRecord],
    has_more: bool,
    next_cursor: Option<CursorMeasurement<'a>>,
}
fn measurement(page: &RecordPage) -> PageMeasurement<'_> {
    PageMeasurement {
        upper_revision: page.upper_revision,
        records: &page.records,
        has_more: page.has_more,
        next_cursor: page.next_cursor.as_ref().map(|cursor| CursorMeasurement {
            upper_revision: cursor.upper_revision,
            created_revision: cursor.created_revision,
            append_ordinal: cursor.append_ordinal,
            id: &cursor.id,
        }),
    }
}
fn measure_encoded(page: &RecordPage, limit: usize) -> Result<()> {
    let mut writer = EncodedCounter { remaining: limit };
    serde_json::to_writer(&mut writer, &measurement(page))
        .map_err(|_| StoreError::Validation(ValidationError::RequestTooLarge))
}
struct EncodedCounter {
    remaining: usize,
}
impl io::Write for EncodedCounter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.remaining {
            return Err(io::Error::other("record page encoding limit"));
        }
        self.remaining -= bytes.len();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

const PAGE_QUERY: &str = "
SELECT created_revision,append_ordinal,
       CASE WHEN typeof(id)='text' AND length(CAST(id AS BLOB))<=?5 THEN id END,
       CASE WHEN typeof(kind)='integer' AND kind IN (0,1) THEN kind END,
       CASE WHEN typeof(payload)='text' AND length(CAST(payload AS BLOB))<=?6 THEN payload END
FROM records WHERE scope=?1 AND (created_revision,append_ordinal)>(?2,?3) AND created_revision<=?4
ORDER BY created_revision,append_ordinal LIMIT ?7";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encoded_counter_measures_page_and_private_cursor_metadata_exactly() {
        let mut page = RecordPage {
            upper_revision: 10,
            records: vec![],
            has_more: false,
            next_cursor: None,
        };
        let without_cursor = serde_json::to_vec(&measurement(&page)).unwrap().len();
        assert!(measure_encoded(&page, without_cursor).is_ok());
        assert_eq!(
            measure_encoded(&page, without_cursor - 1),
            Err(StoreError::Validation(ValidationError::RequestTooLarge))
        );
        page.has_more = true;
        page.next_cursor = Some(RecordCursor {
            owner: Arc::new(()),
            upper_revision: 10,
            created_revision: 2,
            append_ordinal: 3,
            id: "protected\"\\\n".into(),
        });
        let encoded = serde_json::to_vec(&measurement(&page)).unwrap();
        assert!(encoded.len() > without_cursor);
        assert!(measure_encoded(&page, encoded.len()).is_ok());
        assert_eq!(
            measure_encoded(&page, encoded.len() - 1),
            Err(StoreError::Validation(ValidationError::RequestTooLarge))
        );
        assert_eq!(
            measure_encoded(&page, without_cursor),
            Err(StoreError::Validation(ValidationError::RequestTooLarge))
        );
        assert!(!String::from_utf8(encoded).unwrap().contains("owner"));
    }
}
