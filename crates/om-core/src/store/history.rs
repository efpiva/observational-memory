//! Isolated historical intake. Saved bytes and adapter assertions are not native
//! acceptance, model examination, or authority to replace conversation history.
use super::*;
use serde::Deserialize;
use sha2::{Digest, Sha256};

pub const MAX_HISTORICAL_EVENTS: u64 = 100_000;
pub const MAX_HISTORICAL_BYTES: u64 = 512 * 1024 * 1024;
pub const MAX_HISTORICAL_PAGE_ENTRIES: usize = 16;
pub const MAX_HISTORICAL_PAGE_BYTES: usize = 2 * 1024 * 1024;
const MAX_DESCRIPTOR_BYTES: usize = 32 * 1024;
const MAX_NATIVE_METADATA_BYTES: usize = 16 * 1024;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalImportDescriptor {
    pub scope: ScopeIdentity,
    pub import_id: String,
    /// Versioned adapter format/profile, retained as an assertion only.
    pub source_format: String,
    /// SHA-256 of exact UTF-8 JSON events, each followed by one LF byte.
    pub snapshot_digest: String,
    pub expected_event_count: u64,
    pub expected_encoded_bytes: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoricalAcceptance {
    AcceptanceUnknown,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalOrigin {
    pub kind: HistoricalSourceKind,
    pub acceptance: HistoricalAcceptance,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoricalSourceKind {
    HistoricalSnapshot,
}
const ORIGIN: HistoricalOrigin = HistoricalOrigin {
    kind: HistoricalSourceKind::HistoricalSnapshot,
    acceptance: HistoricalAcceptance::AcceptanceUnknown,
};
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalNativeMetadata {
    pub entry_id: String,
    pub parent_entry_id: Option<String>,
    pub timestamp: EvidenceTime,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalInputEntry {
    pub raw_json: String,
    pub native: HistoricalNativeMetadata,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalEntry {
    /// Snapshot order, not a native sequence or accepted revision.
    pub ordinal: u64,
    pub raw_json: String,
    pub native: HistoricalNativeMetadata,
    pub source: SourceReference,
    pub origin: HistoricalOrigin,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalImportStatus {
    pub descriptor: HistoricalImportDescriptor,
    pub origin: HistoricalOrigin,
    pub stored_event_count: u64,
    /// Includes exactly one framing LF byte per stored event.
    pub stored_encoded_bytes: u64,
    pub sealed: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistoricalIntakeOutcome {
    Stored,
    Duplicate,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalSourceHeader {
    pub ordinal: u64,
    pub native: HistoricalNativeMetadata,
    pub source: SourceReference,
    pub origin: HistoricalOrigin,
    /// Exact UTF-8 raw JSON bytes, excluding snapshot LF framing.
    pub encoded_bytes: usize,
}
#[derive(Clone, PartialEq, Eq)]
pub struct HistoricalSourceHeaderPage {
    pub descriptor: HistoricalImportDescriptor,
    pub headers: Vec<HistoricalSourceHeader>,
    pub next_ordinal: u64,
}
#[derive(Clone, PartialEq, Eq)]
pub struct HistoricalEntryPage {
    pub descriptor: HistoricalImportDescriptor,
    pub entries: Vec<HistoricalEntry>,
    pub next_ordinal: u64,
}
macro_rules! protected_debug { ($($t:ty),+) => { $(impl fmt::Debug for $t {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(concat!(stringify!($t), "(<protected>)"))
    }
})+ }; }
protected_debug!(
    HistoricalImportDescriptor,
    HistoricalNativeMetadata,
    HistoricalInputEntry,
    HistoricalEntry,
    HistoricalImportStatus,
    HistoricalEntryPage,
    HistoricalSourceHeader,
    HistoricalSourceHeaderPage
);
mod fragments;
pub use fragments::*;
mod source_reads;
pub(super) mod stages;
pub(super) mod terminal;
pub use stages::*;

impl MemoryStore {
    /// Begin one finite immutable descriptor. Never changes ordinary progress.
    pub fn begin_historical_import(
        &mut self,
        descriptor: &HistoricalImportDescriptor,
    ) -> Result<HistoricalIntakeOutcome> {
        self.require_managed()?;
        validate_descriptor(descriptor, &self.scope)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        check_scope(&tx, &self.scope, &self.scope_key)?;
        if let Some(status) = read_status(&tx, &self.scope_key, &descriptor.import_id, &self.scope)?
        {
            match_descriptor(&status, descriptor)?;
            // Intake duplicate is source metadata, not permission to run a stage.
            // Installed progress has no private payload/Reflector witnesses.
            if import_destination(&tx, &self.scope_key, descriptor)? == ImportDestination::Pilot {
                stages::read_progress_pair(&tx, &self.scope_key, descriptor)?;
            }
            tx.commit()?;
            return Ok(HistoricalIntakeOutcome::Duplicate);
        }
        initialize_import(&tx, &self.scope_key, descriptor, ImportDestination::Pilot)?;
        tx.commit()?;
        Ok(HistoricalIntakeOutcome::Stored)
    }

    /// Metadata only, including while intake is incomplete. Does not hydrate events.
    pub fn read_historical_import_status(
        &self,
        import_id: &str,
    ) -> Result<Option<HistoricalImportStatus>> {
        self.require_managed()?;
        if !valid_id(import_id) {
            return Err(invalid(ValidationError::InvalidId));
        }
        let tx = self.connection.unchecked_transaction()?;
        check_scope(&tx, &self.scope, &self.scope_key)?;
        let result = read_status(&tx, &self.scope_key, import_id, &self.scope)?;
        tx.commit()?;
        Ok(result)
    }

    pub fn append_historical_entries(
        &mut self,
        descriptor: &HistoricalImportDescriptor,
        start_ordinal: u64,
        entries: &[HistoricalInputEntry],
    ) -> Result<HistoricalIntakeOutcome> {
        self.require_managed()?;
        validate_descriptor(descriptor, &self.scope)?;
        page_limits(entries.len(), MAX_HISTORICAL_PAGE_BYTES)?;
        let end = start_ordinal
            .checked_add(entries.len() as u64)
            .filter(|end| *end <= descriptor.expected_event_count)
            .ok_or_else(|| invalid(ValidationError::InvalidSource))?;
        let mut bytes = 0u64;
        let mut ids = HashSet::new();
        for entry in entries {
            validate_entry(entry)?;
            if !ids.insert(&entry.native.entry_id) {
                return Err(invalid(ValidationError::SourceConflict));
            }
            bytes += entry.raw_json.len() as u64 + 1;
        }
        if bytes - entries.len() as u64 > MAX_HISTORICAL_PAGE_BYTES as u64 {
            return Err(invalid(ValidationError::RequestTooLarge));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        check_scope(&tx, &self.scope, &self.scope_key)?;
        let status = required_status(&tx, &self.scope_key, descriptor, &self.scope)?;
        if start_ordinal < status.stored_event_count {
            if end > status.stored_event_count {
                return Err(invalid(ValidationError::SourceConflict));
            }
            for (offset, entry) in entries.iter().enumerate() {
                let stored = read_entry(
                    &tx,
                    &self.scope_key,
                    descriptor,
                    start_ordinal + offset as u64,
                )?;
                if stored.raw_json != entry.raw_json || stored.native != entry.native {
                    return Err(invalid(ValidationError::SourceConflict));
                }
            }
            tx.commit()?;
            return Ok(HistoricalIntakeOutcome::Duplicate);
        }
        if status.sealed || start_ordinal != status.stored_event_count {
            return Err(invalid(ValidationError::SourceConflict));
        }
        let total = status
            .stored_encoded_bytes
            .checked_add(bytes)
            .filter(|total| *total <= descriptor.expected_encoded_bytes)
            .ok_or_else(|| invalid(ValidationError::InvalidSource))?;
        for (offset, entry) in entries.iter().enumerate() {
            let exists: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM historical_entries WHERE scope=?1 AND import_id=?2 AND native_entry_id=?3)", params![self.scope_key, descriptor.import_id, entry.native.entry_id], |r| r.get(0))?;
            if exists {
                return Err(invalid(ValidationError::SourceConflict));
            }
            let ordinal = start_ordinal + offset as u64;
            let source = source_reference(descriptor, ordinal, &entry.raw_json, &entry.native)?;
            let inserted = tx.execute("INSERT INTO historical_entries(scope,import_id,ordinal,raw_json,native_entry_id,native_metadata,event_digest,source_id) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)", params![self.scope_key, descriptor.import_id, ordinal as i64, entry.raw_json, entry.native.entry_id, encode(&entry.native)?, source.content_digest, source.entry_id])?;
            if inserted != 1 {
                return Err(StoreError::InvalidStoredData);
            }
        }
        let updated = tx.execute("UPDATE historical_imports SET stored_event_count=?3,stored_encoded_bytes=?4 WHERE scope=?1 AND import_id=?2", params![self.scope_key, descriptor.import_id, end as i64, total as i64])?;
        if updated != 1 {
            return Err(StoreError::InvalidStoredData);
        }
        tx.commit()?;
        Ok(HistoricalIntakeOutcome::Stored)
    }

    /// Verify the framed stream under the same zero-wait write transaction as seal.
    /// At most one bounded event is hydrated at a time.
    pub fn seal_historical_import(
        &mut self,
        descriptor: &HistoricalImportDescriptor,
    ) -> Result<HistoricalIntakeOutcome> {
        self.require_managed()?;
        validate_descriptor(descriptor, &self.scope)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        check_scope(&tx, &self.scope, &self.scope_key)?;
        let status = required_status(&tx, &self.scope_key, descriptor, &self.scope)?;
        if status.sealed {
            tx.commit()?;
            return Ok(HistoricalIntakeOutcome::Duplicate);
        }
        if status.stored_event_count != descriptor.expected_event_count
            || status.stored_encoded_bytes != descriptor.expected_encoded_bytes
        {
            return Err(invalid(ValidationError::InvalidSource));
        }
        let mut hash = Sha256::new();
        let mut count = 0;
        let mut bytes = 0u64;
        {
            let mut statement = tx.prepare(&format!(
                "{ENTRY_SELECT} WHERE scope=?1 AND import_id=?2 ORDER BY ordinal"
            ))?;
            let mut rows = statement.query(params![self.scope_key, descriptor.import_id])?;
            while let Some(row) = rows.next()? {
                let entry = entry_row(row, descriptor)?;
                if entry.ordinal != count {
                    return Err(StoreError::InvalidStoredData);
                }
                count += 1;
                bytes += entry.raw_json.len() as u64 + 1;
                if count > descriptor.expected_event_count
                    || bytes > descriptor.expected_encoded_bytes
                {
                    return Err(StoreError::InvalidStoredData);
                }
                hash.update(entry.raw_json.as_bytes());
                hash.update(b"\n");
            }
        }
        if count != descriptor.expected_event_count
            || bytes != descriptor.expected_encoded_bytes
            || format!("{:x}", hash.finalize()) != descriptor.snapshot_digest
        {
            return Err(invalid(ValidationError::InvalidSource));
        }
        let updated = tx.execute(
            "UPDATE historical_imports SET sealed=1 WHERE scope=?1 AND import_id=?2 AND sealed=0",
            params![self.scope_key, descriptor.import_id],
        )?;
        if updated != 1 {
            return Err(StoreError::InvalidStoredData);
        }
        tx.commit()?;
        Ok(HistoricalIntakeOutcome::Stored)
    }

    /// Protected exact originals from a sealed import, not ordinary source reads.
    /// Refuses a whole entry that cannot fit rather than truncating it.
    pub fn read_sealed_historical_entries(
        &self,
        descriptor: &HistoricalImportDescriptor,
        start_ordinal: u64,
        limit: usize,
        max_bytes: usize,
    ) -> Result<HistoricalEntryPage> {
        self.require_managed()?;
        validate_descriptor(descriptor, &self.scope)?;
        page_limits(limit, max_bytes)?;
        let tx = self.connection.unchecked_transaction()?;
        check_scope(&tx, &self.scope, &self.scope_key)?;
        let result = sealed_page(
            &tx,
            &self.scope_key,
            descriptor,
            &self.scope,
            start_ordinal,
            limit,
            max_bytes,
        )?;
        tx.commit()?;
        Ok(result)
    }
}

/// Caller validates the exact descriptor/scope and proves absence in this same
/// transaction. Shared by standalone intake and the explicit backfill attachment.
pub(super) fn initialize_import(
    tx: &rusqlite::Transaction<'_>,
    key: &str,
    descriptor: &HistoricalImportDescriptor,
    destination: ImportDestination,
) -> Result<()> {
    let inserted = tx.execute("INSERT INTO historical_imports(scope,import_id,descriptor,stored_event_count,stored_encoded_bytes,sealed) VALUES (?1,?2,?3,0,0,0)", params![key, descriptor.import_id, encode(descriptor)?])?;
    if inserted != 1 {
        return Err(StoreError::InvalidStoredData);
    }
    if tx.execute("INSERT INTO historical_import_origins(scope,import_id,destination,integrity_digest) VALUES (?1,?2,?3,?4)", params![key,descriptor.import_id,destination as i64,origin_digest(descriptor, destination)?])?!=1 {
        return Err(StoreError::InvalidStoredData);
    }
    stages::initialize(tx, key, descriptor)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ImportDestination {
    Pilot = 0,
    Installed = 1,
}
fn origin_digest(d: &HistoricalImportDescriptor, destination: ImportDestination) -> Result<String> {
    Ok(format!(
        "{:x}",
        Sha256::new()
            .chain_update(b"om-historical-import-origin-v1\0")
            .chain_update(encode(&(d, destination as i64))?.as_bytes())
            .finalize()
    ))
}
pub(super) fn import_destination(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
) -> Result<ImportDestination> {
    let (destination, digest): (i64, String) = c.query_row("SELECT destination,CASE WHEN typeof(integrity_digest)='text' AND length(CAST(integrity_digest AS BLOB))=64 THEN integrity_digest END FROM historical_import_origins WHERE scope=?1 AND import_id=?2", params![key,d.import_id], |r| Ok((r.get(0)?,r.get(1)?))).optional()?.ok_or(StoreError::InvalidStoredData)?;
    let destination = match destination {
        0 => ImportDestination::Pilot,
        1 => ImportDestination::Installed,
        _ => return Err(StoreError::InvalidStoredData),
    };
    if origin_digest(d, destination)? != digest {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(destination)
}

fn sealed_page(
    c: &Connection,
    key: &str,
    descriptor: &HistoricalImportDescriptor,
    scope: &ScopeIdentity,
    start_ordinal: u64,
    limit: usize,
    max_bytes: usize,
) -> Result<HistoricalEntryPage> {
    page_limits(limit, max_bytes)?;
    let status = required_status(c, key, descriptor, scope)?;
    if !status.sealed {
        return Err(invalid(ValidationError::InvalidSource));
    }
    if start_ordinal > status.stored_event_count {
        return Err(StoreError::InvalidCursor);
    }
    let mut entries = Vec::with_capacity(limit);
    let mut bytes = 0;
    let mut next = start_ordinal;
    let mut byte_limited = false;
    {
        let mut statement = c.prepare(&format!("{ENTRY_SELECT} WHERE scope=?1 AND import_id=?2 AND ordinal>=?3 ORDER BY ordinal LIMIT ?4"))?;
        let mut rows = statement.query(params![
            key,
            descriptor.import_id,
            start_ordinal as i64,
            limit as i64
        ])?;
        while let Some(row) = rows.next()? {
            let entry = entry_row(row, descriptor)?;
            if entry.ordinal != next || next >= status.stored_event_count {
                return Err(StoreError::InvalidStoredData);
            }
            if bytes + entry.raw_json.len() > max_bytes {
                if entries.is_empty() {
                    return Err(invalid(ValidationError::RequestTooLarge));
                }
                byte_limited = true;
                break;
            }
            bytes += entry.raw_json.len();
            next += 1;
            entries.push(entry);
        }
    }
    if !byte_limited && next != (start_ordinal + limit as u64).min(status.stored_event_count) {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(HistoricalEntryPage {
        descriptor: descriptor.clone(),
        entries,
        next_ordinal: next,
    })
}

fn check_scope(c: &Connection, scope: &ScopeIdentity, key: &str) -> Result<()> {
    runtime::check_scope(c, scope, true)?;
    let present: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM scopes WHERE identity=?1 AND managed_locator IS NOT NULL)",
        [key],
        |r| r.get(0),
    )?;
    if !present {
        return Err(StoreError::ScopeNotFound);
    }
    Ok(())
}
pub(super) fn validate_descriptor(
    d: &HistoricalImportDescriptor,
    scope: &ScopeIdentity,
) -> Result<()> {
    if d.scope != *scope {
        return Err(invalid(ValidationError::InvalidScope));
    }
    scope_key(&d.scope)?;
    if !valid_id(&d.import_id)
        || !valid_id(&d.source_format)
        || d.snapshot_digest.len() != 64
        || !d
            .snapshot_digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(invalid(ValidationError::InvalidSource));
    }
    if d.expected_event_count > MAX_HISTORICAL_EVENTS
        || d.expected_encoded_bytes > MAX_HISTORICAL_BYTES
        || encode(d)?.len() > MAX_DESCRIPTOR_BYTES
    {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    // Each object is at least two bytes plus its framing LF. Empty means zero bytes.
    if d.expected_encoded_bytes < d.expected_event_count * 3
        || (d.expected_event_count == 0 && d.expected_encoded_bytes != 0)
    {
        return Err(invalid(ValidationError::InvalidSource));
    }
    Ok(())
}
fn page_limits(count: usize, bytes: usize) -> Result<()> {
    if count == 0
        || count > MAX_HISTORICAL_PAGE_ENTRIES
        || bytes == 0
        || bytes > MAX_HISTORICAL_PAGE_BYTES
    {
        return Err(invalid(ValidationError::InvalidPageLimit));
    }
    Ok(())
}
fn validate_entry(e: &HistoricalInputEntry) -> Result<()> {
    if e.raw_json.len() > MAX_HISTORICAL_PAGE_BYTES {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    validate_native(&e.native)?;
    let raw: &serde_json::value::RawValue =
        serde_json::from_str(&e.raw_json).map_err(|_| invalid(ValidationError::InvalidSource))?;
    if !raw.get().starts_with('{') {
        return Err(invalid(ValidationError::InvalidSource));
    }
    Ok(())
}
fn validate_native(native: &HistoricalNativeMetadata) -> Result<()> {
    if !valid_id(&native.entry_id) || !optional_id(&native.parent_entry_id) {
        return Err(invalid(ValidationError::InvalidSource));
    }
    if encode(native)?.len() > MAX_NATIVE_METADATA_BYTES {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    Ok(())
}
fn source_reference(
    d: &HistoricalImportDescriptor,
    ordinal: u64,
    raw: &str,
    native: &HistoricalNativeMetadata,
) -> Result<SourceReference> {
    let mut hash = Sha256::new();
    hash.update(b"om-historical-event-json-v1\0");
    hash.update(raw.as_bytes());
    source_reference_from_digest(d, ordinal, format!("{:x}", hash.finalize()), native)
}
fn source_reference_from_digest(
    d: &HistoricalImportDescriptor,
    ordinal: u64,
    content_digest: String,
    native: &HistoricalNativeMetadata,
) -> Result<SourceReference> {
    let mut hash = Sha256::new();
    hash.update(b"om-historical-source-id-v1\0");
    hash.update(
        encode(&(
            &d.scope,
            &d.import_id,
            &d.snapshot_digest,
            ordinal,
            &content_digest,
        ))?
        .as_bytes(),
    );
    Ok(SourceReference {
        entry_id: format!("historical:{:x}", hash.finalize()),
        content_digest,
        parent_entry_id: None,
        sequence: None,
        timestamp: native.timestamp.clone(),
    })
}
fn match_descriptor(
    status: &HistoricalImportStatus,
    descriptor: &HistoricalImportDescriptor,
) -> Result<()> {
    if status.descriptor != *descriptor {
        return Err(invalid(ValidationError::SourceConflict));
    }
    Ok(())
}
fn required_status(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    scope: &ScopeIdentity,
) -> Result<HistoricalImportStatus> {
    let status =
        read_status(c, key, &d.import_id, scope)?.ok_or(StoreError::ReadBindingMismatch)?;
    match_descriptor(&status, d)?;
    Ok(status)
}
pub(super) fn read_status(
    c: &Connection,
    key: &str,
    id: &str,
    scope: &ScopeIdentity,
) -> Result<Option<HistoricalImportStatus>> {
    let row: Option<(Option<String>, i64, i64, i64)> = c.query_row("SELECT CASE WHEN typeof(descriptor)='text' AND length(CAST(descriptor AS BLOB))<=32768 THEN descriptor END,stored_event_count,stored_encoded_bytes,sealed FROM historical_imports WHERE scope=?1 AND import_id=?2", params![key, id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional()?;
    row.map(|(payload, count, bytes, sealed)| {
        let descriptor: HistoricalImportDescriptor =
            decode(&payload.ok_or(StoreError::InvalidStoredData)?)?;
        validate_descriptor(&descriptor, scope).map_err(|_| StoreError::InvalidStoredData)?;
        import_destination(c, key, &descriptor)?;
        if descriptor.import_id != id
            || count < 0
            || bytes < 0
            || count as u64 > descriptor.expected_event_count
            || bytes as u64 > descriptor.expected_encoded_bytes
            || ![0, 1].contains(&sealed)
            || (sealed == 1
                && (count as u64 != descriptor.expected_event_count
                    || bytes as u64 != descriptor.expected_encoded_bytes))
            || (count == 0 && bytes != 0)
            || bytes < count * 3
        {
            return Err(StoreError::InvalidStoredData);
        }
        Ok(HistoricalImportStatus {
            descriptor,
            origin: ORIGIN,
            stored_event_count: count as u64,
            stored_encoded_bytes: bytes as u64,
            sealed: sealed == 1,
        })
    })
    .transpose()
}
// Bound every protected column before SQLite hands it to Rust, including corrupt DB rows.
const ENTRY_SELECT: &str = "SELECT ordinal, CASE WHEN typeof(raw_json)='text' AND length(CAST(raw_json AS BLOB))<=2097152 THEN raw_json END, CASE WHEN typeof(native_metadata)='text' AND length(CAST(native_metadata AS BLOB))<=16384 THEN native_metadata END, CASE WHEN typeof(native_entry_id)='text' AND length(CAST(native_entry_id AS BLOB))<=1024 THEN native_entry_id END, CASE WHEN typeof(event_digest)='text' AND length(CAST(event_digest AS BLOB))=64 THEN event_digest END, CASE WHEN typeof(source_id)='text' AND length(CAST(source_id AS BLOB))=75 THEN source_id END FROM historical_entries";
fn entry_row(row: &rusqlite::Row<'_>, d: &HistoricalImportDescriptor) -> Result<HistoricalEntry> {
    let ordinal: i64 = row.get(0)?;
    let raw_json = row
        .get::<_, Option<String>>(1)?
        .ok_or(StoreError::InvalidStoredData)?;
    let native: HistoricalNativeMetadata = decode(
        &row.get::<_, Option<String>>(2)?
            .ok_or(StoreError::InvalidStoredData)?,
    )?;
    let native_id = row
        .get::<_, Option<String>>(3)?
        .ok_or(StoreError::InvalidStoredData)?;
    let digest = row
        .get::<_, Option<String>>(4)?
        .ok_or(StoreError::InvalidStoredData)?;
    let source_id = row
        .get::<_, Option<String>>(5)?
        .ok_or(StoreError::InvalidStoredData)?;
    if ordinal < 0 || ordinal as u64 >= d.expected_event_count || native.entry_id != native_id {
        return Err(StoreError::InvalidStoredData);
    }
    let input = HistoricalInputEntry { raw_json, native };
    validate_entry(&input).map_err(|_| StoreError::InvalidStoredData)?;
    let source = source_reference(d, ordinal as u64, &input.raw_json, &input.native)?;
    if source.content_digest != digest || source.entry_id != source_id {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(HistoricalEntry {
        ordinal: ordinal as u64,
        raw_json: input.raw_json,
        native: input.native,
        source,
        origin: ORIGIN,
    })
}
fn read_entry(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    ordinal: u64,
) -> Result<HistoricalEntry> {
    let mut statement = c.prepare(&format!(
        "{ENTRY_SELECT} WHERE scope=?1 AND import_id=?2 AND ordinal=?3"
    ))?;
    let mut rows = statement.query(params![key, d.import_id, ordinal as i64])?;
    entry_row(rows.next()?.ok_or(StoreError::InvalidStoredData)?, d)
}
