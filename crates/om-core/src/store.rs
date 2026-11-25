//! Local SQLite persistence, without retries or policy decisions.

use crate::{admission::*, records::*};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use serde::{de::DeserializeOwned, Serialize};
use std::{collections::HashSet, fmt, path::Path, sync::Arc};

// Development bounds, not a measured performance or public configuration contract.
pub const MAX_APPEND_RECORDS: usize = 64;
pub const MAX_APPEND_TEXT_BYTES: usize = 64 * 1024;
pub const MAX_APPEND_ENCODED_BYTES: usize = 512 * 1024;
pub const MAX_READ_IDS: usize = 128;
pub const MAX_PARENTS: usize = 128;
pub const MAX_ID_BYTES: usize = 1024;
pub const MAX_SCOPE_BYTES: usize = 16 * 1024;
pub const SCHEMA_VERSION: i64 = 23;
mod history;
pub use history::*;
mod inspection;
pub use inspection::*;
mod projection;
pub(crate) use projection::source_shape;
pub use projection::{projection_request_digest, validate_projection_request};
mod index;
mod owner_index;
mod source_read;
pub use source_read::*;
mod terminal_source;
pub use terminal_source::*;
mod exact_read;
pub use exact_read::*;
pub(crate) use exact_read::{encoded_size, validate_header};
mod discovery;
mod membership;
pub use membership::maintenance_proposal_digest;
pub(crate) use membership::{memory_snapshot_digest, validate_action, validate_proposal};
mod progress;
pub(crate) use progress::valid_position;
mod owner;
mod result_graph;
pub use result_graph::*;
mod owner_reflector;
pub use owner_reflector::*;
mod owner_maintenance;
pub use owner_maintenance::*;
mod backfill;
mod runtime;
pub use backfill::*;
pub use owner::MemoryOwnerBinding;
mod window_memory;
pub use discovery::*;
pub use progress::*;
pub use runtime::*;
pub use window_memory::*;
const APPLICATION_ID: i64 = 0x4f4d5354;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ValidationError {
    InvalidPath,
    InvalidScope,
    InvalidRecord,
    InvalidClassification,
    InvalidSource,
    InvalidId,
    RequestTooLarge,
    DuplicateRecord,
    SourceConflict,
    InvalidParentCount,
    DuplicateParent,
    MissingParent,
    WrongParentKind,
    UncommittedParent,
    InvalidAdmission,
    AdmissionConflict,
    InvalidRevision,
    InvalidPageLimit,
    InvalidVectorSpace,
    InvalidVector,
    VectorBindingConflict,
    InvalidMembership,
    UnexaminedObservation,
    UnchangedMaintenanceTrigger,
    MaintenanceConflict,
    InvalidProjection,
    ProjectionConflict,
}

/// Errors never contain record text, labels, explanations, or raw SQLite output.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StoreError {
    Validation(ValidationError),
    StaleRevision { expected: u64, actual: u64 },
    UnsupportedSchema { version: i64 },
    UnrelatedDatabase,
    ScopeNotFound,
    RetiredScope,
    Storage { sqlite_code: Option<i32> },
    InvalidStoredData,
    ReadBindingMismatch,
    InvalidCursor,
    Encoding,
    RevisionExhausted,
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for StoreError {}
impl From<rusqlite::Error> for StoreError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Storage {
            sqlite_code: error.sqlite_error().map(|error| error.extended_code),
        }
    }
}

type Result<T> = std::result::Result<T, StoreError>;
fn invalid(error: ValidationError) -> StoreError {
    StoreError::Validation(error)
}
pub(crate) fn valid_id(id: &str) -> bool {
    !id.trim().is_empty() && id.len() <= MAX_ID_BYTES
}
fn optional_id(id: &Option<String>) -> bool {
    id.as_deref().map(valid_id).unwrap_or(true)
}
fn encode<T: Serialize>(value: &T) -> Result<String> {
    serde_json::to_string(value).map_err(|_| StoreError::Encoding)
}
fn decode<T: DeserializeOwned>(value: &str) -> Result<T> {
    serde_json::from_str(value).map_err(|_| StoreError::InvalidStoredData)
}

/// Bound to one exact identity for its lifetime. Not an authorization credential.
/// All methods are synchronous and must run off the Node event loop.
pub struct MemoryStore {
    connection: Connection,
    scope_key: String,
    scope: ScopeIdentity,
    record_page_owner: Arc<()>,
    managed: bool,
}

impl MemoryStore {
    pub fn open(path: &Path, scope: ScopeIdentity) -> Result<Self> {
        if path.as_os_str().is_empty() || path == Path::new(":memory:") {
            return Err(invalid(ValidationError::InvalidPath));
        }
        let scope_key = scope_key(&scope)?;
        let mut connection = open_database(path)?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let locator = runtime::check_scope(&tx, &scope, false)?;
        tx.execute(
            "INSERT INTO scopes(identity, revision, managed_locator) VALUES (?1, 0, ?2) ON CONFLICT(identity) DO NOTHING",
            params![scope_key, locator],
        )?;
        tx.commit()?;
        Ok(Self {
            connection,
            scope_key,
            scope,
            record_page_owner: Arc::new(()),
            managed: false,
        })
    }

    pub fn revision(&self) -> Result<u64> {
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, self.managed)?;
        let value = revision(&tx, &self.scope_key)?;
        tx.commit()?;
        Ok(value)
    }

    /// Internal descriptor persistence only, never native acknowledgment. Identical
    /// validated duplicates do not mutate progress, even with a stale revision.
    pub fn record_admission(
        &mut self,
        expected_revision: u64,
        target: &AdmissionTarget,
    ) -> Result<AdmissionOutcome> {
        validate_admission_revision_input(expected_revision)?;
        crate::admission::validate(target, &self.scope)?;
        let payload = encode(target)?;
        if payload.len() > MAX_ADMISSION_ENCODED_BYTES {
            return Err(invalid(ValidationError::RequestTooLarge));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        runtime::check_scope(&tx, &self.scope, self.managed)?;
        let captured: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM admission_targets WHERE scope=?1 AND advancement_id=?2 AND (capture_format IS NOT NULL OR messages_json IS NOT NULL))", params![self.scope_key, target.advancement_id], |r| r.get(0))?;
        if captured {
            return Err(invalid(ValidationError::AdmissionConflict));
        }
        let actual = admission_revision(&tx, &self.scope_key)?;
        let existing = {
            let mut statement = tx.prepare(ADMISSION_EXACT_QUERY)?;
            let mut rows = statement.query(params![
                self.scope_key,
                target.advancement_id,
                MAX_ADMISSION_ENCODED_BYTES as i64,
                MAX_ID_BYTES as i64
            ])?;
            rows.next()?
                .map(|row| read_admission_row(row, &self.scope, actual))
                .transpose()?
        };
        if let Some(existing) = existing {
            if existing.target != *target {
                return Err(invalid(ValidationError::AdmissionConflict));
            }
            tx.commit()?;
            return Ok(AdmissionOutcome::Duplicate {
                recorded_revision: existing.recorded_revision,
            });
        }
        if actual != expected_revision {
            return Err(StoreError::StaleRevision {
                expected: expected_revision,
                actual,
            });
        }
        let next = actual
            .checked_add(1)
            .filter(|value| *value <= i64::MAX as u64)
            .ok_or(StoreError::RevisionExhausted)?;
        tx.execute(
            "INSERT INTO admission_targets(scope,advancement_id,recorded_revision,payload) VALUES (?1,?2,?3,?4)",
            params![self.scope_key, target.advancement_id, next as i64, payload],
        )?;
        let updated = tx.execute(
            "UPDATE scopes SET revision=?1 WHERE identity=?2 AND revision=?3",
            params![next as i64, self.scope_key, actual as i64],
        )?;
        if updated != 1 || admission_revision(&tx, &self.scope_key)? != next {
            return Err(StoreError::InvalidStoredData);
        }
        tx.commit()?;
        Ok(AdmissionOutcome::Recorded {
            recorded_revision: next,
        })
    }

    pub fn get_admission(&mut self, advancement_id: &str) -> Result<AdmissionLookup> {
        if !valid_id(advancement_id) {
            return Err(invalid(ValidationError::InvalidId));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Deferred)?;
        runtime::check_scope(&tx, &self.scope, self.managed)?;
        let actual = admission_revision(&tx, &self.scope_key)?;
        let target = exact_admission(&tx, &self.scope_key, &self.scope, advancement_id, actual)?;
        tx.commit()?;
        Ok(AdmissionLookup {
            revision: actual,
            target,
        })
    }

    /// One snapshot for revision and all selected rows, including the bounded,
    /// validated extra has_more probe. Later calls may observe later inserts.
    pub fn list_admissions(&mut self, after_revision: u64, limit: usize) -> Result<AdmissionPage> {
        validate_admission_revision_input(after_revision)?;
        if limit == 0 || limit > MAX_ADMISSION_PAGE_ITEMS {
            return Err(invalid(ValidationError::InvalidPageLimit));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Deferred)?;
        runtime::check_scope(&tx, &self.scope, self.managed)?;
        let actual = admission_revision(&tx, &self.scope_key)?;
        // A corrupt nonpositive revision must not disappear behind the exclusive
        // cursor. One indexed scalar probe checks the lower boundary without
        // scanning old targets or acquiring any descriptor payload.
        {
            let mut statement = tx.prepare(
                "SELECT recorded_revision FROM admission_targets WHERE scope=?1 ORDER BY recorded_revision LIMIT 1",
            )?;
            let mut rows = statement.query([&self.scope_key])?;
            if let Some(row) = rows.next()? {
                admission_recorded_revision(row, 0, actual)?;
            }
        }
        let mut targets = Vec::with_capacity(limit);
        let mut has_more = false;
        {
            let mut statement = tx.prepare(ADMISSION_PAGE_QUERY)?;
            let mut rows = statement.query(params![
                self.scope_key,
                after_revision as i64,
                MAX_ADMISSION_ENCODED_BYTES as i64,
                MAX_ID_BYTES as i64,
                (limit + 1) as i64
            ])?;
            let mut previous = after_revision;
            while let Some(row) = rows.next()? {
                let target = read_admission_row(row, &self.scope, actual)?;
                if target.recorded_revision <= previous {
                    return Err(StoreError::InvalidStoredData);
                }
                previous = target.recorded_revision;
                if targets.len() == limit {
                    has_more = true;
                } else {
                    targets.push(target);
                }
            }
        }
        tx.commit()?;
        Ok(AdmissionPage {
            revision: actual,
            targets,
            has_more,
        })
    }

    /// Protected finite enumeration only, not membership, progress or policy-safe recall.
    /// Cursors belong to this exact open handle and cannot survive reopen.
    pub fn list_records(
        &mut self,
        cursor: Option<&crate::record_page::RecordCursor>,
        limit: usize,
    ) -> Result<crate::record_page::RecordPage> {
        crate::record_page::validate_request(&self.record_page_owner, cursor, limit)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Deferred)?;
        runtime::check_scope(&tx, &self.scope, self.managed)?;
        let page =
            crate::record_page::read(&tx, &self.scope_key, &self.record_page_owner, cursor, limit)?;
        tx.commit()?;
        Ok(page)
    }

    /// Protected internal ancestry only, not policy-safe actor or maintenance recall.
    /// One local read transaction contains the revision and every evidence read.
    /// No policy/host callback runs here; filtering afterward is not authorization.
    pub fn ancestry(
        &mut self,
        root_id: &str,
        limits: crate::graph::AncestryLimits,
    ) -> std::result::Result<crate::graph::AncestryBundle, crate::graph::AncestryError> {
        limits.validate()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Deferred)?;
        runtime::check_scope(&tx, &self.scope, self.managed)
            .map_err(|_| crate::graph::AncestryError::NotFound)?;
        let bundle = crate::graph::read(&tx, &self.scope_key, root_id, limits)?;
        tx.commit()?;
        Ok(bundle)
    }

    /// Commits the entire batch and revision, or neither. Parents must already be
    /// committed before this call, even if an earlier batch item defines them.
    /// A failed/uncertain commit is returned and is never automatically retried.
    pub fn append(&mut self, expected_revision: u64, records: &[MemoryRecord]) -> Result<u64> {
        if records.len() > MAX_APPEND_RECORDS {
            return Err(invalid(ValidationError::RequestTooLarge));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        runtime::check_scope(&tx, &self.scope, self.managed)?;
        let actual = revision(&tx, &self.scope_key)?;
        if actual != expected_revision {
            return Err(StoreError::StaleRevision {
                expected: expected_revision,
                actual,
            });
        }
        if records.is_empty() {
            tx.commit()?;
            return Ok(actual);
        }
        let next = actual
            .checked_add(1)
            .filter(|value| *value <= i64::MAX as u64)
            .ok_or(StoreError::RevisionExhausted)?;
        insert_records(&tx, &self.scope_key, next, records)?;
        tx.execute(
            "UPDATE scopes SET revision=?1 WHERE identity=?2",
            params![next as i64, self.scope_key],
        )?;
        tx.commit()?;
        Ok(next)
    }

    pub fn get(&self, id: &str) -> Result<Option<MemoryRecord>> {
        if !valid_id(id) {
            return Err(invalid(ValidationError::InvalidId));
        }
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, self.managed)?;
        let payload: Option<String> = tx
            .query_row(
                "SELECT payload FROM records WHERE scope=?1 AND id=?2",
                params![self.scope_key, id],
                |r| r.get(0),
            )
            .optional()?;
        let result = payload.map(|payload| decode(&payload)).transpose()?;
        tx.commit()?;
        Ok(result)
    }

    /// Results preserve requested order, including explicit missing IDs.
    pub fn get_many(&self, ids: &[&str]) -> Result<Vec<Option<MemoryRecord>>> {
        if ids.len() > MAX_READ_IDS {
            return Err(invalid(ValidationError::RequestTooLarge));
        }
        ids.iter().map(|id| self.get(id)).collect()
    }

    /// Immediate provenance only. No recursive recall, coverage, or admission claim.
    pub fn provenance(&self, id: &str) -> Result<Option<Derivation>> {
        Ok(self.get(id)?.map(|record| record.derivation))
    }
}

/// Shared validation/insertion under the caller's transaction. Does not publish
/// scope revision or commit, so stage records and examination progress are atomic.
fn insert_records(tx: &Connection, scope: &str, next: u64, records: &[MemoryRecord]) -> Result<()> {
    insert_records_in(tx, scope, next, records, None)
}

fn insert_records_in(
    tx: &Connection,
    scope: &str,
    next: u64,
    records: &[MemoryRecord],
    owner: Option<&result_graph::OwnerBatch<'_>>,
) -> Result<()> {
    if records.len() > MAX_APPEND_RECORDS {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    let mut ids = HashSet::new();
    let mut text_bytes = 0usize;
    let mut encoded_bytes = 0usize;
    let mut payloads = Vec::with_capacity(records.len());
    for record in records {
        validate_record(record)?;
        if !ids.insert(record.id.as_str()) || exists(tx, scope, &record.id)? {
            return Err(invalid(ValidationError::DuplicateRecord));
        }
        text_bytes = text_bytes
            .checked_add(record.text.len())
            .ok_or_else(|| invalid(ValidationError::RequestTooLarge))?;
        let payload = encode(record)?;
        encoded_bytes = encoded_bytes
            .checked_add(payload.len())
            .ok_or_else(|| invalid(ValidationError::RequestTooLarge))?;
        if text_bytes > MAX_APPEND_TEXT_BYTES || encoded_bytes > MAX_APPEND_ENCODED_BYTES {
            return Err(invalid(ValidationError::RequestTooLarge));
        }
        payloads.push(payload);
    }
    // Validate every memory edge before inserting any batch item.
    for record in records {
        if let Some((parents, kind)) = memory_parents(&record.derivation) {
            for parent in parents {
                if ids.contains(parent.as_str()) {
                    return Err(invalid(ValidationError::UncommittedParent));
                }
                let actual: Option<i64> = tx
                    .query_row(
                        "SELECT kind FROM records WHERE scope=?1 AND id=?2",
                        params![scope, parent],
                        |r| r.get(0),
                    )
                    .optional()?;
                match actual {
                    None => return Err(invalid(ValidationError::MissingParent)),
                    Some(actual) if actual != kind_code(kind) => {
                        return Err(invalid(ValidationError::WrongParentKind));
                    }
                    _ => {}
                }
            }
        }
    }
    for (ordinal, (record, payload)) in records.iter().zip(payloads).enumerate() {
        let integrity = owner
            .map(|o| result_graph::integrity_for(next, ordinal, record, o))
            .transpose()?;
        tx.execute(
                "INSERT INTO records(scope,id,kind,payload,created_revision,append_ordinal,admitted_classification,payload_digest,owner_locator,birth_window,owner_integrity,created_at_ms) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
                params![scope, record.id, kind_code(record.kind()), payload, next as i64, ordinal as i64,
                    encode(&record.metadata.admitted_classification)?, record_payload_digest(&payload),
                    owner.map(|o| o.locator.as_str()), owner.map(|o| o.window.get() as i64), integrity, owner.map(|o| o.created_at_ms)],
            )?;
        match &record.derivation {
            Derivation::Observation { sources } => {
                for (ordinal, source) in sources.iter().enumerate() {
                    let terminal = owner.map(|o| &o.lineage[record.id.as_str()][ordinal]);
                    let source_scope = terminal.map(|r| scope_key(&r.scope)).transpose()?;
                    let source_scope = source_scope.as_deref().unwrap_or(scope);
                    insert_source_reference(tx, source_scope, source)?;
                    tx.execute(
                        "INSERT INTO edges(scope,child,ordinal,source_id,source_scope,terminal_reference,owner_locator) VALUES (?1,?2,?3,?4,?5,?6,?7)",
                        params![scope, record.id, ordinal as i64, source.entry_id, source_scope, terminal.map(encode).transpose()?, owner.map(|o| o.locator.as_str())],
                    )?;
                }
            }
            derivation => {
                let (parents, _) =
                    memory_parents(derivation).ok_or(StoreError::InvalidStoredData)?;
                for (ordinal, parent) in parents.iter().enumerate() {
                    tx.execute(
                        "INSERT INTO edges(scope,child,ordinal,parent_id,owner_locator) VALUES (?1,?2,?3,?4,?5)",
                        params![scope, record.id, ordinal as i64, parent, owner.map(|o| o.locator.as_str())],
                    )?;
                }
            }
        }
    }
    Ok(())
}

fn insert_source_reference(c: &Connection, key: &str, source: &SourceReference) -> Result<()> {
    let binding = encode(source)?;
    let existing: Option<String> = c.query_row(
        "SELECT CASE WHEN typeof(binding)='text' AND length(CAST(binding AS BLOB))<=?3 THEN binding END FROM sources WHERE scope=?1 AND id=?2",
        params![key, source.entry_id, MAX_APPEND_ENCODED_BYTES as i64], |r| r.get(0),
    ).optional()?;
    if let Some(existing) = existing {
        if decode::<SourceReference>(&existing)? != *source {
            return Err(invalid(ValidationError::SourceConflict));
        }
    } else {
        c.execute(
            "INSERT INTO sources(scope,id,binding) VALUES (?1,?2,?3)",
            params![key, source.entry_id, binding],
        )?;
    }
    Ok(())
}

pub(crate) fn scope_key(scope: &ScopeIdentity) -> Result<String> {
    if ![
        &scope.host_namespace,
        &scope.persistence_domain,
        &scope.agent_id,
        &scope.native_store_id,
        &scope.session_key,
        &scope.session_id,
        &scope.lineage_id,
        &scope.plugin_scope_epoch,
    ]
    .into_iter()
    .all(|id| valid_id(id))
        || !optional_id(&scope.native_generation)
    {
        return Err(invalid(ValidationError::InvalidScope));
    }
    // Struct field order and JSON escaping make this encoding unambiguous.
    let key = encode(scope)?;
    if key.len() > MAX_SCOPE_BYTES {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    Ok(key)
}

/// One protected exact lookup. Never creates, migrates or inserts a scope.
/// Ordinary SQLite coordination still applies; this is not filesystem immutability.
pub fn read_existing_admission(
    path: &Path,
    scope: &ScopeIdentity,
    advancement_id: &str,
) -> Result<AdmissionLookup> {
    if !path.is_absolute() || path.as_os_str().as_encoded_bytes().contains(&0) {
        return Err(invalid(ValidationError::InvalidPath));
    }
    let key = scope_key(scope)?;
    if !valid_id(advancement_id) {
        return Err(invalid(ValidationError::InvalidId));
    }
    let mut connection = Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY)?;
    connection.busy_timeout(std::time::Duration::ZERO)?;
    let tx = connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
    let application: i64 = tx.pragma_query_value(None, "application_id", |r| r.get(0))?;
    if application != APPLICATION_ID {
        return Err(StoreError::UnrelatedDatabase);
    }
    let version: i64 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
    if version != SCHEMA_VERSION {
        return Err(StoreError::UnsupportedSchema { version });
    }
    runtime::check_scope(&tx, scope, false)?;
    let present: bool = tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM scopes WHERE identity=?1)",
        [&key],
        |r| r.get(0),
    )?;
    if !present {
        return Err(StoreError::ScopeNotFound);
    }
    let revision = admission_revision(&tx, &key)?;
    let target = exact_admission(&tx, &key, scope, advancement_id, revision)?;
    tx.commit()?;
    Ok(AdmissionLookup { revision, target })
}

fn exact_admission(
    connection: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    id: &str,
    revision: u64,
) -> Result<Option<RecordedAdmissionTarget>> {
    let mut statement = connection.prepare(ADMISSION_EXACT_QUERY)?;
    let mut rows = statement.query(params![
        key,
        id,
        MAX_ADMISSION_ENCODED_BYTES as i64,
        MAX_ID_BYTES as i64
    ])?;
    rows.next()?
        .map(|row| read_admission_row(row, scope, revision))
        .transpose()
}

fn revision(connection: &Connection, scope: &str) -> Result<u64> {
    let value: i64 = connection.query_row(
        "SELECT revision FROM scopes WHERE identity=?1",
        [scope],
        |r| r.get(0),
    )?;
    u64::try_from(value).map_err(|_| StoreError::InvalidStoredData)
}
fn exists(connection: &Connection, scope: &str, id: &str) -> Result<bool> {
    Ok(connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM records WHERE scope=?1 AND id=?2)",
        params![scope, id],
        |r| r.get(0),
    )?)
}
pub(crate) fn kind_code(kind: RecordKind) -> i64 {
    match kind {
        RecordKind::Observation => 0,
        RecordKind::Reflection => 1,
    }
}
pub(crate) fn memory_parents(derivation: &Derivation) -> Option<(&[String], RecordKind)> {
    match derivation {
        Derivation::Observation { .. } => None,
        Derivation::ConsolidatedObservation { observation_ids }
        | Derivation::Reflection { observation_ids } => {
            Some((observation_ids, RecordKind::Observation))
        }
        Derivation::ConsolidatedReflection { reflection_ids } => {
            Some((reflection_ids, RecordKind::Reflection))
        }
    }
}
pub(crate) fn validate_classification(classification: &Classification) -> Result<()> {
    let valid = match classification {
        Classification::Classified {
            catalog_id,
            label_ids,
            ..
        } => {
            valid_id(catalog_id)
                && !label_ids.is_empty()
                && label_ids.iter().all(|id| valid_id(id))
                && label_ids.iter().collect::<HashSet<_>>().len() == label_ids.len()
        }
        Classification::Uncertain {
            catalog_id,
            label_ids,
            explanation,
            ..
        } => {
            optional_id(catalog_id)
                && (label_ids.is_empty() || catalog_id.is_some())
                && label_ids.iter().all(|id| valid_id(id))
                && label_ids.iter().collect::<HashSet<_>>().len() == label_ids.len()
                && !explanation.trim().is_empty()
        }
        Classification::NotConfigured => true,
    };
    if valid {
        Ok(())
    } else {
        Err(invalid(ValidationError::InvalidClassification))
    }
}
pub(crate) fn validate_record(record: &MemoryRecord) -> Result<()> {
    if !valid_id(&record.id)
        || record.text.trim().is_empty()
        || !optional_id(&record.metadata.policy_revision)
    {
        return Err(invalid(ValidationError::InvalidRecord));
    }
    validate_classification(&record.metadata.proposed_classification)?;
    validate_classification(&record.metadata.admitted_classification)?;
    let (parent_ids, minimum): (Vec<&str>, usize) = match &record.derivation {
        Derivation::Observation { sources } => {
            for source in sources {
                if !valid_id(&source.entry_id)
                    || !valid_id(&source.content_digest)
                    || !optional_id(&source.parent_entry_id)
                {
                    return Err(invalid(ValidationError::InvalidSource));
                }
            }
            (sources.iter().map(|s| s.entry_id.as_str()).collect(), 1)
        }
        Derivation::Reflection { observation_ids } => {
            (observation_ids.iter().map(String::as_str).collect(), 1)
        }
        Derivation::ConsolidatedObservation { observation_ids } => {
            (observation_ids.iter().map(String::as_str).collect(), 2)
        }
        Derivation::ConsolidatedReflection { reflection_ids } => {
            (reflection_ids.iter().map(String::as_str).collect(), 2)
        }
    };
    if parent_ids.len() < minimum || parent_ids.len() > MAX_PARENTS {
        return Err(invalid(ValidationError::InvalidParentCount));
    }
    if parent_ids.iter().any(|id| !valid_id(id)) {
        return Err(invalid(ValidationError::InvalidId));
    }
    if parent_ids.iter().copied().collect::<HashSet<_>>().len() != parent_ids.len() {
        return Err(invalid(ValidationError::DuplicateParent));
    }
    Ok(())
}

fn validate_admission_revision_input(value: u64) -> Result<()> {
    if value > i64::MAX as u64 {
        return Err(invalid(ValidationError::InvalidRevision));
    }
    Ok(())
}

fn admission_revision(connection: &Connection, scope: &str) -> Result<u64> {
    use rusqlite::types::ValueRef;
    let mut statement = connection.prepare("SELECT revision FROM scopes WHERE identity=?1")?;
    let mut rows = statement.query([scope])?;
    let row = rows.next()?.ok_or(StoreError::InvalidStoredData)?;
    match row.get_ref(0)? {
        ValueRef::Integer(value) if value >= 0 => Ok(value as u64),
        _ => Err(StoreError::InvalidStoredData),
    }
}

fn read_admission_row(
    row: &rusqlite::Row<'_>,
    scope: &ScopeIdentity,
    revision: u64,
) -> Result<RecordedAdmissionTarget> {
    use rusqlite::types::ValueRef;
    let id = match row.get_ref(0)? {
        ValueRef::Text(value) if value.len() <= MAX_ID_BYTES => {
            std::str::from_utf8(value).map_err(|_| StoreError::InvalidStoredData)?
        }
        _ => return Err(StoreError::InvalidStoredData),
    };
    let recorded_revision = admission_recorded_revision(row, 1, revision)?;
    // SQL CASE guards payload materialization; borrowed bytes are bounded again
    // before allocating or decoding. The extra pagination row uses this too.
    let payload = match row.get_ref(2)? {
        ValueRef::Text(value) if value.len() <= MAX_ADMISSION_ENCODED_BYTES => {
            std::str::from_utf8(value).map_err(|_| StoreError::InvalidStoredData)?
        }
        _ => return Err(StoreError::InvalidStoredData),
    };
    let target: AdmissionTarget = decode(payload)?;
    crate::admission::validate(&target, scope).map_err(|_| StoreError::InvalidStoredData)?;
    if target.advancement_id != id {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(RecordedAdmissionTarget {
        target,
        recorded_revision,
    })
}

fn admission_recorded_revision(
    row: &rusqlite::Row<'_>,
    column: usize,
    revision: u64,
) -> Result<u64> {
    match row.get_ref(column)? {
        rusqlite::types::ValueRef::Integer(value) if value > 0 && value as u64 <= revision => {
            Ok(value as u64)
        }
        _ => Err(StoreError::InvalidStoredData),
    }
}

// Check byte lengths and SQLite storage classes before returning protected TEXT.
const ADMISSION_EXACT_QUERY: &str = "
SELECT CASE WHEN typeof(advancement_id)='text' AND length(CAST(advancement_id AS BLOB))<=?4 THEN advancement_id END,
       recorded_revision,
       CASE WHEN typeof(payload)='text' AND length(CAST(payload AS BLOB))<=?3 THEN payload END
FROM admission_targets WHERE scope=?1 AND advancement_id=?2";
const ADMISSION_PAGE_QUERY: &str = "
SELECT CASE WHEN typeof(advancement_id)='text' AND length(CAST(advancement_id AS BLOB))<=?4 THEN advancement_id END,
       recorded_revision,
       CASE WHEN typeof(payload)='text' AND length(CAST(payload AS BLOB))<=?3 THEN payload END
FROM admission_targets WHERE scope=?1 AND recorded_revision>?2
ORDER BY recorded_revision LIMIT ?5";

const SCHEMA: &str = "
CREATE TABLE persistence_identity (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    host_namespace TEXT NOT NULL, agent_id TEXT NOT NULL, persistence_domain TEXT NOT NULL
);
CREATE TABLE managed_sessions (
    locator TEXT PRIMARY KEY NOT NULL,
    lineage_id TEXT, epoch TEXT,
    retired INTEGER NOT NULL CHECK(retired IN (0,1)),
    CHECK((lineage_id IS NOT NULL AND epoch IS NOT NULL)
       OR (retired=1 AND lineage_id IS NULL AND epoch IS NULL))
) WITHOUT ROWID;
CREATE TABLE scopes (
    identity TEXT PRIMARY KEY NOT NULL,
    managed_locator TEXT REFERENCES managed_sessions(locator),
    revision INTEGER NOT NULL CHECK(revision >= 0),
    processing_start INTEGER NOT NULL DEFAULT 0 CHECK(typeof(processing_start)='integer' AND processing_start >= 0),
    processed_through INTEGER NOT NULL DEFAULT 0 CHECK(typeof(processed_through)='integer' AND processed_through >= processing_start),
    UNIQUE(identity,managed_locator)
) WITHOUT ROWID;
-- One exact managed owner, with immutable owner-local windows. The deferred
-- pointer permits owner/window creation and deletion in the existing transaction.
CREATE TABLE memory_owners (
    locator TEXT PRIMARY KEY NOT NULL REFERENCES managed_sessions(locator),
    persistence_singleton INTEGER NOT NULL CHECK(persistence_singleton=1) REFERENCES persistence_identity(singleton),
    identity TEXT UNIQUE NOT NULL CHECK(typeof(identity)='text' AND length(CAST(identity AS BLOB))<=16384),
    active_window INTEGER NOT NULL CHECK(typeof(active_window)='integer' AND active_window>0),
    graph_revision INTEGER NOT NULL DEFAULT 0 CHECK(typeof(graph_revision)='integer' AND graph_revision>=0),
    FOREIGN KEY(locator,active_window) REFERENCES memory_windows(locator,id) DEFERRABLE INITIALLY DEFERRED
) WITHOUT ROWID;
CREATE TABLE memory_windows (
    locator TEXT NOT NULL REFERENCES memory_owners(locator),
    id INTEGER NOT NULL CHECK(typeof(id)='integer' AND id>0),
    PRIMARY KEY(locator,id)
) WITHOUT ROWID;
CREATE TRIGGER memory_windows_immutable BEFORE UPDATE ON memory_windows
BEGIN SELECT RAISE(ABORT,'immutable memory window'); END;
CREATE TABLE managed_source_owners (
    scope TEXT PRIMARY KEY NOT NULL,
    locator TEXT NOT NULL REFERENCES memory_owners(locator),
    UNIQUE(scope,locator),
    FOREIGN KEY(scope,locator) REFERENCES scopes(identity,managed_locator)
) WITHOUT ROWID;
-- Historical intake is isolated from ordinary records and accepted progress.
CREATE TABLE historical_imports (
    scope TEXT NOT NULL REFERENCES scopes(identity),
    import_id TEXT NOT NULL,
    descriptor TEXT NOT NULL,
    stored_event_count INTEGER NOT NULL CHECK(typeof(stored_event_count)='integer' AND stored_event_count>=0 AND stored_event_count<=100000),
    stored_encoded_bytes INTEGER NOT NULL CHECK(typeof(stored_encoded_bytes)='integer' AND stored_encoded_bytes>=0 AND stored_encoded_bytes<=536870912),
    sealed INTEGER NOT NULL CHECK(typeof(sealed)='integer' AND sealed IN (0,1)),
    PRIMARY KEY(scope,import_id)
) WITHOUT ROWID;
CREATE TABLE historical_import_origins (
    scope TEXT NOT NULL, import_id TEXT NOT NULL,
    destination INTEGER NOT NULL CHECK(typeof(destination)='integer' AND destination IN (0,1)),
    integrity_digest TEXT NOT NULL CHECK(typeof(integrity_digest)='text' AND length(CAST(integrity_digest AS BLOB))=64),
    PRIMARY KEY(scope,import_id),
    UNIQUE(scope,import_id,destination),
    FOREIGN KEY(scope,import_id) REFERENCES historical_imports(scope,import_id)
) WITHOUT ROWID;
CREATE TRIGGER historical_import_origin_immutable BEFORE UPDATE ON historical_import_origins
BEGIN SELECT RAISE(ABORT,'immutable historical origin'); END;
CREATE TABLE historical_entries (
    scope TEXT NOT NULL, import_id TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK(typeof(ordinal)='integer' AND ordinal>=0 AND ordinal<100000),
    raw_json TEXT NOT NULL,
    raw_json_bytes INTEGER GENERATED ALWAYS AS (CASE WHEN typeof(raw_json)='text' THEN length(CAST(raw_json AS BLOB)) END) STORED,
    native_entry_id TEXT NOT NULL,
    native_metadata TEXT NOT NULL,
    event_digest TEXT NOT NULL,
    source_id TEXT NOT NULL,
    PRIMARY KEY(scope,import_id,ordinal),
    UNIQUE(scope,import_id,native_entry_id),
    UNIQUE(scope,import_id,source_id),
    FOREIGN KEY(scope,import_id) REFERENCES historical_imports(scope,import_id)
) WITHOUT ROWID;
CREATE TABLE historical_progress (
    scope TEXT NOT NULL, import_id TEXT NOT NULL,
    stage TEXT NOT NULL CHECK(stage IN ('observer','reflector')),
    revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>=0),
    cursor TEXT NOT NULL,
    last_batch_id TEXT, last_batch_digest TEXT, last_result TEXT,
    CHECK((revision=0 AND last_batch_id IS NULL AND last_batch_digest IS NULL AND last_result IS NULL)
       OR (revision>0 AND last_batch_id IS NOT NULL AND last_batch_digest IS NOT NULL AND last_result IS NOT NULL)),
    PRIMARY KEY(scope,import_id,stage),
    FOREIGN KEY(scope,import_id) REFERENCES historical_imports(scope,import_id)
) WITHOUT ROWID;
CREATE TABLE historical_dispositions (
    scope TEXT NOT NULL, import_id TEXT NOT NULL,
    ordinal INTEGER NOT NULL,
    observer_revision INTEGER NOT NULL CHECK(typeof(observer_revision)='integer' AND observer_revision>0),
    disposition TEXT NOT NULL CHECK(disposition IN ('examined','generated_summary','runtime_bookkeeping','before_lookback')),
    PRIMARY KEY(scope,import_id,ordinal),
    FOREIGN KEY(scope,import_id,ordinal) REFERENCES historical_entries(scope,import_id,ordinal)
) WITHOUT ROWID;
CREATE TABLE historical_fragment_plans (
    scope TEXT NOT NULL, import_id TEXT NOT NULL, ordinal INTEGER NOT NULL,
    payload TEXT NOT NULL CHECK(typeof(payload)='text' AND length(CAST(payload AS BLOB))<=2359296),
    manifest_digest TEXT NOT NULL CHECK(length(manifest_digest)=64),
    fragment_count INTEGER NOT NULL CHECK(typeof(fragment_count)='integer' AND fragment_count>0 AND fragment_count<=1024),
    PRIMARY KEY(scope,import_id,ordinal),
    FOREIGN KEY(scope,import_id,ordinal) REFERENCES historical_entries(scope,import_id,ordinal)
) WITHOUT ROWID;
CREATE TABLE historical_fragments (
    scope TEXT NOT NULL, import_id TEXT NOT NULL, ordinal INTEGER NOT NULL,
    fragment_index INTEGER NOT NULL CHECK(typeof(fragment_index)='integer' AND fragment_index>=0 AND fragment_index<1024),
    source_id TEXT NOT NULL, body_digest TEXT NOT NULL,
    body_bytes INTEGER NOT NULL CHECK(typeof(body_bytes)='integer' AND body_bytes>0 AND body_bytes<=65536),
    observer_revision INTEGER CHECK(observer_revision IS NULL OR (typeof(observer_revision)='integer' AND observer_revision>0)),
    PRIMARY KEY(scope,import_id,ordinal,fragment_index),
    UNIQUE(scope,import_id,source_id),
    FOREIGN KEY(scope,import_id,ordinal) REFERENCES historical_fragment_plans(scope,import_id,ordinal)
) WITHOUT ROWID;
CREATE TABLE historical_records (
    scope TEXT NOT NULL, import_id TEXT NOT NULL, id TEXT NOT NULL,
    kind INTEGER NOT NULL CHECK(kind IN (0,1)),
    stage_revision INTEGER NOT NULL CHECK(typeof(stage_revision)='integer' AND stage_revision>0),
    append_ordinal INTEGER NOT NULL CHECK(typeof(append_ordinal)='integer' AND append_ordinal>=0 AND append_ordinal<64),
    start_ordinal INTEGER NOT NULL CHECK(typeof(start_ordinal)='integer' AND start_ordinal>=0),
    end_ordinal INTEGER NOT NULL CHECK(typeof(end_ordinal)='integer' AND end_ordinal>=start_ordinal),
    payload TEXT NOT NULL, payload_digest TEXT NOT NULL,
    first_reflector_revision INTEGER,
    CHECK(first_reflector_revision IS NULL OR (kind=0 AND typeof(first_reflector_revision)='integer' AND first_reflector_revision>0)),
    PRIMARY KEY(scope,import_id,id),
    UNIQUE(scope,import_id,kind,stage_revision,append_ordinal),
    FOREIGN KEY(scope,import_id) REFERENCES historical_imports(scope,import_id)
) WITHOUT ROWID;
-- Private, disjoint authority domains. A key is exactly one real source OR owner.
CREATE TABLE record_namespaces (
    identity TEXT PRIMARY KEY NOT NULL,
    kind INTEGER NOT NULL CHECK(kind IN (0,1)),
    source_scope TEXT UNIQUE REFERENCES scopes(identity) ON DELETE CASCADE,
    owner_locator TEXT UNIQUE REFERENCES memory_owners(locator),
    UNIQUE(identity,owner_locator),
    CHECK((kind=0 AND source_scope IS NOT NULL AND owner_locator IS NULL AND identity=source_scope)
       OR (kind=1 AND source_scope IS NULL AND owner_locator IS NOT NULL AND identity='owner:'||owner_locator))
) WITHOUT ROWID;
CREATE TRIGGER source_record_namespace AFTER INSERT ON scopes
BEGIN INSERT INTO record_namespaces(identity,kind,source_scope) VALUES (NEW.identity,0,NEW.identity); END;
CREATE TRIGGER owner_record_namespace AFTER INSERT ON memory_owners
BEGIN INSERT INTO record_namespaces(identity,kind,owner_locator) VALUES ('owner:'||NEW.locator,1,NEW.locator); END;
CREATE TABLE records (
    scope TEXT NOT NULL REFERENCES record_namespaces(identity),
    owner_locator TEXT,
    birth_window INTEGER,
    owner_integrity TEXT,
    created_at_ms INTEGER,
    id TEXT NOT NULL,
    kind INTEGER NOT NULL CHECK(kind IN (0,1)),
    payload TEXT NOT NULL,
    admitted_classification TEXT NOT NULL,
    payload_digest TEXT NOT NULL,
    created_revision INTEGER NOT NULL CHECK(typeof(created_revision)='integer' AND created_revision > 0),
    append_ordinal INTEGER NOT NULL CHECK(typeof(append_ordinal)='integer' AND append_ordinal >= 0 AND append_ordinal < 64),
    PRIMARY KEY(scope,id),
    UNIQUE(scope,created_revision,append_ordinal),
    UNIQUE(scope,id,owner_locator,birth_window,created_revision,append_ordinal),
    CHECK((owner_locator IS NULL AND birth_window IS NULL AND owner_integrity IS NULL AND created_at_ms IS NULL)
       OR (owner_locator IS NOT NULL AND typeof(birth_window)='integer' AND birth_window>0 AND owner_integrity IS NOT NULL AND typeof(created_at_ms)='integer' AND created_at_ms>=0)),
    CHECK(owner_locator IS NULL OR length(CAST(owner_integrity AS BLOB))=64),
    FOREIGN KEY(scope,owner_locator) REFERENCES record_namespaces(identity,owner_locator),
    FOREIGN KEY(owner_locator,birth_window) REFERENCES memory_windows(locator,id)
) WITHOUT ROWID;
CREATE TRIGGER record_namespace_kind BEFORE INSERT ON records
WHEN NEW.owner_locator IS NOT (SELECT owner_locator FROM record_namespaces WHERE identity=NEW.scope)
BEGIN SELECT RAISE(ABORT,'record namespace mismatch'); END;
CREATE TRIGGER record_namespace_update BEFORE UPDATE OF scope,owner_locator ON records
WHEN NEW.owner_locator IS NOT (SELECT owner_locator FROM record_namespaces WHERE identity=NEW.scope)
BEGIN SELECT RAISE(ABORT,'record namespace mismatch'); END;
CREATE TRIGGER owner_record_immutable BEFORE UPDATE ON records WHEN OLD.owner_locator IS NOT NULL
BEGIN SELECT RAISE(ABORT,'immutable owner record'); END;
-- Empty under ordinary writes. This bounded scalar index lets page reads reject
-- invalid coordinates even outside the selected window, without scanning payloads.
CREATE INDEX records_invalid_coordinates ON records(scope)
WHERE typeof(created_revision)!='integer' OR created_revision<=0
   OR typeof(append_ordinal)!='integer' OR append_ordinal<0 OR append_ordinal>=64;
CREATE TABLE vectors (
    scope TEXT NOT NULL,
    canonical_space TEXT NOT NULL,
    record_id TEXT NOT NULL,
    payload_digest TEXT NOT NULL,
    input_digest TEXT NOT NULL,
    vector_bytes BLOB NOT NULL,
    byte_digest TEXT NOT NULL,
    created_revision INTEGER NOT NULL CHECK(typeof(created_revision)='integer' AND created_revision>0),
    PRIMARY KEY(scope,canonical_space,record_id),
    FOREIGN KEY(scope,record_id) REFERENCES records(scope,id) ON DELETE CASCADE
) WITHOUT ROWID;
CREATE TABLE sources (
    scope TEXT NOT NULL REFERENCES scopes(identity),
    id TEXT NOT NULL,
    binding TEXT NOT NULL,
    PRIMARY KEY(scope,id)
) WITHOUT ROWID;
CREATE TABLE edges (
    scope TEXT NOT NULL,
    child TEXT NOT NULL,
    ordinal INTEGER NOT NULL CHECK(ordinal >= 0),
    source_id TEXT,
    parent_id TEXT,
    source_scope TEXT,
    terminal_reference TEXT,
    owner_locator TEXT,
    CHECK(source_id IS NULL OR ((owner_locator IS NULL AND terminal_reference IS NULL AND source_scope=scope) OR (owner_locator IS NOT NULL AND terminal_reference IS NOT NULL))),
    CHECK((source_id IS NULL AND source_scope IS NULL AND terminal_reference IS NULL)
       OR (source_id IS NOT NULL AND source_scope IS NOT NULL)),
    PRIMARY KEY(scope,child,ordinal),
    UNIQUE(scope,child,source_id),
    UNIQUE(scope,child,parent_id),
    CHECK((source_id IS NULL) != (parent_id IS NULL)),
    FOREIGN KEY(scope,child) REFERENCES records(scope,id),
    FOREIGN KEY(source_scope,source_id) REFERENCES sources(scope,id),
    FOREIGN KEY(source_scope,source_id,terminal_reference) REFERENCES terminal_bindings(scope,id,reference),
    FOREIGN KEY(scope,owner_locator) REFERENCES record_namespaces(identity,owner_locator),
    FOREIGN KEY(source_scope,owner_locator) REFERENCES managed_source_owners(scope,locator),
    FOREIGN KEY(scope,parent_id) REFERENCES records(scope,id)
) WITHOUT ROWID;
CREATE TRIGGER edge_namespace_kind BEFORE INSERT ON edges
WHEN NEW.owner_locator IS NOT (SELECT owner_locator FROM record_namespaces WHERE identity=NEW.scope)
BEGIN SELECT RAISE(ABORT,'edge namespace mismatch'); END;
CREATE TRIGGER edge_namespace_update BEFORE UPDATE OF scope,owner_locator ON edges
WHEN NEW.owner_locator IS NOT (SELECT owner_locator FROM record_namespaces WHERE identity=NEW.scope)
BEGIN SELECT RAISE(ABORT,'edge namespace mismatch'); END;
CREATE TABLE admission_targets (
    scope TEXT NOT NULL REFERENCES scopes(identity),
    advancement_id TEXT NOT NULL,
    recorded_revision INTEGER NOT NULL CHECK(recorded_revision > 0),
    payload TEXT NOT NULL,
    capture_format TEXT,
    messages_json TEXT,
    PRIMARY KEY(scope,advancement_id),
    UNIQUE(scope,recorded_revision),
    UNIQUE(scope,advancement_id,recorded_revision)
) WITHOUT ROWID;
CREATE INDEX captured_delivery_metadata ON admission_targets(scope,recorded_revision) WHERE capture_format IS NOT NULL;
-- Transactional metadata index of retained captures, not another source cursor.
-- Schema-23 native coordinate/conflict columns and native-ordering indexes are
-- compatibility residue, not active processing policy. New rows keep optional
-- coordinates NULL and conflict=0. Physical cleanup requires separate migration
-- and rollback design; old native-order builds must not reuse advanced stores.
CREATE TABLE delivery_order (
    scope TEXT NOT NULL, owner_locator TEXT NOT NULL,
    captured_revision INTEGER NOT NULL CHECK(captured_revision>0),
    anchor TEXT NOT NULL CHECK(typeof(anchor)='text' AND length(CAST(anchor AS BLOB)) BETWEEN 1 AND 1024),
    terminal TEXT NOT NULL CHECK(typeof(terminal)='text' AND length(CAST(terminal AS BLOB)) BETWEEN 1 AND 1024),
    parent TEXT CHECK(parent IS NULL OR (typeof(parent)='text' AND length(CAST(parent AS BLOB)) BETWEEN 1 AND 1024)),
    sequence_start TEXT CHECK(sequence_start IS NULL OR (typeof(sequence_start)='text' AND length(sequence_start)=16 AND sequence_start NOT GLOB '*[^0-9a-f]*')),
    sequence_end TEXT CHECK(sequence_end IS NULL OR (typeof(sequence_end)='text' AND length(sequence_end)=16 AND sequence_end NOT GLOB '*[^0-9a-f]*')),
    position_start TEXT CHECK(position_start IS NULL OR (typeof(position_start)='text' AND length(position_start)=16 AND position_start NOT GLOB '*[^0-9a-f]*')),
    position_end TEXT CHECK(position_end IS NULL OR (typeof(position_end)='text' AND length(position_end)=16 AND position_end NOT GLOB '*[^0-9a-f]*')),
    pending INTEGER NOT NULL CHECK(pending IN (0,1)),
    conflict INTEGER NOT NULL CHECK(conflict IN (0,1)),
    PRIMARY KEY(scope,captured_revision),
    FOREIGN KEY(scope,captured_revision) REFERENCES admission_targets(scope,recorded_revision) ON DELETE CASCADE,
    FOREIGN KEY(scope,owner_locator) REFERENCES managed_source_owners(scope,locator)
) WITHOUT ROWID;
CREATE INDEX delivery_order_locator_pending ON delivery_order(owner_locator,pending);
CREATE INDEX delivery_order_anchor ON delivery_order(scope,anchor);
CREATE INDEX delivery_order_terminal ON delivery_order(scope,terminal);
CREATE INDEX delivery_order_parent ON delivery_order(scope,parent);
CREATE INDEX delivery_order_sequence ON delivery_order(scope,sequence_start,sequence_end) WHERE sequence_start IS NOT NULL AND sequence_end IS NOT NULL;
CREATE INDEX delivery_order_position ON delivery_order(scope,position_start,position_end) WHERE position_start IS NOT NULL AND position_end IS NOT NULL;
CREATE INDEX delivery_order_pending ON delivery_order(scope,pending,captured_revision);
CREATE INDEX delivery_order_pending_sequence ON delivery_order(scope,pending,sequence_start);
CREATE INDEX delivery_order_pending_position ON delivery_order(scope,pending,position_start);
CREATE INDEX delivery_order_conflict ON delivery_order(scope) WHERE conflict=1;
-- One immutable initial cut, referencing rather than copying the saved delivery.
CREATE TABLE backfill_boundaries (
    locator TEXT NOT NULL,
    window INTEGER NOT NULL CHECK(typeof(window)='integer' AND window=1),
    scope TEXT NOT NULL,
    advancement_id TEXT NOT NULL,
    captured_revision INTEGER NOT NULL CHECK(typeof(captured_revision)='integer' AND captured_revision>0),
    setup TEXT NOT NULL CHECK(typeof(setup)='text' AND length(CAST(setup AS BLOB))<=4096),
    import_id TEXT NOT NULL UNIQUE CHECK(typeof(import_id)='text' AND length(CAST(import_id AS BLOB))<=128),
    integrity_digest TEXT NOT NULL CHECK(typeof(integrity_digest)='text' AND length(CAST(integrity_digest AS BLOB))=64),
    PRIMARY KEY(locator,window),
    UNIQUE(locator,window,integrity_digest),
    FOREIGN KEY(locator,window) REFERENCES memory_windows(locator,id),
    FOREIGN KEY(scope,locator) REFERENCES managed_source_owners(scope,locator),
    FOREIGN KEY(scope,advancement_id,captured_revision) REFERENCES admission_targets(scope,advancement_id,recorded_revision)
) WITHOUT ROWID;
CREATE TRIGGER backfill_boundary_complete BEFORE INSERT ON backfill_boundaries
WHEN NOT EXISTS(SELECT 1 FROM admission_targets WHERE scope=NEW.scope AND advancement_id=NEW.advancement_id AND recorded_revision=NEW.captured_revision AND capture_format='delivered-messages-json-v1' AND typeof(messages_json)='text')
BEGIN SELECT RAISE(ABORT,'incomplete boundary capture'); END;
CREATE TRIGGER backfill_boundary_immutable BEFORE UPDATE ON backfill_boundaries
BEGIN SELECT RAISE(ABORT,'immutable backfill boundary'); END;
CREATE TRIGGER backfill_capture_immutable BEFORE UPDATE ON admission_targets
WHEN EXISTS(SELECT 1 FROM backfill_boundaries WHERE scope=OLD.scope AND advancement_id=OLD.advancement_id)
BEGIN SELECT RAISE(ABORT,'immutable boundary capture'); END;
-- Immutable prefix selection and original full-read diagnostics. Source bytes,
-- progress and mutable intake status remain solely in the historical store.
CREATE TABLE backfill_import_bindings (
    locator TEXT NOT NULL,
    window INTEGER NOT NULL CHECK(typeof(window)='integer' AND window=1),
    boundary_digest TEXT NOT NULL CHECK(typeof(boundary_digest)='text' AND length(CAST(boundary_digest AS BLOB))=64),
    scope TEXT NOT NULL,
    import_id TEXT NOT NULL,
    prefix TEXT NOT NULL CHECK(typeof(prefix)='text' AND length(CAST(prefix AS BLOB))<=8192),
    original_read TEXT NOT NULL CHECK(typeof(original_read)='text' AND length(CAST(original_read AS BLOB))<=256),
    integrity_digest TEXT NOT NULL CHECK(typeof(integrity_digest)='text' AND length(CAST(integrity_digest AS BLOB))=64),
    destination INTEGER NOT NULL DEFAULT 1 CHECK(destination=1),
    PRIMARY KEY(locator,window),
    UNIQUE(scope,import_id),
    UNIQUE(scope,import_id,locator,window),
    FOREIGN KEY(scope,import_id,destination) REFERENCES historical_import_origins(scope,import_id,destination),
    FOREIGN KEY(locator,window,boundary_digest) REFERENCES backfill_boundaries(locator,window,integrity_digest),
    FOREIGN KEY(scope,locator) REFERENCES managed_source_owners(scope,locator),
    FOREIGN KEY(scope,import_id) REFERENCES historical_imports(scope,import_id)
) WITHOUT ROWID;
CREATE TRIGGER backfill_import_binding_immutable BEFORE UPDATE ON backfill_import_bindings
BEGIN SELECT RAISE(ABORT,'immutable backfill import binding'); END;
CREATE TRIGGER backfill_import_descriptor_immutable BEFORE UPDATE OF scope,import_id,descriptor ON historical_imports
WHEN EXISTS(SELECT 1 FROM backfill_import_bindings WHERE scope=OLD.scope AND import_id=OLD.import_id)
BEGIN SELECT RAISE(ABORT,'immutable backfill import descriptor'); END;
-- Payload-free source output positions. Common graph coordinates are NOT source revisions.
CREATE TABLE historical_owner_outputs (
    scope TEXT NOT NULL, import_id TEXT NOT NULL,
    observer_revision INTEGER NOT NULL CHECK(typeof(observer_revision)='integer' AND observer_revision>0),
    append_ordinal INTEGER NOT NULL CHECK(typeof(append_ordinal)='integer' AND append_ordinal>=0 AND append_ordinal<64),
    owner_locator TEXT NOT NULL, window INTEGER NOT NULL,
    graph_scope TEXT NOT NULL CHECK(graph_scope='owner:'||owner_locator),
    id TEXT NOT NULL,
    graph_revision INTEGER NOT NULL CHECK(typeof(graph_revision)='integer' AND graph_revision>0),
    graph_ordinal INTEGER NOT NULL CHECK(graph_ordinal=append_ordinal),
    encoded_bytes INTEGER NOT NULL CHECK(typeof(encoded_bytes)='integer' AND encoded_bytes>0 AND encoded_bytes<=524288),
    start_ordinal INTEGER NOT NULL CHECK(typeof(start_ordinal)='integer' AND start_ordinal>=0),
    end_ordinal INTEGER NOT NULL CHECK(typeof(end_ordinal)='integer' AND end_ordinal>=start_ordinal),
    fragment_index INTEGER CHECK(fragment_index IS NULL OR (typeof(fragment_index)='integer' AND fragment_index>=0 AND fragment_index<1024 AND start_ordinal=end_ordinal)),
    PRIMARY KEY(scope,import_id,observer_revision,append_ordinal),
    UNIQUE(graph_scope,id),
    FOREIGN KEY(scope,import_id,owner_locator,window) REFERENCES backfill_import_bindings(scope,import_id,locator,window),
    FOREIGN KEY(scope,import_id,start_ordinal) REFERENCES historical_entries(scope,import_id,ordinal),
    FOREIGN KEY(scope,import_id,end_ordinal) REFERENCES historical_entries(scope,import_id,ordinal),
    FOREIGN KEY(scope,import_id,start_ordinal,fragment_index) REFERENCES historical_fragments(scope,import_id,ordinal,fragment_index),
    FOREIGN KEY(scope,owner_locator) REFERENCES managed_source_owners(scope,locator),
    FOREIGN KEY(graph_scope,id,owner_locator,window,graph_revision,graph_ordinal) REFERENCES records(scope,id,owner_locator,birth_window,created_revision,append_ordinal)
) WITHOUT ROWID;
CREATE TRIGGER historical_owner_output_immutable BEFORE UPDATE ON historical_owner_outputs
BEGIN SELECT RAISE(ABORT,'immutable historical output'); END;
-- Startup mode and first actual capture are fixed in the capture transaction.
CREATE TABLE accepted_activations (
    locator TEXT NOT NULL, window INTEGER NOT NULL CHECK(window=1),
    scope TEXT NOT NULL, advancement_id TEXT NOT NULL,
    captured_revision INTEGER NOT NULL CHECK(typeof(captured_revision)='integer' AND captured_revision>0),
    mode TEXT NOT NULL CHECK(mode IN ('history','live')),
    setup TEXT NOT NULL CHECK(typeof(setup)='text' AND length(CAST(setup AS BLOB))<=4096),
    PRIMARY KEY(locator,window), UNIQUE(scope),
    FOREIGN KEY(locator,window) REFERENCES memory_windows(locator,id),
    FOREIGN KEY(scope,locator) REFERENCES managed_source_owners(scope,locator),
    FOREIGN KEY(scope,advancement_id,captured_revision) REFERENCES admission_targets(scope,advancement_id,recorded_revision)
) WITHOUT ROWID;
CREATE TRIGGER accepted_activation_complete BEFORE INSERT ON accepted_activations
WHEN NOT EXISTS(SELECT 1 FROM admission_targets WHERE scope=NEW.scope AND advancement_id=NEW.advancement_id AND recorded_revision=NEW.captured_revision AND capture_format='delivered-messages-json-v1' AND typeof(messages_json)='text')
BEGIN SELECT RAISE(ABORT,'incomplete activation capture'); END;
CREATE TRIGGER accepted_activation_immutable BEFORE UPDATE ON accepted_activations
BEGIN SELECT RAISE(ABORT,'immutable accepted activation'); END;
-- Small examination receipts, including clean-empty. No record or capture bodies.
CREATE TABLE accepted_receipts (
    scope TEXT NOT NULL, owner_locator TEXT NOT NULL, window INTEGER NOT NULL CHECK(window=1),
    ordinal INTEGER NOT NULL CHECK(typeof(ordinal)='integer' AND ordinal>0),
    predecessor INTEGER CHECK(predecessor IS NULL OR predecessor=ordinal-1),
    advancement_id TEXT NOT NULL, captured_revision INTEGER NOT NULL CHECK(captured_revision>0),
    delivery_digest TEXT NOT NULL CHECK(length(delivery_digest)=64),
    batch_id TEXT NOT NULL CHECK(length(CAST(batch_id AS BLOB))<=1024),
    batch_digest TEXT NOT NULL CHECK(length(batch_digest)=64),
    result TEXT NOT NULL CHECK(typeof(result)='text' AND length(CAST(result AS BLOB))<=131072),
    CHECK((ordinal=1 AND predecessor IS NULL) OR (ordinal>1 AND predecessor IS NOT NULL)),
    PRIMARY KEY(scope,ordinal), UNIQUE(scope,captured_revision), UNIQUE(scope,batch_id),
    UNIQUE(owner_locator,window,ordinal),
    FOREIGN KEY(scope) REFERENCES accepted_activations(scope),
    FOREIGN KEY(owner_locator,window) REFERENCES accepted_activations(locator,window),
    FOREIGN KEY(scope,predecessor) REFERENCES accepted_receipts(scope,ordinal),
    FOREIGN KEY(scope,advancement_id,captured_revision) REFERENCES admission_targets(scope,advancement_id,recorded_revision)
) WITHOUT ROWID;
CREATE TRIGGER accepted_receipt_immutable BEFORE UPDATE ON accepted_receipts
BEGIN SELECT RAISE(ABORT,'immutable accepted receipt'); END;
CREATE TRIGGER accepted_capture_immutable BEFORE UPDATE ON admission_targets
WHEN EXISTS(SELECT 1 FROM accepted_activations WHERE scope=OLD.scope AND advancement_id=OLD.advancement_id)
  OR EXISTS(SELECT 1 FROM accepted_receipts WHERE scope=OLD.scope AND advancement_id=OLD.advancement_id)
BEGIN SELECT RAISE(ABORT,'immutable accepted capture'); END;
-- Accepted output metadata, not a second source cursor or a payload copy.
CREATE TABLE accepted_owner_outputs (
    scope TEXT NOT NULL,
    processing_start INTEGER NOT NULL CHECK(processing_start=0),
    observer_revision INTEGER NOT NULL CHECK(typeof(observer_revision)='integer' AND observer_revision>0),
    source_revision INTEGER NOT NULL CHECK(typeof(source_revision)='integer' AND source_revision>captured_revision),
    captured_revision INTEGER NOT NULL CHECK(typeof(captured_revision)='integer' AND captured_revision>0),
    append_ordinal INTEGER NOT NULL CHECK(typeof(append_ordinal)='integer' AND append_ordinal>=0 AND append_ordinal<64),
    owner_locator TEXT NOT NULL, window INTEGER NOT NULL CHECK(window=1),
    graph_scope TEXT NOT NULL CHECK(graph_scope='owner:'||owner_locator), id TEXT NOT NULL,
    graph_revision INTEGER NOT NULL CHECK(typeof(graph_revision)='integer' AND graph_revision>0),
    bounds TEXT NOT NULL CHECK(typeof(bounds)='text' AND length(CAST(bounds AS BLOB))<=1024),
    encoded_bytes INTEGER NOT NULL CHECK(typeof(encoded_bytes)='integer' AND encoded_bytes>0 AND encoded_bytes<=524288),
    PRIMARY KEY(scope,processing_start,observer_revision,append_ordinal),
    UNIQUE(graph_scope,id),
    FOREIGN KEY(scope,owner_locator) REFERENCES managed_source_owners(scope,locator),
    FOREIGN KEY(owner_locator,window) REFERENCES accepted_activations(locator,window),
    FOREIGN KEY(scope,captured_revision) REFERENCES admission_targets(scope,recorded_revision),
    FOREIGN KEY(graph_scope,id,owner_locator,window,graph_revision,append_ordinal) REFERENCES records(scope,id,owner_locator,birth_window,created_revision,append_ordinal)
) WITHOUT ROWID;
CREATE TRIGGER accepted_owner_output_immutable BEFORE UPDATE ON accepted_owner_outputs
BEGIN SELECT RAISE(ABORT,'immutable accepted output'); END;
-- One common Reflector checkpoint per exact stored owner and birth window.
CREATE TABLE owner_reflector_progress (
    locator TEXT NOT NULL, window INTEGER NOT NULL,
    revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>=0),
    payload TEXT NOT NULL CHECK(typeof(payload)='text' AND length(CAST(payload AS BLOB))<=131072),
    PRIMARY KEY(locator,window),
    FOREIGN KEY(locator,window) REFERENCES memory_windows(locator,id)
) WITHOUT ROWID;
CREATE TABLE owner_reflector_examinations (
    locator TEXT NOT NULL, window INTEGER NOT NULL,
    graph_scope TEXT NOT NULL CHECK(graph_scope='owner:'||locator), id TEXT NOT NULL,
    created_revision INTEGER NOT NULL, append_ordinal INTEGER NOT NULL,
    first_reflector_revision INTEGER NOT NULL CHECK(typeof(first_reflector_revision)='integer' AND first_reflector_revision>0),
    PRIMARY KEY(locator,window,id),
    UNIQUE(locator,window,created_revision,append_ordinal),
    FOREIGN KEY(locator,window) REFERENCES owner_reflector_progress(locator,window),
    FOREIGN KEY(graph_scope,id,locator,window,created_revision,append_ordinal) REFERENCES records(scope,id,owner_locator,birth_window,created_revision,append_ordinal)
) WITHOUT ROWID;
CREATE TRIGGER owner_reflector_examination_immutable BEFORE UPDATE ON owner_reflector_examinations
BEGIN SELECT RAISE(ABORT,'immutable first examination'); END;
CREATE TABLE source_bindings (
    scope TEXT NOT NULL, id TEXT NOT NULL, origin TEXT NOT NULL,
    PRIMARY KEY(scope,id),
    FOREIGN KEY(scope,id) REFERENCES sources(scope,id) ON DELETE CASCADE
) WITHOUT ROWID;
-- Exact typed lineage binding, including origin. One bare source ID cannot
-- acquire a second meaning even when all of its bare metadata is unchanged.
CREATE TABLE terminal_bindings (
    scope TEXT NOT NULL, id TEXT NOT NULL,
    reference TEXT NOT NULL CHECK(typeof(reference)='text' AND length(CAST(reference AS BLOB))<=131072),
    PRIMARY KEY(scope,id),
    UNIQUE(scope,id,reference),
    FOREIGN KEY(scope,id) REFERENCES sources(scope,id) ON DELETE CASCADE
) WITHOUT ROWID;
CREATE TABLE record_positions (
    scope TEXT NOT NULL, id TEXT NOT NULL,
    processing_start INTEGER NOT NULL CHECK(typeof(processing_start)='integer' AND processing_start>=0),
    bounds TEXT NOT NULL,
    origin TEXT NOT NULL CHECK(origin IN ('observer','reflector','maintenance')),
    owner_locator TEXT,
    owner_integrity TEXT,
    CHECK((owner_locator IS NULL AND owner_integrity IS NULL) OR (owner_locator IS NOT NULL AND typeof(owner_integrity)='text' AND length(owner_integrity)=64)),
    PRIMARY KEY(scope,id),
    FOREIGN KEY(scope,id) REFERENCES records(scope,id) ON DELETE CASCADE,
    FOREIGN KEY(scope,owner_locator) REFERENCES record_namespaces(identity,owner_locator),
    FOREIGN KEY(owner_locator,processing_start) REFERENCES memory_windows(locator,id)
) WITHOUT ROWID;
CREATE TRIGGER position_namespace_kind BEFORE INSERT ON record_positions
WHEN NOT EXISTS(SELECT 1 FROM records WHERE scope=NEW.scope AND id=NEW.id AND owner_locator IS NEW.owner_locator AND (NEW.owner_locator IS NULL OR birth_window=NEW.processing_start))
BEGIN SELECT RAISE(ABORT,'position namespace mismatch'); END;
CREATE TRIGGER owner_position_immutable BEFORE UPDATE ON record_positions WHEN OLD.owner_locator IS NOT NULL OR NEW.owner_locator IS NOT NULL
BEGIN SELECT RAISE(ABORT,'immutable owner position'); END;
CREATE TABLE stage_progress (
    scope TEXT NOT NULL REFERENCES scopes(identity) ON DELETE CASCADE,
    processing_start INTEGER NOT NULL CHECK(typeof(processing_start)='integer' AND processing_start>=0),
    stage TEXT NOT NULL CHECK(stage IN ('observer','reflector')),
    revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>=0),
    cursor TEXT NOT NULL,
    last_batch_id TEXT, last_batch_digest TEXT, last_result TEXT,
    CHECK((revision=0 AND last_batch_id IS NULL AND last_batch_digest IS NULL AND last_result IS NULL)
       OR (revision>0 AND last_batch_id IS NOT NULL AND last_batch_digest IS NOT NULL AND last_result IS NOT NULL)),
    PRIMARY KEY(scope,processing_start,stage)
) WITHOUT ROWID;
CREATE INDEX record_positions_window ON record_positions(scope,processing_start,id);
CREATE TABLE maintenance_attempts (
    scope TEXT NOT NULL, processing_start INTEGER NOT NULL,
    kind INTEGER NOT NULL CHECK(kind IN (0,1)),
    attempt_id TEXT NOT NULL, attempt_revision INTEGER NOT NULL CHECK(attempt_revision>0),
    trigger_digest TEXT NOT NULL, descriptor TEXT NOT NULL,
    outcome TEXT NOT NULL CHECK(outcome IN ('started','failed','no_progress','completed')),
    batch_id TEXT,
    owner_locator TEXT,
    PRIMARY KEY(scope,processing_start,kind,attempt_id),
    UNIQUE(scope,processing_start,kind,attempt_revision),
    UNIQUE(scope,processing_start,kind,trigger_digest),
    FOREIGN KEY(scope) REFERENCES record_namespaces(identity),
    FOREIGN KEY(scope,owner_locator) REFERENCES record_namespaces(identity,owner_locator),
    FOREIGN KEY(owner_locator,processing_start) REFERENCES memory_windows(locator,id)
) WITHOUT ROWID;
CREATE TRIGGER maintenance_attempt_namespace BEFORE INSERT ON maintenance_attempts
WHEN NOT EXISTS(SELECT 1 FROM record_namespaces WHERE identity=NEW.scope AND owner_locator IS NEW.owner_locator)
 OR (NEW.owner_locator IS NULL AND (SELECT count(*) FROM stage_progress WHERE scope=NEW.scope AND processing_start=NEW.processing_start)!=2)
BEGIN SELECT RAISE(ABORT,'attempt namespace window mismatch'); END;
CREATE TRIGGER maintenance_attempt_binding BEFORE UPDATE OF scope,processing_start,owner_locator ON maintenance_attempts
BEGIN SELECT RAISE(ABORT,'immutable attempt binding'); END;
CREATE TABLE maintenance_batches (
    scope TEXT NOT NULL, processing_start INTEGER NOT NULL, batch_id TEXT NOT NULL,
    committed_revision INTEGER NOT NULL CHECK(committed_revision>0),
    digest TEXT NOT NULL, result TEXT NOT NULL,
    owner_locator TEXT,
    PRIMARY KEY(scope,processing_start,batch_id),
    UNIQUE(scope,committed_revision),
    FOREIGN KEY(scope) REFERENCES record_namespaces(identity),
    FOREIGN KEY(scope,owner_locator) REFERENCES record_namespaces(identity,owner_locator),
    FOREIGN KEY(owner_locator,processing_start) REFERENCES memory_windows(locator,id)
) WITHOUT ROWID;
-- A durable publication must remain independently locatable even when its
-- mutable attempt receipt loses batch_id. Guard malformed result bodies so
-- exact typed readers, rather than index maintenance, diagnose corruption.
CREATE UNIQUE INDEX maintenance_batches_trigger ON maintenance_batches(
    scope,processing_start,
    json_extract(CASE WHEN json_valid(result) THEN result END,'$.attempt.kind'),
    json_extract(CASE WHEN json_valid(result) THEN result END,'$.attempt.trigger_digest')
);
CREATE TRIGGER maintenance_batch_namespace BEFORE INSERT ON maintenance_batches
WHEN NOT EXISTS(SELECT 1 FROM record_namespaces WHERE identity=NEW.scope AND owner_locator IS NEW.owner_locator)
 OR (NEW.owner_locator IS NULL AND (SELECT count(*) FROM stage_progress WHERE scope=NEW.scope AND processing_start=NEW.processing_start)!=2)
BEGIN SELECT RAISE(ABORT,'batch namespace window mismatch'); END;
CREATE TRIGGER maintenance_batch_binding BEFORE UPDATE OF scope,processing_start,owner_locator ON maintenance_batches
BEGIN SELECT RAISE(ABORT,'immutable batch binding'); END;
CREATE TABLE membership_events (
    scope TEXT NOT NULL, processing_start INTEGER NOT NULL, record_id TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK(revision>0), ordinal INTEGER NOT NULL CHECK(ordinal>=0 AND ordinal<64),
    batch_id TEXT NOT NULL, action TEXT NOT NULL,
    PRIMARY KEY(scope,processing_start,revision,ordinal),
    UNIQUE(scope,processing_start,batch_id,record_id),
    FOREIGN KEY(scope,record_id) REFERENCES records(scope,id),
    FOREIGN KEY(scope,processing_start,batch_id) REFERENCES maintenance_batches(scope,processing_start,batch_id)
) WITHOUT ROWID;
CREATE INDEX membership_events_latest ON membership_events(scope,processing_start,record_id,revision DESC,ordinal DESC);
-- Immutable selection metadata and its independent per-window head.
CREATE TABLE projection_manifests (
    scope TEXT NOT NULL REFERENCES scopes(identity),
    selection_id TEXT NOT NULL,
    processing_start INTEGER NOT NULL CHECK(typeof(processing_start)='integer' AND processing_start>=0),
    selection_revision INTEGER NOT NULL CHECK(typeof(selection_revision)='integer' AND selection_revision>0),
    digest TEXT NOT NULL,
    manifest TEXT NOT NULL,
    PRIMARY KEY(scope,selection_id),
    UNIQUE(scope,processing_start,selection_revision),
    UNIQUE(scope,processing_start,selection_id,selection_revision,digest)
) WITHOUT ROWID;
CREATE TABLE projection_heads (
    scope TEXT NOT NULL,
    processing_start INTEGER NOT NULL CHECK(typeof(processing_start)='integer' AND processing_start>=0),
    selection_id TEXT NOT NULL,
    selection_revision INTEGER NOT NULL CHECK(typeof(selection_revision)='integer' AND selection_revision>0),
    digest TEXT NOT NULL,
    PRIMARY KEY(scope,processing_start),
    FOREIGN KEY(scope,processing_start,selection_id,selection_revision,digest)
      REFERENCES projection_manifests(scope,processing_start,selection_id,selection_revision,digest)
) WITHOUT ROWID;
-- Immutable per-addition examination attachments belong to their batch, not a
-- progress service. Reflection additions have no observation examination claim.
CREATE TABLE maintenance_examination (
    scope TEXT NOT NULL, record_id TEXT NOT NULL, processing_start INTEGER NOT NULL,
    batch_id TEXT NOT NULL, evidence TEXT NOT NULL,
    PRIMARY KEY(scope,record_id),
    FOREIGN KEY(scope,record_id) REFERENCES records(scope,id),
    FOREIGN KEY(scope,processing_start,batch_id) REFERENCES maintenance_batches(scope,processing_start,batch_id)
) WITHOUT ROWID;
";
