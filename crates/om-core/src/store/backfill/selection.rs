//! Immutable installed-prefix association. No acquisition or native snapshot proof.
use super::*;

pub const MAX_BACKFILL_READ_BYTES: u64 = 256 * 1024 * 1024;
pub const MAX_BACKFILL_IMPORT_METADATA_BYTES: usize = 128 * 1024;

/// The immutable pre-admission cut, excluding the admission itself.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackfillPrefixExtent {
    pub end_ordinal_exclusive: u64,
    pub boundary_entry_id: String,
    /// UTF-8 bytes with one LF per prefix event.
    pub prefix_encoded_bytes: u64,
}
/// Original full-reader extent only, not a suffix digest or snapshot identity.
/// A valid later acquisition can have different diagnostics for the same prefix.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackfillReadDiagnostics {
    pub retained_event_count: u64,
    pub retained_encoded_bytes: u64,
}
/// Authority-neutral association and real existing intake status at one read cut.
/// Storage status makes no examination, coverage or caught-up claim.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackfillImportBinding {
    pub boundary: BackfillBoundary,
    pub prefix: BackfillPrefixExtent,
    pub original_read: BackfillReadDiagnostics,
    pub storage: HistoricalImportStatus,
}
#[derive(Clone, PartialEq, Eq)]
pub struct BackfillImportOutcome {
    pub outcome: HistoricalIntakeOutcome,
    pub binding: BackfillImportBinding,
}
protected_debug!(
    BackfillPrefixExtent,
    BackfillReadDiagnostics,
    BackfillImportBinding,
    BackfillImportOutcome
);

fn validate_selection(
    boundary: &BackfillBoundary,
    descriptor: &HistoricalImportDescriptor,
    prefix: &BackfillPrefixExtent,
    diagnostics: &BackfillReadDiagnostics,
) -> Result<()> {
    if descriptor.scope.native_generation.is_some()
        || descriptor.import_id != boundary.import_id
        || descriptor.source_format != BACKFILL_SOURCE_FORMAT
        || prefix.boundary_entry_id != boundary.target.admission.anchor.entry_id
        || prefix.end_ordinal_exclusive != descriptor.expected_event_count
        || prefix.prefix_encoded_bytes != descriptor.expected_encoded_bytes
    {
        return Err(invalid(ValidationError::SourceConflict));
    }
    if diagnostics.retained_event_count > MAX_HISTORICAL_EVENTS
        || diagnostics.retained_encoded_bytes > MAX_BACKFILL_READ_BYTES
    {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    // Checked subtraction enforces strict exclusion of the admission. Both
    // prefix and suffix are LF-framed objects, each at least three bytes.
    let suffix_events = diagnostics
        .retained_event_count
        .checked_sub(prefix.end_ordinal_exclusive)
        .filter(|n| *n > 0)
        .ok_or_else(|| invalid(ValidationError::InvalidSource))?;
    let suffix_bytes = diagnostics
        .retained_encoded_bytes
        .checked_sub(prefix.prefix_encoded_bytes)
        .ok_or_else(|| invalid(ValidationError::InvalidSource))?;
    let min_suffix = suffix_events
        .checked_mul(3)
        .ok_or_else(|| invalid(ValidationError::InvalidSource))?;
    if suffix_bytes < min_suffix
        || (descriptor.expected_event_count == 0
            && descriptor.snapshot_digest != format!("{:x}", Sha256::digest(b"")))
    {
        return Err(invalid(ValidationError::InvalidSource));
    }
    encoded_size(prefix, 8192)?;
    encoded_size(diagnostics, 256)?;
    Ok(())
}
fn selection_digest(binding: &BackfillImportBinding) -> Result<String> {
    // Mutable intake counts/seal state are deliberately NOT selection identity.
    let immutable = (
        &binding.boundary,
        &binding.storage.descriptor,
        &binding.prefix,
        &binding.original_read,
    );
    encoded_size(&immutable, MAX_BACKFILL_IMPORT_METADATA_BYTES)?;
    Ok(format!(
        "{:x}",
        Sha256::new()
            .chain_update(b"om-backfill-import-selection-v1\0")
            .chain_update(encode(&immutable)?.as_bytes())
            .finalize()
    ))
}

/// Metadata-only association for the common owner/window Reflector.
pub(in crate::store) fn owner_link(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    expected: &MemoryOwnerBinding,
) -> Result<Option<BackfillImportBinding>> {
    let locator = context(c, scope, key, expected)?;
    let boundary = read(c, &locator, &expected.owner, expected.active_window)?;
    read_link(c, &locator, expected, boundary.as_ref())
}

impl MemoryStore {
    /// Bind on the separately acquired null-generation historical-source handle.
    /// The caller owns selection/source/host authorization. No event is read here.
    pub fn bind_backfill_import(
        &mut self,
        expected: &MemoryOwnerBinding,
        boundary: &BackfillBoundary,
        descriptor: &HistoricalImportDescriptor,
        prefix: &BackfillPrefixExtent,
        diagnostics: &BackfillReadDiagnostics,
    ) -> Result<BackfillImportOutcome> {
        self.require_managed()?;
        expected.owner.validate()?;
        history::validate_descriptor(descriptor, &self.scope)?;
        encoded_size(boundary, MAX_BACKFILL_IMPORT_METADATA_BYTES)?;
        validate_selection(boundary, descriptor, prefix, diagnostics)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let locator = context(&tx, &self.scope, &self.scope_key, expected)?;
        let saved_boundary = read(&tx, &locator, &expected.owner, expected.active_window)?
            .ok_or(StoreError::ReadBindingMismatch)?;
        if saved_boundary != *boundary {
            return Err(StoreError::ReadBindingMismatch);
        }
        if let Some(binding) = read_link(&tx, &locator, expected, Some(&saved_boundary))? {
            if binding.storage.descriptor != *descriptor || binding.prefix != *prefix {
                return Err(invalid(ValidationError::SourceConflict));
            }
            // Return ORIGINAL read diagnostics even after valid suffix growth.
            // Never reset the import, reread bodies or ask for reprocessing.
            tx.commit()?;
            return Ok(BackfillImportOutcome {
                outcome: HistoricalIntakeOutcome::Duplicate,
                binding,
            });
        }
        // Positive absence over the whole owner also catches collisions created
        // after the initial capture anchor, including an old detached generation.
        let collision: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM historical_imports h JOIN scopes s ON s.identity=h.scope WHERE s.managed_locator=?1 AND h.import_id=?2)",
            params![locator, descriptor.import_id], |r| r.get(0),
        )?;
        if collision {
            return Err(invalid(ValidationError::SourceConflict));
        }
        history::initialize_import(
            &tx,
            &self.scope_key,
            descriptor,
            history::ImportDestination::Installed,
        )?;
        let storage =
            history::read_status(&tx, &self.scope_key, &descriptor.import_id, &self.scope)?
                .ok_or(StoreError::InvalidStoredData)?;
        if storage.descriptor != *descriptor
            || storage.stored_event_count != 0
            || storage.stored_encoded_bytes != 0
            || storage.sealed
        {
            return Err(StoreError::InvalidStoredData);
        }
        let binding = BackfillImportBinding {
            boundary: saved_boundary,
            prefix: prefix.clone(),
            original_read: diagnostics.clone(),
            storage,
        };
        tx.execute(
            "INSERT INTO backfill_import_bindings(locator,window,boundary_digest,scope,import_id,prefix,original_read,integrity_digest) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
            params![locator, expected.active_window.get() as i64, digest(boundary)?, self.scope_key, descriptor.import_id, encode(prefix)?, encode(diagnostics)?, selection_digest(&binding)?],
        )?;
        if read_link(&tx, &locator, expected, Some(boundary))?.as_ref() != Some(&binding) {
            return Err(StoreError::InvalidStoredData);
        }
        tx.commit()?;
        Ok(BackfillImportOutcome {
            outcome: HistoricalIntakeOutcome::Stored,
            binding,
        })
    }

    /// One bounded deferred read of the exact current managed owner/window.
    /// Reconstructs the association, not authority to acquire or process its source.
    pub fn read_backfill_import(
        &self,
        expected: &MemoryOwnerBinding,
    ) -> Result<Option<BackfillImportBinding>> {
        self.require_managed()?;
        expected.owner.validate()?;
        let tx = self.connection.unchecked_transaction()?;
        let locator = context(&tx, &self.scope, &self.scope_key, expected)?;
        let boundary = read(&tx, &locator, &expected.owner, expected.active_window)?;
        let result = read_link(&tx, &locator, expected, boundary.as_ref())?;
        tx.commit()?;
        Ok(result)
    }
}

pub(in crate::store) fn checked_import(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    expected: &MemoryOwnerBinding,
    descriptor: &HistoricalImportDescriptor,
) -> Result<BackfillImportBinding> {
    let locator = context(c, scope, key, expected)?;
    let boundary = read(c, &locator, &expected.owner, expected.active_window)?;
    let binding = read_link(c, &locator, expected, boundary.as_ref())?
        .ok_or(StoreError::ReadBindingMismatch)?;
    if binding.storage.descriptor != *descriptor || !binding.storage.sealed {
        return Err(StoreError::ReadBindingMismatch);
    }
    Ok(binding)
}

fn read_link(
    c: &Connection,
    locator: &str,
    expected: &MemoryOwnerBinding,
    boundary: Option<&BackfillBoundary>,
) -> Result<Option<BackfillImportBinding>> {
    let mut statement = c.prepare(
        "SELECT CASE WHEN typeof(scope)='text' AND length(CAST(scope AS BLOB))<=16384 THEN scope END, CASE WHEN typeof(import_id)='text' AND length(CAST(import_id AS BLOB))<=128 THEN import_id END, CASE WHEN typeof(prefix)='text' AND length(CAST(prefix AS BLOB))<=8192 THEN prefix END, CASE WHEN typeof(original_read)='text' AND length(CAST(original_read AS BLOB))<=256 THEN original_read END, CASE WHEN typeof(boundary_digest)='text' AND length(CAST(boundary_digest AS BLOB))=64 THEN boundary_digest END, CASE WHEN typeof(integrity_digest)='text' AND length(CAST(integrity_digest AS BLOB))=64 THEN integrity_digest END FROM backfill_import_bindings WHERE locator=?1 AND window=?2",
    )?;
    let mut rows = statement.query(params![locator, expected.active_window.get() as i64])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let text = |i| {
        row.get::<_, String>(i)
            .map_err(|_| StoreError::InvalidStoredData)
    };
    let boundary = boundary.ok_or(StoreError::InvalidStoredData)?;
    let key = text(0)?;
    let id = text(1)?;
    let scope: ScopeIdentity = decode(&key)?;
    let source_binding = owner::read_binding(c, &scope, &key)?;
    if source_binding != *expected || digest(boundary)? != text(4)? {
        return Err(StoreError::InvalidStoredData);
    }
    let storage =
        history::read_status(c, &key, &id, &scope)?.ok_or(StoreError::InvalidStoredData)?;
    if history::import_destination(c, &key, &storage.descriptor)?
        != history::ImportDestination::Installed
    {
        return Err(StoreError::InvalidStoredData);
    }
    let binding = BackfillImportBinding {
        boundary: boundary.clone(),
        prefix: decode(&text(2)?)?,
        original_read: decode(&text(3)?)?,
        storage,
    };
    validate_selection(
        boundary,
        &binding.storage.descriptor,
        &binding.prefix,
        &binding.original_read,
    )
    .map_err(|_| StoreError::InvalidStoredData)?;
    if selection_digest(&binding)? != text(5)? {
        return Err(StoreError::InvalidStoredData);
    }
    encoded_size(&binding, MAX_BACKFILL_IMPORT_METADATA_BYTES)?;
    Ok(Some(binding))
}
