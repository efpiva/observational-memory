//! Initial-cut metadata only. No source acquisition, import adoption or work start.
#[cfg(test)]
mod tests;
use super::*;
use serde::Deserialize;
use sha2::{Digest, Sha256};

pub const BACKFILL_SOURCE_FORMAT: &str = "openclaw-2026.11.5/retained-events-v1";
const MAX_SETUP_BYTES: usize = 4096;

/// Immutable identities supplied by the opt-in caller, not policy authority.
/// The cutoff is an already computed absolute signed-i64 timestamp, never a clock.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackfillSetup {
    pub setup_id: String,
    pub profile_id: String,
    pub config_id: String,
    pub source_format: String,
    pub lookback_cutoff_ms: Option<i64>,
}
impl BackfillSetup {
    pub(super) fn validate(&self) -> Result<()> {
        if ![&self.setup_id, &self.profile_id, &self.config_id]
            .into_iter()
            .all(|id| valid_id(id))
            || self.source_format != BACKFILL_SOURCE_FORMAT
        {
            return Err(invalid(ValidationError::InvalidAdmission));
        }
        encoded_size(self, MAX_SETUP_BYTES).map(|_| ())
    }
}

/// Verified immutable metadata, not permission to read source bodies.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BackfillBoundary {
    pub owner: MemoryOwnerIdentity,
    pub window: MemoryWindowId,
    pub capture_scope: ScopeIdentity,
    pub recorded_revision: u64,
    pub target: AdmissionTarget,
    pub capture_format: String,
    pub setup: BackfillSetup,
    /// Reserved identity only. No import is created, selected or adopted here.
    pub import_id: String,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackfillUnavailable {
    PostResetWindow,
    PriorExaminationOrResults,
    UnboundDuplicate,
    ImportIdentityCollision,
}
#[derive(Clone, PartialEq, Eq)]
pub enum BackfillSetupOutcome {
    Bound {
        boundary: BackfillBoundary,
        /// Saved configuration wins. A changed valid proposal cannot rewrite it.
        proposed_setup_matches: bool,
    },
    Unavailable(BackfillUnavailable),
}
#[derive(Clone, PartialEq, Eq)]
pub struct BackfillCaptureOutcome {
    pub capture: AdmissionOutcome,
    pub setup: BackfillSetupOutcome,
}
macro_rules! protected_debug { ($($t:ty),+) => { $(impl fmt::Debug for $t {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(concat!(stringify!($t), "(<protected>)"))
    }
})+ }; }
protected_debug!(
    BackfillSetup,
    BackfillBoundary,
    BackfillSetupOutcome,
    BackfillCaptureOutcome
);
mod selection;
pub use selection::*;

pub(super) struct Request<'a> {
    pub expected: &'a MemoryOwnerBinding,
    pub setup: &'a BackfillSetup,
}
impl Request<'_> {
    pub fn validate(&self) -> Result<()> {
        self.expected.owner.validate()?;
        self.setup.validate()
    }
}
fn context(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    expected: &MemoryOwnerBinding,
) -> Result<String> {
    let actual = owner::read_binding(c, scope, key)?;
    if actual != *expected {
        return Err(StoreError::ReadBindingMismatch);
    }
    NativeSessionLocator::from_scope(scope).key()
}
fn import_id(owner: &MemoryOwnerIdentity, window: MemoryWindowId) -> Result<String> {
    let mut hash = Sha256::new();
    hash.update(b"om-initial-history-identity-v1\0");
    hash.update(encode(&(owner, window))?.as_bytes());
    Ok(format!("initial-history-{:x}", hash.finalize()))
}
fn digest(boundary: &BackfillBoundary) -> Result<String> {
    let mut hash = Sha256::new();
    hash.update(b"om-initial-history-boundary-v1\0");
    hash.update(encode(boundary)?.as_bytes());
    Ok(format!("{:x}", hash.finalize()))
}

impl MemoryStore {
    /// Opt-in only. Uses the identical validated capture/duplicate transaction.
    pub fn capture_turn_with_backfill(
        &mut self,
        target: &AdmissionTarget,
        capture_format: &str,
        messages_json: &str,
        expected: &MemoryOwnerBinding,
        setup: &BackfillSetup,
    ) -> Result<BackfillCaptureOutcome> {
        let (capture, setup) = self.capture_turn_inner(
            target,
            capture_format,
            messages_json,
            Some(Request { expected, setup }),
            None,
            &mut None,
        )?;
        Ok(BackfillCaptureOutcome {
            capture,
            setup: setup.ok_or(StoreError::InvalidStoredData)?,
        })
    }
    /// Exact active owner/window. Stale window requests fail, even after reset.
    pub fn read_backfill_boundary(
        &self,
        expected: &MemoryOwnerBinding,
    ) -> Result<Option<BackfillBoundary>> {
        self.require_managed()?;
        expected.owner.validate()?;
        let tx = self.connection.unchecked_transaction()?;
        let locator = context(&tx, &self.scope, &self.scope_key, expected)?;
        let result = read(&tx, &locator, &expected.owner, expected.active_window)?;
        tx.commit()?;
        Ok(result)
    }
    /// Explicit archive metadata only. Does not reactivate the archived window.
    pub fn read_archived_backfill_boundary(
        &self,
        expected: &MemoryOwnerIdentity,
        window: MemoryWindowId,
    ) -> Result<Option<BackfillBoundary>> {
        self.require_managed()?;
        expected.validate()?;
        let tx = self.connection.unchecked_transaction()?;
        let actual = owner::read_binding(&tx, &self.scope, &self.scope_key)?;
        if actual.owner != *expected || window >= actual.active_window {
            return Err(StoreError::ReadBindingMismatch);
        }
        let locator = NativeSessionLocator::from_scope(&self.scope).key()?;
        let result = read(&tx, &locator, expected, window)?;
        tx.commit()?;
        Ok(result)
    }
}

/// Invoked before capture insertion too: a wrong active binding cannot save work.
pub(super) fn check_request(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    request: &Request<'_>,
) -> Result<()> {
    context(c, scope, key, request.expected).map(|_| ())
}

pub(super) fn capture_effect(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    target: &AdmissionTarget,
    revision: u64,
    newly_recorded: bool,
    request: &Request<'_>,
) -> Result<BackfillSetupOutcome> {
    let locator = context(c, scope, key, request.expected)?;
    let expected = request.expected;
    if let Some(boundary) = read(c, &locator, &expected.owner, expected.active_window)? {
        return Ok(BackfillSetupOutcome::Bound {
            proposed_setup_matches: boundary.setup == *request.setup,
            boundary,
        });
    }
    let live_selected: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM accepted_activations WHERE locator=?1 AND mode='live')",
        [&locator],
        |r| r.get(0),
    )?;
    let unavailable = if live_selected {
        Some(BackfillUnavailable::PriorExaminationOrResults)
    } else if expected.active_window != MemoryWindowId::INITIAL {
        Some(BackfillUnavailable::PostResetWindow)
    } else if examined(c, &locator)? {
        Some(BackfillUnavailable::PriorExaminationOrResults)
    } else if !newly_recorded {
        Some(BackfillUnavailable::UnboundDuplicate)
    } else {
        None
    };
    if let Some(reason) = unavailable {
        return Ok(BackfillSetupOutcome::Unavailable(reason));
    }
    let import_id = import_id(&expected.owner, expected.active_window)?;
    // Never adopt an unattached import, even one whose ID matches perfectly.
    let collision: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM historical_imports h JOIN scopes s ON s.identity=h.scope WHERE s.managed_locator=?1 AND h.import_id=?2)",
        params![locator, import_id], |r| r.get(0),
    )?;
    if collision {
        return Ok(BackfillSetupOutcome::Unavailable(
            BackfillUnavailable::ImportIdentityCollision,
        ));
    }
    let boundary = BackfillBoundary {
        owner: expected.owner.clone(),
        window: expected.active_window,
        capture_scope: scope.clone(),
        recorded_revision: revision,
        target: target.clone(),
        capture_format: CAPTURE_FORMAT.into(),
        setup: request.setup.clone(),
        import_id,
    };
    c.execute(
        "INSERT INTO backfill_boundaries(locator,window,scope,advancement_id,captured_revision,setup,import_id,integrity_digest) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
        params![locator, boundary.window.get() as i64, key, target.advancement_id, revision as i64, encode(request.setup)?, boundary.import_id, digest(&boundary)?],
    )?;
    progress::installed::bind_history(c, key, &boundary)?;
    // Verify through the same metadata path used after restart before commit.
    if read(c, &locator, &expected.owner, expected.active_window)?.as_ref() != Some(&boundary) {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(BackfillSetupOutcome::Bound {
        boundary,
        proposed_setup_matches: true,
    })
}

pub(super) fn examined(c: &Connection, locator: &str) -> Result<bool> {
    // Check BOTH association directions across the whole owner, not just this
    // generation. Missing metadata is corruption, never eligibility evidence.
    let bad_association: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM scopes s LEFT JOIN managed_source_owners o ON o.scope=s.identity WHERE s.managed_locator=?1 AND o.locator IS NOT ?1) OR EXISTS(SELECT 1 FROM managed_source_owners o LEFT JOIN scopes s ON s.identity=o.scope WHERE o.locator=?1 AND s.managed_locator IS NOT ?1)",
        [locator], |r| r.get(0),
    )?;
    if bad_association {
        return Err(StoreError::InvalidStoredData);
    }
    // A clean-empty commit still increments stage revision. Never infer absence
    // of examination from absence of records. Installed historical publication
    // uses historical_progress below. Future independent common stage cursors
    // MUST extend this guard when introduced.
    let prior: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM records WHERE scope='owner:'||?1) OR EXISTS(SELECT 1 FROM memory_owners WHERE locator=?1 AND graph_revision!=0) OR EXISTS(SELECT 1 FROM scopes s WHERE s.managed_locator=?1 AND (s.processing_start!=0 OR s.processed_through!=0 OR EXISTS(SELECT 1 FROM records r WHERE r.scope=s.identity) OR EXISTS(SELECT 1 FROM maintenance_batches b WHERE b.scope=s.identity) OR EXISTS(SELECT 1 FROM stage_progress p WHERE p.scope=s.identity AND p.revision!=0) OR EXISTS(SELECT 1 FROM historical_progress p WHERE p.scope=s.identity AND p.revision!=0) OR EXISTS(SELECT 1 FROM historical_records r WHERE r.scope=s.identity) OR EXISTS(SELECT 1 FROM historical_dispositions d WHERE d.scope=s.identity) OR EXISTS(SELECT 1 FROM historical_fragments f WHERE f.scope=s.identity AND f.observer_revision IS NOT NULL)))",
        [locator], |r| r.get(0),
    )?;
    if prior {
        return Ok(true);
    }
    // Prove the unexamined initial state using the existing source/window
    // validators, rather than treating missing or malformed metadata as fresh.
    let mut statement = c.prepare("SELECT CASE WHEN typeof(identity)='text' AND length(CAST(identity AS BLOB))<=16384 THEN identity END FROM scopes WHERE managed_locator=?1")?;
    let mut rows = statement.query([locator])?;
    while let Some(row) = rows.next()? {
        let key: String = row.get(0).map_err(|_| StoreError::InvalidStoredData)?;
        let scope: ScopeIdentity = decode(&key)?;
        owner::read_binding(c, &scope, &key)?;
        progress::validate_window(c, &key, 0)?;
    }
    Ok(false)
}

/// Bounded joined metadata only. Deliberately never SELECTs messages_json, not
/// even to validate its JSON. Completeness is pinned on insertion and immutable
/// capture references prohibit later updates/deletion under normal SQL rules.
pub(super) fn read(
    c: &Connection,
    locator: &str,
    expected: &MemoryOwnerIdentity,
    window: MemoryWindowId,
) -> Result<Option<BackfillBoundary>> {
    let mut stmt = c.prepare(
        "SELECT CASE WHEN typeof(b.scope)='text' AND length(CAST(b.scope AS BLOB))<=16384 THEN b.scope END, CASE WHEN typeof(b.advancement_id)='text' AND length(CAST(b.advancement_id AS BLOB))<=1024 THEN b.advancement_id END, b.captured_revision, CASE WHEN typeof(b.setup)='text' AND length(CAST(b.setup AS BLOB))<=4096 THEN b.setup END, CASE WHEN typeof(b.import_id)='text' AND length(CAST(b.import_id AS BLOB))<=128 THEN b.import_id END, CASE WHEN typeof(b.integrity_digest)='text' AND length(CAST(b.integrity_digest AS BLOB))=64 THEN b.integrity_digest END, a.recorded_revision, CASE WHEN typeof(a.payload)='text' AND length(CAST(a.payload AS BLOB))<=32768 THEN a.payload END, CASE WHEN typeof(a.capture_format)='text' AND length(CAST(a.capture_format AS BLOB))<=64 THEN a.capture_format END FROM backfill_boundaries b LEFT JOIN admission_targets a ON a.scope=b.scope AND a.advancement_id=b.advancement_id WHERE b.locator=?1 AND b.window=?2",
    )?;
    let mut rows = stmt.query(params![locator, window.get() as i64])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let text = |i| {
        row.get::<_, String>(i)
            .map_err(|_| StoreError::InvalidStoredData)
    };
    let key = text(0)?;
    let id = text(1)?;
    let rev: i64 = row.get(2).map_err(|_| StoreError::InvalidStoredData)?;
    let setup: BackfillSetup = decode(&text(3)?)?;
    setup
        .validate()
        .map_err(|_| StoreError::InvalidStoredData)?;
    let source_scope: ScopeIdentity = decode(&key)?;
    let binding = owner::read_binding(c, &source_scope, &key)?;
    let capture_revision: i64 = row.get(6).map_err(|_| StoreError::InvalidStoredData)?;
    let target: AdmissionTarget = decode(&text(7)?)?;
    crate::admission::validate(&target, &source_scope)
        .map_err(|_| StoreError::InvalidStoredData)?;
    let result = BackfillBoundary {
        owner: binding.owner,
        window,
        capture_scope: source_scope,
        recorded_revision: u64::try_from(rev).map_err(|_| StoreError::InvalidStoredData)?,
        target,
        capture_format: text(8)?,
        setup,
        import_id: text(4)?,
    };
    if window != MemoryWindowId::INITIAL
        || result.owner != *expected
        || NativeSessionLocator::from_scope(&result.capture_scope).key()? != locator
        || rev <= 0
        || rev != capture_revision
        || result.recorded_revision > admission_revision(c, &key)?
        || result.target.advancement_id != id
        || result.capture_format != CAPTURE_FORMAT
        || result.import_id != import_id(expected, window)?
        || digest(&result)? != text(5)?
    {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(Some(result))
}
