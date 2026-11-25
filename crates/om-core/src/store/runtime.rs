//! Managed persistence identities and captured input. No host authorization or ACK.
use super::*;
use serde::Deserialize;
use sha2::{Digest, Sha256};

#[derive(Debug, PartialEq, Eq)]
pub enum LocatorRetirement {
    Retired,
    AlreadyRetired,
}

#[derive(Debug, PartialEq, Eq)]
pub enum LocatorReset {
    Reset,
    NotFound,
}
/// Complete protected metadata at one committed store cut, not projection authority.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionState {
    pub scope: ScopeIdentity,
    pub checkpoint: ProcessingCheckpoint,
    pub observer: StageProgress,
    pub reflector: StageProgress,
    pub snapshot: crate::membership::ActiveMemorySnapshot,
}
impl fmt::Debug for ProjectionState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ProjectionState(<protected>)")
    }
}
pub const MAX_PROJECTION_STATE_BYTES: usize = 8 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProcessingCheckpoint {
    pub start: u64,
    pub current: u64,
}

pub const CAPTURE_FORMAT: &str = "delivered-messages-json-v1";
pub const MAX_CAPTURE_BYTES: usize = 4 * 1024 * 1024;
pub const MAX_CAPTURE_MESSAGES: usize = 4096;
pub const MAX_CAPTURE_PAGE_BYTES: usize = 8 * 1024 * 1024;

/// Invocation-local SQL operation at a capture storage failure, not its cause.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CaptureSqlPhase {
    BeginImmediate,
    ScopeCheck,
    ReadRevision,
    ReadExisting,
    CommitDuplicate,
    InsertCapture,
    UpdateRevision,
    VerifyRevision,
    CommitCapture,
}

/// Invocation-local operation group at an acquire storage failure, not its cause.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AcquireSqlPhase {
    Setup,
    SchemaBegin,
    SchemaRead,
    SchemaInitialize,
    SchemaCommit,
    AcquireBegin,
    IdentityInsert,
    IdentityRead,
    RetirementCheck,
    SessionInsert,
    SessionRead,
    ScopeCheck,
    ScopeInsert,
    WindowInitialize,
    AcquireCommit,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NativeSessionLocator {
    pub host_namespace: String,
    pub agent_id: String,
    pub native_store_id: String,
    pub session_key: String,
    pub session_id: String,
}
impl NativeSessionLocator {
    pub(super) fn key(&self) -> Result<String> {
        if ![
            &self.host_namespace,
            &self.agent_id,
            &self.native_store_id,
            &self.session_key,
            &self.session_id,
        ]
        .into_iter()
        .all(|v| valid_id(v))
        {
            return Err(invalid(ValidationError::InvalidScope));
        }
        encode(self)
    }
    pub(super) fn from_scope(s: &ScopeIdentity) -> Self {
        Self {
            host_namespace: s.host_namespace.clone(),
            agent_id: s.agent_id.clone(),
            native_store_id: s.native_store_id.clone(),
            session_key: s.session_key.clone(),
            session_id: s.session_id.clone(),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct CapturedTurn {
    pub recorded_revision: u64,
    pub target: AdmissionTarget,
    pub capture_format: String,
    pub messages_json: String,
}
impl fmt::Debug for CapturedTurn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CapturedTurn(<protected>)")
    }
}
#[derive(Debug, PartialEq, Eq)]
pub struct CaptureLookup {
    pub revision: u64,
    pub target: Option<CapturedTurn>,
}
#[derive(Debug, PartialEq, Eq)]
pub struct CapturePage {
    pub upper_revision: u64,
    pub after_revision: u64,
    pub targets: Vec<CapturedTurn>,
    pub has_more: bool,
}

pub(super) fn open_database(path: &Path) -> Result<Connection> {
    connect(path, true)
}
fn connect(path: &Path, create: bool) -> Result<Connection> {
    connect_with_timeout(path, create, std::time::Duration::ZERO)
}
fn connect_with_timeout(
    path: &Path,
    create: bool,
    timeout: std::time::Duration,
) -> Result<Connection> {
    connect_diagnosed(path, create, timeout, &mut None)
}
fn connect_diagnosed(
    path: &Path,
    create: bool,
    timeout: std::time::Duration,
    phase: &mut Option<AcquireSqlPhase>,
) -> Result<Connection> {
    let mut connection = acquire_connection(path, create, timeout, phase)?;
    *phase = Some(AcquireSqlPhase::SchemaBegin);
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    *phase = Some(AcquireSqlPhase::SchemaRead);
    let version: i64 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
    let application: i64 = tx.pragma_query_value(None, "application_id", |r| r.get(0))?;
    let tables: i64 = tx.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'",
        [],
        |r| r.get(0),
    )?;
    if create && version == 0 && application == 0 && tables == 0 {
        *phase = Some(AcquireSqlPhase::SchemaInitialize);
        tx.execute_batch(SCHEMA)?;
        tx.pragma_update(None, "application_id", APPLICATION_ID)?;
        tx.pragma_update(None, "user_version", SCHEMA_VERSION)?;
    } else {
        if version != SCHEMA_VERSION {
            return Err(StoreError::UnsupportedSchema { version });
        }
        if application != APPLICATION_ID {
            return Err(StoreError::UnrelatedDatabase);
        }
    }
    *phase = Some(AcquireSqlPhase::SchemaCommit);
    tx.commit()?;
    Ok(connection)
}

// Connection setup only. Schema/transaction behavior belongs to the caller.
fn acquire_connection(
    path: &Path,
    create: bool,
    timeout: std::time::Duration,
    phase: &mut Option<AcquireSqlPhase>,
) -> Result<Connection> {
    *phase = Some(AcquireSqlPhase::Setup);
    if path.as_os_str().is_empty()
        || path == Path::new(":memory:")
        || path.as_os_str().as_encoded_bytes().contains(&0)
    {
        return Err(invalid(ValidationError::InvalidPath));
    }
    let mut flags = OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NO_MUTEX;
    if create {
        flags |= OpenFlags::SQLITE_OPEN_CREATE;
    }
    let connection = Connection::open_with_flags(path, flags)?;
    connection.busy_timeout(timeout)?;
    connection.pragma_update(None, "foreign_keys", true)?;
    connection.pragma_update(None, "secure_delete", true)?;
    Ok(connection)
}

/// Open existing storage for protected reads without requesting a writer slot.
/// No creation, migration, mutating pragmas or busy retry.
fn connect_read_only(path: &Path) -> Result<Connection> {
    if path.as_os_str().is_empty()
        || path == Path::new(":memory:")
        || path.as_os_str().as_encoded_bytes().contains(&0)
    {
        return Err(invalid(ValidationError::InvalidPath));
    }
    let mut connection = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    connection.busy_timeout(std::time::Duration::ZERO)?;
    let tx = connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
    let version: i64 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
    let application: i64 = tx.pragma_query_value(None, "application_id", |r| r.get(0))?;
    if version != SCHEMA_VERSION {
        return Err(StoreError::UnsupportedSchema { version });
    }
    if application != APPLICATION_ID {
        return Err(StoreError::UnrelatedDatabase);
    }
    tx.commit()?;
    Ok(connection)
}

// Even historical handles cannot revive a locator once managed and retired.
// This check always runs inside the caller's effect/read transaction.
pub(super) fn check_scope(
    c: &Connection,
    scope: &ScopeIdentity,
    managed: bool,
) -> Result<Option<String>> {
    let key = NativeSessionLocator::from_scope(scope).key()?;
    let row: Option<(Option<String>, Option<String>, i64)> = c
        .query_row(
            "SELECT lineage_id,epoch,retired FROM managed_sessions WHERE locator=?1",
            [&key],
            |r| {
                let retired = r.get(2)?;
                if retired == 1 {
                    Ok((None, None, retired))
                } else {
                    Ok((r.get(0)?, r.get(1)?, retired))
                }
            },
        )
        .optional()?;
    match row {
        None if managed => Err(StoreError::ScopeNotFound),
        None => Ok(None),
        Some((_, _, 1)) => Err(StoreError::RetiredScope),
        Some((Some(lineage), Some(epoch), 0)) => {
            let domain: String = c.query_row("SELECT persistence_domain FROM persistence_identity WHERE singleton=1 AND host_namespace=?1 AND agent_id=?2", params![scope.host_namespace, scope.agent_id], |r| r.get(0)).optional()?.ok_or(StoreError::InvalidStoredData)?;
            if lineage != scope.lineage_id
                || epoch != scope.plugin_scope_epoch
                || domain != scope.persistence_domain
            {
                return Err(invalid(ValidationError::InvalidScope));
            }
            Ok(Some(key))
        }
        _ => Err(StoreError::InvalidStoredData),
    }
}

pub(super) fn read_checkpoint(c: &Connection, key: &str) -> Result<ProcessingCheckpoint> {
    let (start, current): (i64, i64) = c.query_row(
        "SELECT processing_start,processed_through FROM scopes WHERE identity=?1",
        [key],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if start < 0 || current < start || current as u64 > admission_revision(c, key)? {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(ProcessingCheckpoint {
        start: start as u64,
        current: current as u64,
    })
}

impl MemoryStore {
    pub fn acquire(
        path: &Path,
        locator: &NativeSessionLocator,
        native_generation: Option<String>,
    ) -> Result<Self> {
        Self::acquire_diagnosed(path, locator, native_generation, &mut None)
    }
    /// Same acquisition and outcomes with caller-owned, content-free evidence.
    /// Only storage failures retain the active operation group.
    pub fn acquire_diagnosed(
        path: &Path,
        locator: &NativeSessionLocator,
        native_generation: Option<String>,
        phase: &mut Option<AcquireSqlPhase>,
    ) -> Result<Self> {
        *phase = None;
        let result = (|| {
            let key = locator.key()?;
            if !optional_id(&native_generation) {
                return Err(invalid(ValidationError::InvalidScope));
            }
            let mut connection = acquire_connection(path, true, std::time::Duration::ZERO, phase)?;
            if let Some((scope, scope_key)) = read_acquired_scope(
                &mut connection,
                locator,
                &key,
                native_generation.clone(),
                phase,
            )? {
                return Ok(Self {
                    connection,
                    scope_key,
                    scope,
                    managed: true,
                    record_page_owner: Arc::new(()),
                });
            }
            // Only positively established absence reaches the original creation
            // path. End the read before fresh schema and identity write checks.
            drop(connection);
            let mut connection = connect_diagnosed(path, true, std::time::Duration::ZERO, phase)?;
            *phase = Some(AcquireSqlPhase::AcquireBegin);
            let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
            *phase = Some(AcquireSqlPhase::IdentityRead);
            existing_acquire_domain(&tx, locator)?;
            let domain = bind_database_diagnosed(&tx, locator, phase)?;
            *phase = Some(AcquireSqlPhase::RetirementCheck);
            if locator_retired(&tx, &key)? {
                return Err(StoreError::RetiredScope);
            }
            *phase = Some(AcquireSqlPhase::SessionInsert);
            let new_session = tx.execute("INSERT INTO managed_sessions(locator,lineage_id,epoch,retired) VALUES (?1,lower(hex(randomblob(16))),lower(hex(randomblob(16))),0) ON CONFLICT(locator) DO NOTHING", [&key])? == 1;
            *phase = Some(AcquireSqlPhase::SessionRead);
            let (lineage_id, plugin_scope_epoch): (String, String) = tx.query_row(
                "SELECT lineage_id,epoch FROM managed_sessions WHERE locator=?1",
                [&key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )?;
            let scope = ScopeIdentity {
                host_namespace: locator.host_namespace.clone(),
                agent_id: locator.agent_id.clone(),
                persistence_domain: domain,
                native_store_id: locator.native_store_id.clone(),
                session_key: locator.session_key.clone(),
                session_id: locator.session_id.clone(),
                lineage_id,
                plugin_scope_epoch,
                native_generation,
            };
            let scope_key = scope_key(&scope)?;
            *phase = Some(AcquireSqlPhase::ScopeCheck);
            check_scope(&tx, &scope, true)?;
            if new_session {
                *phase = Some(AcquireSqlPhase::WindowInitialize);
                super::owner::initialize(&tx, &scope, &key)?;
            } else {
                super::owner::read_session_binding(&tx, &scope)?;
            }
            *phase = Some(AcquireSqlPhase::ScopeInsert);
            let inserted = tx.execute("INSERT INTO scopes(identity,revision,managed_locator) VALUES (?1,0,?2) ON CONFLICT(identity) DO NOTHING", params![scope_key,key])?;
            *phase = Some(AcquireSqlPhase::ScopeCheck);
            let association: Option<String> = tx.query_row(
                "SELECT managed_locator FROM scopes WHERE identity=?1",
                [&scope_key],
                |r| r.get(0),
            )?;
            if association.as_deref() != Some(key.as_str()) {
                return Err(StoreError::InvalidStoredData);
            }
            if inserted == 1 {
                *phase = Some(AcquireSqlPhase::WindowInitialize);
                super::progress::initialize_window(&tx, &scope_key, 0)?;
                super::owner::associate(&tx, &scope, &scope_key, &key)?;
            } else {
                super::owner::read_binding(&tx, &scope, &scope_key)?;
            }
            *phase = Some(AcquireSqlPhase::AcquireCommit);
            tx.commit()?;
            Ok(Self {
                connection,
                scope_key,
                scope,
                managed: true,
                record_page_owner: Arc::new(()),
            })
        })();
        if !matches!(&result, Err(StoreError::Storage { .. })) {
            *phase = None;
        }
        result
    }
    /// Best effort: no capture coordination, creation, retirement or busy retry.
    pub fn reset_locator(path: &Path, locator: &NativeSessionLocator) -> Result<LocatorReset> {
        let key = locator.key()?;
        let mut connection = match connect_with_timeout(path, false, std::time::Duration::ZERO) {
            Ok(c) => c,
            Err(StoreError::Storage {
                sqlite_code: Some(code),
            }) if code & 0xff == rusqlite::ffi::SQLITE_CANTOPEN
                && path.try_exists().ok() == Some(false) =>
            {
                return Ok(LocatorReset::NotFound)
            }
            Err(e) => return Err(e),
        };
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        database_identity(&tx, locator)?;
        let present: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM managed_sessions WHERE locator=?1)",
            [&key],
            |r| r.get(0),
        )?;
        if !present {
            return Ok(LocatorReset::NotFound);
        }
        // Validate the retirement flag without changing it, including tombstones.
        if locator_retired(&tx, &key)? {
            // Preserve the existing reset vocabulary without reviving a tombstone.
            tx.commit()?;
            return Ok(LocatorReset::Reset);
        }
        let windows = {
            let mut statement = tx.prepare("SELECT identity,processing_start,coalesce((SELECT max(recorded_revision) FROM admission_targets WHERE scope=scopes.identity AND capture_format IS NOT NULL AND messages_json IS NOT NULL),0) FROM scopes WHERE managed_locator=?1")?;
            let values = statement
                .query_map([&key], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, i64>(2)?,
                    ))
                })?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            values
        };
        let owner_scope: ScopeIdentity =
            decode(&windows.first().ok_or(StoreError::InvalidStoredData)?.0)?;
        for (scope, old, new) in windows {
            let identity: ScopeIdentity = decode(&scope)?;
            super::owner::read_binding(&tx, &identity, &scope)?;
            if old < 0 || new < old {
                return Err(StoreError::InvalidStoredData);
            }
            // Never reconstruct missing progress for an existing window.
            super::progress::validate_window(&tx, &scope, old as u64)?;
            if new != old {
                super::progress::initialize_window(&tx, &scope, new as u64)?;
            }
        }
        super::owner::advance(&tx, &owner_scope)?;
        tx.execute("UPDATE scopes SET processing_start=coalesce((SELECT max(recorded_revision) FROM admission_targets WHERE scope=scopes.identity AND capture_format IS NOT NULL AND messages_json IS NOT NULL),0), processed_through=coalesce((SELECT max(recorded_revision) FROM admission_targets WHERE scope=scopes.identity AND capture_format IS NOT NULL AND messages_json IS NOT NULL),0) WHERE managed_locator=?1", [&key])?;
        tx.commit()?;
        Ok(LocatorReset::Reset)
    }
    pub fn read_checkpoint(&self) -> Result<ProcessingCheckpoint> {
        self.require_managed()?;
        let tx = self.connection.unchecked_transaction()?;
        check_scope(&tx, &self.scope, true)?;
        let checkpoint = read_checkpoint(&tx, &self.scope_key)?;
        tx.commit()?;
        Ok(checkpoint)
    }
    /// No payload hydration, writes, nested transactions or caller-selected window.
    pub fn read_projection_state(&self) -> Result<ProjectionState> {
        self.require_managed()?;
        let tx = self.connection.unchecked_transaction()?;
        check_scope(&tx, &self.scope, true)?;
        let checkpoint = read_checkpoint(&tx, &self.scope_key)?;
        let observer =
            progress::read_progress(&tx, &self.scope_key, checkpoint.start, Stage::Observer)?;
        let reflector =
            progress::read_progress(&tx, &self.scope_key, checkpoint.start, Stage::Reflector)?;
        if progress::installed::destination(&tx, &self.scope_key, checkpoint.start)?.is_none()
            && observer.cursor
                != (StageCursor::Observer {
                    captured_revision: checkpoint.current,
                })
        {
            return Err(StoreError::InvalidStoredData);
        }
        let snapshot = membership::snapshot(
            &tx,
            &self.scope_key,
            &self.scope,
            checkpoint.start,
            admission_revision(&tx, &self.scope_key)?,
            &mut exact_read::Work::with_limit(
                &self.scope_key,
                crate::membership::MAX_MEMBERSHIP_WORK_BYTES,
            )?,
        )?;
        let result = ProjectionState {
            scope: self.scope.clone(),
            checkpoint,
            observer,
            reflector,
            snapshot,
        };
        encoded_size(&result, MAX_PROJECTION_STATE_BYTES)?;
        tx.commit()?;
        Ok(result)
    }
    /// Atomically blocks acquisition, including when no active identity exists.
    /// The caller must authorize the exact locator and database path beforehand.
    pub fn retire_locator(
        path: &Path,
        locator: &NativeSessionLocator,
    ) -> Result<LocatorRetirement> {
        let key = locator.key()?;
        let mut connection = open_database(path)?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
        bind_database(&tx, locator)?;
        let already_retired = locator_retired(&tx, &key)?;
        delete_locator_content(&tx, &key)?;
        tx.execute("INSERT INTO managed_sessions(locator,lineage_id,epoch,retired) VALUES (?1,NULL,NULL,1) ON CONFLICT(locator) DO UPDATE SET retired=1", [&key])?;
        tx.commit()?;
        Ok(if already_retired {
            LocatorRetirement::AlreadyRetired
        } else {
            LocatorRetirement::Retired
        })
    }
    pub fn open_managed(path: &Path, scope: ScopeIdentity) -> Result<Self> {
        Self::open_managed_mode(path, scope, false)
    }
    /// Existing scoped reader. Every operation still checks active scope state;
    /// write attempts on this handle fail through SQLite rather than upgrade it.
    pub fn open_managed_read_only(path: &Path, scope: ScopeIdentity) -> Result<Self> {
        Self::open_managed_mode(path, scope, true)
    }
    fn open_managed_mode(path: &Path, scope: ScopeIdentity, read_only: bool) -> Result<Self> {
        let scope_key = scope_key(&scope)?;
        let mut connection = if read_only {
            connect_read_only(path)?
        } else {
            connect(path, false)?
        };
        let tx = connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
        check_scope(&tx, &scope, true)?;
        let present: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM scopes WHERE identity=?1 AND managed_locator IS NOT NULL)",
            [&scope_key],
            |r| r.get(0),
        )?;
        if !present {
            return Err(StoreError::ScopeNotFound);
        }
        super::owner::read_binding(&tx, &scope, &scope_key)?;
        tx.commit()?;
        Ok(Self {
            connection,
            scope_key,
            scope,
            managed: true,
            record_page_owner: Arc::new(()),
        })
    }
    pub fn scope(&self) -> &ScopeIdentity {
        &self.scope
    }
    pub(super) fn require_managed(&self) -> Result<()> {
        if !self.managed {
            return Err(invalid(ValidationError::InvalidScope));
        }
        Ok(())
    }
    pub fn capture_turn(
        &mut self,
        target: &AdmissionTarget,
        capture_format: &str,
        messages_json: &str,
    ) -> Result<AdmissionOutcome> {
        self.capture_turn_diagnosed(target, capture_format, messages_json, &mut None)
    }
    /// Same capture transaction and outcomes, with content-free failure evidence.
    /// Clears the caller-owned output on entry and every non-storage outcome.
    pub fn capture_turn_diagnosed(
        &mut self,
        target: &AdmissionTarget,
        capture_format: &str,
        messages_json: &str,
        phase: &mut Option<CaptureSqlPhase>,
    ) -> Result<AdmissionOutcome> {
        self.capture_turn_inner(target, capture_format, messages_json, None, None, phase)
            .map(|(capture, _)| capture)
    }
    pub(super) fn capture_turn_inner(
        &mut self,
        target: &AdmissionTarget,
        capture_format: &str,
        messages_json: &str,
        backfill: Option<super::backfill::Request<'_>>,
        live: Option<super::progress::installed::LiveRequest<'_>>,
        phase: &mut Option<CaptureSqlPhase>,
    ) -> Result<(AdmissionOutcome, Option<BackfillSetupOutcome>)> {
        *phase = None;
        let result = (|| {
            self.require_managed()?;
            validate_capture(target, &self.scope, capture_format, messages_json)?;
            if let Some(request) = &backfill {
                request.validate()?;
            }
            if let Some(request) = &live {
                request.expected.owner.validate()?;
                request.setup.validate()?;
            }
            let payload = encode(target)?;
            *phase = Some(CaptureSqlPhase::BeginImmediate);
            let tx = self
                .connection
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            *phase = Some(CaptureSqlPhase::ScopeCheck);
            check_scope(&tx, &self.scope, true)?;
            if let Some(request) = &backfill {
                super::backfill::check_request(&tx, &self.scope, &self.scope_key, request)?;
            }
            if let Some(request) = &live {
                if owner::read_binding(&tx, &self.scope, &self.scope_key)? != *request.expected {
                    return Err(StoreError::ReadBindingMismatch);
                }
            }
            *phase = Some(CaptureSqlPhase::ReadRevision);
            let actual = admission_revision(&tx, &self.scope_key)?;
            *phase = Some(CaptureSqlPhase::ReadExisting);
            if let Some(existing) = captured_exact(
                &tx,
                &self.scope_key,
                &self.scope,
                &target.advancement_id,
                actual,
            )? {
                if existing.target != *target
                    || existing.capture_format != capture_format
                    || existing.messages_json != messages_json
                {
                    return Err(invalid(ValidationError::AdmissionConflict));
                }
                let setup = backfill
                    .as_ref()
                    .map(|request| {
                        super::backfill::capture_effect(
                            &tx,
                            &self.scope,
                            &self.scope_key,
                            target,
                            existing.recorded_revision,
                            false,
                            request,
                        )
                    })
                    .transpose()?;
                if let Some(request) = &live {
                    progress::installed::bind_live(
                        &tx,
                        &self.scope,
                        &self.scope_key,
                        target,
                        existing.recorded_revision,
                        false,
                        request,
                    )?;
                }
                *phase = Some(CaptureSqlPhase::CommitDuplicate);
                tx.commit()?;
                return Ok((
                    AdmissionOutcome::Duplicate {
                        recorded_revision: existing.recorded_revision,
                    },
                    setup,
                ));
            }
            let next = actual
                .checked_add(1)
                .filter(|v| *v <= i64::MAX as u64)
                .ok_or(StoreError::RevisionExhausted)?;
            *phase = Some(CaptureSqlPhase::InsertCapture);
            tx.execute("INSERT INTO admission_targets(scope,advancement_id,recorded_revision,payload,capture_format,messages_json) VALUES (?1,?2,?3,?4,?5,?6)", params![self.scope_key,target.advancement_id,next as i64,payload,capture_format,messages_json])?;
            progress::installed::record_delivery(&tx, &self.scope_key, next, target)?;
            *phase = Some(CaptureSqlPhase::UpdateRevision);
            if tx.execute(
                "UPDATE scopes SET revision=?1 WHERE identity=?2 AND revision=?3",
                params![next as i64, self.scope_key, actual as i64],
            )? != 1
            {
                return Err(StoreError::InvalidStoredData);
            }
            *phase = Some(CaptureSqlPhase::VerifyRevision);
            if admission_revision(&tx, &self.scope_key)? != next {
                return Err(StoreError::InvalidStoredData);
            }
            let setup = backfill
                .as_ref()
                .map(|request| {
                    super::backfill::capture_effect(
                        &tx,
                        &self.scope,
                        &self.scope_key,
                        target,
                        next,
                        true,
                        request,
                    )
                })
                .transpose()?;
            if let Some(request) = &live {
                progress::installed::bind_live(
                    &tx,
                    &self.scope,
                    &self.scope_key,
                    target,
                    next,
                    true,
                    request,
                )?;
            }
            *phase = Some(CaptureSqlPhase::CommitCapture);
            tx.commit()?;
            Ok((
                AdmissionOutcome::Recorded {
                    recorded_revision: next,
                },
                setup,
            ))
        })();
        if !matches!(&result, Err(StoreError::Storage { .. })) {
            *phase = None;
        }
        result
    }
    pub fn get_capture(&mut self, id: &str) -> Result<CaptureLookup> {
        self.require_managed()?;
        if !valid_id(id) {
            return Err(invalid(ValidationError::InvalidId));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Deferred)?;
        check_scope(&tx, &self.scope, true)?;
        let revision = admission_revision(&tx, &self.scope_key)?;
        let target = captured_exact(&tx, &self.scope_key, &self.scope, id, revision)?;
        tx.commit()?;
        Ok(CaptureLookup { revision, target })
    }
    /// A finite immutable revision cut. The cursor is the last returned target,
    /// never the scope revision. A later pass selects a fresh cut.
    pub fn page_captures(
        &mut self,
        after_revision: u64,
        upper_revision: Option<u64>,
        limit: usize,
        max_bytes: usize,
    ) -> Result<CapturePage> {
        self.require_managed()?;
        validate_admission_revision_input(after_revision)?;
        if let Some(upper) = upper_revision {
            validate_admission_revision_input(upper)?;
        }
        if limit == 0
            || limit > MAX_ADMISSION_PAGE_ITEMS
            || max_bytes == 0
            || max_bytes > MAX_CAPTURE_PAGE_BYTES
        {
            return Err(invalid(ValidationError::InvalidPageLimit));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Deferred)?;
        check_scope(&tx, &self.scope, true)?;
        let actual = admission_revision(&tx, &self.scope_key)?;
        let upper = upper_revision.unwrap_or(actual);
        if after_revision > upper || upper > actual {
            return Err(invalid(ValidationError::InvalidRevision));
        }
        // A corrupt nonpositive coordinate must not hide behind an exclusive cursor.
        {
            let mut statement = tx.prepare("SELECT recorded_revision FROM admission_targets WHERE scope=?1 AND (capture_format IS NOT NULL OR messages_json IS NOT NULL) ORDER BY recorded_revision LIMIT 1")?;
            let mut rows = statement.query([&self.scope_key])?;
            if let Some(row) = rows.next()? {
                admission_recorded_revision(row, 0, actual)?;
            }
        }
        let mut targets = Vec::new();
        let mut bytes = 0;
        let mut has_more = false;
        let mut after = after_revision;
        {
            let mut statement = tx.prepare(&format!("{CAPTURE_SELECT} WHERE scope=?1 AND recorded_revision>?2 AND recorded_revision<=?3 AND (capture_format IS NOT NULL OR messages_json IS NOT NULL) ORDER BY recorded_revision LIMIT ?4"))?;
            let mut rows = statement.query(params![
                self.scope_key,
                after_revision as i64,
                upper as i64,
                (limit + 1) as i64
            ])?;
            while let Some(row) = rows.next()? {
                let item = read_capture_row(row, &self.scope, actual)?;
                if item.recorded_revision <= after {
                    return Err(StoreError::InvalidStoredData);
                }
                let size = encode(&item)?.len();
                if targets.len() == limit || bytes + size > max_bytes {
                    if targets.is_empty() {
                        return Err(invalid(ValidationError::RequestTooLarge));
                    }
                    has_more = true;
                    break;
                }
                bytes += size;
                after = item.recorded_revision;
                targets.push(item);
            }
        }
        tx.commit()?;
        Ok(CapturePage {
            upper_revision: upper,
            after_revision: after,
            targets,
            has_more,
        })
    }
    /// Permanent locator retirement across all captured generations, not disposal.
    pub fn retire(&mut self) -> Result<()> {
        self.require_managed()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let key = check_scope(&tx, &self.scope, true)?.ok_or(StoreError::ScopeNotFound)?;
        delete_locator_content(&tx, &key)?;
        if tx.execute(
            "UPDATE managed_sessions SET retired=1 WHERE locator=?1 AND retired=0",
            [&key],
        )? != 1
        {
            return Err(StoreError::InvalidStoredData);
        }
        tx.commit()?;
        Ok(())
    }
}

/// Positive absence only. Missing identity with managed content is corruption,
/// including if it appeared after the initial read and before creation.
fn existing_acquire_domain(
    c: &Connection,
    locator: &NativeSessionLocator,
) -> Result<Option<String>> {
    let bound: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM persistence_identity WHERE singleton=1)",
        [],
        |r| r.get(0),
    )?;
    if bound {
        return database_identity(c, locator).map(Some);
    }
    let managed: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM managed_sessions) OR EXISTS(SELECT 1 FROM scopes WHERE managed_locator IS NOT NULL) OR EXISTS(SELECT 1 FROM memory_owners) OR EXISTS(SELECT 1 FROM memory_windows) OR EXISTS(SELECT 1 FROM managed_source_owners)", [], |r| r.get(0))?;
    if managed {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(None)
}

/// One committed read cut on a normally writable connection. None is positively
/// established creation-needed, never a recovered error or a discovery fallback.
fn read_acquired_scope(
    c: &mut Connection,
    locator: &NativeSessionLocator,
    locator_key: &str,
    native_generation: Option<String>,
    phase: &mut Option<AcquireSqlPhase>,
) -> Result<Option<(ScopeIdentity, String)>> {
    *phase = Some(AcquireSqlPhase::SchemaBegin);
    let tx = c.transaction_with_behavior(TransactionBehavior::Deferred)?;
    *phase = Some(AcquireSqlPhase::SchemaRead);
    let version: i64 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
    let application: i64 = tx.pragma_query_value(None, "application_id", |r| r.get(0))?;
    let tables: i64 = tx.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%'",
        [],
        |r| r.get(0),
    )?;
    let found = (|| {
        if version == 0 && application == 0 && tables == 0 {
            return Ok(None);
        }
        if version != SCHEMA_VERSION {
            return Err(StoreError::UnsupportedSchema { version });
        }
        if application != APPLICATION_ID {
            return Err(StoreError::UnrelatedDatabase);
        }
        *phase = Some(AcquireSqlPhase::IdentityRead);
        let Some(domain) = existing_acquire_domain(&tx, locator)? else {
            return Ok(None);
        };
        *phase = Some(AcquireSqlPhase::RetirementCheck);
        if locator_retired(&tx, locator_key)? {
            return Err(StoreError::RetiredScope);
        }
        *phase = Some(AcquireSqlPhase::SessionRead);
        let session: Option<(String, String)> = tx
            .query_row(
                "SELECT lineage_id,epoch FROM managed_sessions WHERE locator=?1",
                [locator_key],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((lineage_id, plugin_scope_epoch)) = session else {
            let associated: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM scopes WHERE managed_locator=?1) OR EXISTS(SELECT 1 FROM memory_owners WHERE locator=?1) OR EXISTS(SELECT 1 FROM memory_windows WHERE locator=?1) OR EXISTS(SELECT 1 FROM managed_source_owners WHERE locator=?1)",
                [locator_key],
                |r| r.get(0),
            )?;
            if associated {
                return Err(StoreError::InvalidStoredData);
            }
            return Ok(None);
        };
        if !valid_id(&lineage_id) || !valid_id(&plugin_scope_epoch) {
            return Err(StoreError::InvalidStoredData);
        }
        let scope = ScopeIdentity {
            host_namespace: locator.host_namespace.clone(),
            agent_id: locator.agent_id.clone(),
            persistence_domain: domain,
            native_store_id: locator.native_store_id.clone(),
            session_key: locator.session_key.clone(),
            session_id: locator.session_id.clone(),
            lineage_id,
            plugin_scope_epoch,
            native_generation,
        };
        let key = scope_key(&scope)?;
        *phase = Some(AcquireSqlPhase::ScopeCheck);
        check_scope(&tx, &scope, true)?;
        super::owner::read_session_binding(&tx, &scope)?;
        let association: Option<Option<String>> = tx
            .query_row(
                "SELECT managed_locator FROM scopes WHERE identity=?1",
                [&key],
                |r| r.get(0),
            )
            .optional()?;
        match association {
            None => {
                let orphan: bool = tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM managed_source_owners WHERE scope=?1)",
                    [&key],
                    |r| r.get(0),
                )?;
                if orphan {
                    return Err(StoreError::InvalidStoredData);
                }
                Ok(None)
            }
            Some(Some(value)) if value == locator_key => {
                super::owner::read_binding(&tx, &scope, &key)?;
                Ok(Some((scope, key)))
            }
            _ => Err(StoreError::InvalidStoredData),
        }
    })()?;
    *phase = Some(AcquireSqlPhase::AcquireCommit);
    tx.commit()?;
    Ok(found)
}

fn bind_database(c: &Connection, locator: &NativeSessionLocator) -> Result<String> {
    bind_database_diagnosed(c, locator, &mut None)
}
fn bind_database_diagnosed(
    c: &Connection,
    locator: &NativeSessionLocator,
    phase: &mut Option<AcquireSqlPhase>,
) -> Result<String> {
    *phase = Some(AcquireSqlPhase::IdentityInsert);
    c.execute("INSERT INTO persistence_identity(singleton,host_namespace,agent_id,persistence_domain) VALUES (1,?1,?2,lower(hex(randomblob(16)))) ON CONFLICT(singleton) DO NOTHING", params![locator.host_namespace, locator.agent_id])?;
    *phase = Some(AcquireSqlPhase::IdentityRead);
    database_identity(c, locator)
}
fn database_identity(c: &Connection, locator: &NativeSessionLocator) -> Result<String> {
    let (host, agent, domain): (String, String, String) = c.query_row("SELECT host_namespace,agent_id,persistence_domain FROM persistence_identity WHERE singleton=1", [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    if host != locator.host_namespace || agent != locator.agent_id {
        return Err(StoreError::UnrelatedDatabase);
    }
    if !valid_id(&domain) {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(domain)
}
pub(super) fn locator_retired(c: &Connection, key: &str) -> Result<bool> {
    match c
        .query_row(
            "SELECT retired FROM managed_sessions WHERE locator=?1",
            [key],
            |r| r.get::<_, i64>(0),
        )
        .optional()?
    {
        None | Some(0) => Ok(false),
        Some(1) => Ok(true),
        _ => Err(StoreError::InvalidStoredData),
    }
}
fn delete_locator_content(c: &Connection, key: &str) -> Result<()> {
    c.execute(
        "DELETE FROM owner_reflector_examinations WHERE locator=?1",
        [key],
    )?;
    c.execute(
        "DELETE FROM owner_reflector_progress WHERE locator=?1",
        [key],
    )?;
    c.execute(
        "DELETE FROM accepted_owner_outputs WHERE owner_locator=?1",
        [key],
    )?;
    c.execute(
        "DELETE FROM accepted_receipts WHERE owner_locator=?1",
        [key],
    )?;
    c.execute("DELETE FROM accepted_activations WHERE locator=?1", [key])?;
    c.execute(
        "DELETE FROM historical_owner_outputs WHERE owner_locator=?1",
        [key],
    )?;
    // Import attachments precede both their boundary and historical source.
    c.execute(
        "DELETE FROM backfill_import_bindings WHERE locator=?1",
        [key],
    )?;
    // Boundary references must go before their immutable capture/window owners.
    c.execute("DELETE FROM backfill_boundaries WHERE locator=?1", [key])?;
    // Common graph dependencies must go before any terminal source association.
    let graph_key = format!("owner:{key}");
    for table in [
        "membership_events",
        "maintenance_examination",
        "maintenance_batches",
        "maintenance_attempts",
        "record_positions",
    ] {
        c.execute(&format!("DELETE FROM {table} WHERE scope=?1"), [&graph_key])?;
    }
    c.execute("DELETE FROM edges WHERE scope=?1", [&graph_key])?;
    c.execute("DELETE FROM records WHERE scope=?1", [&graph_key])?;
    for table in [
        "historical_records",
        "historical_fragments",
        "historical_fragment_plans",
        "historical_dispositions",
        "historical_progress",
        "historical_entries",
        "historical_import_origins",
        "historical_imports",
        "projection_heads",
        "projection_manifests",
        "membership_events",
        "maintenance_examination",
        "maintenance_batches",
        "maintenance_attempts",
        "stage_progress",
        "record_positions",
        "source_bindings",
        "edges",
        "records",
        "sources",
        "admission_targets",
    ] {
        c.execute(&format!("DELETE FROM {table} WHERE scope IN (SELECT identity FROM scopes WHERE managed_locator=?1)"), [key])?;
    }
    c.execute("DELETE FROM managed_source_owners WHERE locator=?1", [key])?;
    c.execute("DELETE FROM record_namespaces WHERE owner_locator=?1 OR source_scope IN (SELECT identity FROM scopes WHERE managed_locator=?1)", [key])?;
    c.execute("DELETE FROM scopes WHERE managed_locator=?1", [key])?;
    c.execute("DELETE FROM memory_windows WHERE locator=?1", [key])?;
    c.execute("DELETE FROM memory_owners WHERE locator=?1", [key])?;
    Ok(())
}

fn validate_capture(
    target: &AdmissionTarget,
    scope: &ScopeIdentity,
    format: &str,
    messages: &str,
) -> Result<()> {
    crate::admission::validate(target, scope)?;
    if encode(target)?.len() > MAX_ADMISSION_ENCODED_BYTES || messages.len() > MAX_CAPTURE_BYTES {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    if format != CAPTURE_FORMAT {
        return Err(invalid(ValidationError::InvalidAdmission));
    }
    // RawValue avoids normalizing opaque message content or allocating its tree.
    let values: Vec<&serde_json::value::RawValue> =
        serde_json::from_str(messages).map_err(|_| invalid(ValidationError::InvalidAdmission))?;
    if values.is_empty()
        || values.len() > MAX_CAPTURE_MESSAGES
        || values.iter().any(|v| !v.get().starts_with('{'))
    {
        return Err(invalid(ValidationError::InvalidAdmission));
    }
    let mut hash = Sha256::new();
    hash.update(b"om-delivered-messages-json-v1\0");
    hash.update(messages.as_bytes());
    if format!("{:x}", hash.finalize()) != target.delivered_messages_digest.value {
        return Err(invalid(ValidationError::InvalidAdmission));
    }
    // Include the complete encoded item, including JSON's second escaping level.
    let item = CapturedTurn {
        recorded_revision: i64::MAX as u64,
        target: target.clone(),
        capture_format: format.into(),
        messages_json: messages.into(),
    };
    if encode(&item)?.len() > MAX_CAPTURE_PAGE_BYTES {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    Ok(())
}
pub(super) const CAPTURE_SELECT: &str = "SELECT CASE WHEN typeof(advancement_id)='text' AND length(CAST(advancement_id AS BLOB))<=1024 THEN advancement_id END, recorded_revision, CASE WHEN typeof(payload)='text' AND length(CAST(payload AS BLOB))<=32768 THEN payload END, CASE WHEN typeof(capture_format)='text' AND length(CAST(capture_format AS BLOB))<=64 THEN capture_format END, CASE WHEN typeof(messages_json)='text' AND length(CAST(messages_json AS BLOB))<=4194304 THEN messages_json END FROM admission_targets";
pub(super) fn captured_exact(
    c: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    id: &str,
    revision: u64,
) -> Result<Option<CapturedTurn>> {
    let mut statement = c.prepare(&format!(
        "{CAPTURE_SELECT} WHERE scope=?1 AND advancement_id=?2"
    ))?;
    let mut rows = statement.query(params![key, id])?;
    if let Some(row) = rows.next()? {
        // Metadata-only collision is not an implicit upgrade.
        if matches!(row.get_ref(3)?, rusqlite::types::ValueRef::Null)
            && matches!(row.get_ref(4)?, rusqlite::types::ValueRef::Null)
        {
            return Err(invalid(ValidationError::AdmissionConflict));
        }
        return read_capture_row(row, scope, revision).map(Some);
    }
    Ok(None)
}
pub(super) fn read_capture_row(
    row: &rusqlite::Row<'_>,
    scope: &ScopeIdentity,
    revision: u64,
) -> Result<CapturedTurn> {
    let recorded = read_admission_row(row, scope, revision)?;
    let capture_format: String = row.get(3).map_err(|_| StoreError::InvalidStoredData)?;
    let messages_json: String = row.get(4).map_err(|_| StoreError::InvalidStoredData)?;
    validate_capture(&recorded.target, scope, &capture_format, &messages_json)
        .map_err(|_| StoreError::InvalidStoredData)?;
    Ok(CapturedTurn {
        recorded_revision: recorded.recorded_revision,
        target: recorded.target,
        capture_format,
        messages_json,
    })
}
