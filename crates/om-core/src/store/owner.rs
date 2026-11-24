//! Managed owner metadata only. Never reads source or result bodies.
use super::*;
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryOwnerBinding {
    pub owner: MemoryOwnerIdentity,
    pub active_window: MemoryWindowId,
}

impl MemoryOwnerIdentity {
    /// Structural validity only. This does not resolve or authorize an owner.
    pub fn validate(&self) -> Result<()> {
        if ![
            &self.host_namespace,
            &self.persistence_domain,
            &self.agent_id,
            &self.native_store_id,
            &self.session_key,
            &self.session_id,
            &self.lineage_id,
            &self.plugin_scope_epoch,
        ]
        .into_iter()
        .all(|id| valid_id(id))
        {
            return Err(invalid(ValidationError::InvalidScope));
        }
        if encode(self)?.len() > MAX_SCOPE_BYTES {
            return Err(invalid(ValidationError::RequestTooLarge));
        }
        Ok(())
    }
}

impl MemoryStore {
    /// One fresh metadata-only read cut. No acquisition, hydration or authority.
    pub fn read_memory_owner_binding(&self) -> Result<MemoryOwnerBinding> {
        self.require_managed()?;
        let tx = self.connection.unchecked_transaction()?;
        let binding = read_binding(&tx, &self.scope, &self.scope_key)?;
        tx.commit()?;
        Ok(binding)
    }
}

// Private construction is only an expectation for verification against the
// stored owner. It must never be used as an authoritative resolver by itself.
fn expected_owner(scope: &ScopeIdentity) -> MemoryOwnerIdentity {
    MemoryOwnerIdentity {
        host_namespace: scope.host_namespace.clone(),
        persistence_domain: scope.persistence_domain.clone(),
        agent_id: scope.agent_id.clone(),
        native_store_id: scope.native_store_id.clone(),
        session_key: scope.session_key.clone(),
        session_id: scope.session_id.clone(),
        lineage_id: scope.lineage_id.clone(),
        plugin_scope_epoch: scope.plugin_scope_epoch.clone(),
    }
}

/// Reusable within an existing read or effect transaction, including stages.
pub(super) fn read_binding(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
) -> Result<MemoryOwnerBinding> {
    let locator = runtime::check_scope(c, scope, true)?.ok_or(StoreError::ScopeNotFound)?;
    if scope_key(scope)? != key {
        return Err(StoreError::InvalidStoredData);
    }
    let association: Option<(Option<String>, Option<String>)> = c
        .query_row(
            "SELECT s.managed_locator,o.locator FROM scopes s LEFT JOIN managed_source_owners o ON o.scope=s.identity WHERE s.identity=?1",
            [key],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?;
    match association {
        None => return Err(StoreError::ScopeNotFound),
        Some((Some(source), Some(owner))) if source == locator && owner == locator => (),
        _ => return Err(StoreError::InvalidStoredData),
    }
    read_session_binding(c, scope)
}

/// Also checks an existing session before attaching a genuinely new generation.
/// Missing/corrupt owners are never reconstructed by acquisition or reset.
pub(super) fn read_session_binding(
    c: &Connection,
    scope: &ScopeIdentity,
) -> Result<MemoryOwnerBinding> {
    let locator = runtime::check_scope(c, scope, true)?.ok_or(StoreError::ScopeNotFound)?;
    let row: Option<(Option<String>, i64, i64)> = c
        .query_row(
            "SELECT CASE WHEN typeof(identity)='text' AND length(CAST(identity AS BLOB))<=16384 THEN identity END,active_window,persistence_singleton FROM memory_owners WHERE locator=?1",
            [&locator],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?;
    let (Some(identity), active, 1) = row.ok_or(StoreError::InvalidStoredData)? else {
        return Err(StoreError::InvalidStoredData);
    };
    let owner: MemoryOwnerIdentity = decode(&identity)?;
    owner
        .validate()
        .map_err(|_| StoreError::InvalidStoredData)?;
    if owner != expected_owner(scope) || encode(&owner)? != identity {
        return Err(StoreError::InvalidStoredData);
    }
    let active_window =
        MemoryWindowId::try_from(active as u64).map_err(|_| StoreError::InvalidStoredData)?;
    // Positive, unique integer coordinates form a complete immutable history.
    // Reject a missing archive, missing active row or a pointer behind its tail.
    let (count, last, valid): (i64, Option<i64>, i64) = c.query_row(
        "SELECT count(*),max(id),count(CASE WHEN typeof(id)='integer' AND id>0 THEN 1 END) FROM memory_windows WHERE locator=?1",
        [&locator],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    if count != active || valid != active || last != Some(active) {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(MemoryOwnerBinding {
        owner,
        active_window,
    })
}

pub(super) fn initialize(c: &Connection, scope: &ScopeIdentity, locator: &str) -> Result<()> {
    // Caller has just inserted the managed session in this same transaction.
    runtime::check_scope(c, scope, true)?;
    let owner = expected_owner(scope);
    owner.validate()?;
    c.execute(
        "INSERT INTO memory_owners(locator,persistence_singleton,identity,active_window) VALUES (?1,1,?2,1)",
        params![locator, encode(&owner)?],
    )?;
    c.execute(
        "INSERT INTO memory_windows(locator,id) VALUES (?1,1)",
        [locator],
    )?;
    owner_reflector::initialize(c, locator, MemoryWindowId::INITIAL)?;
    read_session_binding(c, scope)?;
    Ok(())
}

pub(super) fn associate(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    locator: &str,
) -> Result<()> {
    c.execute(
        "INSERT INTO managed_source_owners(scope,locator) VALUES (?1,?2)",
        params![key, locator],
    )?;
    read_binding(c, scope, key)?;
    Ok(())
}

pub(super) fn advance(c: &Connection, scope: &ScopeIdentity) -> Result<()> {
    let binding = read_session_binding(c, scope)?;
    let next = binding
        .active_window
        .get()
        .checked_add(1)
        .and_then(|n| MemoryWindowId::try_from(n).ok())
        .ok_or(StoreError::RevisionExhausted)?;
    let locator = NativeSessionLocator::from_scope(scope).key()?;
    c.execute(
        "INSERT INTO memory_windows(locator,id) VALUES (?1,?2)",
        params![locator, next.get() as i64],
    )?;
    owner_reflector::initialize(c, &locator, next)?;
    if c.execute(
        "UPDATE memory_owners SET active_window=?1 WHERE locator=?2 AND active_window=?3",
        params![
            next.get() as i64,
            locator,
            binding.active_window.get() as i64
        ],
    )? != 1
    {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(())
}
