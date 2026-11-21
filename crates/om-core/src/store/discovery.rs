//! Bounded protected metadata inventory. No acquisition, body reads or authority grant.
use super::*;

pub const MAX_DISCOVERY_SCOPES: usize = 64;
pub const MAX_DISCOVERY_BYTES: usize = 1024 * 1024;

#[derive(PartialEq, Eq, Serialize)]
pub struct DiscoveredScope {
    pub scope: ScopeIdentity,
    pub checkpoint: ProcessingCheckpoint,
}
#[derive(PartialEq, Eq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ScopeDiscovery {
    NotFound,
    Found { scopes: Vec<DiscoveredScope> },
}
impl fmt::Debug for DiscoveredScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DiscoveredScope(<protected>)")
    }
}
impl fmt::Debug for ScopeDiscovery {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound => f.write_str("ScopeDiscovery::NotFound"),
            Self::Found { .. } => f.write_str("ScopeDiscovery::Found(<protected>)"),
        }
    }
}
impl MemoryStore {
    /// Existing exact-locator generations only. Caller must authorize metadata access
    /// before calling. The complete result fits both limits or nothing is returned.
    /// Bytes count canonical core JSON of the result, including numeric checkpoints.
    pub fn discover_scopes(
        path: &Path,
        locator: &NativeSessionLocator,
        max_scopes: usize,
        max_bytes: usize,
    ) -> Result<ScopeDiscovery> {
        let key = locator.key()?;
        if !path.is_absolute()
            || path == Path::new(":memory:")
            || path.as_os_str().as_encoded_bytes().contains(&0)
        {
            return Err(invalid(ValidationError::InvalidPath));
        }
        if max_scopes == 0
            || max_scopes > MAX_DISCOVERY_SCOPES
            || max_bytes == 0
            || max_bytes > MAX_DISCOVERY_BYTES
        {
            return Err(invalid(ValidationError::InvalidPageLimit));
        }
        let mut connection = match Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        ) {
            Ok(c) => c,
            Err(e)
                if e.sqlite_error().map(|e| e.extended_code & 0xff)
                    == Some(rusqlite::ffi::SQLITE_CANTOPEN)
                    && path.try_exists().ok() == Some(false) =>
            {
                return Ok(ScopeDiscovery::NotFound)
            }
            Err(e) => return Err(e.into()),
        };
        connection.busy_timeout(std::time::Duration::ZERO)?;
        let tx = connection.transaction_with_behavior(TransactionBehavior::Deferred)?;
        let application: i64 = tx.pragma_query_value(None, "application_id", |r| r.get(0))?;
        let version: i64 = tx.pragma_query_value(None, "user_version", |r| r.get(0))?;
        if application != APPLICATION_ID {
            return Err(StoreError::UnrelatedDatabase);
        }
        if version != SCHEMA_VERSION {
            return Err(StoreError::UnsupportedSchema { version });
        }
        // Bound stored singleton identifiers before check_scope reads them again.
        // The same snapshot also bounds lineage/epoch before check_scope.
        let identity: Option<(String, String, String)> = tx.query_row(
            "SELECT CASE WHEN typeof(host_namespace)='text' AND length(CAST(host_namespace AS BLOB))<=?1 THEN host_namespace END,CASE WHEN typeof(agent_id)='text' AND length(CAST(agent_id AS BLOB))<=?1 THEN agent_id END,CASE WHEN typeof(persistence_domain)='text' AND length(CAST(persistence_domain AS BLOB))<=?1 THEN persistence_domain END FROM persistence_identity WHERE singleton=1",
            [MAX_ID_BYTES as i64], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        ).optional().map_err(|_| StoreError::InvalidStoredData)?;
        let (host, agent, domain) = identity.ok_or(StoreError::InvalidStoredData)?;
        if !valid_id(&host) || !valid_id(&agent) || !valid_id(&domain) {
            return Err(StoreError::InvalidStoredData);
        }
        if host != locator.host_namespace || agent != locator.agent_id {
            return Err(StoreError::UnrelatedDatabase);
        }
        if runtime::locator_retired(&tx, &key)? {
            return Err(StoreError::RetiredScope);
        }
        let present: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM managed_sessions WHERE locator=?1)",
            [&key],
            |r| r.get(0),
        )?;
        if !present {
            tx.commit()?;
            return Ok(ScopeDiscovery::NotFound);
        }
        let (lineage, epoch): (String, String) = tx.query_row(
            "SELECT CASE WHEN typeof(lineage_id)='text' AND length(CAST(lineage_id AS BLOB))<=?2 THEN lineage_id END,CASE WHEN typeof(epoch)='text' AND length(CAST(epoch AS BLOB))<=?2 THEN epoch END FROM managed_sessions WHERE locator=?1",
            params![key, MAX_ID_BYTES as i64], |r| Ok((r.get(0)?, r.get(1)?)),
        ).map_err(|_| StoreError::InvalidStoredData)?;
        if !valid_id(&lineage) || !valid_id(&epoch) {
            return Err(StoreError::InvalidStoredData);
        }
        let mut scopes = Vec::new();
        let mut bytes = encode(&ScopeDiscovery::Found { scopes: Vec::new() })?.len();
        {
            // CASE bounds each identity before SQLite materializes it for the client.
            // Never select source, message or record bodies.
            let mut statement = tx.prepare("SELECT CASE WHEN typeof(identity)='text' AND length(CAST(identity AS BLOB))<=?2 THEN identity END,revision,processing_start,processed_through FROM scopes WHERE managed_locator=?1 ORDER BY identity COLLATE BINARY LIMIT ?3")?;
            let mut rows = statement.query(params![
                key,
                MAX_SCOPE_BYTES as i64,
                (max_scopes + 1) as i64
            ])?;
            while let Some(row) = rows.next()? {
                if scopes.len() == max_scopes {
                    return Err(invalid(ValidationError::RequestTooLarge));
                }
                let encoded: String = row.get(0).map_err(|_| StoreError::InvalidStoredData)?;
                let scope: ScopeIdentity = decode(&encoded)?;
                if scope_key(&scope).map_err(|_| StoreError::InvalidStoredData)? != encoded
                    || NativeSessionLocator::from_scope(&scope) != *locator
                {
                    return Err(StoreError::InvalidStoredData);
                }
                runtime::check_scope(&tx, &scope, true)?;
                let integer = |i| -> Result<u64> {
                    match row.get_ref(i)? {
                        rusqlite::types::ValueRef::Integer(n) if n >= 0 => Ok(n as u64),
                        _ => Err(StoreError::InvalidStoredData),
                    }
                };
                let revision = integer(1)?;
                let start = integer(2)?;
                let current = integer(3)?;
                if start > current || current > revision {
                    return Err(StoreError::InvalidStoredData);
                }
                progress::validate_window(&tx, &encoded, start)?;
                let entry = DiscoveredScope {
                    scope,
                    checkpoint: ProcessingCheckpoint { start, current },
                };
                bytes += encode(&entry)?.len() + usize::from(!scopes.is_empty());
                if bytes > max_bytes {
                    return Err(invalid(ValidationError::RequestTooLarge));
                }
                scopes.push(entry);
            }
        }
        if scopes.is_empty() {
            return Err(StoreError::InvalidStoredData);
        }
        tx.commit()?;
        Ok(ScopeDiscovery::Found { scopes })
    }
}
