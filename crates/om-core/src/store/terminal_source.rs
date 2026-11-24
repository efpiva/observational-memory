//! Exact terminal evidence for an already selected, separately authorized SOURCE.
//! Stored owner association is structural binding, never policy authority. These
//! reads do not examine sources, advance stages, or require the active window.
use super::*;
use serde::Deserialize;
use std::io::{self, Write};

pub const MAX_TERMINAL_REFERENCE_BYTES: usize = 128 * 1024;
pub const MAX_TERMINAL_HEADER_BYTES: usize = 3 * 1024 * 1024;
pub const MAX_BOUND_TERMINAL_BYTES: usize = 8 * 1024 * 1024;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminalSourceReference {
    #[serde(deserialize_with = "exact_scope")]
    pub scope: ScopeIdentity,
    pub source: SourceReference,
    pub origin: TerminalSourceOrigin,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TerminalSourceOrigin {
    Accepted {
        delivery: AcceptedOrigin,
    },
    HistoricalEvent {
        import_id: String,
        snapshot_digest: String,
        ordinal: u64,
    },
    HistoricalFragment {
        import_id: String,
        snapshot_digest: String,
        ordinal: u64,
        manifest_digest: String,
        fragment_index: usize,
    },
}
/// Actual stored metadata, including the precise container and selected evidence
/// an adapter must authorize BEFORE calling the separate body method. Historical
/// provenance remains acceptance_unknown. A stored plan is not examination.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminalSourceHeader {
    pub reference: TerminalSourceReference,
    pub container: TerminalSourceContainer,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TerminalSourceContainer {
    Accepted {
        header: CapturedSourceHeader,
    },
    HistoricalEvent {
        descriptor: HistoricalImportDescriptor,
        header: HistoricalSourceHeader,
    },
    HistoricalFragment {
        descriptor: HistoricalImportDescriptor,
        plan: HistoricalFragmentPlan,
    },
}
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct BoundTerminalSource {
    pub header: TerminalSourceHeader,
    /// Only the selected accepted message, historical event, or rendered fragment.
    pub body: String,
}
macro_rules! protected_debug { ($($t:ty),+) => { $(impl fmt::Debug for $t {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(concat!(stringify!($t), "(<protected>)"))
    }
})+ }; }
protected_debug!(
    TerminalSourceReference,
    TerminalSourceOrigin,
    TerminalSourceHeader,
    TerminalSourceContainer,
    BoundTerminalSource
);

// ScopeIdentity's ordinary serde permits an omitted Option. Terminal evidence
// instead requires all nine coordinates, including an explicit null generation.
// Validation still belongs to the existing scope validator, not a second schema.
fn exact_scope<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<ScopeIdentity, D::Error> {
    let raw = Box::<serde_json::value::RawValue>::deserialize(d)?;
    if raw.get().len() > MAX_SCOPE_BYTES {
        return Err(serde::de::Error::custom("invalid terminal scope"));
    }
    let value: serde_json::Value = serde_json::from_str(raw.get())
        .map_err(|_| serde::de::Error::custom("invalid terminal scope"))?;
    if !value
        .as_object()
        .is_some_and(|o| o.len() == 9 && o.contains_key("native_generation"))
    {
        return Err(serde::de::Error::custom("invalid terminal scope"));
    }
    let scope: ScopeIdentity = serde_json::from_str(raw.get())
        .map_err(|_| serde::de::Error::custom("invalid terminal scope"))?;
    scope_key(&scope).map_err(|_| serde::de::Error::custom("invalid terminal scope"))?;
    Ok(scope)
}

// Count encoded bytes without allocating a second protected body or an unbounded
// serialized request. Every call is single-source; per-origin helpers separately
// bound capture/event/plan working sets and never hydrate a whole import.
struct Size {
    bytes: usize,
    limit: usize,
}
impl Write for Size {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(bytes.len())
            .filter(|&n| n <= self.limit)
            .ok_or_else(|| io::Error::other("CANNOT_FIT"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
fn size<T: Serialize>(value: &T, limit: usize) -> Result<()> {
    serde_json::to_writer(&mut Size { bytes: 0, limit }, value)
        .map_err(|_| invalid(ValidationError::RequestTooLarge))
}
fn limit(bytes: usize, ceiling: usize) -> Result<()> {
    if bytes == 0 || bytes > ceiling {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    Ok(())
}
pub(super) fn request(
    scope: &ScopeIdentity,
    owner: &MemoryOwnerIdentity,
    r: &TerminalSourceReference,
) -> Result<()> {
    size(r, MAX_TERMINAL_REFERENCE_BYTES)?;
    owner.validate()?;
    if r.scope != *scope {
        return Err(invalid(ValidationError::InvalidScope));
    }
    scope_key(&r.scope)?;
    let bad = || invalid(ValidationError::InvalidSource);
    if !valid_id(&r.source.entry_id)
        || !source_read::source_digest_valid(&r.source.content_digest)
        || r.source.parent_entry_id.is_some()
        || r.source.sequence.is_some()
    {
        return Err(bad());
    }
    match &r.origin {
        TerminalSourceOrigin::Accepted { delivery } => {
            source_read::validate_binding(&AcceptedSourceBinding {
                source: r.source.clone(),
                origin: delivery.clone(),
            })
            .map_err(|_| bad())?;
        }
        TerminalSourceOrigin::HistoricalEvent {
            import_id,
            snapshot_digest,
            ordinal,
        }
        | TerminalSourceOrigin::HistoricalFragment {
            import_id,
            snapshot_digest,
            ordinal,
            ..
        } => {
            if !valid_id(import_id)
                || !source_read::source_digest_valid(snapshot_digest)
                || *ordinal >= MAX_HISTORICAL_EVENTS
            {
                return Err(bad());
            }
        }
    }
    if let TerminalSourceOrigin::HistoricalFragment {
        manifest_digest,
        fragment_index,
        ..
    } = &r.origin
    {
        if !source_read::source_digest_valid(manifest_digest)
            || *fragment_index >= history::MAX_FRAGMENTS
        {
            return Err(bad());
        }
    }
    Ok(())
}
fn binding(
    c: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    owner: &MemoryOwnerIdentity,
) -> Result<()> {
    if owner::read_binding(c, scope, key)?.owner != *owner {
        return Err(StoreError::ReadBindingMismatch);
    }
    Ok(())
}

/// Reusable in an existing transaction. No new acquisition or policy decision.
pub(super) fn load(
    c: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    owner: &MemoryOwnerIdentity,
    r: &TerminalSourceReference,
) -> Result<Option<TerminalSourceHeader>> {
    request(scope, owner, r)?;
    binding(c, key, scope, owner)?;
    let container = match &r.origin {
        TerminalSourceOrigin::Accepted { delivery } => {
            let current = admission_revision(c, key)?;
            let Some(header) = source_read::load(c, key, scope, &r.source.entry_id, current)?
            else {
                return Ok(None);
            };
            if header.binding.source != r.source || header.binding.origin != *delivery {
                return Err(StoreError::ReadBindingMismatch);
            }
            TerminalSourceContainer::Accepted { header }
        }
        _ => {
            let Some(container) = history::terminal::load(c, key, scope, r)? else {
                return Ok(None);
            };
            container
        }
    };
    let result = TerminalSourceHeader {
        reference: r.clone(),
        container,
    };
    size(&result, MAX_TERMINAL_HEADER_BYTES)?;
    Ok(Some(result))
}

/// Independently rematch the exact header BEFORE any body access in this snapshot.
pub(super) fn read_bound(
    c: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    owner: &MemoryOwnerIdentity,
    expected: &TerminalSourceHeader,
    max_bytes: usize,
) -> Result<Option<BoundTerminalSource>> {
    limit(max_bytes, MAX_BOUND_TERMINAL_BYTES)?;
    size(expected, MAX_TERMINAL_HEADER_BYTES)?;
    let Some(header) = load(c, key, scope, owner, &expected.reference)? else {
        size(&Option::<BoundTerminalSource>::None, max_bytes)?;
        return Ok(None);
    };
    if header != *expected {
        return Err(StoreError::ReadBindingMismatch);
    }
    let body = match &header.container {
        TerminalSourceContainer::Accepted { header } => {
            source_read::read_body(
                c,
                key,
                scope,
                header.clone(),
                admission_revision(c, key)?,
                MAX_BOUND_SOURCE_BYTES,
            )?
            .raw_json
        }
        _ => history::terminal::body(c, key, &header)?,
    };
    let result = BoundTerminalSource { header, body };
    size(&result, max_bytes)?;
    Ok(Some(result))
}
impl MemoryStore {
    /// Caller already selected and separately authorized this exact SOURCE.
    /// This metadata result is NOT permission to read the indicated container.
    pub fn read_terminal_source_header(
        &self,
        owner: &MemoryOwnerIdentity,
        reference: &TerminalSourceReference,
        max_bytes: usize,
    ) -> Result<Option<TerminalSourceHeader>> {
        self.require_managed()?;
        limit(max_bytes, MAX_TERMINAL_HEADER_BYTES)?;
        let tx = self.connection.unchecked_transaction()?;
        let result = load(&tx, &self.scope_key, &self.scope, owner, reference)?;
        size(&result, max_bytes)?;
        tx.commit()?;
        Ok(result)
    }
    /// Caller must separately authorize the header's exact container AND selected
    /// evidence first. Owner association and possession of a header grant neither.
    pub fn read_terminal_source_bound(
        &self,
        owner: &MemoryOwnerIdentity,
        expected: &TerminalSourceHeader,
        max_bytes: usize,
    ) -> Result<Option<BoundTerminalSource>> {
        self.require_managed()?;
        let tx = self.connection.unchecked_transaction()?;
        let result = read_bound(
            &tx,
            &self.scope_key,
            &self.scope,
            owner,
            expected,
            max_bytes,
        )?;
        tx.commit()?;
        Ok(result)
    }
}
