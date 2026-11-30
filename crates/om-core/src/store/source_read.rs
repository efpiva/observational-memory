//! Metadata-first accepted-source reads. A header is not source/container permission.
use super::*;
use serde::Deserialize;

pub const MAX_SOURCE_HEADER_BYTES: usize = 128 * 1024;
pub const MAX_BOUND_SOURCE_BYTES: usize = 8 * 1024 * 1024;
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapturedSourceHeader {
    pub scope: ScopeIdentity,
    pub binding: AcceptedSourceBinding,
    pub target: AdmissionTarget,
    pub capture_format: String,
}
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct CapturedSourceHeaderLookup {
    pub upper_revision: u64,
    pub header: Option<CapturedSourceHeader>,
}
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct BoundCapturedSource {
    pub header: CapturedSourceHeader,
    pub raw_json: String,
}
macro_rules! protected_debug { ($($t:ty),+) => { $(impl fmt::Debug for $t {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(concat!(stringify!($t), "(<protected>)")) }
})+ }; }
protected_debug!(
    CapturedSourceHeader,
    CapturedSourceHeaderLookup,
    BoundCapturedSource
);
fn size<T: Serialize>(v: &T, max: usize) -> Result<()> {
    if encode(v)?.len() > max {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    Ok(())
}
fn request(id: &str, cut: Option<u64>, bytes: usize, ceiling: usize) -> Result<()> {
    if !valid_id(id) {
        return Err(invalid(ValidationError::InvalidId));
    }
    if bytes == 0 || bytes > ceiling {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    if let Some(cut) = cut {
        validate_admission_revision_input(cut)?;
    }
    Ok(())
}
fn cut(cut: Option<u64>, current: u64) -> Result<u64> {
    let cut = cut.unwrap_or(current);
    if cut > current {
        return Err(invalid(ValidationError::InvalidRevision));
    }
    Ok(cut)
}
pub(super) fn source_digest_valid(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn validate(h: &CapturedSourceHeader) -> Result<()> {
    scope_key(&h.scope)?;
    crate::admission::validate(&h.target, &h.scope).map_err(|_| StoreError::InvalidStoredData)?;
    validate_binding(&h.binding)?;
    let AcceptedOrigin::AcceptedDelivery { advancement_id, .. } = &h.binding.origin;
    if h.target.advancement_id != *advancement_id || h.capture_format != CAPTURE_FORMAT {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(())
}
pub(super) fn validate_binding(b: &AcceptedSourceBinding) -> Result<()> {
    let AcceptedOrigin::AcceptedDelivery {
        advancement_id,
        captured_revision,
        message_index,
        message_digest,
    } = &b.origin;
    if !b
        .source
        .entry_id
        .strip_prefix("accepted:")
        .is_some_and(source_digest_valid)
        || !source_digest_valid(&b.source.content_digest)
        || b.source.content_digest != *message_digest
        || b.source.parent_entry_id.is_some()
        || b.source.sequence.is_some()
        || *captured_revision == 0
        || *captured_revision > i64::MAX as u64
        || *message_index >= MAX_CAPTURE_MESSAGES as u64
        || !valid_id(advancement_id)
    {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(())
}
// Deliberately excludes messages_json and records entirely. A broken referenced
// row is not absence: LEFT JOIN keeps orphaned normalized metadata visible.
pub(super) fn load(
    c: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    id: &str,
    current: u64,
) -> Result<Option<CapturedSourceHeader>> {
    let row: Option<(String, Option<String>)> = c.query_row("SELECT CASE WHEN typeof(s.binding)='text' AND length(CAST(s.binding AS BLOB))<=16384 THEN s.binding END, CASE WHEN typeof(b.origin)='text' AND length(CAST(b.origin AS BLOB))<=16384 THEN b.origin END FROM sources s LEFT JOIN source_bindings b ON b.scope=s.scope AND b.id=s.id WHERE s.scope=?1 AND s.id=?2", params![key,id], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
    let Some((source, origin)) = row else {
        return Ok(None);
    };
    let origin = origin.ok_or(StoreError::InvalidStoredData)?;
    let binding = AcceptedSourceBinding {
        source: decode(&source)?,
        origin: decode(&origin)?,
    };
    if encode(&binding.source)? != source
        || encode(&binding.origin)? != origin
        || binding.source.entry_id != id
    {
        return Err(StoreError::InvalidStoredData);
    }
    let AcceptedOrigin::AcceptedDelivery {
        advancement_id,
        captured_revision,
        ..
    } = &binding.origin;
    let mut statement = c.prepare("SELECT CASE WHEN typeof(advancement_id)='text' AND length(CAST(advancement_id AS BLOB))<=1024 THEN advancement_id END, recorded_revision, CASE WHEN typeof(payload)='text' AND length(CAST(payload AS BLOB))<=32768 THEN payload END, CASE WHEN typeof(capture_format)='text' AND length(CAST(capture_format AS BLOB))<=64 THEN capture_format END FROM admission_targets WHERE scope=?1 AND advancement_id=?2")?;
    let mut rows = statement.query(params![key, advancement_id])?;
    let row = rows.next()?.ok_or(StoreError::InvalidStoredData)?;
    let recorded = read_admission_row(row, scope, current)?;
    let payload: String = row.get(2).map_err(|_| StoreError::InvalidStoredData)?;
    let format: String = row.get(3).map_err(|_| StoreError::InvalidStoredData)?;
    if recorded.recorded_revision != *captured_revision || encode(&recorded.target)? != payload {
        return Err(StoreError::InvalidStoredData);
    }
    let h = CapturedSourceHeader {
        scope: scope.clone(),
        binding,
        target: recorded.target,
        capture_format: format,
    };
    validate(&h)?;
    size(&h, MAX_SOURCE_HEADER_BYTES)?;
    Ok(Some(h))
}
fn within(h: &CapturedSourceHeader, cut: u64) -> bool {
    let AcceptedOrigin::AcceptedDelivery {
        captured_revision, ..
    } = h.binding.origin;
    captured_revision <= cut
}
impl MemoryStore {
    pub fn read_source_header(
        &self,
        id: &str,
        upper_revision: Option<u64>,
        max_bytes: usize,
    ) -> Result<CapturedSourceHeaderLookup> {
        self.require_managed()?;
        request(id, upper_revision, max_bytes, MAX_SOURCE_HEADER_BYTES)?;
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, true)?;
        let current = admission_revision(&tx, &self.scope_key)?;
        let upper_revision = cut(upper_revision, current)?;
        let header = load(&tx, &self.scope_key, &self.scope, id, current)?
            .filter(|h| within(h, upper_revision));
        let result = CapturedSourceHeaderLookup {
            upper_revision,
            header,
        };
        size(&result, max_bytes)?;
        tx.commit()?;
        Ok(result)
    }
    /// Caller must authorize both the source and its containing capture first.
    pub fn read_source_bound(
        &self,
        expected: &CapturedSourceHeader,
        upper_revision: u64,
        max_bytes: usize,
    ) -> Result<Option<BoundCapturedSource>> {
        self.require_managed()?;
        request(
            &expected.binding.source.entry_id,
            Some(upper_revision),
            max_bytes,
            MAX_BOUND_SOURCE_BYTES,
        )?;
        if expected.scope != self.scope {
            return Err(invalid(ValidationError::InvalidScope));
        }
        size(expected, MAX_SOURCE_HEADER_BYTES)?;
        validate(expected).map_err(|_| invalid(ValidationError::InvalidSource))?;
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, true)?;
        let current = admission_revision(&tx, &self.scope_key)?;
        cut(Some(upper_revision), current)?;
        let header = load(
            &tx,
            &self.scope_key,
            &self.scope,
            &expected.binding.source.entry_id,
            current,
        )?;
        let Some(header) = header.filter(|h| within(h, upper_revision)) else {
            size(&Option::<BoundCapturedSource>::None, max_bytes)?;
            tx.commit()?;
            return Ok(None);
        };
        if header != *expected {
            return Err(StoreError::ReadBindingMismatch);
        }
        let result = read_body(
            &tx,
            &self.scope_key,
            &self.scope,
            header,
            current,
            max_bytes,
        )?;
        tx.commit()?;
        Ok(Some(result))
    }
}

/// Same-snapshot body verification after the caller has matched the exact header.
pub(super) fn read_body(
    c: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    header: CapturedSourceHeader,
    current: u64,
    max_bytes: usize,
) -> Result<BoundCapturedSource> {
    let capture = runtime::captured_exact(c, key, scope, &header.target.advancement_id, current)?
        .ok_or(StoreError::InvalidStoredData)?;
    let AcceptedOrigin::AcceptedDelivery {
        captured_revision,
        message_index,
        ..
    } = header.binding.origin;
    if capture.target != header.target
        || capture.capture_format != header.capture_format
        || capture.recorded_revision != captured_revision
    {
        return Err(StoreError::InvalidStoredData);
    }
    let messages: Vec<&serde_json::value::RawValue> =
        serde_json::from_str(&capture.messages_json).map_err(|_| StoreError::InvalidStoredData)?;
    let raw = messages
        .get(message_index as usize)
        .ok_or(StoreError::InvalidStoredData)?;
    let selected = progress::accepted_message(scope, &capture, message_index as usize, raw)?;
    if selected.binding != header.binding {
        return Err(StoreError::InvalidStoredData);
    }
    let result = BoundCapturedSource {
        header,
        raw_json: selected.raw_json,
    };
    size(&result, max_bytes)?;
    Ok(result)
}
