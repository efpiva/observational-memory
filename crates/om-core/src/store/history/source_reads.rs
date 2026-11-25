//! Metadata-first exact event reads. These reads neither authorize nor advance work.
use super::*;

impl MemoryStore {
    pub fn read_historical_source_headers(
        &self,
        descriptor: &HistoricalImportDescriptor,
        start_ordinal: u64,
        limit: usize,
        max_bytes: usize,
    ) -> Result<HistoricalSourceHeaderPage> {
        self.require_managed()?;
        validate_descriptor(descriptor, &self.scope)?;
        page_limits(limit, max_bytes)?;
        let tx = self.connection.unchecked_transaction()?;
        check_scope(&tx, &self.scope, &self.scope_key)?;
        require_sealed(&tx, &self.scope_key, descriptor, &self.scope)?;
        if start_ordinal > descriptor.expected_event_count {
            return Err(StoreError::InvalidCursor);
        }
        let end = (start_ordinal + limit as u64).min(descriptor.expected_event_count);
        let mut headers = Vec::with_capacity(limit);
        let mut bytes = 0;
        let mut next = start_ordinal;
        let mut byte_limited = false;
        {
            let mut statement = tx.prepare(&format!("{HEADER_SELECT} WHERE scope=?1 AND import_id=?2 AND ordinal>=?3 ORDER BY ordinal LIMIT ?4"))?;
            let mut rows = statement.query(params![
                self.scope_key,
                descriptor.import_id,
                start_ordinal as i64,
                limit as i64
            ])?;
            while let Some(row) = rows.next()? {
                let header = header_row(row, descriptor)?;
                if header.ordinal != next || next >= end {
                    return Err(StoreError::InvalidStoredData);
                }
                if bytes + header.encoded_bytes > max_bytes {
                    if headers.is_empty() {
                        return Err(invalid(ValidationError::RequestTooLarge));
                    }
                    byte_limited = true;
                    break;
                }
                bytes += header.encoded_bytes;
                next += 1;
                headers.push(header);
            }
        }
        if !byte_limited && next != end {
            return Err(StoreError::InvalidStoredData);
        }
        tx.commit()?;
        Ok(HistoricalSourceHeaderPage {
            descriptor: descriptor.clone(),
            headers,
            next_ordinal: next,
        })
    }

    /// Compare every selected header in one read snapshot before fetching any raw JSON.
    pub fn read_historical_entries_bound(
        &self,
        descriptor: &HistoricalImportDescriptor,
        headers: &[HistoricalSourceHeader],
        max_bytes: usize,
    ) -> Result<HistoricalEntryPage> {
        self.require_managed()?;
        validate_descriptor(descriptor, &self.scope)?;
        let tx = self.connection.unchecked_transaction()?;
        check_scope(&tx, &self.scope, &self.scope_key)?;
        let result = read_bound(&tx, &self.scope_key, descriptor, headers, max_bytes)?;
        tx.commit()?;
        Ok(result)
    }
}

/// Reusable exact header rematch and bounded body read in the caller's snapshot.
pub(super) fn read_bound(
    c: &Connection,
    key: &str,
    descriptor: &HistoricalImportDescriptor,
    headers: &[HistoricalSourceHeader],
    max_bytes: usize,
) -> Result<HistoricalEntryPage> {
    page_limits(headers.len(), max_bytes)?;
    if encode(&headers)?.len() > 512 * 1024 {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    let start = headers[0].ordinal;
    let end = start
        .checked_add(headers.len() as u64)
        .filter(|end| *end <= descriptor.expected_event_count)
        .ok_or(StoreError::ReadBindingMismatch)?;
    let mut bytes = 0usize;
    for (i, header) in headers.iter().enumerate() {
        if header.ordinal != start + i as u64 {
            return Err(StoreError::ReadBindingMismatch);
        }
        bytes = bytes
            .checked_add(header.encoded_bytes)
            .filter(|bytes| *bytes <= max_bytes)
            .ok_or_else(|| invalid(ValidationError::RequestTooLarge))?;
    }
    require_sealed(c, key, descriptor, &descriptor.scope)?;
    {
        let mut statement = c.prepare(&format!(
            "{HEADER_SELECT} WHERE scope=?1 AND import_id=?2 AND ordinal=?3"
        ))?;
        for supplied in headers {
            let mut rows =
                statement.query(params![key, descriptor.import_id, supplied.ordinal as i64])?;
            let row = rows.next()?.ok_or(StoreError::ReadBindingMismatch)?;
            if header_row(row, descriptor)? != *supplied {
                return Err(StoreError::ReadBindingMismatch);
            }
        }
    }
    let mut entries = Vec::with_capacity(headers.len());
    for header in headers {
        let entry = read_entry(c, key, descriptor, header.ordinal)?;
        if source_header(&entry) != *header {
            return Err(StoreError::InvalidStoredData);
        }
        entries.push(entry);
    }
    Ok(HistoricalEntryPage {
        descriptor: descriptor.clone(),
        entries,
        next_ordinal: end,
    })
}

pub(super) fn require_sealed(
    c: &Connection,
    key: &str,
    d: &HistoricalImportDescriptor,
    scope: &ScopeIdentity,
) -> Result<()> {
    if !required_status(c, key, d, scope)?.sealed {
        return Err(invalid(ValidationError::InvalidSource));
    }
    Ok(())
}
pub(super) fn source_header(entry: &HistoricalEntry) -> HistoricalSourceHeader {
    HistoricalSourceHeader {
        ordinal: entry.ordinal,
        native: entry.native.clone(),
        source: entry.source.clone(),
        origin: entry.origin,
        encoded_bytes: entry.raw_json.len(),
    }
}
// Stored generated size preserves UTF-8 byte/type semantics without reading the
// protected source column. Size is metadata, not body integrity.
pub(super) const HEADER_SELECT: &str = "SELECT ordinal, raw_json_bytes, CASE WHEN typeof(native_metadata)='text' AND length(CAST(native_metadata AS BLOB))<=16384 THEN native_metadata END, CASE WHEN typeof(native_entry_id)='text' AND length(CAST(native_entry_id AS BLOB))<=1024 THEN native_entry_id END, CASE WHEN typeof(event_digest)='text' AND length(CAST(event_digest AS BLOB))=64 THEN event_digest END, CASE WHEN typeof(source_id)='text' AND length(CAST(source_id AS BLOB))=75 THEN source_id END FROM historical_entries";
pub(super) fn header_row(
    row: &rusqlite::Row<'_>,
    d: &HistoricalImportDescriptor,
) -> Result<HistoricalSourceHeader> {
    let ordinal: i64 = row.get(0)?;
    let bytes = row
        .get::<_, Option<i64>>(1)?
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
    if ordinal < 0
        || ordinal as u64 >= d.expected_event_count
        || bytes < 2
        || bytes as u64 > MAX_HISTORICAL_PAGE_BYTES as u64
        || native.entry_id != native_id
        || !digest
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(StoreError::InvalidStoredData);
    }
    validate_native(&native).map_err(|_| StoreError::InvalidStoredData)?;
    let source = source_reference_from_digest(d, ordinal as u64, digest, &native)?;
    if source.entry_id != source_id {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(HistoricalSourceHeader {
        ordinal: ordinal as u64,
        native,
        source,
        origin: ORIGIN,
        encoded_bytes: bytes as usize,
    })
}
