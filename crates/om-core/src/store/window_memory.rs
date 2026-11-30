//! Complete bounded protected active-window reads, not actor retrieval.
use super::*;

pub const MAX_WINDOW_MEMORY_RECORDS: usize = 64;
pub const MAX_WINDOW_MEMORY_TEXT_BYTES: usize = 64 * 1024;
pub const MAX_WINDOW_MEMORY_BYTES: usize = 2 * 1024 * 1024;

#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct WindowMemory {
    pub processing_start: u64,
    pub revision: u64,
    pub records: Vec<ReflectionInputRecord>,
}
impl fmt::Debug for WindowMemory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("WindowMemory(<protected>)")
    }
}

impl MemoryStore {
    /// One deferred read snapshot. Retained old windows remain readable after reset.
    /// Limits refuse the complete operation; they never select a successful prefix.
    pub fn read_window_memory(
        &self,
        processing_start: u64,
        max_records: usize,
        max_text_bytes: usize,
        max_bytes: usize,
    ) -> Result<WindowMemory> {
        self.require_managed()?;
        validate_admission_revision_input(processing_start)?;
        if !(1..=MAX_WINDOW_MEMORY_RECORDS).contains(&max_records)
            || !(1..=MAX_WINDOW_MEMORY_TEXT_BYTES).contains(&max_text_bytes)
            || !(1..=MAX_WINDOW_MEMORY_BYTES).contains(&max_bytes)
        {
            return Err(invalid(ValidationError::InvalidPageLimit));
        }
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, true)?;
        progress::validate_window(&tx, &self.scope_key, processing_start)?;
        let revision = admission_revision(&tx, &self.scope_key)?;
        let mut work = exact_read::Work::with_limit(
            &self.scope_key,
            crate::membership::MAX_MEMBERSHIP_WORK_BYTES,
        )?;
        let view = super::membership::snapshot(
            &tx,
            &self.scope_key,
            &self.scope,
            processing_start,
            revision,
            &mut work,
        )?;
        if view.active.len() > max_records {
            return Err(invalid(ValidationError::RequestTooLarge));
        }
        let ids = view
            .active
            .into_iter()
            .map(|r| r.header.id)
            .collect::<Vec<_>>();
        let mut result = WindowMemory {
            processing_start,
            revision,
            records: Vec::with_capacity(ids.len()),
        };
        let mut text_bytes = 0usize;
        for id in ids {
            let mut statement = tx.prepare("SELECT created_revision,append_ordinal,id,kind,CASE WHEN typeof(payload)='text' AND length(CAST(payload AS BLOB))<=?3 THEN payload END FROM records WHERE scope=?1 AND id=?2")?;
            let mut rows =
                statement.query(params![self.scope_key, id, MAX_APPEND_ENCODED_BYTES as i64])?;
            let row = rows.next()?.ok_or(StoreError::InvalidStoredData)?;
            let ordered = crate::record_page::read_immutable_row(row, revision)?;
            let (window, bounds) = progress::read_position(&tx, &self.scope_key, &id)?
                .ok_or(StoreError::InvalidStoredData)?;
            if window > processing_start || bounds.end.item >= ordered.created_revision {
                return Err(StoreError::InvalidStoredData);
            }
            text_bytes += ordered.record.text.len();
            if text_bytes > max_text_bytes {
                return Err(invalid(ValidationError::RequestTooLarge));
            }
            let payload = encode(&ordered.record)?;
            result.records.push(ReflectionInputRecord {
                coordinate: CreationCoordinate {
                    revision: ordered.created_revision,
                    ordinal: ordered.append_ordinal,
                },
                content_digest: progress::hash_fields(
                    b"om-window-memory-content-v1",
                    &[payload.as_bytes()],
                ),
                record: ordered.record,
                bounds,
            });
            if encode(&result)?.len() > max_bytes {
                return Err(invalid(ValidationError::RequestTooLarge));
            }
        }
        if encode(&result)?.len() > max_bytes {
            return Err(invalid(ValidationError::RequestTooLarge));
        }
        tx.commit()?;
        Ok(result)
    }
}
