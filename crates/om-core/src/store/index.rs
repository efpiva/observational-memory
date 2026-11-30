//! Short scoped metadata/index transactions. Consistency never grants permission.
use super::{exact_read::*, *};
use crate::index::*;
use rusqlite::types::ValueRef;
use std::mem::size_of;

impl MemoryStore {
    /// A finite protected metadata range. An anchor is a lower bound, not proof
    /// that earlier metadata was read or authorized. No handle-bound cursor state.
    pub fn read_record_headers(
        &self,
        after: Option<&RecordHeader>,
        upper_revision: Option<u64>,
        limit: usize,
        max_bytes: usize,
    ) -> Result<RecordHeaderPage> {
        if !(1..=64).contains(&limit) {
            return Err(invalid(ValidationError::InvalidPageLimit));
        }
        output_bound(max_bytes)?;
        if let Some(cut) = upper_revision {
            validate_admission_revision_input(cut)?;
        }
        if let Some(anchor) = after {
            if upper_revision.is_none() {
                return Err(invalid(ValidationError::InvalidRevision));
            }
            expected_header(anchor, &self.scope)?;
        }
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, self.managed)?;
        let current = admission_revision(&tx, &self.scope_key)?;
        let cut = checked_cut(upper_revision, current)?;
        crate::record_page::validate_coordinates(&tx, &self.scope_key, current)?;
        let mut work = Work::with_limit(&self.scope_key, MAX_HEADER_RANGE_WORK_BYTES)?;
        let lower = if let Some(anchor) = after {
            match_header(
                &tx,
                &self.scope_key,
                &self.scope,
                anchor,
                current,
                cut,
                &mut work,
            )?;
            (anchor.created_revision as i64, anchor.append_ordinal as i64)
        } else {
            (0, 0)
        };
        let mut page = RecordHeaderPage {
            upper_revision: cut,
            headers: Vec::with_capacity(limit),
            has_more: false,
        };
        {
            // Metadata only. Guard the ID before materializing it, then use the
            // same exact-header decoder as protected exact reads, including probe.
            let mut statement = tx.prepare("SELECT typeof(id),length(CAST(id AS BLOB)),CASE WHEN typeof(id)='text' AND length(CAST(id AS BLOB))<=?5 THEN id END FROM records WHERE scope=?1 AND (created_revision,append_ordinal)>(?2,?3) AND created_revision<=?4 ORDER BY created_revision,append_ordinal LIMIT ?6")?;
            let mut rows = statement.query(params![
                self.scope_key,
                lower.0,
                lower.1,
                cut as i64,
                MAX_ID_BYTES as i64,
                (limit + 1) as i64
            ])?;
            let mut previous = lower;
            while let Some(row) = rows.next()? {
                let id = guarded_text(row, 0, MAX_ID_BYTES)?;
                let header =
                    load_header(&tx, &self.scope_key, &self.scope, id, current, &mut work)?
                        .ok_or(StoreError::InvalidStoredData)?;
                charge_header(&mut work, &header)?;
                let coordinate = (header.created_revision as i64, header.append_ordinal as i64);
                if coordinate <= previous || header.created_revision > cut {
                    return Err(StoreError::InvalidStoredData);
                }
                previous = coordinate;
                if page.headers.len() == limit {
                    page.has_more = true;
                } else {
                    page.headers.push(header);
                }
            }
        }
        encoded_size(&page, max_bytes)?;
        tx.commit()?;
        Ok(page)
    }

    /// Atomic first-valid immutable cache writes against affected headers, not a
    /// global expected revision. No source, stage or checkpoint progress changes.
    pub fn put_vectors(
        &mut self,
        space: &VectorSpace,
        items: &[VectorInput],
    ) -> Result<VectorPutOutcome> {
        let canonical = space.canonical()?;
        if !(1..=MAX_VECTOR_PUT_ITEMS).contains(&items.len()) {
            return Err(invalid(ValidationError::InvalidPageLimit));
        }
        let mut ids = HashSet::new();
        for item in items {
            expected_header(&item.header, &self.scope)?;
            if !ids.insert(&item.header.id) {
                return Err(invalid(ValidationError::DuplicateRecord));
            }
            if !valid_digest(&item.input_digest, INPUT_DIGEST_DOMAIN) {
                return Err(invalid(ValidationError::InvalidVector));
            }
            scaled_norm(&item.values, space.dimensions)?;
        }
        encoded_size(&(space, items), MAX_INDEX_INPUT_BYTES)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        runtime::check_scope(&tx, &self.scope, self.managed)?;
        let current = admission_revision(&tx, &self.scope_key)?;
        // Input is already bounded at 8 MiB. Allow conservative headroom for
        // decoded classification label vectors rather than imposing the range's
        // independent 8 MiB metadata-work limit on an otherwise valid put.
        let mut work = Work::with_limit(&self.scope_key, MAX_INDEX_INPUT_BYTES * 16)?;
        for item in items {
            match_header(
                &tx,
                &self.scope_key,
                &self.scope,
                &item.header,
                current,
                current,
                &mut work,
            )?;
        }
        let mut missing = Vec::new();
        for item in items {
            if let Some(stored) = load_vector(
                &tx,
                &self.scope_key,
                &canonical,
                space,
                &item.header,
                current,
                current,
                &mut work,
            )? {
                if stored.input_digest != item.input_digest {
                    return Err(invalid(ValidationError::VectorBindingConflict));
                }
            } else {
                missing.push(item);
            }
        }
        if missing.is_empty() {
            tx.commit()?;
            return Ok(VectorPutOutcome {
                revision: current,
                inserted: 0,
                existing: items.len(),
            });
        }
        let next = current
            .checked_add(1)
            .filter(|v| *v <= i64::MAX as u64)
            .ok_or(StoreError::RevisionExhausted)?;
        for item in &missing {
            insert_vector(
                &tx,
                &self.scope_key,
                &canonical,
                &item.header,
                &item.input_digest,
                &item.values,
                next,
            )?;
        }
        if tx.execute(
            "UPDATE scopes SET revision=?1 WHERE identity=?2 AND revision=?3",
            params![next as i64, self.scope_key, current as i64],
        )? != 1
        {
            return Err(StoreError::InvalidStoredData);
        }
        let result = VectorPutOutcome {
            revision: next,
            inserted: missing.len(),
            existing: items.len() - missing.len(),
        };
        tx.commit()?;
        Ok(result)
    }

    /// Committed presence only, not checksum, numeric, policy or readiness proof.
    /// Callers must separately authorize this protected metadata read.
    pub fn read_vector_metadata(
        &self,
        space: &VectorSpace,
        candidate_headers: &[RecordHeader],
        upper_revision: Option<u64>,
        max_bytes: usize,
    ) -> Result<VectorMetadataPage> {
        let canonical = space.canonical()?;
        if !(1..=MAX_VECTOR_CANDIDATES).contains(&candidate_headers.len()) {
            return Err(invalid(ValidationError::InvalidPageLimit));
        }
        output_bound(max_bytes)?;
        if let Some(cut) = upper_revision {
            validate_admission_revision_input(cut)?;
        }
        let mut ids = HashSet::new();
        for header in candidate_headers {
            expected_header(header, &self.scope)?;
            if !ids.insert(&header.id) {
                return Err(invalid(ValidationError::DuplicateRecord));
            }
        }
        let input_bytes = encoded_size(
            &(space, candidate_headers, upper_revision, max_bytes),
            MAX_INDEX_INPUT_BYTES,
        )?;
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, self.managed)?;
        let current = admission_revision(&tx, &self.scope_key)?;
        let cut = checked_cut(upper_revision, current)?;
        let mut work = Work::with_limit(&self.scope_key, MAX_VECTOR_RANK_WORK_BYTES)?;
        work.charge(input_bytes)?;
        for header in candidate_headers {
            match_header(
                &tx,
                &self.scope_key,
                &self.scope,
                header,
                current,
                cut,
                &mut work,
            )?;
        }
        let mut result = VectorMetadataPage {
            upper_revision: cut,
            entries: Vec::with_capacity(candidate_headers.len()),
        };
        for header in candidate_headers {
            let metadata = load_vector_metadata(
                &tx,
                &self.scope_key,
                &canonical,
                space,
                header,
                current,
                cut,
                &mut work,
            )?;
            work.charge(header.id.len() + size_of::<VectorMetadataEntry>())?;
            result.entries.push(VectorMetadataEntry {
                record_id: header.id.clone(),
                metadata,
            });
        }
        encoded_size(&result, max_bytes)?;
        tx.commit()?;
        Ok(result)
    }

    /// Candidate-only scoring. Obtain query/candidate permissions independently
    /// before this call and fresh disclosure permission before exposing any text.
    pub fn rank_vectors(
        &self,
        space: &VectorSpace,
        query_values: &[f64],
        candidate_headers: &[RecordHeader],
        upper_revision: u64,
        limit: usize,
        max_bytes: usize,
    ) -> Result<VectorRanking> {
        let canonical = space.canonical()?;
        validate_admission_revision_input(upper_revision)?;
        if !(1..=MAX_VECTOR_CANDIDATES).contains(&candidate_headers.len())
            || !(1..=MAX_VECTOR_RESULTS).contains(&limit)
        {
            return Err(invalid(ValidationError::InvalidPageLimit));
        }
        output_bound(max_bytes)?;
        scaled_norm(query_values, space.dimensions)?;
        let mut ids = HashSet::new();
        for header in candidate_headers {
            expected_header(header, &self.scope)?;
            if !ids.insert(&header.id) {
                return Err(invalid(ValidationError::DuplicateRecord));
            }
        }
        let input_bytes = encoded_size(
            &(
                space,
                query_values,
                candidate_headers,
                upper_revision,
                limit,
                max_bytes,
            ),
            MAX_INDEX_INPUT_BYTES,
        )?;
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, self.managed)?;
        let current = admission_revision(&tx, &self.scope_key)?;
        checked_cut(Some(upper_revision), current)?;
        let mut work = Work::with_limit(&self.scope_key, MAX_VECTOR_RANK_WORK_BYTES)?;
        work.charge(input_bytes)?;
        // Validate ALL expected headers before selecting ANY vector body.
        for header in candidate_headers {
            match_header(
                &tx,
                &self.scope_key,
                &self.scope,
                header,
                current,
                upper_revision,
                &mut work,
            )?;
        }
        let mut result = VectorRanking {
            upper_revision,
            hits: Vec::new(),
            missing_ids: Vec::new(),
        };
        for header in candidate_headers {
            if let Some(stored) = load_vector(
                &tx,
                &self.scope_key,
                &canonical,
                space,
                header,
                current,
                upper_revision,
                &mut work,
            )? {
                let score = cosine(query_values, &stored.values)
                    .map_err(|_| StoreError::InvalidStoredData)?;
                result.hits.push(RankedVector {
                    header: header.clone(),
                    score,
                });
            } else {
                result.missing_ids.push(header.id.clone());
            }
        }
        result
            .hits
            .sort_by(|a, b| compare_rank(a.score, &a.header, b.score, &b.header));
        result.hits.truncate(limit);
        encoded_size(&result, max_bytes)?;
        tx.commit()?;
        Ok(result)
    }
}

pub(super) fn output_bound(max: usize) -> Result<()> {
    if max == 0 || max > MAX_INDEX_OUTPUT_BYTES {
        return Err(too_large());
    }
    Ok(())
}
fn expected_header(header: &RecordHeader, scope: &ScopeIdentity) -> Result<()> {
    if header.scope != *scope {
        return Err(invalid(ValidationError::InvalidScope));
    }
    encoded_size(header, MAX_RECORD_HEADER_BYTES)?;
    encoded_size(&header.admitted_classification, MAX_APPEND_ENCODED_BYTES)?;
    validate_header(header).map_err(|_| invalid(ValidationError::InvalidRecord))
}
fn charge_header(work: &mut Work, header: &RecordHeader) -> Result<()> {
    // Includes cloned scope strings and encoded classification storage in addition
    // to exact-header decoding's label-vector allocation and fixed struct charge.
    work.charge(encoded_size(header, MAX_RECORD_HEADER_BYTES)?)
}
#[allow(clippy::too_many_arguments)]
fn match_header(
    c: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    expected: &RecordHeader,
    current: u64,
    cut: u64,
    work: &mut Work,
) -> Result<()> {
    if expected.created_revision > cut {
        return Err(StoreError::ReadBindingMismatch);
    }
    let actual = load_header(c, key, scope, &expected.id, current, work)?
        .ok_or(StoreError::ReadBindingMismatch)?;
    charge_header(work, &actual)?;
    if actual != *expected {
        return Err(StoreError::ReadBindingMismatch);
    }
    Ok(())
}
pub(super) struct StoredVector {
    pub input_digest: String,
    pub values: Vec<f64>,
}
/// Only immutable vector binding fields, never a manufactured source scope.
pub(super) trait VectorHeader {
    fn id(&self) -> &str;
    fn payload_digest(&self) -> &str;
    fn created_revision(&self) -> u64;
    fn append_ordinal(&self) -> usize;
}
pub(super) fn compare_rank<H: VectorHeader>(a: f64, ah: &H, b: f64, bh: &H) -> std::cmp::Ordering {
    b.total_cmp(&a)
        .then_with(|| ah.created_revision().cmp(&bh.created_revision()))
        .then_with(|| ah.append_ordinal().cmp(&bh.append_ordinal()))
        .then_with(|| ah.id().cmp(bh.id()))
}
macro_rules! vector_header {
    ($t:ty) => {
        impl VectorHeader for $t {
            fn id(&self) -> &str {
                &self.id
            }
            fn payload_digest(&self) -> &str {
                &self.payload_digest
            }
            fn created_revision(&self) -> u64 {
                self.created_revision
            }
            fn append_ordinal(&self) -> usize {
                self.append_ordinal
            }
        }
    };
}
vector_header!(RecordHeader);
vector_header!(OwnerRecordHeader);

pub(super) fn insert_vector<H: VectorHeader>(
    c: &Connection,
    key: &str,
    canonical: &str,
    header: &H,
    input_digest: &str,
    values: &[f64],
    next: u64,
) -> Result<()> {
    let bytes: Vec<u8> = values.iter().flat_map(|v| v.to_le_bytes()).collect();
    c.execute("INSERT INTO vectors(scope,canonical_space,record_id,payload_digest,input_digest,vector_bytes,byte_digest,created_revision) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)", params![key, canonical, header.id(), header.payload_digest(), input_digest, bytes, byte_digest(&bytes), next as i64])?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn load_vector_metadata<H: VectorHeader>(
    c: &Connection,
    key: &str,
    canonical: &str,
    space: &VectorSpace,
    header: &H,
    current: u64,
    cut: u64,
    work: &mut Work,
) -> Result<Option<VectorMetadata>> {
    // A row after cut is missing. This query never selects vector bytes.
    {
        let mut statement = c.prepare("SELECT typeof(payload_digest),length(CAST(payload_digest AS BLOB)),CASE WHEN typeof(payload_digest)='text' AND length(CAST(payload_digest AS BLOB))<=128 THEN payload_digest END,typeof(input_digest),length(CAST(input_digest AS BLOB)),CASE WHEN typeof(input_digest)='text' AND length(CAST(input_digest AS BLOB))<=128 THEN input_digest END,CASE WHEN typeof(created_revision)='integer' THEN created_revision END,typeof(byte_digest),length(CAST(byte_digest AS BLOB)),CASE WHEN typeof(byte_digest)='text' AND length(CAST(byte_digest AS BLOB))<=128 THEN byte_digest END,typeof(vector_bytes),length(vector_bytes) FROM vectors WHERE scope=?1 AND canonical_space=?2 AND record_id=?3")?;
        let mut rows = statement.query(params![key, canonical, header.id()])?;
        let Some(row) = rows.next()? else {
            return Ok(None);
        };
        let created = match row.get_ref(6)? {
            ValueRef::Integer(v)
                if v > 0 && v as u64 <= current && v as u64 > header.created_revision() =>
            {
                v as u64
            }
            _ => return Err(StoreError::InvalidStoredData),
        };
        if created > cut {
            return Ok(None);
        }
        let payload = guarded_text(row, 0, 128)?;
        let input = guarded_text(row, 3, 128)?;
        let digest = guarded_text(row, 7, 128)?;
        work.charge(payload.len() + input.len() + digest.len() + size_of::<VectorMetadata>())?;
        let size = space.dimensions * size_of::<f64>();
        if payload != header.payload_digest()
            || !valid_digest(input, INPUT_DIGEST_DOMAIN)
            || !valid_digest(digest, VECTOR_DIGEST_DOMAIN)
            || !matches!((row.get_ref(10)?, row.get_ref(11)?),
                (ValueRef::Text(b"blob"), ValueRef::Integer(n)) if n == size as i64)
        {
            return Err(StoreError::InvalidStoredData);
        }
        Ok(Some(VectorMetadata {
            payload_digest: payload.to_owned(),
            input_digest: input.to_owned(),
            byte_digest: digest.to_owned(),
            created_revision: created,
        }))
    }
}
#[allow(clippy::too_many_arguments)]
pub(super) fn load_vector<H: VectorHeader>(
    c: &Connection,
    key: &str,
    canonical: &str,
    space: &VectorSpace,
    header: &H,
    current: u64,
    cut: u64,
    work: &mut Work,
) -> Result<Option<StoredVector>> {
    let Some(metadata) =
        load_vector_metadata(c, key, canonical, space, header, current, cut, work)?
    else {
        return Ok(None);
    };
    let size = space.dimensions * size_of::<f64>();
    let mut statement = c.prepare("SELECT typeof(vector_bytes),length(vector_bytes),CASE WHEN typeof(vector_bytes)='blob' AND length(vector_bytes)=?4 THEN vector_bytes END,typeof(byte_digest),length(CAST(byte_digest AS BLOB)),CASE WHEN typeof(byte_digest)='text' AND length(CAST(byte_digest AS BLOB))<=128 THEN byte_digest END FROM vectors WHERE scope=?1 AND canonical_space=?2 AND record_id=?3")?;
    let mut rows = statement.query(params![key, canonical, header.id(), size as i64])?;
    let row = rows.next()?.ok_or(StoreError::InvalidStoredData)?;
    let bytes = match (row.get_ref(0)?, row.get_ref(1)?, row.get_ref(2)?) {
        (ValueRef::Text(b"blob"), ValueRef::Integer(n), ValueRef::Blob(bytes))
            if n == size as i64 && bytes.len() == size =>
        {
            bytes
        }
        _ => return Err(StoreError::InvalidStoredData),
    };
    let digest = guarded_text(row, 3, 128)?;
    work.charge(size * 2 + digest.len())?;
    if digest != metadata.byte_digest || byte_digest(bytes) != digest {
        return Err(StoreError::InvalidStoredData);
    }
    let values: Vec<f64> = bytes
        .chunks_exact(8)
        .map(|b| f64::from_le_bytes(b.try_into().expect("eight-byte chunk")))
        .collect();
    scaled_norm(&values, space.dimensions).map_err(|_| StoreError::InvalidStoredData)?;
    Ok(Some(StoredVector {
        input_digest: metadata.input_digest,
        values,
    }))
}
