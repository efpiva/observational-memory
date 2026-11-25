//! Owner-bound maintenance cache primitives. Association is not policy, source
//! access, membership, complete-search evidence or disclosure authorization.
use super::{exact_read::*, *};
use crate::index::*;

fn expected(header: &OwnerRecordHeader, binding: &MemoryOwnerBinding) -> Result<()> {
    if header.owner != binding.owner || header.birth_window > binding.active_window {
        return Err(StoreError::ReadBindingMismatch);
    }
    encoded_size(header, MAX_OWNER_HEADER_BYTES)?;
    if !valid_id(&header.id)
        || header.created_revision == 0
        || header.created_revision > i64::MAX as u64
        || header.append_ordinal >= MAX_APPEND_RECORDS
        || owner_record_integrity_digest(header)? != header.integrity_digest
    {
        return Err(StoreError::ReadBindingMismatch);
    }
    Ok(())
}
fn candidates(headers: &[OwnerRecordHeader], binding: &MemoryOwnerBinding) -> Result<()> {
    if !(1..=MAX_VECTOR_CANDIDATES).contains(&headers.len()) {
        return Err(invalid(ValidationError::InvalidPageLimit));
    }
    let mut ids = HashSet::new();
    for h in headers {
        expected(h, binding)?;
        if !ids.insert(&h.id) {
            return Err(invalid(ValidationError::DuplicateRecord));
        }
    }
    Ok(())
}
fn read_context(
    c: &Connection,
    scope: &ScopeIdentity,
    source: &str,
    binding: &MemoryOwnerBinding,
) -> Result<(String, u64)> {
    let (actual, _, graph, current) = result_graph::context(c, scope, source, &binding.owner)?;
    if actual != *binding {
        return Err(StoreError::ReadBindingMismatch);
    }
    Ok((graph, current))
}
fn match_header(
    c: &Connection,
    graph: &str,
    h: &OwnerRecordHeader,
    current: u64,
    cut: u64,
    w: &mut Work,
) -> Result<()> {
    if h.created_revision > cut {
        return Err(StoreError::ReadBindingMismatch);
    }
    let actual = result_graph::load_owner_header(c, graph, &h.owner, &h.id, current, w)?
        .ok_or(StoreError::ReadBindingMismatch)?;
    w.charge(encoded_size(&actual, MAX_OWNER_HEADER_BYTES)?)?;
    if actual != *h {
        return Err(StoreError::ReadBindingMismatch);
    }
    Ok(())
}

impl MemoryStore {
    /// Stateless exact-header continuation, including inactive/archived records.
    /// Reopen is supported; the expected active window and source handle remain
    /// independently checked. This does not claim eligible or complete search.
    pub fn read_owner_record_headers(
        &self,
        binding: &MemoryOwnerBinding,
        after: Option<&OwnerRecordHeader>,
        upper_revision: Option<u64>,
        limit: usize,
        max_bytes: usize,
    ) -> Result<OwnerRecordHeaderPage> {
        self.require_managed()?;
        if !(1..=64).contains(&limit) {
            return Err(invalid(ValidationError::InvalidPageLimit));
        }
        index::output_bound(max_bytes)?;
        if let Some(h) = after {
            if upper_revision.is_none() {
                return Err(invalid(ValidationError::InvalidRevision));
            }
            expected(h, binding)?;
        }
        let input = encoded_size(
            &(binding, after, upper_revision, limit, max_bytes),
            MAX_INDEX_INPUT_BYTES,
        )?;
        let tx = self.connection.unchecked_transaction()?;
        let (graph, current) = read_context(&tx, &self.scope, &self.scope_key, binding)?;
        let cut = checked_cut(upper_revision, current)?;
        let mut w = Work::with_limit(&graph, MAX_HEADER_RANGE_WORK_BYTES)?;
        w.charge(input)?;
        let lower = if let Some(h) = after {
            match_header(&tx, &graph, h, current, cut, &mut w)?;
            (h.created_revision as i64, h.append_ordinal as i64)
        } else {
            (0, 0)
        };
        let mut headers = result_graph::header_range(
            &tx,
            &graph,
            &binding.owner,
            current,
            cut,
            lower,
            limit,
            &mut w,
        )?;
        let has_more = headers.len() > limit;
        headers.truncate(limit);
        let result = OwnerRecordHeaderPage {
            upper_revision: cut,
            headers,
            has_more,
        };
        encoded_size(&result, max_bytes)?;
        tx.commit()?;
        Ok(result)
    }

    /// First-valid immutable cache writes on the installed capture route only.
    /// Only actual inserts advance the owner graph cut, never the active view or
    /// source/stage progress. Unrelated graph arrivals do not stale exact headers.
    pub fn put_owner_vectors(
        &mut self,
        binding: &MemoryOwnerBinding,
        space: &VectorSpace,
        items: &[OwnerVectorInput],
    ) -> Result<VectorPutOutcome> {
        self.require_managed()?;
        let canonical = space.canonical()?;
        if !(1..=MAX_VECTOR_PUT_ITEMS).contains(&items.len()) {
            return Err(invalid(ValidationError::InvalidPageLimit));
        }
        let mut ids = HashSet::new();
        for item in items {
            expected(&item.header, binding)?;
            if !ids.insert(&item.header.id) {
                return Err(invalid(ValidationError::DuplicateRecord));
            }
            if !valid_digest(&item.input_digest, INPUT_DIGEST_DOMAIN) {
                return Err(invalid(ValidationError::InvalidVector));
            }
            scaled_norm(&item.values, space.dimensions)?;
        }
        let input = encoded_size(&(binding, space, items), MAX_INDEX_INPUT_BYTES)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let (actual, locator, graph, current) = owner_maintenance::context(
            &tx,
            &self.scope,
            &self.scope_key,
            &binding.owner,
            binding.active_window,
        )?;
        if actual != *binding {
            return Err(StoreError::ReadBindingMismatch);
        }
        let mut w = Work::with_limit(&graph, MAX_INDEX_INPUT_BYTES * 16)?;
        w.charge(input)?;
        for item in items {
            match_header(&tx, &graph, &item.header, current, current, &mut w)?;
        }
        let mut missing = Vec::new();
        for item in items {
            if let Some(saved) = index::load_vector(
                &tx,
                &graph,
                &canonical,
                space,
                &item.header,
                current,
                current,
                &mut w,
            )? {
                if saved.input_digest != item.input_digest {
                    return Err(invalid(ValidationError::VectorBindingConflict));
                }
            } else {
                missing.push(item);
            }
        }
        let next = if missing.is_empty() {
            current
        } else {
            progress::next_revision(current)?
        };
        for item in &missing {
            index::insert_vector(
                &tx,
                &graph,
                &canonical,
                &item.header,
                &item.input_digest,
                &item.values,
                next,
            )?;
        }
        if !missing.is_empty()
            && tx.execute(
                "UPDATE memory_owners SET graph_revision=?1 WHERE locator=?2 AND graph_revision=?3",
                params![next as i64, locator, current as i64],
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

    /// Fixed-cut presence, not checksum/numeric or policy proof. Every complete
    /// header matches before any vector metadata is consulted.
    pub fn read_owner_vector_metadata(
        &self,
        binding: &MemoryOwnerBinding,
        space: &VectorSpace,
        headers: &[OwnerRecordHeader],
        upper_revision: u64,
        max_bytes: usize,
    ) -> Result<VectorMetadataPage> {
        self.require_managed()?;
        let canonical = space.canonical()?;
        candidates(headers, binding)?;
        index::output_bound(max_bytes)?;
        let input = encoded_size(
            &(binding, space, headers, upper_revision, max_bytes),
            MAX_INDEX_INPUT_BYTES,
        )?;
        let tx = self.connection.unchecked_transaction()?;
        let (graph, current) = read_context(&tx, &self.scope, &self.scope_key, binding)?;
        checked_cut(Some(upper_revision), current)?;
        let mut w = Work::with_limit(&graph, MAX_VECTOR_RANK_WORK_BYTES)?;
        w.charge(input)?;
        for h in headers {
            match_header(&tx, &graph, h, current, upper_revision, &mut w)?;
        }
        let mut entries = Vec::with_capacity(headers.len());
        for h in headers {
            let metadata = index::load_vector_metadata(
                &tx,
                &graph,
                &canonical,
                space,
                h,
                current,
                upper_revision,
                &mut w,
            )?;
            w.charge(h.id.len() + std::mem::size_of::<VectorMetadataEntry>())?;
            entries.push(VectorMetadataEntry {
                record_id: h.id.clone(),
                metadata,
            });
        }
        let result = VectorMetadataPage {
            upper_revision,
            entries,
        };
        encoded_size(&result, max_bytes)?;
        tx.commit()?;
        Ok(result)
    }

    /// Candidate-only scoring, not source access or disclosure permission.
    #[allow(clippy::too_many_arguments)]
    pub fn rank_owner_vectors(
        &self,
        binding: &MemoryOwnerBinding,
        space: &VectorSpace,
        query: &[f64],
        headers: &[OwnerRecordHeader],
        upper_revision: u64,
        limit: usize,
        max_bytes: usize,
    ) -> Result<OwnerVectorRanking> {
        self.require_managed()?;
        let canonical = space.canonical()?;
        candidates(headers, binding)?;
        if !(1..=MAX_VECTOR_RESULTS).contains(&limit) {
            return Err(invalid(ValidationError::InvalidPageLimit));
        }
        index::output_bound(max_bytes)?;
        scaled_norm(query, space.dimensions)?;
        let input = encoded_size(
            &(
                binding,
                space,
                query,
                headers,
                upper_revision,
                limit,
                max_bytes,
            ),
            MAX_INDEX_INPUT_BYTES,
        )?;
        let tx = self.connection.unchecked_transaction()?;
        let (graph, current) = read_context(&tx, &self.scope, &self.scope_key, binding)?;
        checked_cut(Some(upper_revision), current)?;
        let mut w = Work::with_limit(&graph, MAX_VECTOR_RANK_WORK_BYTES)?;
        w.charge(input)?;
        for h in headers {
            match_header(&tx, &graph, h, current, upper_revision, &mut w)?;
        }
        let mut result = OwnerVectorRanking {
            upper_revision,
            hits: Vec::new(),
            missing_ids: Vec::new(),
        };
        for h in headers {
            if let Some(saved) = index::load_vector(
                &tx,
                &graph,
                &canonical,
                space,
                h,
                current,
                upper_revision,
                &mut w,
            )? {
                w.charge(
                    encoded_size(h, MAX_OWNER_HEADER_BYTES)?
                        + std::mem::size_of::<RankedOwnerVector>(),
                )?;
                result.hits.push(RankedOwnerVector {
                    header: h.clone(),
                    score: cosine(query, &saved.values)
                        .map_err(|_| StoreError::InvalidStoredData)?,
                });
            } else {
                w.charge(h.id.len())?;
                result.missing_ids.push(h.id.clone());
            }
        }
        result
            .hits
            .sort_by(|a, b| index::compare_rank(a.score, &a.header, b.score, &b.header));
        result.hits.truncate(limit);
        encoded_size(&result, max_bytes)?;
        tx.commit()?;
        Ok(result)
    }
}
