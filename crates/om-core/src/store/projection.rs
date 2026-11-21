//! Immutable metadata manifests and their independent window-local selection CAS.
use super::*;
use crate::{membership::*, memory_render::*, projection::*};

fn refusal() -> StoreError {
    invalid(ValidationError::InvalidProjection)
}
fn conflict() -> StoreError {
    invalid(ValidationError::ProjectionConflict)
}
fn hash_valid(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
fn hash(domain: &[u8], v: &impl Serialize) -> Result<String> {
    encoded_size(v, MAX_PROJECTION_BYTES)?;
    Ok(progress::hash_fields(domain, &[encode(v)?.as_bytes()]))
}
/// Bounded exact-request commitment for readback after an uncertain save.
/// Computing it is not validation, exposure permission or permission to replay.
pub fn projection_request_digest(request: &SaveProjection) -> Result<String> {
    hash(b"om-projection-request-v1", request)
}
fn head_valid(h: &ProjectionHead) -> bool {
    valid_id(&h.selection_id)
        && hash_valid(&h.digest)
        && h.revision > 0
        && h.revision <= i64::MAX as u64
}
pub(crate) fn source_shape(s: &ProjectionSourceBinding) -> Result<()> {
    if s.turns.is_empty()
        || s.turns.len() > MAX_PROJECTION_TURNS
        || s.selected_turn_count == 0
        || s.selected_turn_count > s.turns.len()
        || !valid_id(&s.reader_profile)
        || !valid_id(&s.expected_owner.engine_id)
        || !optional_id(&s.expected_owner.plugin_id)
        || s.selected_terminal_cursor.is_empty()
        || s.selected_terminal_cursor.len() > MAX_SELECTED_CURSOR_BYTES
        || !valid_id(&s.selected_terminal_entry_id)
    {
        return Err(refusal());
    }
    let mut count = 0usize;
    for t in &s.turns {
        count = count.checked_add(t.entries.len()).ok_or_else(refusal)?;
        if t.entries.is_empty() || count > MAX_PROJECTION_ENTRIES {
            return Err(refusal());
        }
    }
    encoded_size(s, MAX_PROJECTION_SOURCE_BYTES)?;
    let mut ids = HashSet::new();
    let mut entries = HashSet::new();
    let mut previous_revision = 0;
    let mut previous_ordinal = 0;
    for t in &s.turns {
        if !valid_id(&t.advancement_id)
            || !ids.insert(&t.advancement_id)
            || t.recorded_revision <= previous_revision
            || t.recorded_revision > i64::MAX as u64
            || !hash_valid(&t.delivered_messages_digest.value)
        {
            return Err(refusal());
        }
        previous_revision = t.recorded_revision;
        for e in &t.entries {
            if !valid_id(&e.entry_id)
                || !optional_id(&e.effective_parent_id)
                || !entries.insert(&e.entry_id)
                || !hash_valid(&e.complete_message_sha256)
                || e.visible_ordinal <= previous_ordinal
                || e.visible_ordinal > 9_007_199_254_740_991
            {
                return Err(refusal());
            }
            previous_ordinal = e.visible_ordinal;
        }
    }
    let prefix = &s.turns[..s.selected_turn_count];
    if prefix.iter().map(|t| t.entries.len()).sum::<usize>() != s.selected_prefix_message_count
        || prefix
            .last()
            .and_then(|t| t.entries.last())
            .map(|e| &e.entry_id)
            != Some(&s.selected_terminal_entry_id)
    {
        return Err(refusal());
    }
    Ok(())
}
fn state_shape(s: &ProjectionState) -> Result<()> {
    scope_key(&s.scope)?;
    if s.scope.native_generation.is_none()
        || s.scope != s.snapshot.scope
        || s.checkpoint.start != s.snapshot.processing_start
        || s.checkpoint.start >= s.checkpoint.current
        || s.checkpoint.current > s.snapshot.cut
        || s.snapshot.cut > i64::MAX as u64
        || s.snapshot.view_version > s.snapshot.cut
        || s.snapshot.active.len() > MAX_ACTIVE_RECORDS
        || s.observer.stage != Stage::Observer
        || s.reflector.stage != Stage::Reflector
        || s.observer.processing_start != s.checkpoint.start
        || s.reflector.processing_start != s.checkpoint.start
        || s.observer.cursor
            != (StageCursor::Observer {
                captured_revision: s.checkpoint.current,
            })
    {
        return Err(refusal());
    }
    encoded_size(s, MAX_PROJECTION_BYTES)?;
    Ok(())
}
/// Pure bounded request validation for independent transport entry points.
/// Store-backed binding and the one canonical render remain save's responsibility.
pub fn validate_projection_request(request: &SaveProjection) -> Result<()> {
    if !valid_id(&request.selection_id)
        || !valid_id(&request.policy_binding)
        || request
            .expected_predecessor
            .as_ref()
            .is_some_and(|p| !head_valid(p))
    {
        return Err(refusal());
    }
    state_shape(&request.state)?;
    source_shape(&request.source)?;
    encoded_size(request, MAX_PROJECTION_BYTES)?;
    let state = &request.state;
    for p in [&state.observer, &state.reflector] {
        if p.revision > state.snapshot.cut {
            return Err(refusal());
        }
        let floor = match &p.cursor {
            StageCursor::Observer { captured_revision }
                if p.stage == Stage::Observer
                    && *captured_revision >= p.processing_start
                    && *captured_revision <= state.snapshot.cut
                    && (p.revision == 0) == (*captured_revision == p.processing_start) =>
            {
                *captured_revision
            }
            StageCursor::Reflector { after }
                if p.stage == Stage::Reflector && (p.revision == 0) == after.is_none() =>
            {
                if let Some(a) = after {
                    if a.revision == 0
                        || a.revision > state.snapshot.cut
                        || a.ordinal >= MAX_APPEND_RECORDS
                    {
                        return Err(refusal());
                    }
                }
                after.as_ref().map_or(0, |a| a.revision)
            }
            _ => return Err(refusal()),
        };
        if p.revision == 0 {
            if p.last_batch_id.is_some() || p.last_batch_digest.is_some() || p.last_result.is_some()
            {
                return Err(refusal());
            }
        } else {
            let r = p.last_result.as_ref().ok_or_else(refusal)?;
            if !p.last_batch_id.as_deref().is_some_and(valid_id)
                || !p.last_batch_digest.as_deref().is_some_and(hash_valid)
                || r.stage_revision != p.revision
                || r.cursor != p.cursor
                || r.scope_revision <= floor
                || r.scope_revision > state.snapshot.cut
                || r.stage_revision > r.scope_revision
                || r.record_ids.len() > MAX_APPEND_RECORDS
                || r.record_ids.iter().any(|id| !valid_id(id))
                || r.record_ids.iter().collect::<HashSet<_>>().len() != r.record_ids.len()
            {
                return Err(refusal());
            }
        }
    }
    if request.source.turns.last().map(|t| t.recorded_revision) != Some(state.checkpoint.current)
        || request.source.turns[0].recorded_revision <= state.checkpoint.start
    {
        return Err(refusal());
    }
    validate_current_memory_input(&CapturedMemoryInput {
        snapshot: state.snapshot.clone(),
        bodies: request.bodies.clone(),
    })
    .map_err(|_| refusal())
}
/// Complete finite descriptor enumeration, deliberately never selecting messages_json.
/// Intermediate native IDs, payload equivalence and cursor semantics remain adapter assertions.
fn source_correspondence(
    c: &Connection,
    key: &str,
    state: &ProjectionState,
    source: &ProjectionSourceBinding,
) -> Result<()> {
    let mut stmt = c.prepare("SELECT CASE WHEN typeof(advancement_id)='text' AND length(CAST(advancement_id AS BLOB))<=1024 THEN advancement_id END,recorded_revision,CASE WHEN typeof(payload)='text' AND length(CAST(payload AS BLOB))<=32768 THEN payload END,CASE WHEN typeof(capture_format)='text' AND length(CAST(capture_format AS BLOB))<=64 THEN capture_format END,messages_json IS NOT NULL FROM admission_targets WHERE scope=?1 AND recorded_revision>?2 AND recorded_revision<=?3 ORDER BY recorded_revision LIMIT 65")?;
    let mut rows = stmt.query(params![
        key,
        state.checkpoint.start as i64,
        state.checkpoint.current as i64
    ])?;
    let mut index = 0;
    while let Some(row) = rows.next()? {
        let t = source.turns.get(index).ok_or_else(refusal)?;
        let stored = read_admission_row(row, &state.scope, state.snapshot.cut)?;
        let format: Option<String> = row.get(3)?;
        let captured: bool = row.get(4)?;
        let first = &t.entries[0];
        let last = t.entries.last().ok_or_else(refusal)?;
        if !captured
            || format.as_deref() != Some(CAPTURE_FORMAT)
            || stored.target.owner != source.expected_owner
            || stored.target.advancement_id != t.advancement_id
            || stored.recorded_revision != t.recorded_revision
            || stored.target.delivered_messages_digest != t.delivered_messages_digest
            || stored.target.admission.anchor.entry_id != first.entry_id
            || stored.target.admission.anchor.effective_parent_id != first.effective_parent_id
            || stored.target.terminal.entry_id != last.entry_id
            || stored.target.terminal.effective_parent_id != last.effective_parent_id
        {
            return Err(refusal());
        }
        index += 1;
    }
    if index != source.turns.len()
        || source.turns.last().map(|t| t.recorded_revision) != Some(state.checkpoint.current)
    {
        return Err(refusal());
    }
    Ok(())
}
fn historical(
    c: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    m: &ProjectionManifest,
) -> Result<()> {
    let s = &m.state;
    if s.scope != *scope {
        return Err(StoreError::InvalidStoredData);
    }
    progress::validate_saved_progress(c, key, s.snapshot.cut, s.observer.clone())?;
    progress::validate_saved_progress(c, key, s.snapshot.cut, s.reflector.clone())?;
    let mut w = exact_read::Work::with_limit(key, MAX_MEMBERSHIP_WORK_BYTES)?;
    if membership::snapshot(c, key, scope, s.checkpoint.start, s.snapshot.cut, &mut w)?
        != s.snapshot
    {
        return Err(StoreError::InvalidStoredData);
    }
    membership::validate_relations(c, key, &s.snapshot, s.snapshot.cut, &[], &[], &mut w)?;
    source_correspondence(c, key, s, &m.source)?;
    Ok(())
}
fn manifest_shape(m: &ProjectionManifest) -> Result<()> {
    state_shape(&m.state)?;
    source_shape(&m.source)?;
    if !valid_id(&m.selection_id)
        || !valid_id(&m.policy_binding)
        || !hash_valid(&m.request_digest)
        || m.selection_revision == 0
        || m.selection_revision > i64::MAX as u64
        || match &m.predecessor {
            Some(p) => {
                !head_valid(p)
                    || p.revision.checked_add(1) != Some(m.selection_revision)
                    || p.selection_id == m.selection_id
            }
            None => m.selection_revision != 1,
        }
        || m.rendering.renderer_version != MEMORY_RENDERER_VERSION
        || m.rendering.estimator_version != MEMORY_ESTIMATOR_VERSION
        || m.rendering.ordering_version != PROJECTION_ORDERING_VERSION
        || !hash_valid(&m.rendering.text_sha256)
        || m.rendering.emitted_bytes == 0
        || m.rendering.emitted_bytes > MAX_MEMORY_RENDER_BYTES
        || m.rendering.estimated_tokens != m.rendering.emitted_bytes.div_ceil(4)
        || m.rendering.selected_ids != ordered_memory_ids(&m.state.snapshot)
    {
        return Err(refusal());
    }
    encoded_size(m, MAX_PROJECTION_BYTES)?;
    Ok(())
}
fn manifest_head(m: &ProjectionManifest) -> Result<ProjectionHead> {
    Ok(ProjectionHead {
        selection_id: m.selection_id.clone(),
        revision: m.selection_revision,
        digest: hash(b"om-projection-manifest-v1", m)?,
    })
}
fn read_manifest(
    c: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    id: &str,
) -> Result<Option<SavedProjection>> {
    let mut stmt = c.prepare("SELECT typeof(manifest),length(CAST(manifest AS BLOB)),CASE WHEN typeof(manifest)='text' AND length(CAST(manifest AS BLOB))<=8388608 THEN manifest END,CASE WHEN typeof(digest)='text' AND length(CAST(digest AS BLOB))=64 THEN digest END,CASE WHEN typeof(processing_start)='integer' THEN processing_start END,CASE WHEN typeof(selection_revision)='integer' THEN selection_revision END FROM projection_manifests WHERE scope=?1 AND selection_id=?2")?;
    let mut rows = stmt.query(params![key, id])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let payload = exact_read::guarded_text(row, 0, MAX_PROJECTION_BYTES)?;
    let m: ProjectionManifest = decode(payload)?;
    manifest_shape(&m).map_err(|_| StoreError::InvalidStoredData)?;
    if encode(&m)? != payload {
        return Err(StoreError::InvalidStoredData);
    }
    let digest: String = row.get(3)?;
    let window: i64 = row.get(4)?;
    let revision: i64 = row.get(5)?;
    let head = manifest_head(&m)?;
    if head.digest != digest
        || m.selection_id != id
        || window < 0
        || window as u64 != m.state.checkpoint.start
        || revision <= 0
        || revision as u64 != m.selection_revision
    {
        return Err(StoreError::InvalidStoredData);
    }
    if let Some(p) = &m.predecessor {
        let prior: Option<(i64, i64, String)> = c.query_row(
            "SELECT CASE WHEN typeof(processing_start)='integer' THEN processing_start END,CASE WHEN typeof(selection_revision)='integer' THEN selection_revision END,CASE WHEN typeof(digest)='text' AND length(CAST(digest AS BLOB))=64 THEN digest END FROM projection_manifests WHERE scope=?1 AND selection_id=?2",
            params![key,p.selection_id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
        ).optional()?;
        if prior != Some((window, p.revision as i64, p.digest.clone())) {
            return Err(StoreError::InvalidStoredData);
        }
    }
    historical(c, key, scope, &m).map_err(|_| StoreError::InvalidStoredData)?;
    let result = SavedProjection { head, manifest: m };
    encoded_size(&result, MAX_PROJECTION_BYTES)?;
    Ok(Some(result))
}
fn read_head(c: &Connection, key: &str, window: u64) -> Result<Option<ProjectionHead>> {
    let mut stmt = c.prepare("SELECT CASE WHEN typeof(selection_id)='text' AND length(CAST(selection_id AS BLOB))<=1024 THEN selection_id END,CASE WHEN typeof(digest)='text' AND length(CAST(digest AS BLOB))=64 THEN digest END,CASE WHEN typeof(selection_revision)='integer' THEN selection_revision END FROM projection_heads WHERE scope=?1 AND processing_start=?2")?;
    let mut rows = stmt.query(params![key, window as i64])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let head = ProjectionHead {
        selection_id: row.get(0)?,
        digest: row.get(1)?,
        revision: row.get::<_, u64>(2)?,
    };
    if !head_valid(&head) {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(Some(head))
}
pub(super) fn selected(
    c: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    window: u64,
) -> Result<Option<SavedProjection>> {
    let Some(head) = read_head(c, key, window)? else {
        return Ok(None);
    };
    let saved =
        read_manifest(c, key, scope, &head.selection_id)?.ok_or(StoreError::InvalidStoredData)?;
    if saved.head != head || saved.manifest.state.checkpoint.start != window {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(Some(saved))
}
impl MemoryStore {
    /// Render and persist metadata only. Success neither changes source/stage
    /// progress nor proves native reduction, policy approval or model exposure.
    pub fn save_projection(&mut self, request: &SaveProjection) -> Result<ProjectionSaveReceipt> {
        self.require_managed()?;
        if !valid_id(&request.selection_id)
            || !valid_id(&request.policy_binding)
            || request.state.scope != self.scope
            || request.bodies.len() > MAX_ACTIVE_RECORDS
            || request
                .expected_predecessor
                .as_ref()
                .is_some_and(|p| !head_valid(p))
        {
            return Err(refusal());
        }
        state_shape(&request.state)?;
        source_shape(&request.source)?;
        encoded_size(request, MAX_PROJECTION_BYTES)?;
        let request_digest = projection_request_digest(request)?;
        let rendering = render_current_memory(&CapturedMemoryInput {
            snapshot: request.state.snapshot.clone(),
            bodies: request.bodies.clone(),
        })
        .map_err(|_| refusal())?;
        let selection_revision = match &request.expected_predecessor {
            Some(h) => progress::next_revision(h.revision)?,
            None => 1,
        };
        let manifest = ProjectionManifest {
            selection_id: request.selection_id.clone(),
            selection_revision,
            predecessor: request.expected_predecessor.clone(),
            request_digest,
            state: request.state.clone(),
            source: request.source.clone(),
            policy_binding: request.policy_binding.clone(),
            rendering: ProjectionRendering {
                selected_ids: rendering.selected_ids,
                renderer_version: rendering.renderer_version.into(),
                estimator_version: rendering.estimator_version.into(),
                ordering_version: PROJECTION_ORDERING_VERSION.into(),
                text_sha256: rendering.text_sha256,
                emitted_bytes: rendering.emitted_bytes,
                estimated_tokens: rendering.estimated_tokens,
            },
        };
        manifest_shape(&manifest)?;
        let head = manifest_head(&manifest)?;
        // Bound both persisted and returned envelopes before any possible commit.
        encoded_size(
            &SelectedProjection {
                processing_start: manifest.state.checkpoint.start,
                selected: Some(SavedProjection {
                    head: head.clone(),
                    manifest: manifest.clone(),
                }),
            },
            MAX_PROJECTION_BYTES,
        )?;
        let mut receipt = ProjectionSaveReceipt {
            head: head.clone(),
            duplicate: false,
            still_selected: true,
        };
        encoded_size(&receipt, MAX_PROJECTION_BYTES)?;
        let payload = encode(&manifest)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        runtime::check_scope(&tx, &self.scope, true)?;
        let checkpoint = runtime::read_checkpoint(&tx, &self.scope_key)?;
        if let Some(saved) =
            read_manifest(&tx, &self.scope_key, &self.scope, &request.selection_id)?
        {
            if saved.manifest != manifest || saved.head != head {
                return Err(conflict());
            }
            receipt.duplicate = true;
            receipt.still_selected = checkpoint.start == manifest.state.checkpoint.start
                && selected(&tx, &self.scope_key, &self.scope, checkpoint.start)?
                    .as_ref()
                    .map(|s| &s.head)
                    == Some(&head);
            tx.commit()?;
            return Ok(receipt);
        }
        if checkpoint != request.state.checkpoint {
            return Err(StoreError::ReadBindingMismatch);
        }
        for expected in [&request.state.observer, &request.state.reflector] {
            if progress::read_progress(&tx, &self.scope_key, checkpoint.start, expected.stage)?
                != *expected
            {
                return Err(StoreError::ReadBindingMismatch);
            }
            progress::validate_saved_progress(
                &tx,
                &self.scope_key,
                request.state.snapshot.cut,
                expected.clone(),
            )?;
        }
        let mut w = exact_read::Work::with_limit(&self.scope_key, MAX_MEMBERSHIP_WORK_BYTES)?;
        membership::verify_snapshot(
            &tx,
            &self.scope_key,
            &self.scope,
            &request.state.snapshot,
            &mut w,
        )?;
        membership::validate_relations(
            &tx,
            &self.scope_key,
            &request.state.snapshot,
            request.state.snapshot.cut,
            &[],
            &[],
            &mut w,
        )?;
        source_correspondence(&tx, &self.scope_key, &request.state, &request.source)?;
        let current = selected(&tx, &self.scope_key, &self.scope, checkpoint.start)?;
        if current.as_ref().map(|s| &s.head) != request.expected_predecessor.as_ref() {
            return Err(conflict());
        }
        tx.execute("INSERT INTO projection_manifests(scope,selection_id,processing_start,selection_revision,digest,manifest) VALUES (?1,?2,?3,?4,?5,?6)",params![self.scope_key,head.selection_id,checkpoint.start as i64,head.revision as i64,head.digest,payload])?;
        tx.execute("INSERT INTO projection_heads(scope,processing_start,selection_id,selection_revision,digest) VALUES (?1,?2,?3,?4,?5) ON CONFLICT(scope,processing_start) DO UPDATE SET selection_id=excluded.selection_id,selection_revision=excluded.selection_revision,digest=excluded.digest",params![self.scope_key,checkpoint.start as i64,head.selection_id,head.revision as i64,head.digest])?;
        tx.commit()?;
        Ok(receipt)
    }
    /// One deferred metadata-only read. A later P2 does not replace selected S1.
    pub fn read_selected_projection(&self) -> Result<SelectedProjection> {
        self.require_managed()?;
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, true)?;
        let checkpoint = runtime::read_checkpoint(&tx, &self.scope_key)?;
        let result = SelectedProjection {
            processing_start: checkpoint.start,
            selected: selected(&tx, &self.scope_key, &self.scope, checkpoint.start)?,
        };
        encoded_size(&result, MAX_PROJECTION_BYTES)?;
        tx.commit()?;
        Ok(result)
    }
    /// Exact saved-ID/request-digest reconciliation, including archived selections.
    /// This is protected metadata, not permission to reconstruct or expose bodies.
    pub fn read_saved_projection(
        &self,
        id: &str,
        expected_request_digest: &str,
    ) -> Result<Option<SavedProjection>> {
        self.require_managed()?;
        if !valid_id(id) || !hash_valid(expected_request_digest) {
            return Err(refusal());
        }
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, true)?;
        let saved = read_manifest(&tx, &self.scope_key, &self.scope, id)?;
        if saved
            .as_ref()
            .is_some_and(|s| s.manifest.request_digest != expected_request_digest)
        {
            return Err(conflict());
        }
        tx.commit()?;
        Ok(saved)
    }
}
