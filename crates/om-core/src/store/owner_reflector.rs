//! Common owner/window Reflector. Metadata preparation is not worker authority.
//! No accepted-source publication fallback, source checkpoint effects or retries.
use super::*;
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnerReflectorCommitResult {
    pub reflector_revision: u64,
    pub graph_revision: u64,
    pub after: CreationCoordinate,
    pub record_ids: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnerReflectorProgress {
    pub revision: u64,
    pub after: Option<CreationCoordinate>,
    pub last_batch_id: Option<String>,
    pub last_batch_digest: Option<String>,
    pub last_result: Option<OwnerReflectorCommitResult>,
}
#[derive(Clone, PartialEq, Eq, Serialize)]
struct SourceCut {
    descriptor: HistoricalImportDescriptor,
    observer_revision: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum OwnerReflectorFrontier {
    EndOfCut,
    PageLimit,
    Blocked { at: CreationCoordinate },
}
/// A finite metadata-only prefix. Private bindings cannot be replaced with
/// caller-selected IDs, eligibility assertions or a newly captured source cut.
/// Not handle-bound: an exact page remains usable after reopening the owner.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct OwnerReflectorPage {
    binding: MemoryOwnerBinding,
    expected_revision: u64,
    after: Option<CreationCoordinate>,
    upper_graph_revision: u64,
    source_cut: Option<SourceCut>,
    limit: usize,
    max_bytes: usize,
    headers: Vec<OwnerRecordHeader>,
    frontier: OwnerReflectorFrontier,
}
impl fmt::Debug for OwnerReflectorPage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OwnerReflectorPage(<protected>)")
    }
}
/// Bounded transport claims, not eligibility or authorization. The effect
/// transaction independently rederives this exact page under both saved cuts.
#[derive(Clone)]
pub struct OwnerReflectorCheckpoint {
    pub binding: MemoryOwnerBinding,
    pub expected_revision: u64,
    pub after: Option<CreationCoordinate>,
    pub upper_graph_revision: u64,
    pub source_cut: Option<(HistoricalImportDescriptor, u64)>,
    pub limit: usize,
    pub max_bytes: usize,
    pub headers: Vec<OwnerRecordHeader>,
    pub frontier: OwnerReflectorFrontier,
}
impl OwnerReflectorPage {
    pub fn checkpoint_transport(&self) -> OwnerReflectorCheckpoint {
        OwnerReflectorCheckpoint {
            binding: self.binding.clone(),
            expected_revision: self.expected_revision,
            after: self.after,
            upper_graph_revision: self.upper_graph_revision,
            source_cut: self
                .source_cut
                .as_ref()
                .map(|c| (c.descriptor.clone(), c.observer_revision)),
            limit: self.limit,
            max_bytes: self.max_bytes,
            headers: self.headers.clone(),
            frontier: self.frontier.clone(),
        }
    }
    pub fn from_checkpoint_transport(c: OwnerReflectorCheckpoint) -> Result<Self> {
        progress::reflector_limits(c.limit, c.max_bytes)?;
        if c.headers.len() > c.limit {
            return Err(StoreError::InvalidCursor);
        }
        let page = Self {
            binding: c.binding,
            expected_revision: c.expected_revision,
            after: c.after,
            upper_graph_revision: c.upper_graph_revision,
            source_cut: c
                .source_cut
                .map(|(descriptor, observer_revision)| SourceCut {
                    descriptor,
                    observer_revision,
                }),
            limit: c.limit,
            max_bytes: c.max_bytes,
            headers: c.headers,
            frontier: c.frontier,
        };
        encoded_size(&page, page.max_bytes)?;
        Ok(page)
    }
    pub fn headers(&self) -> &[OwnerRecordHeader] {
        &self.headers
    }
    pub fn upper_graph_revision(&self) -> u64 {
        self.upper_graph_revision
    }
    pub fn frontier(&self) -> &OwnerReflectorFrontier {
        &self.frontier
    }
}
fn coordinate(h: &OwnerRecordHeader) -> CreationCoordinate {
    CreationCoordinate {
        revision: h.created_revision,
        ordinal: h.append_ordinal,
    }
}
pub(super) fn initialize(c: &Connection, locator: &str, window: MemoryWindowId) -> Result<()> {
    let progress = OwnerReflectorProgress {
        revision: 0,
        after: None,
        last_batch_id: None,
        last_batch_digest: None,
        last_result: None,
    };
    c.execute(
        "INSERT INTO owner_reflector_progress(locator,window,revision,payload) VALUES (?1,?2,0,?3)",
        params![locator, window.get() as i64, encode(&progress)?],
    )?;
    Ok(())
}
fn context(
    c: &Connection,
    scope: &ScopeIdentity,
    source_key: &str,
    expected: &MemoryOwnerBinding,
) -> Result<(String, String, u64)> {
    let (binding, locator, graph, revision) =
        result_graph::context(c, scope, source_key, &expected.owner)?;
    if binding != *expected {
        return Err(StoreError::ReadBindingMismatch);
    }
    Ok((locator, graph, revision))
}
fn read_progress(
    c: &Connection,
    locator: &str,
    window: MemoryWindowId,
    graph_revision: u64,
) -> Result<OwnerReflectorProgress> {
    let (revision, payload): (i64, String) = c.query_row("SELECT revision,CASE WHEN typeof(payload)='text' AND length(CAST(payload AS BLOB))<=131072 THEN payload END FROM owner_reflector_progress WHERE locator=?1 AND window=?2",params![locator,window.get() as i64],|r|Ok((r.get(0)?,r.get(1)?))).optional()?.ok_or(StoreError::InvalidStoredData)?;
    let p: OwnerReflectorProgress = decode(&payload)?;
    if revision < 0 || p.revision != revision as u64 || (revision == 0) != p.after.is_none() {
        return Err(StoreError::InvalidStoredData);
    }
    if revision == 0 {
        if p.last_batch_id.is_some() || p.last_batch_digest.is_some() || p.last_result.is_some() {
            return Err(StoreError::InvalidStoredData);
        }
    } else {
        let saved = p
            .last_result
            .as_ref()
            .ok_or(StoreError::InvalidStoredData)?;
        if !p.last_batch_id.as_deref().is_some_and(valid_id)
            || !p.last_batch_digest.as_deref().is_some_and(|s| {
                s.len() == 64
                    && s.bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
            || saved.reflector_revision != p.revision
            || Some(saved.after) != p.after
            || saved.graph_revision == 0
            || saved.graph_revision > graph_revision
            || saved.after.revision == 0
            || saved.after.revision > saved.graph_revision
            || saved.after.ordinal >= MAX_APPEND_RECORDS
            || saved.record_ids.len() > MAX_APPEND_RECORDS
            || saved.record_ids.iter().any(|id| !valid_id(id))
            || saved.record_ids.iter().collect::<HashSet<_>>().len() != saved.record_ids.len()
        {
            return Err(StoreError::InvalidStoredData);
        }
        // Validate the last result using immutable coordinates, not graph presence
        // as a substitute for the separately saved examination witnesses.
        for (ordinal, id) in saved.record_ids.iter().enumerate() {
            let found: bool=c.query_row("SELECT EXISTS(SELECT 1 FROM records WHERE scope=?1 AND id=?2 AND kind=1 AND birth_window=?3 AND created_revision=?4 AND append_ordinal=?5)",params![format!("owner:{locator}"),id,window.get() as i64,saved.graph_revision as i64,ordinal as i64],|r|r.get(0))?;
            if !found {
                return Err(StoreError::InvalidStoredData);
            }
        }
    }
    // Every revision examines a nonempty prefix. Witnesses are immutable and
    // ordered independently of graph growth (including zero-output commits).
    let (groups,lo,hi,bad):(i64,Option<i64>,Option<i64>,bool)=c.query_row("SELECT count(DISTINCT first_reflector_revision),min(first_reflector_revision),max(first_reflector_revision),coalesce(max(first_reflector_revision<=0 OR first_reflector_revision>?3),0) FROM owner_reflector_examinations WHERE locator=?1 AND window=?2",params![locator,window.get() as i64,revision],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?)))?;
    let terminal:Option<(u64,usize)>=c.query_row("SELECT created_revision,append_ordinal FROM owner_reflector_examinations WHERE locator=?1 AND window=?2 ORDER BY created_revision DESC,append_ordinal DESC LIMIT 1",params![locator,window.get() as i64],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let disorder:bool=c.query_row("SELECT EXISTS(SELECT 1 FROM (SELECT first_reflector_revision AS examination,lag(first_reflector_revision) OVER(ORDER BY created_revision,append_ordinal) AS previous FROM owner_reflector_examinations WHERE locator=?1 AND window=?2) WHERE previous>examination)",params![locator,window.get() as i64],|r|r.get(0))?;
    if bad
        || disorder
        || groups != revision
        || (revision > 0 && (lo != Some(1) || hi != Some(revision)))
        || terminal.map(|(revision, ordinal)| CreationCoordinate { revision, ordinal }) != p.after
    {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(p)
}
fn source_cut(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    expected: &MemoryOwnerBinding,
) -> Result<Option<SourceCut>> {
    let Some(link) = backfill::owner_link(c, scope, key, expected)? else {
        return Ok(None);
    };
    if !link.storage.sealed {
        return Ok(None);
    }
    let d = link.storage.descriptor;
    let source_key = scope_key(&d.scope)?;
    let (p, _) = history::stages::checked_observer(c, &source_key, &d, &d.scope, Some(expected))?;
    Ok(Some(SourceCut {
        descriptor: d,
        observer_revision: p.revision,
    }))
}
/// Exactly one positive original-output mapping is required. Graph-only originals
/// cannot acquire eligibility through terminal source presence.
fn eligible(
    c: &Connection,
    graph: &str,
    h: &OwnerRecordHeader,
    cut: Option<&SourceCut>,
    validated: &mut HashSet<u64>,
    accepted_validated: &mut HashSet<(String, u64)>,
) -> Result<Option<usize>> {
    let (historical, accepted): (i64, i64) = c.query_row("SELECT (SELECT count(*) FROM historical_owner_outputs WHERE graph_scope=?1 AND id=?2),(SELECT count(*) FROM accepted_owner_outputs WHERE graph_scope=?1 AND id=?2)",params![graph,h.id],|r|Ok((r.get(0)?,r.get(1)?)))?;
    if historical + accepted != 1 {
        return Err(StoreError::InvalidStoredData);
    }
    if accepted == 1 {
        return progress::installed::reflector_bytes(c, graph, h, accepted_validated).map(Some);
    }
    let cut = cut.ok_or(StoreError::InvalidStoredData)?;
    let d = &cut.descriptor;
    let key = scope_key(&d.scope)?;
    let row:Option<(u64,usize)>=c.query_row("SELECT observer_revision,append_ordinal FROM historical_owner_outputs WHERE graph_scope=?1 AND id=?2 AND scope=?3 AND import_id=?4 AND window=?5",params![graph,h.id,key,d.import_id,h.birth_window.get() as i64],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
    let (revision, ordinal) = row.ok_or(StoreError::InvalidStoredData)?;
    // The full bounded publication batch rechecks mapping coordinates, spans,
    // source references and fragment association without reading model bodies.
    if validated.insert(revision) {
        let mut stmt=c.prepare("SELECT CASE WHEN typeof(id)='text' AND length(CAST(id AS BLOB))<=1024 THEN id END FROM historical_owner_outputs WHERE scope=?1 AND import_id=?2 AND observer_revision=?3 ORDER BY append_ordinal LIMIT 65")?;
        let ids = stmt
            .query_map(params![key, d.import_id, revision as i64], |r| {
                r.get::<_, String>(0)
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        if ids.len() > MAX_APPEND_RECORDS || ids.get(ordinal) != Some(&h.id) {
            return Err(StoreError::InvalidStoredData);
        }
        history::stages::installed::validate_outputs(c, &key, d, revision, &ids)?;
    }
    let completed = history::stages::eligible_observer_revision(c, &key, d, cut.observer_revision)?;
    if revision > cut.observer_revision || revision > completed {
        return Ok(None);
    }
    let bytes = c.query_row(
        "SELECT encoded_bytes FROM historical_owner_outputs WHERE graph_scope=?1 AND id=?2",
        params![graph, h.id],
        |r| r.get(0),
    )?;
    Ok(Some(bytes))
}
#[allow(clippy::too_many_arguments)]
fn page(
    c: &Connection,
    binding: &MemoryOwnerBinding,
    graph: &str,
    current: u64,
    p: &OwnerReflectorProgress,
    upper: u64,
    source_cut: Option<SourceCut>,
    limit: usize,
    max_bytes: usize,
) -> Result<OwnerReflectorPage> {
    progress::reflector_limits(limit, max_bytes)?;
    if upper > current || p.after.is_some_and(|a| a.revision > upper) {
        return Err(StoreError::InvalidCursor);
    }
    let mut out = OwnerReflectorPage {
        binding: binding.clone(),
        expected_revision: p.revision,
        after: p.after,
        upper_graph_revision: upper,
        source_cut,
        limit,
        max_bytes,
        headers: vec![],
        frontier: OwnerReflectorFrontier::EndOfCut,
    };
    let after = p.after.unwrap_or(CreationCoordinate {
        revision: 0,
        ordinal: 0,
    });
    let mut work = exact_read::Work::with_limit(graph, MAX_EXACT_READ_WORK_BYTES)?;
    // Consolidations have memory parents, never terminal parents. Include
    // dangling originals so they fail closed instead of being silently skipped.
    let mut stmt=c.prepare("SELECT CASE WHEN typeof(r.id)='text' AND length(CAST(r.id AS BLOB))<=1024 THEN r.id END FROM records r WHERE r.scope=?1 AND r.birth_window=?2 AND r.kind=0 AND (r.created_revision,r.append_ordinal)>(?3,?4) AND r.created_revision<=?5 AND (NOT EXISTS(SELECT 1 FROM edges e WHERE e.scope=r.scope AND e.child=r.id) OR EXISTS(SELECT 1 FROM edges e WHERE e.scope=r.scope AND e.child=r.id AND e.source_id IS NOT NULL)) ORDER BY r.created_revision,r.append_ordinal LIMIT ?6")?;
    let mut rows = stmt.query(params![
        graph,
        binding.active_window.get() as i64,
        after.revision as i64,
        after.ordinal as i64,
        upper as i64,
        (limit + 1) as i64
    ])?;
    let mut body_bytes = 0usize;
    let mut body_sizes = Vec::new();
    let mut validated = HashSet::new();
    let mut accepted_validated = HashSet::new();
    while let Some(row) = rows.next()? {
        let id: String = row.get(0)?;
        let h = result_graph::load_owner_header(c, graph, &binding.owner, &id, current, &mut work)?
            .ok_or(StoreError::InvalidStoredData)?;
        let Some(bytes) = eligible(
            c,
            graph,
            &h,
            out.source_cut.as_ref(),
            &mut validated,
            &mut accepted_validated,
        )?
        else {
            out.frontier = OwnerReflectorFrontier::Blocked { at: coordinate(&h) };
            break;
        };
        if out.headers.len() == limit {
            out.frontier = OwnerReflectorFrontier::PageLimit;
            break;
        }
        if bytes == 0 || bytes > MAX_APPEND_ENCODED_BYTES {
            return Err(StoreError::InvalidStoredData);
        }
        out.headers.push(h);
        body_sizes.push(bytes);
        body_bytes += bytes;
        if encode(&out)?.len().saturating_add(body_bytes) > max_bytes {
            out.frontier = OwnerReflectorFrontier::PageLimit;
            break;
        }
    }
    // The final frontier is part of the budget too. In particular, a blocked
    // coordinate can be larger than the provisional end-of-cut marker. Retain
    // the oldest fitting nonempty prefix and charge only its actual bodies.
    if encode(&out)?.len().saturating_add(body_bytes) > max_bytes {
        if out.headers.is_empty() {
            return Err(invalid(ValidationError::RequestTooLarge));
        }
        out.frontier = OwnerReflectorFrontier::PageLimit;
        while encode(&out)?.len().saturating_add(body_bytes) > max_bytes {
            out.headers.pop().ok_or(StoreError::InvalidStoredData)?;
            body_bytes -= body_sizes.pop().ok_or(StoreError::InvalidStoredData)?;
            if out.headers.is_empty() {
                return Err(invalid(ValidationError::RequestTooLarge));
            }
        }
    }
    Ok(out)
}
/// Common metadata selection under the saved examination cursor. This does not
/// hydrate bodies or grant worker/publication authority.
pub(super) fn prepare(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    expected: &MemoryOwnerBinding,
    limit: usize,
    max_bytes: usize,
) -> Result<OwnerReflectorPage> {
    let (locator, graph, rev) = context(c, scope, key, expected)?;
    let p = read_progress(c, &locator, expected.active_window, rev)?;
    let cut = source_cut(c, scope, key, expected)?;
    page(c, expected, &graph, rev, &p, rev, cut, limit, max_bytes)
}
/// Reuse common selection and its saved examination cursor, never infer history
/// examination from graph growth or from the historical Observer checkpoint.
pub(super) fn history_drained(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    expected: &MemoryOwnerBinding,
) -> Result<bool> {
    let out = prepare(
        c,
        scope,
        key,
        expected,
        MAX_REFLECTOR_RECORDS,
        MAX_REFLECTOR_INPUT_BYTES,
    )?;
    Ok(out.headers.is_empty() && out.frontier == OwnerReflectorFrontier::EndOfCut)
}
/// Saved source-examination frontiers only. Graph/journal growth and maintenance
/// results are deliberately absent from automatic rearming.
pub(super) fn maintenance_frontier(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    binding: &MemoryOwnerBinding,
    locator: &str,
    graph_revision: u64,
) -> Result<String> {
    let history = if let Some(link) = backfill::owner_link(c, scope, key, binding)? {
        let d = link.storage.descriptor;
        let (p, _) = history::stages::checked_observer(
            c,
            &scope_key(&d.scope)?,
            &d,
            &d.scope,
            Some(binding),
        )?;
        Some((d, p.revision, p.cursor))
    } else {
        None
    };
    let observer = progress::read_progress(c, key, 0, Stage::Observer)?;
    let reflector = read_progress(c, locator, binding.active_window, graph_revision)?;
    encode(&(
        history,
        observer.revision,
        observer.cursor,
        reflector.revision,
        reflector.after,
    ))
}

/// First examination is an exact immutable row, not a cursor comparison. Reuse
/// the source-specific completed-eligibility validator, including fragment barriers.
pub(super) fn maintenance_examination(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    binding: &MemoryOwnerBinding,
    graph: &str,
    graph_revision: u64,
    h: &OwnerRecordHeader,
) -> Result<u64> {
    let locator = NativeSessionLocator::from_scope(scope).key()?;
    let p = read_progress(c, &locator, h.birth_window, graph_revision)?;
    let first: Option<u64> = c.query_row("SELECT first_reflector_revision FROM owner_reflector_examinations WHERE locator=?1 AND window=?2 AND graph_scope=?3 AND id=?4 AND created_revision=?5 AND append_ordinal=?6", params![locator,h.birth_window.get() as i64,graph,h.id,h.created_revision as i64,h.append_ordinal as i64], |r|r.get(0)).optional()?;
    let first = first
        .filter(|n| *n > 0 && *n <= p.revision)
        .ok_or_else(|| invalid(ValidationError::UnexaminedObservation))?;
    let cut = source_cut(c, scope, key, binding)?;
    if eligible(
        c,
        graph,
        h,
        cut.as_ref(),
        &mut HashSet::new(),
        &mut HashSet::new(),
    )?
    .is_none()
    {
        return Err(invalid(ValidationError::UnexaminedObservation));
    }
    Ok(first)
}

impl MemoryStore {
    pub fn read_owner_reflector_progress(
        &self,
        expected: &MemoryOwnerBinding,
    ) -> Result<OwnerReflectorProgress> {
        self.require_managed()?;
        let tx = self.connection.unchecked_transaction()?;
        let (locator, _, rev) = context(&tx, &self.scope, &self.scope_key, expected)?;
        let p = read_progress(&tx, &locator, expected.active_window, rev)?;
        tx.commit()?;
        Ok(p)
    }
    /// Metadata only. Authorize each header separately before using the existing
    /// read_owner_record_bound API to read its protected observation body.
    pub fn prepare_owner_reflector(
        &self,
        expected: &MemoryOwnerBinding,
        limit: usize,
        max_bytes: usize,
    ) -> Result<OwnerReflectorPage> {
        self.require_managed()?;
        progress::reflector_limits(limit, max_bytes)?;
        let tx = self.connection.unchecked_transaction()?;
        let out = prepare(
            &tx,
            &self.scope,
            &self.scope_key,
            expected,
            limit,
            max_bytes,
        )?;
        tx.commit()?;
        Ok(out)
    }
    pub fn commit_owner_reflector(
        &mut self,
        batch: &str,
        input: &OwnerReflectorPage,
        records: &[MemoryRecord],
    ) -> Result<OwnerReflectorCommitResult> {
        self.require_managed()?;
        progress::validate_batch(batch, records)?;
        progress::reflector_limits(input.limit, input.max_bytes)?;
        encoded_size(input, input.max_bytes)?;
        if input.headers.is_empty() || input.headers.len() > input.limit {
            return Err(StoreError::InvalidCursor);
        }
        let digest = progress::batch_digest("owner-reflector", input, records)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        // Lifecycle and exact active owner/window checks precede reconciliation.
        let (locator, graph, current) = context(&tx, &self.scope, &self.scope_key, &input.binding)?;
        let p = read_progress(&tx, &locator, input.binding.active_window, current)?;
        if p.last_batch_id.as_deref() == Some(batch) {
            if p.last_batch_digest.as_deref() != Some(&digest) {
                return Err(invalid(ValidationError::AdmissionConflict));
            }
            let saved = p.last_result.ok_or(StoreError::InvalidStoredData)?;
            tx.commit()?;
            return Ok(saved);
        }
        if p.revision != input.expected_revision {
            return Err(StoreError::StaleRevision {
                expected: input.expected_revision,
                actual: p.revision,
            });
        }
        let latest = source_cut(&tx, &self.scope, &self.scope_key, &input.binding)?;
        match (&input.source_cut, latest) {
            (Some(old), Some(now))
                if old.descriptor == now.descriptor
                    && old.observer_revision <= now.observer_revision =>
            {
                ()
            }
            (None, _) => (),
            _ => return Err(StoreError::InvalidCursor),
        }
        // Recreate with BOTH captured cuts, never recapture completion eligibility.
        let exact = page(
            &tx,
            &input.binding,
            &graph,
            current,
            &p,
            input.upper_graph_revision,
            input.source_cut.clone(),
            input.limit,
            input.max_bytes,
        )?;
        if exact != *input {
            return Err(StoreError::InvalidCursor);
        }
        for record in records {
            let Derivation::Reflection { observation_ids } = &record.derivation else {
                return Err(invalid(ValidationError::WrongParentKind));
            };
            if observation_ids
                .iter()
                .any(|id| !input.headers.iter().any(|h| h.id == *id))
            {
                return Err(invalid(ValidationError::MissingParent));
            }
        }
        let graph_revision = result_graph::insert_owner_records(
            &tx,
            &self.scope,
            &self.scope_key,
            &input.binding.owner,
            input.binding.active_window,
            current,
            records,
            &vec![vec![]; records.len()],
        )?;
        result_graph::inherit_positions(
            &tx,
            &graph,
            &input.binding.owner,
            graph_revision,
            records,
        )?;
        let revision = progress::next_revision(p.revision)?;
        for h in &input.headers {
            if tx.execute("INSERT INTO owner_reflector_examinations(locator,window,graph_scope,id,created_revision,append_ordinal,first_reflector_revision) VALUES (?1,?2,?3,?4,?5,?6,?7)",params![locator,input.binding.active_window.get() as i64,graph,h.id,h.created_revision as i64,h.append_ordinal as i64,revision as i64])?!=1 {return Err(StoreError::InvalidStoredData);}
        }
        let after = coordinate(input.headers.last().ok_or(StoreError::InvalidCursor)?);
        let result = OwnerReflectorCommitResult {
            reflector_revision: revision,
            graph_revision,
            after,
            record_ids: records.iter().map(|r| r.id.clone()).collect(),
        };
        let saved = OwnerReflectorProgress {
            revision,
            after: Some(after),
            last_batch_id: Some(batch.into()),
            last_batch_digest: Some(digest),
            last_result: Some(result.clone()),
        };
        encoded_size(&saved, 131072)?;
        if tx.execute("UPDATE owner_reflector_progress SET revision=?1,payload=?2 WHERE locator=?3 AND window=?4 AND revision=?5",params![revision as i64,encode(&saved)?,locator,input.binding.active_window.get() as i64,p.revision as i64])?!=1 {return Err(StoreError::InvalidStoredData);}
        tx.commit()?;
        Ok(result)
    }
}
