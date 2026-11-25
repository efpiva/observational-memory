//! Protected accepted-delivery preparation and independent examination frontiers.
//! No policy, native-history coverage, worker ownership, or automatic retry.
use super::*;
use serde::Deserialize;
use sha2::{Digest, Sha256};

pub const MAX_STAGE_INPUT_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_REFLECTOR_INPUT_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_REFLECTOR_RECORDS: usize = 64;
const MAX_PROGRESS_BYTES: usize = MAX_APPEND_ENCODED_BYTES;
pub(super) mod installed;
pub use installed::{
    AcceptedReceiptMetadata, AcceptedReceiptSource, InstalledObserverBinding,
    InstalledObserverPreparation, InstalledObserverSelection,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    Observer,
    Reflector,
}
impl Stage {
    fn name(self) -> &'static str {
        match self {
            Self::Observer => "observer",
            Self::Reflector => "reflector",
        }
    }
}
/// Durable source coordinate. Legacy uses capture arrival; the installed common
/// path uses the proven turn's receipt ordinal. Neither is transcript authority.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourcePosition {
    pub segment: u64,
    pub item: u64,
    pub message: u64,
    pub fragment: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceBounds {
    pub start: SourcePosition,
    pub end: SourcePosition,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AcceptedOrigin {
    AcceptedDelivery {
        advancement_id: String,
        captured_revision: u64,
        message_index: u64,
        message_digest: String,
    },
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptedSourceBinding {
    pub source: SourceReference,
    pub origin: AcceptedOrigin,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AcceptedMessage {
    /// Exact RawValue bytes, not a normalized JSON tree or a fabricated wrapper.
    pub raw_json: String,
    pub binding: AcceptedSourceBinding,
    pub position: SourcePosition,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreationCoordinate {
    pub revision: u64,
    pub ordinal: usize,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "stage", rename_all = "snake_case", deny_unknown_fields)]
pub enum StageCursor {
    Observer { captured_revision: u64 },
    Reflector { after: Option<CreationCoordinate> },
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StageCommitResult {
    pub stage_revision: u64,
    pub scope_revision: u64,
    pub cursor: StageCursor,
    pub record_ids: Vec<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StageProgress {
    pub stage: Stage,
    pub processing_start: u64,
    pub revision: u64,
    pub cursor: StageCursor,
    pub last_batch_id: Option<String>,
    pub last_batch_digest: Option<String>,
    pub last_result: Option<StageCommitResult>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObserverInput {
    pub scope: ScopeIdentity,
    pub processing_start: u64,
    pub expected_stage_revision: u64,
    pub after_revision: u64,
    pub captured_revision: u64,
    pub target: AdmissionTarget,
    pub messages: Vec<AcceptedMessage>,
    pub max_bytes: usize,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReflectionInputRecord {
    pub coordinate: CreationCoordinate,
    pub record: MemoryRecord,
    pub content_digest: String,
    pub bounds: SourceBounds,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReflectorInput {
    pub scope: ScopeIdentity,
    pub processing_start: u64,
    pub expected_stage_revision: u64,
    pub after: Option<CreationCoordinate>,
    pub upper_revision: u64,
    pub limit: usize,
    pub max_bytes: usize,
    pub observations: Vec<ReflectionInputRecord>,
}
// Do not leak protected model inputs via diagnostics.
macro_rules! protected_debug { ($($t:ty),+) => { $(impl fmt::Debug for $t {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(concat!(stringify!($t), "(<protected>)")) }
})+ }; }
protected_debug!(
    AcceptedMessage,
    ObserverInput,
    ReflectionInputRecord,
    ReflectorInput
);

pub(super) fn initialize_window(c: &Connection, scope: &str, window: u64) -> Result<()> {
    for (stage, cursor) in [
        (
            Stage::Observer,
            StageCursor::Observer {
                captured_revision: window,
            },
        ),
        (Stage::Reflector, StageCursor::Reflector { after: None }),
    ] {
        c.execute("INSERT INTO stage_progress(scope,processing_start,stage,revision,cursor) VALUES (?1,?2,?3,0,?4)", params![scope, window as i64, stage.name(), encode(&cursor)?])?;
    }
    Ok(())
}
pub(super) fn validate_window(c: &Connection, scope: &str, window: u64) -> Result<()> {
    read_progress(c, scope, window, Stage::Observer)?;
    read_progress(c, scope, window, Stage::Reflector)?;
    Ok(())
}

impl MemoryStore {
    pub fn read_stage_progress(&self, window: u64, stage: Stage) -> Result<StageProgress> {
        self.require_managed()?;
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, true)?;
        let result = read_progress(&tx, &self.scope_key, window, stage)?;
        tx.commit()?;
        Ok(result)
    }
    /// Protected scope-bound read. No work is distinct from an examined empty output.
    pub fn prepare_observer(&self, window: u64, max_bytes: usize) -> Result<Option<ObserverInput>> {
        self.require_managed()?;
        input_bytes(max_bytes, MAX_STAGE_INPUT_BYTES)?;
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, true)?;
        installed::require_legacy(&tx, &self.scope, &self.scope_key, window)?;
        let progress = read_progress(&tx, &self.scope_key, window, Stage::Observer)?;
        let result = observer_input(&tx, &self.scope_key, &self.scope, &progress, max_bytes)?;
        tx.commit()?;
        Ok(result)
    }
    pub fn prepare_reflector(
        &self,
        window: u64,
        limit: usize,
        max_bytes: usize,
    ) -> Result<Option<ReflectorInput>> {
        self.require_managed()?;
        reflector_limits(limit, max_bytes)?;
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, true)?;
        let progress = read_progress(&tx, &self.scope_key, window, Stage::Reflector)?;
        let upper = revision(&tx, &self.scope_key)?;
        let result = reflector_input(
            &tx,
            &self.scope_key,
            &self.scope,
            &progress,
            upper,
            limit,
            max_bytes,
        )?;
        tx.commit()?;
        Ok(result)
    }
    pub fn commit_observer(
        &mut self,
        batch_id: &str,
        input: &ObserverInput,
        records: &[MemoryRecord],
    ) -> Result<StageCommitResult> {
        self.commit_observer_to(None, batch_id, input, records)
    }
    pub fn commit_installed_observer(
        &mut self,
        expected: &MemoryOwnerBinding,
        batch_id: &str,
        input: &ObserverInput,
        records: &[MemoryRecord],
    ) -> Result<StageCommitResult> {
        self.commit_observer_to(Some(expected), batch_id, input, records)
    }
    fn commit_observer_to(
        &mut self,
        expected: Option<&MemoryOwnerBinding>,
        batch_id: &str,
        input: &ObserverInput,
        records: &[MemoryRecord],
    ) -> Result<StageCommitResult> {
        self.require_managed()?;
        validate_batch(batch_id, records)?;
        input_bytes(input.max_bytes, MAX_STAGE_INPUT_BYTES)?;
        if input.scope != self.scope {
            return Err(invalid(ValidationError::InvalidScope));
        }
        bounded_encoding(input, MAX_STAGE_INPUT_BYTES)?;
        let digest = batch_digest("observer", input, records)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        runtime::check_scope(&tx, &self.scope, true)?;
        // Resolve the exact active route before even duplicate reconciliation.
        let route = match expected {
            Some(expected) => Some(installed::route(
                &tx,
                &self.scope,
                &self.scope_key,
                expected,
                input.processing_start,
            )?),
            None => {
                installed::require_legacy(
                    &tx,
                    &self.scope,
                    &self.scope_key,
                    input.processing_start,
                )?;
                None
            }
        };
        let progress = read_progress(
            &tx,
            &self.scope_key,
            input.processing_start,
            Stage::Observer,
        )?;
        let replay = if route.is_some() {
            installed::reconcile_receipt(&tx, &self.scope_key, batch_id, &digest)?
        } else {
            reconcile(&progress, batch_id, &digest)?
        };
        if let Some(saved) = replay {
            return Ok(saved);
        }
        stage_revision(&progress, input.expected_stage_revision)?;
        let current = if let Some(link) = &route {
            match installed::input(
                &tx,
                &self.scope,
                &self.scope_key,
                expected.unwrap(),
                link,
                &progress,
                input.max_bytes,
            )? {
                InstalledObserverPreparation::Ready(input) => Some(input),
                _ => return Err(StoreError::InvalidCursor),
            }
        } else {
            observer_input(
                &tx,
                &self.scope_key,
                &self.scope,
                &progress,
                input.max_bytes,
            )?
        };
        if current.as_ref() != Some(input) {
            return Err(StoreError::InvalidCursor);
        }
        let verified = VerifiedAccepted(current.as_ref().ok_or(StoreError::InvalidCursor)?);
        let mut positions = Vec::with_capacity(records.len());
        for record in records {
            let Derivation::Observation { sources } = &record.derivation else {
                return Err(invalid(ValidationError::WrongParentKind));
            };
            let mut cited = Vec::with_capacity(sources.len());
            for source in sources {
                let message = input
                    .messages
                    .iter()
                    .find(|m| m.binding.source == *source)
                    .ok_or_else(|| invalid(ValidationError::InvalidSource))?;
                cited.push(SourceBounds {
                    start: message.position,
                    end: message.position,
                });
            }
            positions.push(union(&cited)?);
        }
        let actual = revision(&tx, &self.scope_key)?;
        let next = next_revision(actual)?;
        if let Some(link) = &route {
            installed::publish(
                &tx,
                &self.scope_key,
                link,
                &progress,
                next,
                records,
                &positions,
                &verified,
            )?;
        } else {
            insert_records(&tx, &self.scope_key, next, records)?;
            for record in records {
                let Derivation::Observation { sources } = &record.derivation else {
                    unreachable!()
                };
                for source in sources {
                    verified.ground(&tx, &self.scope_key, source)?;
                }
            }
            save_positions(
                &tx,
                &self.scope_key,
                input.processing_start,
                records,
                &positions,
            )?;
        }
        let cursor = StageCursor::Observer {
            captured_revision: input.captured_revision,
        };
        let result = save_commit(
            &tx,
            &self.scope_key,
            &progress,
            batch_id,
            &digest,
            next,
            cursor,
            records,
        )?;
        let frontier = if let Some(route) = &route {
            installed::save_receipt(
                &tx,
                &self.scope_key,
                route,
                batch_id,
                &digest,
                input,
                &result,
            )?;
            installed::arrival_frontier(&tx, &self.scope_key)?
        } else {
            input.captured_revision
        };
        let updated = tx.execute(
            "UPDATE scopes SET processed_through=?1 WHERE identity=?2 AND processing_start=?3",
            params![
                frontier as i64,
                self.scope_key,
                input.processing_start as i64
            ],
        )?;
        // Legacy archived windows may finish without changing the active pair.
        // The installed slice is active-initial-window only and must write it.
        if route.is_some() && updated != 1 {
            return Err(StoreError::InvalidStoredData);
        }
        tx.commit()?;
        Ok(result)
    }
    pub fn commit_reflector(
        &mut self,
        batch_id: &str,
        input: &ReflectorInput,
        records: &[MemoryRecord],
    ) -> Result<StageCommitResult> {
        self.require_managed()?;
        validate_batch(batch_id, records)?;
        reflector_limits(input.limit, input.max_bytes)?;
        if input.scope != self.scope {
            return Err(invalid(ValidationError::InvalidScope));
        }
        bounded_encoding(input, MAX_REFLECTOR_INPUT_BYTES)?;
        let digest = batch_digest("reflector", input, records)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        runtime::check_scope(&tx, &self.scope, true)?;
        let progress = read_progress(
            &tx,
            &self.scope_key,
            input.processing_start,
            Stage::Reflector,
        )?;
        if let Some(saved) = reconcile(&progress, batch_id, &digest)? {
            return Ok(saved);
        }
        stage_revision(&progress, input.expected_stage_revision)?;
        let current = reflector_input(
            &tx,
            &self.scope_key,
            &self.scope,
            &progress,
            input.upper_revision,
            input.limit,
            input.max_bytes,
        )?;
        if current.as_ref() != Some(input) {
            return Err(StoreError::InvalidCursor);
        }
        let mut positions = Vec::with_capacity(records.len());
        for record in records {
            let Derivation::Reflection { observation_ids } = &record.derivation else {
                return Err(invalid(ValidationError::WrongParentKind));
            };
            let mut cited = Vec::with_capacity(observation_ids.len());
            for id in observation_ids {
                let parent = input
                    .observations
                    .iter()
                    .find(|o| o.record.id == *id)
                    .ok_or_else(|| invalid(ValidationError::MissingParent))?;
                cited.push(parent.bounds.clone());
            }
            positions.push(union(&cited)?);
        }
        let next = next_revision(revision(&tx, &self.scope_key)?)?;
        insert_records(&tx, &self.scope_key, next, records)?;
        save_positions(
            &tx,
            &self.scope_key,
            input.processing_start,
            records,
            &positions,
        )?;
        let last = input
            .observations
            .last()
            .ok_or(StoreError::InvalidCursor)?
            .coordinate;
        let result = save_commit(
            &tx,
            &self.scope_key,
            &progress,
            batch_id,
            &digest,
            next,
            StageCursor::Reflector { after: Some(last) },
            records,
        )?;
        tx.commit()?;
        Ok(result)
    }
    /// Protected exact accepted-origin read. Absence is not native provenance.
    pub fn get_source_binding(&self, id: &str) -> Result<Option<AcceptedSourceBinding>> {
        self.require_managed()?;
        if !valid_id(id) {
            return Err(invalid(ValidationError::InvalidId));
        }
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, true)?;
        let row: Option<(String, String)> = tx.query_row("SELECT CASE WHEN length(CAST(s.binding AS BLOB))<=16384 THEN s.binding END, CASE WHEN length(CAST(b.origin AS BLOB))<=16384 THEN b.origin END FROM source_bindings b JOIN sources s ON s.scope=b.scope AND s.id=b.id WHERE b.scope=?1 AND b.id=?2", params![self.scope_key,id], |r| Ok((r.get(0)?,r.get(1)?))).optional()?;
        let result = if let Some((source, origin)) = row {
            let binding = AcceptedSourceBinding {
                source: decode(&source)?,
                origin: decode(&origin)?,
            };
            let AcceptedOrigin::AcceptedDelivery {
                advancement_id,
                captured_revision,
                message_index,
                ..
            } = &binding.origin;
            let capture = runtime::captured_exact(
                &tx,
                &self.scope_key,
                &self.scope,
                advancement_id,
                revision(&tx, &self.scope_key)?,
            )?
            .ok_or(StoreError::InvalidStoredData)?;
            let messages = accepted_messages(&self.scope, &capture)?;
            if capture.recorded_revision != *captured_revision
                || messages.get(*message_index as usize).map(|m| &m.binding) != Some(&binding)
                || binding.source.entry_id != id
            {
                return Err(StoreError::InvalidStoredData);
            }
            Some(binding)
        } else {
            None
        };
        tx.commit()?;
        Ok(result)
    }
    /// Position absence is explicit for legacy append-only records.
    pub fn get_record_position(&self, id: &str) -> Result<Option<(u64, SourceBounds)>> {
        self.require_managed()?;
        if !valid_id(id) {
            return Err(invalid(ValidationError::InvalidId));
        }
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, true)?;
        let result = read_position(&tx, &self.scope_key, id)?;
        tx.commit()?;
        Ok(result)
    }
}

/// Constructed only after transaction-local accepted input reconstruction.
/// The graph can reuse this exact binding without reparsing a capture per edge.
pub(super) struct VerifiedAccepted<'a>(&'a ObserverInput);
impl VerifiedAccepted<'_> {
    fn reference(&self, source: &SourceReference) -> Result<TerminalSourceReference> {
        let m = self
            .0
            .messages
            .iter()
            .find(|m| m.binding.source == *source)
            .ok_or_else(|| invalid(ValidationError::InvalidSource))?;
        Ok(TerminalSourceReference {
            scope: self.0.scope.clone(),
            source: m.binding.source.clone(),
            origin: TerminalSourceOrigin::Accepted {
                delivery: m.binding.origin.clone(),
            },
        })
    }
    fn ground(&self, c: &Connection, key: &str, source: &SourceReference) -> Result<()> {
        if scope_key(&self.0.scope)? != key {
            return Err(StoreError::ReadBindingMismatch);
        }
        let m = self
            .0
            .messages
            .iter()
            .find(|m| m.binding.source == *source)
            .ok_or_else(|| invalid(ValidationError::InvalidSource))?;
        insert_accepted_binding(c, key, &m.binding)
    }
    pub(super) fn ground_terminal(
        &self,
        c: &Connection,
        r: &TerminalSourceReference,
    ) -> Result<()> {
        if self.reference(&r.source)? != *r {
            return Err(StoreError::ReadBindingMismatch);
        }
        self.ground(c, &scope_key(&r.scope)?, &r.source)
    }
}

/// Exact insert-or-compare. Callers must supply rederived accepted data from
/// this transaction, never a caller-asserted origin or a bare source ID.
pub(super) fn insert_accepted_binding(
    c: &Connection,
    key: &str,
    binding: &AcceptedSourceBinding,
) -> Result<()> {
    source_read::validate_binding(binding)?;
    insert_source_reference(c, key, &binding.source)?;
    let origin = encode(&binding.origin)?;
    let existing: Option<String> = c.query_row(
        "SELECT CASE WHEN typeof(origin)='text' AND length(CAST(origin AS BLOB))<=16384 THEN origin END FROM source_bindings WHERE scope=?1 AND id=?2",
        params![key, binding.source.entry_id], |r| r.get(0),
    ).optional()?;
    if let Some(existing) = existing {
        if existing != origin {
            return Err(invalid(ValidationError::SourceConflict));
        }
    } else {
        c.execute(
            "INSERT INTO source_bindings(scope,id,origin) VALUES (?1,?2,?3)",
            params![key, binding.source.entry_id, origin],
        )?;
    }
    Ok(())
}

fn observer_input(
    c: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    progress: &StageProgress,
    max_bytes: usize,
) -> Result<Option<ObserverInput>> {
    let StageCursor::Observer {
        captured_revision: after,
    } = progress.cursor
    else {
        return Err(StoreError::InvalidStoredData);
    };
    let actual = revision(c, key)?;
    // Do not hide a corrupt lower-bound capture behind the exclusive cursor.
    let mut boundary = c.prepare("SELECT recorded_revision FROM admission_targets WHERE scope=?1 AND (capture_format IS NOT NULL OR messages_json IS NOT NULL) ORDER BY recorded_revision LIMIT 1")?;
    let mut rows = boundary.query([key])?;
    if let Some(row) = rows.next()? {
        admission_recorded_revision(row, 0, actual)?;
    }
    // A prior window may finish captured work retained at reset, but cannot
    // consume deliveries after the next saved reset boundary.
    let upper: i64 = c.query_row("SELECT coalesce(min(processing_start),?3) FROM stage_progress WHERE scope=?1 AND stage='observer' AND processing_start>?2", params![key,progress.processing_start as i64,actual as i64], |r| r.get(0))?;
    let capture = {
        let mut statement = c.prepare(&format!("{} WHERE scope=?1 AND recorded_revision>?2 AND recorded_revision<=?3 AND (capture_format IS NOT NULL OR messages_json IS NOT NULL) ORDER BY recorded_revision LIMIT 1", runtime::CAPTURE_SELECT))?;
        let mut rows = statement.query(params![key, after as i64, upper])?;
        rows.next()?
            .map(|r| runtime::read_capture_row(r, scope, actual))
            .transpose()?
    };
    let Some(capture) = capture else {
        return Ok(None);
    };
    let input = ObserverInput {
        scope: scope.clone(),
        processing_start: progress.processing_start,
        expected_stage_revision: progress.revision,
        after_revision: after,
        captured_revision: capture.recorded_revision,
        messages: accepted_messages(scope, &capture)?,
        target: capture.target,
        max_bytes,
    };
    bounded_encoding(&input, max_bytes)?;
    Ok(Some(input))
}
fn accepted_messages(
    scope: &ScopeIdentity,
    capture: &CapturedTurn,
) -> Result<Vec<AcceptedMessage>> {
    let messages: Vec<&serde_json::value::RawValue> =
        serde_json::from_str(&capture.messages_json).map_err(|_| StoreError::InvalidStoredData)?;
    messages
        .into_iter()
        .enumerate()
        .map(|(index, raw)| accepted_message(scope, capture, index, raw))
        .collect()
}
/// Pure selected-message binding in the existing accepted-delivery hash domains.
pub(super) fn accepted_message(
    scope: &ScopeIdentity,
    capture: &CapturedTurn,
    index: usize,
    raw: &serde_json::value::RawValue,
) -> Result<AcceptedMessage> {
    let scope_encoded = encode(scope)?;
    let fields = [
        scope_encoded.as_bytes(),
        capture.target.advancement_id.as_bytes(),
        &(index as u64).to_be_bytes(),
        raw.get().as_bytes(),
    ];
    let digest = hash_fields(b"om-accepted-message-digest-v1", &fields);
    let id = format!(
        "accepted:{}",
        hash_fields(b"om-accepted-source-id-v1", &fields)
    );
    // Decode only the timestamp, retaining the complete original bytes above.
    #[derive(Deserialize)]
    struct Timestamp {
        timestamp: Option<serde_json::Number>,
    }
    let timestamp = serde_json::from_str::<Timestamp>(raw.get())
        .ok()
        .and_then(|v| v.timestamp)
        .and_then(|v| v.as_i64())
        .map(EvidenceTime::UnixMillis)
        .unwrap_or(EvidenceTime::Unknown);
    Ok(AcceptedMessage {
        raw_json: raw.get().to_owned(),
        binding: AcceptedSourceBinding {
            source: SourceReference {
                entry_id: id,
                content_digest: digest.clone(),
                parent_entry_id: None,
                sequence: None,
                timestamp,
            },
            origin: AcceptedOrigin::AcceptedDelivery {
                advancement_id: capture.target.advancement_id.clone(),
                captured_revision: capture.recorded_revision,
                message_index: index as u64,
                message_digest: digest,
            },
        },
        position: SourcePosition {
            segment: 1,
            item: capture.recorded_revision,
            message: index as u64,
            fragment: 0,
        },
    })
}

fn reflector_input(
    c: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    progress: &StageProgress,
    upper: u64,
    limit: usize,
    max_bytes: usize,
) -> Result<Option<ReflectorInput>> {
    if upper > revision(c, key)? || upper > i64::MAX as u64 {
        return Err(StoreError::InvalidCursor);
    }
    let StageCursor::Reflector { after } = progress.cursor else {
        return Err(StoreError::InvalidStoredData);
    };
    if after.is_some_and(|p| p.revision > upper) {
        return Err(StoreError::InvalidCursor);
    }
    let coordinate = after.unwrap_or(CreationCoordinate {
        revision: 0,
        ordinal: 0,
    });
    let mut input = ReflectorInput {
        scope: scope.clone(),
        processing_start: progress.processing_start,
        expected_stage_revision: progress.revision,
        after,
        upper_revision: upper,
        limit,
        max_bytes,
        observations: Vec::new(),
    };
    let invalid_coordinate: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM records INDEXED BY records_invalid_coordinates WHERE scope=?1 AND (typeof(created_revision)!='integer' OR created_revision<=0 OR typeof(append_ordinal)!='integer' OR append_ordinal<0 OR append_ordinal>=64))", [key], |r| r.get(0))?;
    if invalid_coordinate {
        return Err(StoreError::InvalidStoredData);
    }
    let mut statement = c.prepare("SELECT r.created_revision,r.append_ordinal,CASE WHEN length(CAST(r.id AS BLOB))<=1024 THEN r.id END, CASE WHEN length(CAST(r.payload AS BLOB))<=524288 THEN r.payload END FROM records r JOIN record_positions p ON p.scope=r.scope AND p.id=r.id WHERE r.scope=?1 AND p.processing_start=?2 AND r.kind=0 AND p.origin='observer' AND (r.created_revision,r.append_ordinal)>(?3,?4) AND r.created_revision<=?5 ORDER BY r.created_revision,r.append_ordinal LIMIT ?6")?;
    let mut rows = statement.query(params![
        key,
        progress.processing_start as i64,
        coordinate.revision as i64,
        coordinate.ordinal as i64,
        upper as i64,
        limit as i64
    ])?;
    while let Some(row) = rows.next()? {
        let rev: i64 = row.get(0)?;
        let ordinal: i64 = row.get(1)?;
        let id: String = row.get(2).map_err(|_| StoreError::InvalidStoredData)?;
        let payload: String = row.get(3).map_err(|_| StoreError::InvalidStoredData)?;
        if rev <= 0 || rev as u64 > upper || !(0..MAX_APPEND_RECORDS as i64).contains(&ordinal) {
            return Err(StoreError::InvalidStoredData);
        }
        let record: MemoryRecord = decode(&payload)?;
        validate_record(&record).map_err(|_| StoreError::InvalidStoredData)?;
        if record.id != id || !matches!(record.derivation, Derivation::Observation { .. }) {
            return Err(StoreError::InvalidStoredData);
        }
        let (window, bounds) = read_position(c, key, &id)?.ok_or(StoreError::InvalidStoredData)?;
        if window != progress.processing_start {
            return Err(StoreError::InvalidStoredData);
        }
        let Derivation::Observation { sources } = &record.derivation else {
            return Err(StoreError::InvalidStoredData);
        };
        let cited = sources
            .iter()
            .map(|source| {
                let position = persisted_source_position(c, key, source)?;
                Ok(SourceBounds {
                    start: position,
                    end: position,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        if union(&cited)? != bounds {
            return Err(StoreError::InvalidStoredData);
        }
        let next = ReflectionInputRecord {
            coordinate: CreationCoordinate {
                revision: rev as u64,
                ordinal: ordinal as usize,
            },
            content_digest: hash_fields(b"om-observation-content-v1", &[payload.as_bytes()]),
            record,
            bounds,
        };
        input.observations.push(next);
        if bounded_encoding(&input, max_bytes).is_err() {
            input.observations.pop();
            if input.observations.is_empty() {
                return Err(invalid(ValidationError::RequestTooLarge));
            }
            break;
        }
    }
    if input.observations.is_empty() {
        Ok(None)
    } else {
        Ok(Some(input))
    }
}

pub(super) fn read_progress(
    c: &Connection,
    key: &str,
    window: u64,
    stage: Stage,
) -> Result<StageProgress> {
    validate_admission_revision_input(window)?;
    let actual = revision(c, key)?;
    if window > actual {
        return Err(StoreError::InvalidCursor);
    }
    let (rev, cursor, id, digest, result): (i64, String, Option<String>, Option<String>, Option<String>) = c.query_row("SELECT revision,CASE WHEN length(CAST(cursor AS BLOB))<=1024 THEN cursor END,CASE WHEN length(CAST(last_batch_id AS BLOB))<=1024 THEN last_batch_id END,CASE WHEN length(CAST(last_batch_digest AS BLOB))<=64 THEN last_batch_digest END,CASE WHEN length(CAST(last_result AS BLOB))<=524288 THEN last_result END FROM stage_progress WHERE scope=?1 AND processing_start=?2 AND stage=?3", params![key,window as i64,stage.name()], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?.ok_or(StoreError::InvalidStoredData)?;
    if rev < 0 || rev as u64 > actual {
        return Err(StoreError::InvalidStoredData);
    }
    let cursor: StageCursor = decode(&cursor)?;
    let (active_start, active_current): (i64, i64) = c.query_row(
        "SELECT processing_start,processed_through FROM scopes WHERE identity=?1",
        [key],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if active_start < 0
        || active_current < active_start
        || active_current as u64 > actual
        || window > active_start as u64
    {
        return Err(StoreError::InvalidStoredData);
    }
    if stage == Stage::Observer && window == active_start as u64 {
        if installed::destination(c, key, window)?.is_some() {
            // Predecessor foreign keys and immutable receipts establish the
            // committed chain. Reopen validates its tip, not its lifetime size.
            let max: u64 = c.query_row(
                "SELECT coalesce(max(ordinal),0) FROM accepted_receipts WHERE scope=?1",
                [key], |r| r.get(0),
            )?;
            if max != rev as u64
                || installed::arrival_frontier(c, key)? != active_current as u64
            {
                return Err(StoreError::InvalidStoredData);
            }
        } else if cursor
            != (StageCursor::Observer {
                captured_revision: active_current as u64,
            })
        {
            return Err(StoreError::InvalidStoredData);
        }
    }
    validate_saved_progress(
        c,
        key,
        actual,
        StageProgress {
            stage,
            processing_start: window,
            revision: rev as u64,
            cursor,
            last_batch_id: id,
            last_batch_digest: digest,
            last_result: result.map(|s| decode(&s)).transpose()?,
        },
    )
}
/// Revalidate captured historical progress at its own cut, without requiring it
/// to equal a subsequently advanced stage or the current active checkpoint.
pub(super) fn validate_saved_progress(
    c: &Connection,
    key: &str,
    actual: u64,
    saved: StageProgress,
) -> Result<StageProgress> {
    encoded_size(&saved, MAX_PROGRESS_BYTES)?;
    let StageProgress {
        stage,
        processing_start: window,
        revision,
        cursor,
        last_batch_id: id,
        last_batch_digest: digest,
        last_result: result,
    } = saved;
    if window > actual || actual > admission_revision(c, key)? || revision > actual {
        return Err(StoreError::InvalidStoredData);
    }
    let rev = revision as i64;
    let destination = if stage == Stage::Observer {
        installed::destination(c, key, window)?
    } else {
        None
    };
    match (&cursor, stage) {
        (StageCursor::Observer { captured_revision }, Stage::Observer)
            if *captured_revision >= window && *captured_revision <= actual =>
        {
            if *captured_revision != 0 {
                let found: bool = if destination.is_some() {
                    // Exact per-delivery metadata survives later stage commits.
                    // No protected capture bodies are needed on reopen.
                    let receipt = installed::read_receipt(c, key, revision)?;
                    *captured_revision == receipt.captured_revision
                } else {
                    c.query_row("SELECT EXISTS(SELECT 1 FROM admission_targets WHERE scope=?1 AND recorded_revision=?2 AND capture_format IS NOT NULL AND messages_json IS NOT NULL)",params![key,*captured_revision as i64],|r|r.get(0))?
                };
                if !found {
                    return Err(StoreError::InvalidStoredData);
                }
            }
            if rev == 0 && *captured_revision != window || rev > 0 && *captured_revision <= window {
                return Err(StoreError::InvalidStoredData);
            }
        }
        (StageCursor::Reflector { after }, Stage::Reflector) => {
            if (rev == 0) != after.is_none() {
                return Err(StoreError::InvalidStoredData);
            }
            if let Some(after) = after {
                if after.revision == 0
                    || after.revision > actual
                    || after.ordinal >= MAX_APPEND_RECORDS
                {
                    return Err(StoreError::InvalidStoredData);
                }
                let found: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM records r JOIN record_positions p ON p.scope=r.scope AND p.id=r.id WHERE r.scope=?1 AND r.created_revision=?2 AND r.append_ordinal=?3 AND r.kind=0 AND p.origin='observer' AND p.processing_start=?4)",params![key,after.revision as i64,after.ordinal as i64,window as i64],|r|r.get(0))?;
                if !found {
                    return Err(StoreError::InvalidStoredData);
                }
            }
        }
        _ => return Err(StoreError::InvalidStoredData),
    }
    if rev == 0 {
        if id.is_some() || digest.is_some() || result.is_some() {
            return Err(StoreError::InvalidStoredData);
        }
    } else {
        if !id.as_deref().is_some_and(valid_id) || !digest.as_deref().is_some_and(valid_digest) {
            return Err(StoreError::InvalidStoredData);
        }
        let saved = result.as_ref().ok_or(StoreError::InvalidStoredData)?;
        if saved.stage_revision != rev as u64
            || saved.cursor != cursor
            || saved.scope_revision == 0
            || saved.scope_revision > actual
            || saved.record_ids.len() > MAX_APPEND_RECORDS
            || saved.record_ids.iter().any(|id| !valid_id(id))
            || saved.record_ids.iter().collect::<HashSet<_>>().len() != saved.record_ids.len()
        {
            return Err(StoreError::InvalidStoredData);
        }
        // Destination validation is separate from the legacy position contract.
        // Never accept a lookup in either namespace as a fallback.
        if destination.is_some() {
            let receipt = installed::read_receipt(c, key, revision)?;
            if receipt.batch_id != id.as_deref().unwrap_or("")
                || receipt.batch_digest != digest.as_deref().unwrap_or("")
            {
                return Err(StoreError::InvalidStoredData);
            }
            installed::validate_outputs(c, key, &saved, revision)?;
        } else {
            for (ordinal, id) in saved.record_ids.iter().enumerate() {
                let found: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM records r JOIN record_positions p ON p.scope=r.scope AND p.id=r.id WHERE r.scope=?1 AND r.id=?2 AND r.created_revision=?3 AND r.append_ordinal=?4 AND r.kind=?5 AND p.processing_start=?6 AND p.origin=?7)", params![key,id,saved.scope_revision as i64,ordinal as i64,kind_code(match stage { Stage::Observer => RecordKind::Observation, Stage::Reflector => RecordKind::Reflection }),window as i64,stage.name()], |r| r.get(0))?;
                if !found {
                    return Err(StoreError::InvalidStoredData);
                }
            }
        }
    }
    Ok(StageProgress {
        stage,
        processing_start: window,
        revision: rev as u64,
        cursor,
        last_batch_id: id,
        last_batch_digest: digest,
        last_result: result,
    })
}
pub(super) fn read_position(
    c: &Connection,
    key: &str,
    id: &str,
) -> Result<Option<(u64, SourceBounds)>> {
    let mut work = exact_read::Work::with_limit(key, crate::membership::MAX_MEMBERSHIP_WORK_BYTES)?;
    read_position_with_work(c, key, id, &mut work)
}
pub(super) fn read_position_with_work(
    c: &Connection,
    key: &str,
    id: &str,
    work: &mut exact_read::Work,
) -> Result<Option<(u64, SourceBounds)>> {
    let row: Option<(i64, String, String, i64, i64)> = c.query_row("SELECT p.processing_start,CASE WHEN typeof(p.bounds)='text' AND length(CAST(p.bounds AS BLOB))<=1024 THEN p.bounds END,CASE WHEN typeof(p.origin)='text' AND length(CAST(p.origin AS BLOB))<=16 THEN p.origin END,r.created_revision,r.kind FROM record_positions p JOIN records r ON r.scope=p.scope AND r.id=p.id WHERE p.scope=?1 AND p.id=?2", params![key,id], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional()?;
    row.map(|(window, encoded, origin, created, kind)| {
        work.charge(encoded.len().saturating_mul(2) + 128)?;
        let bounds: SourceBounds = decode(&encoded)?;
        let actual = revision(c, key)?;
        if window < 0
            || !valid_position(bounds.start, actual)
            || !valid_position(bounds.end, actual)
            || bounds.start > bounds.end
            || created <= 0
            || created as u64 > actual
            || bounds.end.item >= created as u64
            || window as u64 >= created as u64
            || !matches!((origin.as_str(), kind), ("observer", 0) | ("reflector", 1) | ("maintenance", 0 | 1))
            || (origin != "maintenance" && bounds.start.item <= window as u64)
        {
            return Err(StoreError::InvalidStoredData);
        }
        let stages: i64 = c.query_row("SELECT count(*) FROM stage_progress WHERE scope=?1 AND processing_start=?2 AND stage IN ('observer','reflector')", params![key,window], |r|r.get(0))?;
        if stages != 2 { return Err(StoreError::InvalidStoredData); }
        if origin == "maintenance" {
            super::membership::validate_maintenance_position(c, key, id, window as u64, &bounds, work)?;
        }
        Ok((window as u64, bounds))
    })
    .transpose()
}
/// Recheck the separately persisted typed origin for each citable stage source.
/// The original Observer commit checked these immutable bindings against RawValue.
fn persisted_source_position(
    c: &Connection,
    key: &str,
    source: &SourceReference,
) -> Result<SourcePosition> {
    persisted_source_position_in(c, key, source, None)
}
fn persisted_source_position_in(
    c: &Connection,
    key: &str,
    source: &SourceReference,
    boundary: Option<&installed::Activation>,
) -> Result<SourcePosition> {
    let (reference, origin): (String, String) = c.query_row("SELECT CASE WHEN length(CAST(s.binding AS BLOB))<=16384 THEN s.binding END, CASE WHEN length(CAST(b.origin AS BLOB))<=16384 THEN b.origin END FROM sources s JOIN source_bindings b ON b.scope=s.scope AND b.id=s.id WHERE s.scope=?1 AND s.id=?2", params![key,source.entry_id], |r| Ok((r.get(0)?,r.get(1)?))).optional()?.ok_or(StoreError::InvalidStoredData)?;
    if decode::<SourceReference>(&reference)? != *source {
        return Err(StoreError::InvalidStoredData);
    }
    let AcceptedOrigin::AcceptedDelivery {
        advancement_id,
        captured_revision,
        message_index,
        message_digest,
    } = decode(&origin)?;
    if !valid_id(&advancement_id)
        || !valid_digest(&message_digest)
        || message_digest != source.content_digest
        || source.sequence.is_some()
        || source.parent_entry_id.is_some()
        || captured_revision == 0
        || captured_revision > i64::MAX as u64
        || message_index >= MAX_CAPTURE_MESSAGES as u64
    {
        return Err(StoreError::InvalidStoredData);
    }
    let found: bool = if let Some(b) = boundary {
        scope_key(&b.capture_scope)? == key
            && c.query_row("SELECT EXISTS(SELECT 1 FROM accepted_receipts WHERE scope=?1 AND advancement_id=?2 AND captured_revision=?3)",params![key,advancement_id,captured_revision as i64],|r|r.get::<_,bool>(0))?
    } else {
        c.query_row("SELECT EXISTS(SELECT 1 FROM admission_targets WHERE scope=?1 AND advancement_id=?2 AND recorded_revision=?3 AND capture_format IS NOT NULL AND messages_json IS NOT NULL)",params![key,advancement_id,captured_revision as i64],|r|r.get(0))?
    };
    if !found {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(SourcePosition {
        segment: 1,
        item: if boundary.is_some() {
            installed::source_ordinal(c, key, captured_revision)?
        } else {
            captured_revision
        },
        message: message_index,
        fragment: 0,
    })
}
pub(crate) fn valid_position(p: SourcePosition, actual: u64) -> bool {
    p.segment == 1
        && p.item > 0
        && p.item <= actual
        && p.message < MAX_CAPTURE_MESSAGES as u64
        && p.fragment == 0
}
fn valid_digest(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}
pub(super) fn next_revision(actual: u64) -> Result<u64> {
    actual
        .checked_add(1)
        .filter(|v| *v <= i64::MAX as u64)
        .ok_or(StoreError::RevisionExhausted)
}
fn stage_revision(progress: &StageProgress, expected: u64) -> Result<()> {
    if progress.revision != expected {
        return Err(StoreError::StaleRevision {
            expected,
            actual: progress.revision,
        });
    }
    Ok(())
}
fn reconcile(
    progress: &StageProgress,
    id: &str,
    digest: &str,
) -> Result<Option<StageCommitResult>> {
    if progress.last_batch_id.as_deref() == Some(id) {
        if progress.last_batch_digest.as_deref() != Some(digest) {
            return Err(invalid(ValidationError::AdmissionConflict));
        }
        return progress
            .last_result
            .clone()
            .map(Some)
            .ok_or(StoreError::InvalidStoredData);
    }
    Ok(None)
}
pub(super) fn validate_batch(id: &str, records: &[MemoryRecord]) -> Result<()> {
    if !valid_id(id) {
        return Err(invalid(ValidationError::InvalidId));
    }
    if records.len() > MAX_APPEND_RECORDS {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    let mut bytes = 0;
    let mut text = 0;
    for record in records {
        validate_record(record)?;
        bytes += bounded_encoding(record, MAX_APPEND_ENCODED_BYTES)?.len();
        text += record.text.len();
        if bytes > MAX_APPEND_ENCODED_BYTES || text > MAX_APPEND_TEXT_BYTES {
            return Err(invalid(ValidationError::RequestTooLarge));
        }
    }
    Ok(())
}
fn input_bytes(value: usize, max: usize) -> Result<()> {
    if value == 0 || value > max {
        return Err(invalid(ValidationError::InvalidPageLimit));
    }
    Ok(())
}
pub(super) fn reflector_limits(limit: usize, bytes: usize) -> Result<()> {
    input_bytes(bytes, MAX_REFLECTOR_INPUT_BYTES)?;
    if limit == 0 || limit > MAX_REFLECTOR_RECORDS {
        return Err(invalid(ValidationError::InvalidPageLimit));
    }
    Ok(())
}
fn bounded_encoding<T: Serialize + ?Sized>(value: &T, max: usize) -> Result<String> {
    // Inputs already have finite capture/record cardinality bounds. Enforce the
    // exact encoded manifest size too, including JSON's second escaping level.
    let encoded = serde_json::to_string(value).map_err(|_| StoreError::Encoding)?;
    if encoded.len() > max {
        return Err(invalid(ValidationError::RequestTooLarge));
    }
    Ok(encoded)
}
pub(super) fn hash_fields(domain: &[u8], fields: &[&[u8]]) -> String {
    let mut hash = Sha256::new();
    hash.update((domain.len() as u64).to_be_bytes());
    hash.update(domain);
    for field in fields {
        hash.update((field.len() as u64).to_be_bytes());
        hash.update(field);
    }
    format!("{:x}", hash.finalize())
}
pub(super) fn batch_digest<T: Serialize>(
    stage: &str,
    input: &T,
    records: &[MemoryRecord],
) -> Result<String> {
    Ok(hash_fields(
        b"om-stage-batch-v1",
        &[
            stage.as_bytes(),
            encode(input)?.as_bytes(),
            encode(&records)?.as_bytes(),
        ],
    ))
}
pub(super) fn union(bounds: &[SourceBounds]) -> Result<SourceBounds> {
    Ok(SourceBounds {
        start: bounds
            .iter()
            .map(|b| b.start)
            .min()
            .ok_or_else(|| invalid(ValidationError::InvalidParentCount))?,
        end: bounds
            .iter()
            .map(|b| b.end)
            .max()
            .ok_or_else(|| invalid(ValidationError::InvalidParentCount))?,
    })
}
fn save_positions(
    c: &Connection,
    key: &str,
    window: u64,
    records: &[MemoryRecord],
    positions: &[SourceBounds],
) -> Result<()> {
    for (record, bounds) in records.iter().zip(positions) {
        c.execute(
            "INSERT INTO record_positions(scope,id,processing_start,bounds,origin) VALUES (?1,?2,?3,?4,?5)",
            params![key, record.id, window as i64, encode(bounds)?, match record.derivation { Derivation::Observation { .. } => "observer", Derivation::Reflection { .. } => "reflector", _ => return Err(StoreError::InvalidStoredData) }],
        )?;
    }
    Ok(())
}
#[allow(clippy::too_many_arguments)]
fn save_commit(
    c: &Connection,
    key: &str,
    progress: &StageProgress,
    batch: &str,
    digest: &str,
    next: u64,
    cursor: StageCursor,
    records: &[MemoryRecord],
) -> Result<StageCommitResult> {
    let result = StageCommitResult {
        stage_revision: next_revision(progress.revision)?,
        scope_revision: next,
        cursor: cursor.clone(),
        record_ids: records.iter().map(|r| r.id.clone()).collect(),
    };
    let encoded = bounded_encoding(&result, MAX_PROGRESS_BYTES)?;
    if c.execute("UPDATE stage_progress SET revision=?1,cursor=?2,last_batch_id=?3,last_batch_digest=?4,last_result=?5 WHERE scope=?6 AND processing_start=?7 AND stage=?8 AND revision=?9", params![result.stage_revision as i64,encode(&cursor)?,batch,digest,encoded,key,progress.processing_start as i64,progress.stage.name(),progress.revision as i64])? != 1 { return Err(StoreError::InvalidStoredData); }
    c.execute(
        "UPDATE scopes SET revision=?1 WHERE identity=?2",
        params![next as i64, key],
    )?;
    Ok(result)
}
