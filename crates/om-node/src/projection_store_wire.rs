//! Protected projection persistence transport. No scope acquisition or policy.
use crate::{
    admission_read::ScopeWire,
    membership_store_wire::{snapshot, SnapshotIn},
    runtime_store::{scope_value, stage_code, HeaderIn},
    source_json::Bounded,
    stage_store_wire::{progress, Decimal, ProgressIn, RecordIn},
};
use om_core::{
    admission::{AdmissionOwner, DeliveredMessageDigest},
    projection::*,
    records::ScopeIdentity,
    store::*,
};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};
use std::path::Path;
type Result<T> = std::result::Result<T, &'static str>;
fn nullable<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> std::result::Result<Option<T>, D::Error> {
    Option::<T>::deserialize(d)
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct StateIn {
    scope: ScopeWire,
    checkpoint: CheckpointIn,
    observer: ProgressIn,
    reflector: ProgressIn,
    snapshot: SnapshotIn,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckpointIn {
    start: Decimal,
    current: Decimal,
}
impl StateIn {
    fn core(self, s: &ScopeIdentity) -> Result<ProjectionState> {
        let scope: ScopeIdentity = self.scope.into();
        if scope != *s {
            return Err("INVALID_REQUEST");
        }
        Ok(ProjectionState {
            scope,
            checkpoint: ProcessingCheckpoint {
                start: self.checkpoint.start.0,
                current: self.checkpoint.current.0,
            },
            observer: self.observer.core()?,
            reflector: self.reflector.core()?,
            snapshot: self.snapshot.core(s)?,
        })
    }
}
pub(crate) fn state(s: &ProjectionState) -> Value {
    json!({"scope":scope_value(&s.scope),"checkpoint":{"start":Decimal(s.checkpoint.start),"current":Decimal(s.checkpoint.current)},"observer":progress(&s.observer),"reflector":progress(&s.reflector),"snapshot":snapshot(&s.snapshot)})
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct HeadIn {
    selection_id: String,
    digest: String,
    revision: Decimal,
}
impl From<HeadIn> for ProjectionHead {
    fn from(h: HeadIn) -> Self {
        Self {
            selection_id: h.selection_id,
            digest: h.digest,
            revision: h.revision.0,
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct OwnerIn {
    engine_id: String,
    #[serde(deserialize_with = "nullable")]
    plugin_id: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct EntryIn {
    entry_id: String,
    #[serde(deserialize_with = "nullable")]
    effective_parent_id: Option<String>,
    visible_ordinal: Decimal,
    complete_message_sha256: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TurnIn {
    advancement_id: String,
    recorded_revision: Decimal,
    delivered_messages_digest: DeliveredMessageDigest,
    entries: Bounded<EntryIn, 128>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SourceIn {
    reader_profile: String,
    reader_start: ReaderStartMode,
    selected_terminal_cursor: String,
    selected_terminal_entry_id: String,
    selected_prefix_message_count: usize,
    expected_owner: OwnerIn,
    turns: Bounded<TurnIn, 64>,
    selected_turn_count: usize,
}
impl From<SourceIn> for ProjectionSourceBinding {
    fn from(s: SourceIn) -> Self {
        Self {
            reader_profile: s.reader_profile,
            reader_start: s.reader_start,
            selected_terminal_cursor: s.selected_terminal_cursor,
            selected_terminal_entry_id: s.selected_terminal_entry_id,
            selected_prefix_message_count: s.selected_prefix_message_count,
            expected_owner: AdmissionOwner {
                engine_id: s.expected_owner.engine_id,
                plugin_id: s.expected_owner.plugin_id,
            },
            turns: s
                .turns
                .0
                .into_iter()
                .map(|t| ProjectionCapturedTurn {
                    advancement_id: t.advancement_id,
                    recorded_revision: t.recorded_revision.0,
                    delivered_messages_digest: t.delivered_messages_digest,
                    entries: t
                        .entries
                        .0
                        .into_iter()
                        .map(|e| ProjectionSourceEntry {
                            entry_id: e.entry_id,
                            effective_parent_id: e.effective_parent_id,
                            visible_ordinal: e.visible_ordinal.0,
                            complete_message_sha256: e.complete_message_sha256,
                        })
                        .collect(),
                })
                .collect(),
            selected_turn_count: s.selected_turn_count,
        }
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BoundIn {
    header: HeaderIn,
    record: RecordIn,
}
impl BoundIn {
    fn core(self, s: &ScopeIdentity) -> Result<BoundRecord> {
        let header = self.header.core()?;
        if header.scope != *s {
            return Err("INVALID_REQUEST");
        }
        Ok(BoundRecord {
            header,
            record: self.record.core()?,
        })
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SaveIn {
    selection_id: String,
    #[serde(deserialize_with = "nullable")]
    expected_predecessor: Option<HeadIn>,
    state: StateIn,
    bodies: Bounded<BoundIn, 4096>,
    source: SourceIn,
    policy_binding: String,
}
impl SaveIn {
    fn core(self, s: &ScopeIdentity) -> Result<SaveProjection> {
        Ok(SaveProjection {
            selection_id: self.selection_id,
            expected_predecessor: self.expected_predecessor.map(Into::into),
            state: self.state.core(s)?,
            bodies: self
                .bodies
                .0
                .into_iter()
                .map(|b| b.core(s))
                .collect::<Result<_>>()?,
            source: self.source.into(),
            policy_binding: self.policy_binding,
        })
    }
}
#[derive(Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Command {
    SaveProjection {
        scope: ScopeWire,
        request: SaveIn,
    },
    ReadSelectedProjection {
        scope: ScopeWire,
    },
    ReadSavedProjection {
        scope: ScopeWire,
        #[serde(rename = "selectionId")]
        selection_id: String,
        #[serde(rename = "expectedRequestDigest")]
        expected_request_digest: String,
    },
}
fn head(h: &ProjectionHead) -> Value {
    json!({"selectionId":h.selection_id,"digest":h.digest,"revision":Decimal(h.revision)})
}
fn source(s: &ProjectionSourceBinding) -> Value {
    json!({"readerProfile":s.reader_profile,"readerStart":s.reader_start,"selectedTerminalCursor":s.selected_terminal_cursor,"selectedTerminalEntryId":s.selected_terminal_entry_id,"selectedPrefixMessageCount":s.selected_prefix_message_count,"expectedOwner":{"engineId":s.expected_owner.engine_id,"pluginId":s.expected_owner.plugin_id},"turns":s.turns.iter().map(|t|json!({"advancementId":t.advancement_id,"recordedRevision":Decimal(t.recorded_revision),"deliveredMessagesDigest":t.delivered_messages_digest,"entries":t.entries.iter().map(|e|json!({"entryId":e.entry_id,"effectiveParentId":e.effective_parent_id,"visibleOrdinal":Decimal(e.visible_ordinal),"completeMessageSha256":e.complete_message_sha256})).collect::<Vec<_>>()})).collect::<Vec<_>>(),"selectedTurnCount":s.selected_turn_count})
}
fn saved(s: &SavedProjection) -> Value {
    let m = &s.manifest;
    let r = &m.rendering;
    json!({"head":head(&s.head),"manifest":{"selectionId":m.selection_id,"selectionRevision":Decimal(m.selection_revision),"predecessor":m.predecessor.as_ref().map(head),"requestDigest":m.request_digest,"state":state(&m.state),"source":source(&m.source),"policyBinding":m.policy_binding,"rendering":{"selectedIds":r.selected_ids,"rendererVersion":r.renderer_version,"estimatorVersion":r.estimator_version,"orderingVersion":r.ordering_version,"textSha256":r.text_sha256,"emittedBytes":r.emitted_bytes,"estimatedTokens":r.estimated_tokens}}})
}
fn bounded(v: &Value) -> Result<()> {
    if serde_json::to_vec(v).map_err(|_| "NATIVE_FAILURE")?.len() > MAX_PROJECTION_BYTES {
        return Err("TOO_LARGE");
    }
    Ok(())
}
pub(crate) fn execute(path: &Path, c: Command) -> Result<String> {
    let (operation, scope, result) = match c {
        Command::SaveProjection { scope, request } => {
            let scope: ScopeIdentity = scope.into();
            let r = request.core(&scope)?;
            validate_projection_request(&r).map_err(stage_code)?;
            let mut s = MemoryStore::open_managed(path, scope).map_err(stage_code)?;
            let r = s.save_projection(&r).map_err(stage_code)?;
            (
                "save_projection",
                scope_value(s.scope()),
                json!({"head":head(&r.head),"duplicate":r.duplicate,"stillSelected":r.still_selected}),
            )
        }
        Command::ReadSelectedProjection { scope } => {
            let s = MemoryStore::open_managed_read_only(path, scope.into()).map_err(stage_code)?;
            let r = s.read_selected_projection().map_err(stage_code)?;
            (
                "read_selected_projection",
                scope_value(s.scope()),
                json!({"processingStart":Decimal(r.processing_start),"selected":r.selected.as_ref().map(saved)}),
            )
        }
        Command::ReadSavedProjection {
            scope,
            selection_id,
            expected_request_digest,
        } => {
            if selection_id.is_empty()
                || selection_id.trim().is_empty()
                || selection_id.len() > 1024
                || expected_request_digest.len() != 64
                || !expected_request_digest
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            {
                return Err("INVALID_REQUEST");
            }
            let s = MemoryStore::open_managed_read_only(path, scope.into()).map_err(stage_code)?;
            let r = s
                .read_saved_projection(&selection_id, &expected_request_digest)
                .map_err(stage_code)?;
            (
                "read_saved_projection",
                scope_value(s.scope()),
                r.as_ref().map(saved).unwrap_or(Value::Null),
            )
        }
    };
    bounded(&result)?;
    crate::runtime_store::reply(
        json!({"wireVersion":2,"status":"ok","operation":operation,"scope":scope,"result":result}),
    )
}
