//! One bounded asynchronous persistence command, without orchestration or ACK.
use crate::admission_read::{recorded, ScopeWire};
use napi::{
    bindgen_prelude::AsyncTask, Env, Error, JsFunction, JsString, JsUnknown, NapiRaw, Ref, Result,
    Status, Task, ValueType,
};
use napi_derive::napi;
use om_core::{
    admission::*,
    index::{OwnerVectorInput, VectorInput, VectorMetadataPage, VectorSpace},
    records::ScopeIdentity,
    store::*,
};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};
use std::path::Path;

const MAX_WIRE: usize = 12 * 1024 * 1024;
fn fixed(code: &'static str) -> Error {
    Error::new(Status::GenericFailure, code)
}
fn nullable<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Option<String>, D::Error> {
    Option::<String>::deserialize(d)
}
fn unsigned(value: &str) -> std::result::Result<u64, &'static str> {
    let n: u64 = value.parse().map_err(|_| "INVALID_REQUEST")?;
    if n.to_string() != value {
        return Err("INVALID_REQUEST");
    }
    Ok(n)
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Locator {
    host_namespace: String,
    agent_id: String,
    native_store_id: String,
    session_key: String,
    session_id: String,
}
impl From<Locator> for NativeSessionLocator {
    fn from(v: Locator) -> Self {
        Self {
            host_namespace: v.host_namespace,
            agent_id: v.agent_id,
            native_store_id: v.native_store_id,
            session_key: v.session_key,
            session_id: v.session_id,
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Anchor {
    agent_id: String,
    native_store_id: String,
    session_key: String,
    session_id: String,
    #[serde(deserialize_with = "nullable")]
    native_generation: Option<String>,
    entry_id: String,
    #[serde(deserialize_with = "nullable")]
    sequence: Option<String>,
    #[serde(deserialize_with = "nullable")]
    effective_parent_id: Option<String>,
    #[serde(deserialize_with = "nullable")]
    message_position: Option<String>,
    #[serde(deserialize_with = "nullable")]
    idempotency_key: Option<String>,
}
impl Anchor {
    fn core(self) -> std::result::Result<AdmissionAnchor, &'static str> {
        Ok(AdmissionAnchor {
            agent_id: self.agent_id,
            native_store_id: self.native_store_id,
            session_key: self.session_key,
            session_id: self.session_id,
            native_generation: self.native_generation,
            entry_id: self.entry_id,
            sequence: self.sequence.as_deref().map(unsigned).transpose()?,
            effective_parent_id: self.effective_parent_id,
            message_position: self.message_position.as_deref().map(unsigned).transpose()?,
            idempotency_key: self.idempotency_key,
        })
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Owner {
    engine_id: String,
    #[serde(deserialize_with = "nullable")]
    plugin_id: Option<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Admission {
    anchor: Anchor,
    logical_turn_id: String,
    role: AdmissionRole,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Target {
    advancement_id: String,
    owner: Owner,
    admission: Admission,
    terminal: Anchor,
    delivered_messages_digest: DeliveredMessageDigest,
}
impl Target {
    pub(crate) fn core(self) -> std::result::Result<AdmissionTarget, &'static str> {
        Ok(AdmissionTarget {
            advancement_id: self.advancement_id,
            owner: AdmissionOwner {
                engine_id: self.owner.engine_id,
                plugin_id: self.owner.plugin_id,
            },
            admission: UserAdmission {
                anchor: self.admission.anchor.core()?,
                logical_turn_id: self.admission.logical_turn_id,
                role: self.admission.role,
            },
            terminal: self.terminal.core()?,
            delivered_messages_digest: self.delivered_messages_digest,
        })
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum RecordKindIn {
    Observation,
    Reflection,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct HeaderIn {
    scope: ScopeWire,
    id: String,
    kind: RecordKindIn,
    created_revision: crate::stage_store_wire::Decimal,
    append_ordinal: crate::stage_store_wire::Decimal,
    admitted_classification: crate::stage_store_wire::ClassificationIn,
    payload_digest: String,
}
impl HeaderIn {
    pub(crate) fn core(self) -> std::result::Result<RecordHeader, &'static str> {
        Ok(RecordHeader {
            scope: self.scope.into(),
            id: self.id,
            kind: match self.kind {
                RecordKindIn::Observation => om_core::records::RecordKind::Observation,
                RecordKindIn::Reflection => om_core::records::RecordKind::Reflection,
            },
            created_revision: self.created_revision.0,
            append_ordinal: usize::try_from(self.append_ordinal.0)
                .map_err(|_| "INVALID_REQUEST")?,
            admitted_classification: self.admitted_classification.into(),
            payload_digest: self.payload_digest,
        })
    }
}
pub(crate) fn header_value(h: &RecordHeader) -> Value {
    json!({"scope":scope_value(&h.scope),"id":h.id,"kind":match h.kind {
        om_core::records::RecordKind::Observation => "observation",
        om_core::records::RecordKind::Reflection => "reflection",
    },"createdRevision":h.created_revision.to_string(),"appendOrdinal":h.append_ordinal.to_string(),
        "admittedClassification":crate::recording_wire::classification_out(&h.admitted_classification),"payloadDigest":h.payload_digest})
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SpaceIn {
    format_version: u32,
    protocol: String,
    provider: String,
    model: String,
    profile_version: String,
    dimensions: usize,
    endpoint_digest: String,
    text_recipe: String,
}
impl From<SpaceIn> for VectorSpace {
    fn from(s: SpaceIn) -> Self {
        Self {
            format_version: s.format_version,
            protocol: s.protocol,
            provider: s.provider,
            model: s.model,
            profile_version: s.profile_version,
            dimensions: s.dimensions,
            endpoint_digest: s.endpoint_digest,
            text_recipe: s.text_recipe,
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct VectorIn {
    header: HeaderIn,
    input_digest: String,
    values: Vec<f64>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct OwnerVectorIn {
    header: crate::installed_stage_wire::Header,
    input_digest: String,
    values: crate::source_json::Bounded<f64, 4096>,
}
fn owner_headers_in(
    headers: crate::source_json::Bounded<crate::installed_stage_wire::Header, 128>,
) -> std::result::Result<Vec<OwnerRecordHeader>, &'static str> {
    headers.0.into_iter().map(|h| h.core()).collect()
}
fn owner_index_binding(b: &MemoryOwnerBinding) -> Value {
    json!({"owner":crate::installed_intake_wire::owner(&b.owner),"activeWindow":b.active_window.get().to_string()})
}
fn vector_metadata_value(p: &VectorMetadataPage) -> Value {
    json!({"upperRevision":p.upper_revision.to_string(),"entries":p.entries.iter().map(|e|json!({"recordId":e.record_id,"metadata":e.metadata.as_ref().map(|m|json!({"payloadDigest":m.payload_digest,"inputDigest":m.input_digest,"byteDigest":m.byte_digest,"createdRevision":m.created_revision.to_string()}))})).collect::<Vec<_>>()})
}
fn headers_in(
    headers: Vec<HeaderIn>,
    scope: &ScopeIdentity,
) -> std::result::Result<Vec<RecordHeader>, &'static str> {
    headers
        .into_iter()
        .map(|h| {
            let h = h.core()?;
            if &h.scope != scope {
                return Err("INVALID_REQUEST");
            }
            Ok(h)
        })
        .collect()
}
fn nullable_owner_header<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<crate::installed_stage_wire::Header>, D::Error> {
    Option::<crate::installed_stage_wire::Header>::deserialize(d)
}
fn nullable_header<'de, D: Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<HeaderIn>, D::Error> {
    Option::<HeaderIn>::deserialize(d)
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SourceHeaderIn {
    scope: ScopeWire,
    binding: crate::stage_store_wire::BindingIn,
    target: Target,
    capture_format: String,
}
impl SourceHeaderIn {
    pub(crate) fn core(self) -> std::result::Result<CapturedSourceHeader, &'static str> {
        Ok(CapturedSourceHeader {
            scope: self.scope.into(),
            binding: self.binding.core()?,
            target: self.target.core()?,
            capture_format: self.capture_format,
        })
    }
}
pub(crate) fn source_header_value(h: &CapturedSourceHeader) -> Value {
    let mut target = recorded(RecordedAdmissionTarget {
        recorded_revision: 1,
        target: h.target.clone(),
    });
    let target = target.as_object_mut().unwrap().remove("target").unwrap();
    json!({"scope":scope_value(&h.scope),"binding":crate::stage_store_wire::binding(&h.binding),"target":target,"captureFormat":h.capture_format})
}
#[derive(Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    ReadOwnerRecordHeaders {
        scope: ScopeWire,
        expected: crate::installed_intake_wire::BindingIn,
        #[serde(deserialize_with = "nullable_owner_header")]
        after: Option<crate::installed_stage_wire::Header>,
        #[serde(rename = "upperRevision", deserialize_with = "nullable")]
        upper_revision: Option<String>,
        limit: u32,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    ReadOwnerVectorMetadata {
        scope: ScopeWire,
        expected: crate::installed_intake_wire::BindingIn,
        space: SpaceIn,
        #[serde(rename = "candidateHeaders")]
        candidate_headers: crate::source_json::Bounded<crate::installed_stage_wire::Header, 128>,
        #[serde(rename = "upperRevision")]
        upper_revision: crate::stage_store_wire::Decimal,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    PutOwnerVectors {
        scope: ScopeWire,
        expected: crate::installed_intake_wire::BindingIn,
        space: SpaceIn,
        items: crate::source_json::Bounded<OwnerVectorIn, 16>,
    },
    RankOwnerVectors {
        scope: ScopeWire,
        expected: crate::installed_intake_wire::BindingIn,
        space: SpaceIn,
        #[serde(rename = "queryValues")]
        query_values: crate::source_json::Bounded<f64, 4096>,
        #[serde(rename = "candidateHeaders")]
        candidate_headers: crate::source_json::Bounded<crate::installed_stage_wire::Header, 128>,
        #[serde(rename = "upperRevision")]
        upper_revision: crate::stage_store_wire::Decimal,
        limit: u32,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    ReadRecordHeaders {
        scope: ScopeWire,
        #[serde(deserialize_with = "nullable_header")]
        after: Option<HeaderIn>,
        #[serde(rename = "upperRevision", deserialize_with = "nullable")]
        upper_revision: Option<String>,
        limit: u32,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    ReadVectorMetadata {
        scope: ScopeWire,
        space: SpaceIn,
        #[serde(rename = "candidateHeaders")]
        candidate_headers: Vec<HeaderIn>,
        #[serde(rename = "upperRevision", deserialize_with = "nullable")]
        upper_revision: Option<String>,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    PutVectors {
        scope: ScopeWire,
        space: SpaceIn,
        items: Vec<VectorIn>,
    },
    RankVectors {
        scope: ScopeWire,
        space: SpaceIn,
        #[serde(rename = "queryValues")]
        query_values: Vec<f64>,
        #[serde(rename = "candidateHeaders")]
        candidate_headers: Vec<HeaderIn>,
        #[serde(rename = "upperRevision")]
        upper_revision: crate::stage_store_wire::Decimal,
        limit: u32,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    ReadSourceHeader {
        scope: ScopeWire,
        #[serde(rename = "sourceId")]
        source_id: String,
        #[serde(rename = "upperRevision", deserialize_with = "nullable")]
        upper_revision: Option<String>,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    ReadSourceBound {
        scope: ScopeWire,
        header: SourceHeaderIn,
        #[serde(rename = "upperRevision")]
        upper_revision: crate::stage_store_wire::Decimal,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    ReadRecordHeader {
        scope: ScopeWire,
        #[serde(rename = "recordId")]
        record_id: String,
        #[serde(rename = "upperRevision", deserialize_with = "nullable")]
        upper_revision: Option<String>,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    ReadRecordBound {
        scope: ScopeWire,
        header: HeaderIn,
        #[serde(rename = "upperRevision")]
        upper_revision: crate::stage_store_wire::Decimal,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    DiscoverScopes {
        locator: Locator,
        #[serde(rename = "maxScopes")]
        max_scopes: u32,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    Acquire {
        locator: Locator,
        #[serde(rename = "nativeGeneration", deserialize_with = "nullable")]
        native_generation: Option<String>,
    },
    Capture {
        scope: ScopeWire,
        target: Target,
        #[serde(rename = "captureFormat")]
        capture_format: String,
        #[serde(rename = "messagesJson")]
        messages_json: String,
    },
    Read {
        scope: ScopeWire,
        #[serde(rename = "advancementId")]
        advancement_id: String,
    },
    Page {
        scope: ScopeWire,
        #[serde(rename = "afterRevision")]
        after_revision: String,
        #[serde(rename = "upperRevision", deserialize_with = "nullable")]
        upper_revision: Option<String>,
        limit: u32,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    Retire {
        scope: ScopeWire,
    },
    RetireLocator {
        locator: Locator,
    },
    ResetLocator {
        locator: Locator,
    },
    ReadCheckpoint {
        scope: ScopeWire,
    },
    ReadProjectionState {
        scope: ScopeWire,
    },
    ReadInspection {
        scope: ScopeWire,
    },
    ReadStageProgress {
        scope: ScopeWire,
        #[serde(rename = "processingStart")]
        processing_start: crate::stage_store_wire::Decimal,
        stage: Stage,
    },
    ReadWindowMemory {
        scope: ScopeWire,
        #[serde(rename = "processingStart")]
        processing_start: crate::stage_store_wire::Decimal,
        #[serde(rename = "maxRecords")]
        max_records: u32,
        #[serde(rename = "maxTextBytes")]
        max_text_bytes: u32,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    PrepareObserver {
        scope: ScopeWire,
        #[serde(rename = "processingStart")]
        processing_start: crate::stage_store_wire::Decimal,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    PrepareReflector {
        scope: ScopeWire,
        #[serde(rename = "processingStart")]
        processing_start: crate::stage_store_wire::Decimal,
        limit: u32,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    CommitObserver {
        scope: ScopeWire,
        #[serde(rename = "batchId")]
        batch_id: String,
        input: crate::stage_store_wire::ObserverIn,
        records: Vec<crate::stage_store_wire::RecordIn>,
    },
    CommitReflector {
        scope: ScopeWire,
        #[serde(rename = "batchId")]
        batch_id: String,
        input: crate::stage_store_wire::ReflectorIn,
        records: Vec<crate::stage_store_wire::RecordIn>,
    },
    ReadSourceBinding {
        scope: ScopeWire,
        #[serde(rename = "sourceId")]
        source_id: String,
    },
    ReadRecordPosition {
        scope: ScopeWire,
        #[serde(rename = "recordId")]
        record_id: String,
    },
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    wire_version: u32,
    database_path: String,
    command: RoutedCommand,
}
#[derive(Deserialize)]
#[serde(untagged)]
enum RoutedCommand {
    Existing(Command),
    Membership(crate::membership_store_wire::Command),
    Projection(crate::projection_store_wire::Command),
    Historical(crate::historical_store_wire::Command),
    Installed(crate::installed_intake_wire::Command),
    InstalledStage(crate::installed_stage_wire::Command),
    OwnerMaintenance(crate::owner_maintenance_wire::Command),
}
pub(crate) fn scope_value(s: &ScopeIdentity) -> Value {
    json!({"hostNamespace":s.host_namespace,"persistenceDomain":s.persistence_domain,"agentId":s.agent_id,"nativeStoreId":s.native_store_id,"sessionKey":s.session_key,"sessionId":s.session_id,"lineageId":s.lineage_id,"nativeGeneration":s.native_generation,"pluginScopeEpoch":s.plugin_scope_epoch})
}
fn locator_value(locator: &NativeSessionLocator) -> Value {
    json!({"hostNamespace":locator.host_namespace,"agentId":locator.agent_id,
        "nativeStoreId":locator.native_store_id,"sessionKey":locator.session_key,"sessionId":locator.session_id})
}
fn captured(t: CapturedTurn) -> Value {
    let mut v = recorded(RecordedAdmissionTarget {
        recorded_revision: t.recorded_revision,
        target: t.target,
    });
    v["captureFormat"] = t.capture_format.into();
    v["messagesJson"] = t.messages_json.into();
    v
}
fn code(e: StoreError) -> &'static str {
    match e {
        StoreError::Validation(ValidationError::AdmissionConflict) => "CAPTURE_CONFLICT",
        StoreError::Validation(ValidationError::VectorBindingConflict) => "VECTOR_BINDING_CONFLICT",
        StoreError::Validation(ValidationError::RequestTooLarge) => "TOO_LARGE",
        StoreError::Validation(ValidationError::UnexaminedObservation) => "UNEXAMINED_OBSERVATION",
        StoreError::Validation(ValidationError::UnchangedMaintenanceTrigger) => {
            "UNCHANGED_MAINTENANCE_TRIGGER"
        }
        StoreError::Validation(ValidationError::MaintenanceConflict) => "MAINTENANCE_CONFLICT",
        StoreError::Validation(ValidationError::ProjectionConflict) => "PROJECTION_CONFLICT",
        StoreError::Validation(_) => "INVALID_REQUEST",
        StoreError::RetiredScope => "RETIRED_SCOPE",
        StoreError::UnsupportedSchema { .. } => "UNSUPPORTED_SCHEMA",
        StoreError::UnrelatedDatabase => "UNRELATED_DATABASE",
        StoreError::ScopeNotFound => "SCOPE_NOT_FOUND",
        StoreError::Storage { .. } => "STORAGE_FAILURE",
        StoreError::InvalidStoredData => "INVALID_STORED_DATA",
        StoreError::ReadBindingMismatch => "READ_BINDING_MISMATCH",
        _ => "NATIVE_FAILURE",
    }
}
pub(crate) fn stage_code(e: StoreError) -> &'static str {
    match e {
        StoreError::Validation(ValidationError::AdmissionConflict) => "BATCH_CONFLICT",
        StoreError::StaleRevision { .. } => "STALE_PROGRESS",
        StoreError::InvalidCursor => "INVALID_CURSOR",
        other => code(other),
    }
}
#[derive(Clone, Copy)]
enum DiagnosticSite {
    ReaderAcquisition,
    CheckpointExecution,
    CaptureStoreAcquisition,
    CaptureExecution(Option<CaptureSqlPhase>),
    AcquireExecution(Option<AcquireSqlPhase>),
}
struct OwnedDiagnostic {
    site: DiagnosticSite,
    sqlite_code: Option<i32>,
}
impl OwnedDiagnostic {
    fn capture(error: &StoreError, site: DiagnosticSite) -> Option<Self> {
        match error {
            StoreError::Storage { sqlite_code } => Some(Self {
                site,
                sqlite_code: *sqlite_code,
            }),
            _ => None,
        }
    }
    fn capture_execution(error: &StoreError, phase: Option<CaptureSqlPhase>) -> Option<Self> {
        Self::capture(error, DiagnosticSite::CaptureExecution(phase))
    }
    fn acquire_execution(error: &StoreError, phase: Option<AcquireSqlPhase>) -> Option<Self> {
        Self::capture(error, DiagnosticSite::AcquireExecution(phase))
    }
    fn json(&self) -> String {
        let (operation, site) = match self.site {
            DiagnosticSite::ReaderAcquisition => ("read_checkpoint", "reader_acquisition"),
            DiagnosticSite::CheckpointExecution => ("read_checkpoint", "checkpoint_execution"),
            DiagnosticSite::CaptureStoreAcquisition => ("capture", "capture_store_acquisition"),
            DiagnosticSite::CaptureExecution(_) => ("capture", "capture_execution"),
            DiagnosticSite::AcquireExecution(_) => ("acquire", "acquire_execution"),
        };
        let mut value = json!({"version":1,"layer":"native","operation":operation,
            "site":site,"sqliteCode":self.sqlite_code});
        if let DiagnosticSite::CaptureExecution(Some(phase)) = self.site {
            let phase = match phase {
                CaptureSqlPhase::BeginImmediate => "begin_immediate",
                CaptureSqlPhase::ScopeCheck => "scope_check",
                CaptureSqlPhase::ReadRevision => "read_revision",
                CaptureSqlPhase::ReadExisting => "read_existing",
                CaptureSqlPhase::CommitDuplicate => "commit_duplicate",
                CaptureSqlPhase::InsertCapture => "insert_capture",
                CaptureSqlPhase::UpdateRevision => "update_revision",
                CaptureSqlPhase::VerifyRevision => "verify_revision",
                CaptureSqlPhase::CommitCapture => "commit_capture",
            };
            value["phase"] = json!(phase);
        }
        if let DiagnosticSite::AcquireExecution(Some(phase)) = self.site {
            let phase = match phase {
                AcquireSqlPhase::Setup => "setup",
                AcquireSqlPhase::SchemaBegin => "schema_begin",
                AcquireSqlPhase::SchemaRead => "schema_read",
                AcquireSqlPhase::SchemaInitialize => "schema_initialize",
                AcquireSqlPhase::SchemaCommit => "schema_commit",
                AcquireSqlPhase::AcquireBegin => "acquire_begin",
                AcquireSqlPhase::IdentityInsert => "identity_insert",
                AcquireSqlPhase::IdentityRead => "identity_read",
                AcquireSqlPhase::RetirementCheck => "retirement_check",
                AcquireSqlPhase::SessionInsert => "session_insert",
                AcquireSqlPhase::SessionRead => "session_read",
                AcquireSqlPhase::ScopeCheck => "scope_check",
                AcquireSqlPhase::ScopeInsert => "scope_insert",
                AcquireSqlPhase::WindowInitialize => "window_initialize",
                AcquireSqlPhase::AcquireCommit => "acquire_commit",
            };
            value["phase"] = json!(phase);
        }
        value.to_string()
    }
}
fn execute(
    input: &str,
    diagnostic: &mut Option<OwnedDiagnostic>,
) -> std::result::Result<String, &'static str> {
    let r: Request = serde_json::from_str(input).map_err(|_| "INVALID_REQUEST")?;
    if r.wire_version != 3 {
        return Err("INCOMPATIBLE_WIRE");
    }
    let path = Path::new(&r.database_path);
    if r.database_path.len() > 4096 || !path.is_absolute() || r.database_path.contains('\0') {
        return Err("INVALID_REQUEST");
    }
    let command = match r.command {
        RoutedCommand::Existing(c) => c,
        RoutedCommand::Membership(c) => return crate::membership_store_wire::execute(path, c),
        RoutedCommand::Projection(c) => return crate::projection_store_wire::execute(path, c),
        RoutedCommand::Historical(c) => return crate::historical_store_wire::execute(path, c),
        RoutedCommand::Installed(c) => return crate::installed_intake_wire::execute(path, c),
        RoutedCommand::InstalledStage(c) => return crate::installed_stage_wire::execute(path, c),
        RoutedCommand::OwnerMaintenance(c) => {
            return crate::owner_maintenance_wire::execute(path, c)
        }
    };
    let open = |s: ScopeWire| MemoryStore::open_managed(path, s.into()).map_err(code);
    let read = |s: ScopeWire| MemoryStore::open_managed_read_only(path, s.into()).map_err(code);
    use crate::stage_store_wire as stage;
    let (operation, scope, result) = match command {
        Command::ReadOwnerRecordHeaders {
            scope,
            expected,
            after,
            upper_revision,
            limit,
            max_bytes,
        } => {
            let expected = expected.core()?;
            let after = after.map(|h| h.core()).transpose()?;
            let cut = upper_revision.as_deref().map(unsigned).transpose()?;
            if after.is_some() && cut.is_none() {
                return Err("INVALID_REQUEST");
            }
            let s = read(scope)?;
            let p = s
                .read_owner_record_headers(
                    &expected,
                    after.as_ref(),
                    cut,
                    limit as usize,
                    max_bytes as usize,
                )
                .map_err(code)?;
            let value = json!({"binding":owner_index_binding(&expected),"upperRevision":p.upper_revision.to_string(),"headers":p.headers.iter().map(crate::installed_stage_wire::header).collect::<Vec<_>>(),"hasMore":p.has_more});
            exact_size(&value, max_bytes)?;
            ("read_owner_record_headers", scope_value(s.scope()), value)
        }
        Command::ReadOwnerVectorMetadata {
            scope,
            expected,
            space,
            candidate_headers,
            upper_revision,
            max_bytes,
        } => {
            let expected = expected.core()?;
            let headers = owner_headers_in(candidate_headers)?;
            let s = read(scope)?;
            let p = s
                .read_owner_vector_metadata(
                    &expected,
                    &space.into(),
                    &headers,
                    upper_revision.0,
                    max_bytes as usize,
                )
                .map_err(code)?;
            let mut value = vector_metadata_value(&p);
            value["binding"] = owner_index_binding(&expected);
            exact_size(&value, max_bytes)?;
            ("read_owner_vector_metadata", scope_value(s.scope()), value)
        }
        Command::PutOwnerVectors {
            scope,
            expected,
            space,
            items,
        } => {
            let expected = expected.core()?;
            let items = items
                .0
                .into_iter()
                .map(|i| {
                    Ok(OwnerVectorInput {
                        header: i.header.core()?,
                        input_digest: i.input_digest,
                        values: i.values.0,
                    })
                })
                .collect::<std::result::Result<Vec<_>, &'static str>>()?;
            let mut s = open(scope)?;
            // One call, no retry: an uncertain write is never an empty success.
            let p = s
                .put_owner_vectors(&expected, &space.into(), &items)
                .map_err(code)?;
            (
                "put_owner_vectors",
                scope_value(s.scope()),
                json!({"binding":owner_index_binding(&expected),"revision":p.revision.to_string(),"inserted":p.inserted,"existing":p.existing}),
            )
        }
        Command::RankOwnerVectors {
            scope,
            expected,
            space,
            query_values,
            candidate_headers,
            upper_revision,
            limit,
            max_bytes,
        } => {
            let expected = expected.core()?;
            let headers = owner_headers_in(candidate_headers)?;
            let s = read(scope)?;
            let p = s
                .rank_owner_vectors(
                    &expected,
                    &space.into(),
                    &query_values.0,
                    &headers,
                    upper_revision.0,
                    limit as usize,
                    max_bytes as usize,
                )
                .map_err(code)?;
            let value = json!({"binding":owner_index_binding(&expected),"upperRevision":p.upper_revision.to_string(),"hits":p.hits.iter().map(|h|json!({"header":crate::installed_stage_wire::header(&h.header),"score":h.score})).collect::<Vec<_>>(),"missingIds":p.missing_ids});
            exact_size(&value, max_bytes)?;
            ("rank_owner_vectors", scope_value(s.scope()), value)
        }
        Command::ReadRecordHeaders {
            scope,
            after,
            upper_revision,
            limit,
            max_bytes,
        } => {
            let scope: ScopeIdentity = scope.into();
            let after = headers_in(after.into_iter().collect(), &scope)?.pop();
            let cut = upper_revision.as_deref().map(unsigned).transpose()?;
            if after.is_some() && cut.is_none() {
                return Err("INVALID_REQUEST");
            }
            let s = MemoryStore::open_managed_read_only(path, scope).map_err(code)?;
            let p = s
                .read_record_headers(after.as_ref(), cut, limit as usize, max_bytes as usize)
                .map_err(code)?;
            let value = json!({"upperRevision":p.upper_revision.to_string(),"headers":p.headers.iter().map(header_value).collect::<Vec<_>>(),"hasMore":p.has_more});
            exact_size(&value, max_bytes)?;
            ("read_record_headers", scope_value(s.scope()), value)
        }
        Command::ReadVectorMetadata {
            scope,
            space,
            candidate_headers,
            upper_revision,
            max_bytes,
        } => {
            let scope: ScopeIdentity = scope.into();
            let headers = headers_in(candidate_headers, &scope)?;
            let cut = upper_revision.as_deref().map(unsigned).transpose()?;
            let s = MemoryStore::open_managed_read_only(path, scope).map_err(code)?;
            let p = s
                .read_vector_metadata(&space.into(), &headers, cut, max_bytes as usize)
                .map_err(code)?;
            let value = vector_metadata_value(&p);
            exact_size(&value, max_bytes)?;
            ("read_vector_metadata", scope_value(s.scope()), value)
        }
        Command::PutVectors {
            scope,
            space,
            items,
        } => {
            let scope: ScopeIdentity = scope.into();
            let items = items
                .into_iter()
                .map(|i| {
                    let mut headers = headers_in(vec![i.header], &scope)?;
                    Ok(VectorInput {
                        header: headers.pop().unwrap(),
                        input_digest: i.input_digest,
                        values: i.values,
                    })
                })
                .collect::<std::result::Result<Vec<_>, &'static str>>()?;
            let mut s = MemoryStore::open_managed(path, scope).map_err(code)?;
            let p = s.put_vectors(&space.into(), &items).map_err(code)?;
            (
                "put_vectors",
                scope_value(s.scope()),
                json!({"revision":p.revision.to_string(),"inserted":p.inserted,"existing":p.existing}),
            )
        }
        Command::RankVectors {
            scope,
            space,
            query_values,
            candidate_headers,
            upper_revision,
            limit,
            max_bytes,
        } => {
            let scope: ScopeIdentity = scope.into();
            let headers = headers_in(candidate_headers, &scope)?;
            let s = MemoryStore::open_managed_read_only(path, scope).map_err(code)?;
            let p = s
                .rank_vectors(
                    &space.into(),
                    &query_values,
                    &headers,
                    upper_revision.0,
                    limit as usize,
                    max_bytes as usize,
                )
                .map_err(code)?;
            let value = json!({"upperRevision":p.upper_revision.to_string(),"hits":p.hits.iter().map(|h|json!({"header":header_value(&h.header),"score":h.score})).collect::<Vec<_>>(),"missingIds":p.missing_ids});
            exact_size(&value, max_bytes)?;
            ("rank_vectors", scope_value(s.scope()), value)
        }
        Command::ReadSourceHeader {
            scope,
            source_id,
            upper_revision,
            max_bytes,
        } => {
            let cut = upper_revision.as_deref().map(unsigned).transpose()?;
            let s = read(scope)?;
            let p = s
                .read_source_header(&source_id, cut, max_bytes as usize)
                .map_err(code)?;
            let value = json!({"upperRevision":p.upper_revision.to_string(),"header":p.header.as_ref().map(source_header_value)});
            exact_size(&value, max_bytes)?;
            ("read_source_header", scope_value(s.scope()), value)
        }
        Command::ReadSourceBound {
            scope,
            header,
            upper_revision,
            max_bytes,
        } => {
            let expected = header.core()?;
            let scope: ScopeIdentity = scope.into();
            if expected.scope != scope {
                return Err("INVALID_REQUEST");
            }
            let s = MemoryStore::open_managed_read_only(path, scope).map_err(code)?;
            let p = s
                .read_source_bound(&expected, upper_revision.0, max_bytes as usize)
                .map_err(code)?;
            let value = p
                .as_ref()
                .map(|b| json!({"header":source_header_value(&b.header),"rawJson":b.raw_json}))
                .unwrap_or(Value::Null);
            exact_size(&value, max_bytes)?;
            ("read_source_bound", scope_value(s.scope()), value)
        }
        Command::ReadRecordHeader {
            scope,
            record_id,
            upper_revision,
            max_bytes,
        } => {
            let cut = upper_revision.as_deref().map(unsigned).transpose()?;
            let s = read(scope)?;
            let lookup = s
                .read_record_header(&record_id, cut, max_bytes as usize)
                .map_err(code)?;
            let value = json!({"upperRevision":lookup.upper_revision.to_string(),"header":lookup.header.as_ref().map(header_value)});
            exact_size(&value, max_bytes)?;
            ("read_record_header", scope_value(s.scope()), value)
        }
        Command::ReadRecordBound {
            scope,
            header,
            upper_revision,
            max_bytes,
        } => {
            let expected = header.core()?;
            let scope: ScopeIdentity = scope.into();
            // Refuse a foreign protected binding before any database open/SQL.
            if expected.scope != scope {
                return Err("INVALID_REQUEST");
            }
            let s = MemoryStore::open_managed_read_only(path, scope).map_err(code)?;
            let bound = s
                .read_record_bound(&expected, upper_revision.0, max_bytes as usize)
                .map_err(code)?;
            let value = bound
                .as_ref()
                .map(
                    |b| json!({"header":header_value(&b.header),"record":stage::record(&b.record)}),
                )
                .unwrap_or(Value::Null);
            exact_size(&value, max_bytes)?;
            ("read_record_bound", scope_value(s.scope()), value)
        }
        Command::DiscoverScopes {
            locator,
            max_scopes,
            max_bytes,
        } => {
            let locator: NativeSessionLocator = locator.into();
            let result = match MemoryStore::discover_scopes(
                path,
                &locator,
                max_scopes as usize,
                max_bytes as usize,
            )
            .map_err(code)?
            {
                ScopeDiscovery::NotFound => json!({"status":"not_found"}),
                ScopeDiscovery::Found { scopes } => {
                    json!({"status":"found","scopes":scopes.iter().map(|s| json!({
                    "scope":scope_value(&s.scope),"checkpoint":{"start":s.checkpoint.start.to_string(),"current":s.checkpoint.current.to_string()}
                })).collect::<Vec<_>>()})
                }
            };
            return reply(
                json!({"wireVersion":3,"status":"ok","operation":"discover_scopes","locator":locator_value(&locator),"result":result}),
            );
        }
        Command::ReadStageProgress {
            scope,
            processing_start,
            stage: which,
        } => {
            let s = read(scope)?;
            let p = s
                .read_stage_progress(processing_start.0, which)
                .map_err(stage_code)?;
            (
                "read_stage_progress",
                scope_value(s.scope()),
                stage::progress(&p),
            )
        }
        Command::ReadWindowMemory {
            scope,
            processing_start,
            max_records,
            max_text_bytes,
            max_bytes,
        } => {
            let s = read(scope)?;
            let memory = s
                .read_window_memory(
                    processing_start.0,
                    max_records as usize,
                    max_text_bytes as usize,
                    max_bytes as usize,
                )
                .map_err(stage_code)?;
            let value = stage::window_memory(&memory);
            if serde_json::to_vec(&value)
                .map_err(|_| "NATIVE_FAILURE")?
                .len()
                > max_bytes as usize
            {
                return Err("TOO_LARGE");
            }
            ("read_window_memory", scope_value(s.scope()), value)
        }
        Command::PrepareObserver {
            scope,
            processing_start,
            max_bytes,
        } => {
            let s = read(scope)?;
            let p = s
                .prepare_observer(processing_start.0, max_bytes as usize)
                .map_err(stage_code)?;
            (
                "prepare_observer",
                scope_value(s.scope()),
                p.as_ref().map(stage::observer).unwrap_or(Value::Null),
            )
        }
        Command::PrepareReflector {
            scope,
            processing_start,
            limit,
            max_bytes,
        } => {
            let s = read(scope)?;
            let p = s
                .prepare_reflector(processing_start.0, limit as usize, max_bytes as usize)
                .map_err(stage_code)?;
            (
                "prepare_reflector",
                scope_value(s.scope()),
                p.as_ref().map(stage::reflector).unwrap_or(Value::Null),
            )
        }
        Command::CommitObserver {
            scope,
            batch_id,
            input,
            records,
        } => {
            let input = input.core()?;
            let records = records
                .into_iter()
                .map(stage::RecordIn::core)
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let mut s = open(scope)?;
            let p = s
                .commit_observer(&batch_id, &input, &records)
                .map_err(stage_code)?;
            ("commit_observer", scope_value(s.scope()), stage::result(&p))
        }
        Command::CommitReflector {
            scope,
            batch_id,
            input,
            records,
        } => {
            let input = input.core()?;
            let records = records
                .into_iter()
                .map(stage::RecordIn::core)
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let mut s = open(scope)?;
            let p = s
                .commit_reflector(&batch_id, &input, &records)
                .map_err(stage_code)?;
            (
                "commit_reflector",
                scope_value(s.scope()),
                stage::result(&p),
            )
        }
        Command::ReadSourceBinding { scope, source_id } => {
            let s = read(scope)?;
            let p = s.get_source_binding(&source_id).map_err(stage_code)?;
            (
                "read_source_binding",
                scope_value(s.scope()),
                p.as_ref().map(stage::binding).unwrap_or(Value::Null),
            )
        }
        Command::ReadRecordPosition { scope, record_id } => {
            let s = read(scope)?;
            let p = s.get_record_position(&record_id).map_err(stage_code)?;
            ("read_record_position",scope_value(s.scope()),p.as_ref().map(|(w,b)|json!({"processingStart":stage::Decimal(*w),"bounds":stage::bounds(b)})).unwrap_or(Value::Null))
        }

        Command::ResetLocator { locator } => {
            let locator: NativeSessionLocator = locator.into();
            let outcome = match MemoryStore::reset_locator(path, &locator).map_err(code)? {
                LocatorReset::Reset => "reset",
                LocatorReset::NotFound => "not_found",
            };
            return reply(
                json!({"wireVersion":3,"status":"ok","operation":"reset_locator","locator":{
                "hostNamespace":locator.host_namespace,"agentId":locator.agent_id,
                "nativeStoreId":locator.native_store_id,"sessionKey":locator.session_key,"sessionId":locator.session_id
            },"outcome":outcome}),
            );
        }
        Command::ReadInspection { scope } => {
            let store = read(scope)?;
            let s = store.read_inspection().map_err(stage_code)?;
            let stage = |p: &InspectionStage| json!({"revision":p.revision.to_string(),"cursor":crate::stage_store_wire::cursor(&p.cursor),"lastRecordCount":p.last_record_count});
            let maintenance = |p: &Option<InspectionMaintenance>| {
                p.as_ref().map(|p|json!({"id":p.id,"revision":p.revision.to_string(),"triggerDigest":p.trigger_digest,"outcome":p.outcome}))
            };
            let checkpoint = |p: &ProcessingCheckpoint| json!({"start":p.start.to_string(),"current":p.current.to_string()});
            let value = json!({
                "scope": scope_value(&s.scope),
                "revision": s.revision.to_string(),
                "checkpoint": checkpoint(&s.checkpoint),
                "capturedRevision": s.captured_revision.to_string(),
                "observer": stage(&s.observer),
                "reflector": stage(&s.reflector),
                "activeObservations": s.active_observations,
                "activeReflections": s.active_reflections,
                "observationMaintenance": maintenance(&s.observation_maintenance),
                "reflectionMaintenance": maintenance(&s.reflection_maintenance),
                "selected": s.selected.as_ref().map(|p| json!({
                    "head": {"selectionId": p.head.selection_id,
                        "revision": p.head.revision.to_string(), "digest": p.head.digest},
                    "checkpoint": checkpoint(&p.checkpoint),
                    "rendererVersion": p.renderer_version,
                    "estimatorVersion": p.estimator_version,
                    "orderingVersion": p.ordering_version,
                    "emittedBytes": p.emitted_bytes,
                    "estimatedTokens": p.estimated_tokens
                }))
            });
            exact_size(&value, MAX_INSPECTION_BYTES as u32)?;
            ("read_inspection", scope_value(store.scope()), value)
        }
        Command::ReadProjectionState { scope } => {
            let store = read(scope)?;
            let state = store.read_projection_state().map_err(stage_code)?;
            let value = crate::projection_store_wire::state(&state);
            exact_size(&value, MAX_PROJECTION_STATE_BYTES as u32)?;
            ("read_projection_state", scope_value(store.scope()), value)
        }
        Command::ReadCheckpoint { scope } => {
            let store =
                MemoryStore::open_managed_read_only(path, scope.into()).map_err(|error| {
                    *diagnostic =
                        OwnedDiagnostic::capture(&error, DiagnosticSite::ReaderAcquisition);
                    code(error)
                })?;
            let checkpoint = store.read_checkpoint().map_err(|error| {
                *diagnostic = OwnedDiagnostic::capture(&error, DiagnosticSite::CheckpointExecution);
                code(error)
            })?;
            (
                "read_checkpoint",
                scope_value(store.scope()),
                json!({"start":checkpoint.start.to_string(),"current":checkpoint.current.to_string()}),
            )
        }
        Command::RetireLocator { locator } => {
            let locator: NativeSessionLocator = locator.into();
            let outcome = match MemoryStore::retire_locator(path, &locator).map_err(code)? {
                LocatorRetirement::Retired => "retired",
                LocatorRetirement::AlreadyRetired => "already_retired",
            };
            return reply(
                json!({"wireVersion":3,"status":"ok","operation":"retire_locator","locator":{
                "hostNamespace":locator.host_namespace,"agentId":locator.agent_id,
                "nativeStoreId":locator.native_store_id,"sessionKey":locator.session_key,"sessionId":locator.session_id
            },"outcome":outcome}),
            );
        }
        Command::Acquire {
            locator,
            native_generation,
        } => {
            let mut phase = None;
            let store = MemoryStore::acquire_diagnosed(
                path,
                &locator.into(),
                native_generation,
                &mut phase,
            )
            .map_err(|error| {
                *diagnostic = OwnedDiagnostic::acquire_execution(&error, phase);
                code(error)
            })?;
            ("acquire", scope_value(store.scope()), Value::Null)
        }
        Command::Capture {
            scope,
            target,
            capture_format,
            messages_json,
        } => {
            let target = target.core()?;
            let mut store = MemoryStore::open_managed(path, scope.into()).map_err(|error| {
                *diagnostic =
                    OwnedDiagnostic::capture(&error, DiagnosticSite::CaptureStoreAcquisition);
                code(error)
            })?;
            let mut phase = None;
            let result = store
                .capture_turn_diagnosed(&target, &capture_format, &messages_json, &mut phase)
                .map_err(|error| {
                    *diagnostic = OwnedDiagnostic::capture_execution(&error, phase);
                    code(error)
                })?;
            let (outcome, revision) = match result {
                AdmissionOutcome::Recorded { recorded_revision } => {
                    ("committed", recorded_revision)
                }
                AdmissionOutcome::Duplicate { recorded_revision } => {
                    ("duplicate", recorded_revision)
                }
            };
            (
                "capture",
                scope_value(store.scope()),
                json!({"advancementId":target.advancement_id,"outcome":outcome,"recordedRevision":revision.to_string()}),
            )
        }
        Command::Read {
            scope,
            advancement_id,
        } => {
            let mut store = read(scope)?;
            let lookup = store.get_capture(&advancement_id).map_err(code)?;
            (
                "read",
                scope_value(store.scope()),
                json!({"advancementId":advancement_id,"revision":lookup.revision.to_string(),"target":lookup.target.map(captured)}),
            )
        }
        Command::Page {
            scope,
            after_revision,
            upper_revision,
            limit,
            max_bytes,
        } => {
            let after = unsigned(&after_revision)?;
            let upper = upper_revision.as_deref().map(unsigned).transpose()?;
            let mut store = read(scope)?;
            let p = store
                .page_captures(after, upper, limit as usize, max_bytes as usize)
                .map_err(code)?;
            (
                "page",
                scope_value(store.scope()),
                json!({"upperRevision":p.upper_revision.to_string(),"afterRevision":p.after_revision.to_string(),"hasMore":p.has_more,"targets":p.targets.into_iter().map(captured).collect::<Vec<_>>()}),
            )
        }
        Command::Retire { scope } => {
            let mut store = open(scope)?;
            store.retire().map_err(code)?;
            ("retire", scope_value(store.scope()), Value::Null)
        }
    };
    reply(
        json!({"wireVersion":3,"status":"ok","operation":operation,"scope":scope,"result":result}),
    )
}
// Bound the translated wire result too, not only the core serde result.
fn exact_size(value: &Value, max: u32) -> std::result::Result<(), &'static str> {
    if serde_json::to_vec(value)
        .map_err(|_| "NATIVE_FAILURE")?
        .len()
        > max as usize
    {
        return Err("TOO_LARGE");
    }
    Ok(())
}
pub(crate) fn reply(value: Value) -> std::result::Result<String, &'static str> {
    let reply = serde_json::to_string(&value).map_err(|_| "NATIVE_FAILURE")?;
    if reply.len() > MAX_WIRE {
        return Err("TOO_LARGE");
    }
    Ok(reply)
}
pub struct RuntimeStoreOutput {
    reply: String,
    diagnostic: Option<OwnedDiagnostic>,
}
pub struct RuntimeStoreTask {
    input: String,
    sink: Option<Ref<()>>,
}
impl Task for RuntimeStoreTask {
    type Output = RuntimeStoreOutput;
    type JsValue = String;
    fn compute(&mut self) -> Result<RuntimeStoreOutput> {
        // Only owned Rust values enter the worker. Never inspect the JS reference here.
        let (result, diagnostic) = std::panic::catch_unwind(|| {
            let mut diagnostic = None;
            let result = execute(&self.input, &mut diagnostic);
            (result, diagnostic)
        })
        .unwrap_or((Err("NATIVE_FAILURE"), None));
        Ok(RuntimeStoreOutput {
            reply: result.unwrap_or_else(|code| {
                format!("{{\"wireVersion\":3,\"status\":\"error\",\"code\":\"{code}\"}}")
            }),
            diagnostic,
        })
    }
    fn resolve(&mut self, env: Env, output: RuntimeStoreOutput) -> Result<String> {
        if let (Some(reference), Some(diagnostic)) = (&self.sink, output.diagnostic) {
            let json = diagnostic.json();
            if json.len() <= 512 {
                if let (Ok(sink), Ok(value), Ok(this)) = (
                    env.get_reference_value::<JsFunction>(reference),
                    env.create_string(&json),
                    env.get_undefined(),
                ) {
                    // SAFETY: resolve runs on the JS thread; all handles belong to this env
                    // and remain live for this call. Use raw call solely to discard a thrown
                    // value without napi-rs Error's coercion/reference to caller exception text.
                    unsafe {
                        let mut ignored = std::ptr::null_mut();
                        let status = napi::sys::napi_call_function(
                            env.raw(),
                            this.raw(),
                            sink.raw(),
                            1,
                            [value.raw()].as_ptr(),
                            &mut ignored,
                        );
                        if status == napi::sys::Status::napi_pending_exception {
                            napi::sys::napi_get_and_clear_last_exception(env.raw(), &mut ignored);
                        }
                    }
                }
            }
        }
        Ok(output.reply)
    }
    fn finally(&mut self, env: Env) -> Result<()> {
        if let Some(mut sink) = self.sink.take() {
            // Resolve and reject both pass through finally on the JS thread.
            let _ = sink.unref(env);
        }
        Ok(())
    }
}
#[napi]
pub fn runtime_store_command(
    env: Env,
    request_json: JsUnknown,
    diagnostic_sink: Option<JsUnknown>,
) -> Result<AsyncTask<RuntimeStoreTask>> {
    if request_json
        .get_type()
        .map_err(|_| fixed("NATIVE_FAILURE"))?
        != ValueType::String
    {
        return Err(fixed("INVALID_REQUEST"));
    }
    // SAFETY: checked exact string, without coercion or caller callbacks.
    let value: JsString = unsafe { request_json.cast() };
    if value.utf16_len().map_err(|_| fixed("NATIVE_FAILURE"))? > MAX_WIRE
        || value.utf8_len().map_err(|_| fixed("NATIVE_FAILURE"))? > MAX_WIRE
    {
        return Err(fixed("TOO_LARGE"));
    }
    let input = value
        .into_utf16()
        .map_err(|_| fixed("NATIVE_FAILURE"))?
        .as_str()
        .map_err(|_| fixed("INVALID_REQUEST"))?;
    // Capture only after the original request's synchronous validation. Unsupported
    // optional sinks have no effect on persistence or its result.
    let sink = diagnostic_sink.and_then(|sink| {
        if sink.get_type().ok() == Some(ValueType::Function) {
            env.create_reference(sink).ok()
        } else {
            None
        }
    });
    Ok(AsyncTask::new(RuntimeStoreTask { input, sink }))
}

#[cfg(test)]
#[path = "owner_vector_wire_tests.rs"]
mod owner_vector_wire_tests;

#[cfg(test)]
#[path = "owner_maintenance_wire_tests.rs"]
mod owner_maintenance_wire_tests;

#[cfg(test)]
#[path = "historical_store_wire_tests.rs"]
mod historical_wire_tests;

#[cfg(test)]
mod diagnostic_tests {
    use super::*;
    #[test]
    fn acquire_execution_phase_tokens_preserve_extended_codes_and_closed_shape() {
        for (phase, token) in [
            (AcquireSqlPhase::Setup, "setup"),
            (AcquireSqlPhase::SchemaBegin, "schema_begin"),
            (AcquireSqlPhase::SchemaRead, "schema_read"),
            (AcquireSqlPhase::SchemaInitialize, "schema_initialize"),
            (AcquireSqlPhase::SchemaCommit, "schema_commit"),
            (AcquireSqlPhase::AcquireBegin, "acquire_begin"),
            (AcquireSqlPhase::IdentityInsert, "identity_insert"),
            (AcquireSqlPhase::IdentityRead, "identity_read"),
            (AcquireSqlPhase::RetirementCheck, "retirement_check"),
            (AcquireSqlPhase::SessionInsert, "session_insert"),
            (AcquireSqlPhase::SessionRead, "session_read"),
            (AcquireSqlPhase::ScopeCheck, "scope_check"),
            (AcquireSqlPhase::ScopeInsert, "scope_insert"),
            (AcquireSqlPhase::WindowInitialize, "window_initialize"),
            (AcquireSqlPhase::AcquireCommit, "acquire_commit"),
        ] {
            for sqlite_code in [Some(5), Some(517), None, Some(i32::MIN), Some(i32::MAX)] {
                let error = StoreError::Storage { sqlite_code };
                let json = OwnedDiagnostic::acquire_execution(&error, Some(phase))
                    .unwrap()
                    .json();
                assert!(json.len() <= 512);
                assert_eq!(
                    serde_json::from_str::<Value>(&json).unwrap(),
                    json!({
                        "version":1,"layer":"native","operation":"acquire","site":"acquire_execution",
                        "sqliteCode":sqlite_code,"phase":token
                    })
                );
                assert_eq!(code(error), "STORAGE_FAILURE");
            }
            for error in [
                StoreError::RetiredScope,
                StoreError::InvalidStoredData,
                StoreError::Encoding,
                StoreError::UnrelatedDatabase,
                StoreError::Validation(ValidationError::InvalidScope),
            ] {
                assert!(OwnedDiagnostic::acquire_execution(&error, Some(phase)).is_none());
            }
        }
    }
    #[test]
    fn capture_execution_phase_tokens_preserve_extended_codes_and_closed_shape() {
        for (phase, token) in [
            (CaptureSqlPhase::BeginImmediate, "begin_immediate"),
            (CaptureSqlPhase::ScopeCheck, "scope_check"),
            (CaptureSqlPhase::ReadRevision, "read_revision"),
            (CaptureSqlPhase::ReadExisting, "read_existing"),
            (CaptureSqlPhase::CommitDuplicate, "commit_duplicate"),
            (CaptureSqlPhase::InsertCapture, "insert_capture"),
            (CaptureSqlPhase::UpdateRevision, "update_revision"),
            (CaptureSqlPhase::VerifyRevision, "verify_revision"),
            (CaptureSqlPhase::CommitCapture, "commit_capture"),
        ] {
            for sqlite_code in [Some(5), Some(517), None, Some(i32::MIN), Some(i32::MAX)] {
                let error = StoreError::Storage { sqlite_code };
                let json = OwnedDiagnostic::capture_execution(&error, Some(phase))
                    .unwrap()
                    .json();
                assert!(json.len() <= 512);
                assert_eq!(
                    serde_json::from_str::<Value>(&json).unwrap(),
                    json!({
                        "version":1,"layer":"native","operation":"capture",
                        "site":"capture_execution","sqliteCode":sqlite_code,"phase":token
                    })
                );
                assert_eq!(code(error), "STORAGE_FAILURE");
            }
            for error in [
                StoreError::InvalidStoredData,
                StoreError::Encoding,
                StoreError::RetiredScope,
                StoreError::RevisionExhausted,
                StoreError::Validation(ValidationError::AdmissionConflict),
            ] {
                assert!(OwnedDiagnostic::capture_execution(&error, Some(phase)).is_none());
            }
        }
    }
    #[test]
    fn storage_diagnostic_is_closed_and_content_free() {
        for (site, operation, name) in [
            (
                DiagnosticSite::AcquireExecution(None),
                "acquire",
                "acquire_execution",
            ),
            (
                DiagnosticSite::ReaderAcquisition,
                "read_checkpoint",
                "reader_acquisition",
            ),
            (
                DiagnosticSite::CheckpointExecution,
                "read_checkpoint",
                "checkpoint_execution",
            ),
            (
                DiagnosticSite::CaptureStoreAcquisition,
                "capture",
                "capture_store_acquisition",
            ),
            (
                DiagnosticSite::CaptureExecution(None),
                "capture",
                "capture_execution",
            ),
        ] {
            for sqlite_code in [Some(5), Some(517), None, Some(i32::MIN), Some(i32::MAX)] {
                let error = StoreError::Storage { sqlite_code };
                let json = OwnedDiagnostic::capture(&error, site).unwrap().json();
                assert!(json.len() <= 512);
                assert_eq!(
                    serde_json::from_str::<Value>(&json).unwrap(),
                    json!({
                        "version":1,"layer":"native","operation":operation,
                        "site":name,"sqliteCode":sqlite_code
                    })
                );
                assert_eq!(code(error), "STORAGE_FAILURE");
            }
            assert!(OwnedDiagnostic::capture(&StoreError::InvalidStoredData, site).is_none());
        }
    }
}
