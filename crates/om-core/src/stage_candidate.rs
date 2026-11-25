//! Protected constructed candidates only. Caller metadata is not authenticated evidence.
use crate::{
    memory_render::CapturedOwnerMemoryIdentity,
    recording::{DraftRecorder, RecordingError, ReferenceInput, Stage},
    records::*,
    source_json::JsonError,
    source_prepare::{prepare_source_fields, ExcludedPaths, SourceFields},
    store::{scope_key, valid_id, MemoryOwnerBinding},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue, Value};
use std::{
    collections::HashSet,
    io::{self, Write},
};

mod owner_reflector;
pub use owner_reflector::*;

pub const MAX_WIRE_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_REQUEST_BYTES: usize = 2 * 1024 * 1024;
// Immutable stage instructions, including the same non-authority guidance for
// every arrival. Provenance binds evidence; it never selects instructions.
pub const OBSERVER_PROMPT: &str = concat!(
    include_str!("../prompts/om-observer-v5.txt"),
    include_str!("../prompts/om-evidence-guidance-v1.txt")
);
pub const REFLECTOR_PROMPT: &str = concat!(
    include_str!("../prompts/om-reflector-v5.txt"),
    include_str!("../prompts/om-evidence-guidance-v1.txt")
);
// Frozen prior-version evidence only; never selected by the constructor.
pub const OBSERVER_HISTORICAL_PROMPT: &str = concat!(
    include_str!("../prompts/om-observer-v4.txt"),
    include_str!("../prompts/om-historical-v1.txt")
);
pub const REFLECTOR_HISTORICAL_PROMPT: &str = concat!(
    include_str!("../prompts/om-reflector-v4.txt"),
    include_str!("../prompts/om-historical-v1.txt")
);
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoricalAcceptance {
    AcceptanceUnknown,
}
#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CandidateProvenance {
    HistoricalSnapshot { acceptance: HistoricalAcceptance },
}
#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
pub enum ClassificationMode {
    NotConfigured,
    Required,
}
#[derive(Serialize)]
pub struct SourceInput {
    pub fields: SourceFields,
    pub scope: ScopeIdentity,
    pub source: SourceReference,
    pub classification: Classification,
}
#[derive(Serialize)]
pub struct MemoryView {
    pub scope: ScopeIdentity,
    pub id: String,
    pub record_kind: RecordKind,
    pub text: String,
    pub content_digest: String,
    pub source_time: EvidenceTime,
    pub event_time: EvidenceTime,
    pub importance: Importance,
    pub classification: Classification,
}
#[derive(Serialize)]
pub enum Evidence {
    Observer(Vec<SourceInput>),
    Reflector(Vec<MemoryView>),
}
#[derive(Serialize)]
pub struct CandidateInput {
    pub scope: ScopeIdentity,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provenance: Option<CandidateProvenance>,
    pub classification_mode: ClassificationMode,
    pub evidence: Evidence,
    pub orientation: Vec<MemoryView>,
    pub max_output_bytes: usize,
}
/// Protected selected views. Bindings are structural, not storage/freshness receipts.
#[derive(Serialize)]
pub struct OwnerPriorMemory {
    pub id: String,
    pub record_kind: RecordKind,
    pub text: String,
    pub source_time: EvidenceTime,
    pub event_time: EvidenceTime,
    pub importance: Importance,
    pub classification: Classification,
    pub birth_window: MemoryWindowId,
    pub created_revision: u64,
    pub append_ordinal: usize,
    pub payload_digest: String,
    pub integrity_digest: String,
}
#[derive(Serialize)]
pub struct OwnerOrientation {
    pub purpose: String,
    pub identity: CapturedOwnerMemoryIdentity,
    pub selected: Vec<OwnerPriorMemory>,
}
#[derive(Serialize)]
pub struct InstalledObserverInput {
    pub expected: MemoryOwnerBinding,
    pub scope: ScopeIdentity,
    pub provenance: Option<CandidateProvenance>,
    pub classification_mode: ClassificationMode,
    pub sources: Vec<SourceInput>,
    pub owner_orientation: OwnerOrientation,
    pub max_output_bytes: usize,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CandidateError {
    InvalidRequest,
    UnsupportedPolicy,
    ForeignScope,
    InvalidReference,
    DuplicateReference,
    UnresolvedSource,
    CannotFit,
}
impl CandidateError {
    pub fn code(self) -> &'static str {
        match self {
            Self::InvalidRequest => "INVALID_REQUEST",
            Self::UnsupportedPolicy => "UNSUPPORTED_POLICY",
            Self::ForeignScope => "FOREIGN_SCOPE",
            Self::InvalidReference => "INVALID_REFERENCE",
            Self::DuplicateReference => "DUPLICATE_REFERENCE",
            Self::UnresolvedSource => "UNRESOLVED_SOURCE",
            Self::CannotFit => "CANNOT_FIT",
        }
    }
}
type Result<T> = std::result::Result<T, CandidateError>;
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct StageCandidate {
    pub wire_version: u32,
    pub status: &'static str,
    pub completeness: &'static str,
    pub input_accounting: &'static str,
    pub token_fit: &'static str,
    pub stage: &'static str,
    pub prompt_version: &'static str,
    pub system_prompt: &'static str,
    pub body: String,
    pub request_bytes: usize,
    pub tools: Vec<Value>,
    pub recorder_request: Value,
    pub input_inventory: Vec<Value>,
    pub excluded: Vec<ExcludedPaths>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub owner_orientation_binding: Option<Value>,
}
// All protected input/output types intentionally omit Debug.
struct Writer {
    bytes: Vec<u8>,
    limit: usize,
}
impl Write for Writer {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        if b.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(io::Error::other("bound"));
        }
        self.bytes.extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
pub fn encode_bounded(value: &impl Serialize, limit: usize) -> Result<String> {
    let mut writer = Writer {
        bytes: Vec::new(),
        limit,
    };
    serde_json::to_writer(&mut writer, value).map_err(|_| CandidateError::CannotFit)?;
    String::from_utf8(writer.bytes).map_err(|_| CandidateError::InvalidRequest)
}
pub fn scope_wire(s: &ScopeIdentity) -> Value {
    json!({"hostNamespace":s.host_namespace,"persistenceDomain":s.persistence_domain,"agentId":s.agent_id,"nativeStoreId":s.native_store_id,"sessionKey":s.session_key,"sessionId":s.session_id,"lineageId":s.lineage_id,"nativeGeneration":s.native_generation,"pluginScopeEpoch":s.plugin_scope_epoch})
}
fn time_wire(t: &EvidenceTime) -> Value {
    match t {
        EvidenceTime::Unknown => json!({"kind":"unknown"}),
        EvidenceTime::UnixMillis(v) => json!({"kind":"unix_millis","value":v.to_string()}),
    }
}
pub(crate) fn kind(k: RecordKind) -> &'static str {
    match k {
        RecordKind::Observation => "observation",
        RecordKind::Reflection => "reflection",
    }
}
pub(crate) fn view_wire(v: &MemoryView) -> Value {
    json!({"id":v.id,"recordKind":kind(v.record_kind),"text":v.text,"contentDigest":v.content_digest,"sourceTime":time_wire(&v.source_time),"eventTime":time_wire(&v.event_time),"importance":match v.importance {Importance::Critical=>"critical",Importance::High=>"high",Importance::Medium=>"medium",Importance::Low=>"low"},"classification":{"kind":"not_configured"}})
}
pub(crate) fn inventory(role: &str, id: &str, scope: &ScopeIdentity, digest: &str) -> Value {
    json!({"role":role,"id":id,"scope":scope_wire(scope),"contentDigest":digest,"classification":{"kind":"not_configured"}})
}
pub(crate) fn bare(c: &Classification) -> Result<()> {
    if *c == Classification::NotConfigured {
        Ok(())
    } else {
        Err(CandidateError::UnsupportedPolicy)
    }
}
pub(crate) fn reference_error(e: RecordingError) -> CandidateError {
    match e {
        RecordingError::ForeignScope { .. } => CandidateError::ForeignScope,
        RecordingError::DuplicateReference { .. } => CandidateError::DuplicateReference,
        RecordingError::TooLarge => CandidateError::CannotFit,
        _ => CandidateError::InvalidReference,
    }
}
fn check_id<'a>(ids: &mut HashSet<&'a str>, id: &'a str) -> Result<()> {
    if !valid_id(id) {
        return Err(CandidateError::InvalidReference);
    }
    if !ids.insert(id) {
        return Err(CandidateError::DuplicateReference);
    }
    Ok(())
}
fn check_view<'a>(
    v: &'a MemoryView,
    scope: &ScopeIdentity,
    ids: &mut HashSet<&'a str>,
    bytes: &mut usize,
) -> Result<()> {
    if &v.scope != scope {
        return Err(CandidateError::ForeignScope);
    }
    bare(&v.classification)?;
    check_id(ids, &v.id)?;
    if !valid_id(&v.content_digest) || v.text.trim().is_empty() {
        return Err(CandidateError::InvalidReference);
    }
    *bytes = bytes
        .checked_add(v.text.len())
        .ok_or(CandidateError::CannotFit)?;
    if *bytes > 64 * 1024 {
        return Err(CandidateError::CannotFit);
    }
    Ok(())
}
pub(crate) fn owner_view_wire(v: &OwnerPriorMemory) -> Value {
    json!({"id":v.id,"recordKind":kind(v.record_kind),"text":v.text,"contentDigest":v.payload_digest,
        "sourceTime":time_wire(&v.source_time),"eventTime":time_wire(&v.event_time),
        "importance":match v.importance {Importance::Critical=>"critical",Importance::High=>"high",Importance::Medium=>"medium",Importance::Low=>"low"},
        "classification":{"kind":"not_configured"}})
}
fn hex_digest(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}
fn validate_owner_orientation(input: &InstalledObserverInput) -> Result<Value> {
    input
        .expected
        .owner
        .validate()
        .map_err(|_| CandidateError::InvalidRequest)?;
    let s = &input.scope;
    let expected_owner = MemoryOwnerIdentity {
        host_namespace: s.host_namespace.clone(),
        persistence_domain: s.persistence_domain.clone(),
        agent_id: s.agent_id.clone(),
        native_store_id: s.native_store_id.clone(),
        session_key: s.session_key.clone(),
        session_id: s.session_id.clone(),
        lineage_id: s.lineage_id.clone(),
        plugin_scope_epoch: s.plugin_scope_epoch.clone(),
    };
    if input.expected.owner != expected_owner
        || input.expected.owner != input.owner_orientation.identity.owner
        || input.expected.active_window != input.owner_orientation.identity.window
    {
        return Err(CandidateError::ForeignScope);
    }
    if s.native_generation.is_none() && input.provenance.is_none() {
        return Err(CandidateError::InvalidRequest);
    }
    validate_orientation(
        &input.expected,
        &input.owner_orientation,
        input.sources.iter().map(|s| s.source.entry_id.as_str()),
    )
}
fn validate_orientation<'a>(
    expected: &MemoryOwnerBinding,
    o: &'a OwnerOrientation,
    nonmemory_ids: impl IntoIterator<Item = &'a str>,
) -> Result<Value> {
    let i = &o.identity;
    expected
        .owner
        .validate()
        .map_err(|_| CandidateError::InvalidRequest)?;
    if expected.owner != i.owner || expected.active_window != i.window {
        return Err(CandidateError::ForeignScope);
    }
    if o.purpose != "bounded_orientation"
        || i.view_version > i.cut
        || i.cut > i64::MAX as u64
        || !hex_digest(&i.snapshot_digest)
    {
        return Err(CandidateError::InvalidRequest);
    }
    if o.selected.len() > 64 {
        return Err(CandidateError::CannotFit);
    }
    let mut ids = HashSet::new();
    for id in nonmemory_ids {
        check_id(&mut ids, id)?;
    }
    let mut bytes = 0usize;
    let mut coordinates = HashSet::new();
    for v in &o.selected {
        check_id(&mut ids, &v.id)?;
        bare(&v.classification)?;
        if v.created_revision == 0
            || v.created_revision > i.cut
            || v.birth_window > i.window
            || v.append_ordinal >= 64
            || !coordinates.insert((v.created_revision, v.append_ordinal))
            || v.text.trim().is_empty()
            || !hex_digest(&v.integrity_digest)
            || !v
                .payload_digest
                .strip_prefix("om-record-payload-v1-sha256:")
                .is_some_and(hex_digest)
        {
            return Err(CandidateError::InvalidReference);
        }
        bytes = bytes
            .checked_add(v.text.len())
            .ok_or(CandidateError::CannotFit)?;
        if bytes > 65536 {
            return Err(CandidateError::CannotFit);
        }
    }
    // These are captured commitments only. Full headers/ancestry and derivations
    // are intentionally absent, so neither integrity nor membership is recomputed.
    let owner = &i.owner;
    Ok(json!({"purpose":"bounded_orientation","identity":{
        "owner":{"hostNamespace":owner.host_namespace,"persistenceDomain":owner.persistence_domain,"agentId":owner.agent_id,"nativeStoreId":owner.native_store_id,"sessionKey":owner.session_key,"sessionId":owner.session_id,"lineageId":owner.lineage_id,"pluginScopeEpoch":owner.plugin_scope_epoch},
        "window":i.window.get().to_string(),"cut":i.cut.to_string(),"viewVersion":i.view_version.to_string(),"snapshotDigest":i.snapshot_digest},
        "selected":o.selected.iter().map(|v| json!({"role":"owner_orientation","citable":false,"id":v.id,"recordKind":kind(v.record_kind),"headerBinding":{
            "birthWindow":v.birth_window.get().to_string(),"createdRevision":v.created_revision.to_string(),"appendOrdinal":v.append_ordinal.to_string(),"payloadDigest":v.payload_digest,"integrityDigest":v.integrity_digest},"classification":{"kind":"not_configured"}})).collect::<Vec<_>>() }))
}
/// No store access or retained recorder. Byte fit is not model-token fit.
pub fn prepare_stage_candidate(input: CandidateInput) -> Result<StageCandidate> {
    construct_candidate(input, None)
}
pub fn prepare_installed_observer_candidate(
    input: InstalledObserverInput,
) -> Result<StageCandidate> {
    encode_bounded(&input, MAX_WIRE_BYTES)?;
    let binding = validate_owner_orientation(&input)?;
    construct_candidate(
        CandidateInput {
            scope: input.scope,
            provenance: input.provenance,
            classification_mode: input.classification_mode,
            evidence: Evidence::Observer(input.sources),
            orientation: Vec::new(),
            max_output_bytes: input.max_output_bytes,
        },
        Some((input.owner_orientation, binding)),
    )
}
fn construct_candidate(
    input: CandidateInput,
    owner: Option<(OwnerOrientation, Value)>,
) -> Result<StageCandidate> {
    encode_bounded(&input, MAX_WIRE_BYTES)?;
    scope_key(&input.scope).map_err(|_| CandidateError::InvalidRequest)?;
    if input.classification_mode != ClassificationMode::NotConfigured {
        return Err(CandidateError::UnsupportedPolicy);
    }
    if input.max_output_bytes == 0 || input.max_output_bytes > MAX_REQUEST_BYTES {
        return Err(CandidateError::InvalidRequest);
    }
    if input.orientation.len() > 64 {
        return Err(CandidateError::CannotFit);
    }
    let mut ids = HashSet::new();
    let mut memory_bytes = 0;
    let mut refs = Vec::new();
    // Validate before allocating any rendered text or metadata copies.
    let (stage, name, prompt) = match &input.evidence {
        Evidence::Observer(sources) => {
            if sources.is_empty() || sources.len() > 16 {
                return Err(CandidateError::InvalidRequest);
            }
            for s in sources {
                if s.scope != input.scope {
                    return Err(CandidateError::ForeignScope);
                }
                bare(&s.classification)?;
                if s.fields.source_id != s.source.entry_id {
                    return Err(CandidateError::InvalidReference);
                }
                check_id(&mut ids, &s.source.entry_id)?;
                refs.push(ReferenceInput::Source {
                    scope: &s.scope,
                    source: &s.source,
                });
            }
            (Stage::Observer, "observer", OBSERVER_PROMPT)
        }
        Evidence::Reflector(views) => {
            if views.len() > 64 {
                return Err(CandidateError::CannotFit);
            }
            for v in views {
                check_view(v, &input.scope, &mut ids, &mut memory_bytes)?;
                if v.record_kind != RecordKind::Observation {
                    return Err(CandidateError::InvalidReference);
                }
                refs.push(ReferenceInput::Memory {
                    scope: &v.scope,
                    id: &v.id,
                    kind: v.record_kind,
                });
            }
            (Stage::Reflector, "reflector", REFLECTOR_PROMPT)
        }
    };
    let prompt_version = match stage {
        Stage::Observer => "om-observer-v5",
        Stage::Reflector => "om-reflector-v5",
    };
    for v in &input.orientation {
        check_view(v, &input.scope, &mut ids, &mut memory_bytes)?;
    }
    // Reuse the recorder's bounded metadata validation; discard the empty local recorder.
    drop(DraftRecorder::new(&input.scope, stage, &refs).map_err(reference_error)?);
    let mut input_inventory = Vec::new();
    let mut references = Vec::new();
    let mut excluded = Vec::new();
    let orientation: Vec<_> = match &owner {
        Some((o, _)) => o.selected.iter().map(owner_view_wire).collect(),
        None => input.orientation.iter().map(view_wire).collect(),
    };
    let body = match input.evidence {
        Evidence::Observer(sources) => {
            let mut fields = Vec::new();
            let mut metadata = Vec::new();
            for s in sources {
                input_inventory.push(inventory(
                    "source",
                    &s.source.entry_id,
                    &s.scope,
                    &s.source.content_digest,
                ));
                metadata.push(json!({"sourceId":s.source.entry_id,"timestamp":time_wire(&s.source.timestamp),"classification":{"kind":"not_configured"}}));
                references.push(json!({"kind":"source","scope":scope_wire(&s.scope),"source":{"entryId":s.source.entry_id,"contentDigest":s.source.content_digest,"parentEntryId":s.source.parent_entry_id,"sequence":s.source.sequence.map(|n| n.to_string()),"timestamp":time_wire(&s.source.timestamp)}}));
                fields.push(s.fields);
            }
            let prepared =
                prepare_source_fields(&fields, MAX_REQUEST_BYTES).map_err(|e| match e {
                    JsonError::CannotFit => CandidateError::CannotFit,
                    _ => CandidateError::UnresolvedSource,
                })?;
            excluded = prepared.excluded;
            #[derive(Serialize)]
            #[serde(rename_all = "camelCase")]
            struct Body<'a> {
                format: &'static str,
                stage: &'static str,
                classification_mode: &'static str,
                #[serde(skip_serializing_if = "Option::is_none")]
                provenance: Option<CandidateProvenance>,
                source_fields: &'a RawValue,
                source_metadata: Vec<Value>,
                orientation: Vec<Value>,
            }
            // Embed only the envelope constructed immediately above. Never accept prepared caller bodies.
            let raw =
                RawValue::from_string(prepared.body).map_err(|_| CandidateError::InvalidRequest)?;
            encode_bounded(
                &Body {
                    format: "om-stage-input-v1",
                    stage: name,
                    classification_mode: "not_configured",
                    provenance: input.provenance,
                    source_fields: &raw,
                    source_metadata: metadata,
                    orientation,
                },
                input.max_output_bytes,
            )?
        }
        Evidence::Reflector(views) => {
            for v in &views {
                input_inventory.push(inventory("observation", &v.id, &v.scope, &v.content_digest));
                references.push(json!({"kind":"memory","scope":scope_wire(&v.scope),"id":v.id,"recordKind":"observation"}));
            }
            let mut body = json!({"format":"om-stage-input-v1","stage":name,"classificationMode":"not_configured","observations":views.iter().map(view_wire).collect::<Vec<_>>(),"orientation":orientation});
            if let Some(provenance) = input.provenance {
                body["provenance"] =
                    serde_json::to_value(provenance).map_err(|_| CandidateError::InvalidRequest)?;
            }
            encode_bounded(&body, input.max_output_bytes)?
        }
    };
    for v in &input.orientation {
        input_inventory.push(inventory("orientation", &v.id, &v.scope, &v.content_digest));
    }
    let tools = tools(stage);
    let request_bytes = request_size(prompt, &body, &tools, input.max_output_bytes)?;
    let candidate = StageCandidate {
        wire_version: if owner.is_some() { 2 } else { 1 },
        status: "candidate",
        completeness: "unassessed",
        input_accounting: "constructed_candidate_only",
        token_fit: "unassessed",
        stage: name,
        prompt_version,
        system_prompt: prompt,
        body,
        request_bytes,
        tools,
        recorder_request: json!({"wireVersion":1,"scope":scope_wire(&input.scope),"stage":name,"references":references}),
        input_inventory,
        excluded,
        owner_orientation_binding: owner.map(|(_, binding)| binding),
    };
    encode_bounded(&candidate, MAX_WIRE_BYTES)?;
    Ok(candidate)
}
pub(crate) fn request_size(prompt: &str, body: &str, tools: &[Value], max: usize) -> Result<usize> {
    let tool_json = encode_bounded(&tools, MAX_REQUEST_BYTES)?;
    let bytes = prompt
        .len()
        .checked_add(body.len())
        .and_then(|n| n.checked_add(tool_json.len()))
        .ok_or(CandidateError::CannotFit)?;
    if bytes > max {
        return Err(CandidateError::CannotFit);
    }
    Ok(bytes)
}
pub(crate) fn object(properties: Value, required: &[&str]) -> Value {
    json!({"type":"object","properties":properties,"required":required,"additionalProperties":false})
}
pub(crate) fn string(max: usize) -> Value {
    json!({"type":"string","minLength":1,"maxLength":max})
}
pub(crate) fn ids(min: usize) -> Value {
    json!({"type":"array","items":string(1024),"minItems":min,"maxItems":128,"uniqueItems":true})
}
/// Shared descriptor for the existing state-discriminated classification language.
pub(crate) fn classification_schema() -> Value {
    let basis = json!({"enum":["inherited","inferred","mixed"]});
    let nullable_basis = json!({"anyOf":[basis.clone(),{"type":"null"}]});
    let nullable_id = json!({"anyOf":[string(1024),{"type":"null"}]});
    let explanation = json!({"type":"string","maxLength":8192});
    json!({"oneOf":[
        object(json!({"state":{"const":"not_configured"}}), &["state"]),
        object(json!({"state":{"const":"classified"},"catalogId":string(1024),"labelIds":ids(1),"basis":basis,"explanation":{"anyOf":[explanation,{"type":"null"}]}}), &["state","catalogId","labelIds","basis","explanation"]),
        object(json!({"state":{"const":"uncertain"},"catalogId":nullable_id,"labelIds":ids(0),"basis":nullable_basis,"explanation":string(8192)}), &["state","catalogId","labelIds","basis","explanation"])
    ]})
}
/// Full existing proposal language, not a second classification validator.
fn tools(stage: Stage) -> Vec<Value> {
    let classification = classification_schema();
    let (validate, record, citation) = if stage == Stage::Observer {
        (
            "validate_source_entry_ids",
            "record_observations",
            "sourceEntryIds",
        )
    } else {
        (
            "validate_supporting_observation_ids",
            "record_reflections",
            "supportingObservationIds",
        )
    };
    let proposal = object(
        json!({"text":string(65536),"importance":{"enum":["critical","high","medium","low"]},"proposedClassification":classification,citation:ids(1)}),
        &["text", "importance", "proposedClassification", citation],
    );
    vec![
        json!({"name":validate,"description":"Read-only check of exact supplied reference IDs; not authorization or semantic support","inputSchema":object(json!({"ids":ids(0)}), &["ids"])}),
        json!({"name":record,"description":"Replace the complete staged proposal; not persistence or coverage","inputSchema":{"type":"object","allOf":[{"oneOf":[object(json!({"outcome":{"const":"complete"},"records":{"type":"array","items":proposal,"maxItems":64}}), &["outcome","records"]),object(json!({"outcome":{"enum":["incomplete","cannot_fit"]}}), &["outcome"])]}]}}),
    ]
}
