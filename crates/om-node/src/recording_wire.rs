//! Explicit development wire, not persisted record serde or admission authority.
use crate::admission_read::ScopeWire;
use om_core::{recording::*, records::*};
use serde::{Deserialize, Deserializer, Serialize};
use std::io::{self, Write};

pub(crate) type WireResult<T> = std::result::Result<T, &'static str>;
fn nullable<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Option<String>, D::Error> {
    Option::<String>::deserialize(d)
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Creation {
    wire_version: u32,
    scope: ScopeWire,
    stage: StageIn,
    references: Vec<ReferenceIn>,
}
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum StageIn {
    Observer,
    Reflector,
    #[serde(rename = "observation_maintenance")]
    ObservationMaintenance,
    #[serde(rename = "reflection_maintenance")]
    ReflectionMaintenance,
}
pub enum OwnedRecorder {
    Extraction(DraftRecorder),
    OwnerReflector(owner_reflector::OwnerReflectorRecorder),
    Maintenance(maintenance::MaintenanceDraftRecorder),
    OwnerMaintenance(owner_maintenance::OwnerMaintenanceRecorder),
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum TimeIn {
    Unknown {},
    UnixMillis { value: String },
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SourceIn {
    entry_id: String,
    content_digest: String,
    #[serde(deserialize_with = "nullable")]
    parent_entry_id: Option<String>,
    #[serde(deserialize_with = "nullable")]
    sequence: Option<String>,
    timestamp: TimeIn,
}
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum KindIn {
    Observation,
    Reflection,
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
enum ReferenceIn {
    Source {
        scope: ScopeWire,
        source: SourceIn,
    },
    Memory {
        scope: ScopeWire,
        id: String,
        #[serde(rename = "recordKind")]
        record_kind: KindIn,
    },
    #[serde(rename = "full_read")]
    FullRead {
        scope: ScopeWire,
        id: String,
        #[serde(rename = "recordKind")]
        record_kind: KindIn,
        state: crate::maintenance_recording_wire::StateIn,
    },
}
enum OwnedReference {
    Source(ScopeIdentity, SourceReference),
    Memory(ScopeIdentity, String, RecordKind),
}
fn unsigned(value: &str) -> WireResult<u64> {
    let n: u64 = value.parse().map_err(|_| "INVALID_REQUEST")?;
    if n.to_string() != value {
        return Err("INVALID_REQUEST");
    }
    Ok(n)
}
fn signed(value: &str) -> WireResult<i64> {
    let n: i64 = value.parse().map_err(|_| "INVALID_REQUEST")?;
    if n.to_string() != value {
        return Err("INVALID_REQUEST");
    }
    Ok(n)
}
impl TimeIn {
    pub(crate) fn into_core(self) -> WireResult<EvidenceTime> {
        Ok(match self {
            Self::Unknown {} => EvidenceTime::Unknown,
            Self::UnixMillis { value } => EvidenceTime::UnixMillis(signed(&value)?),
        })
    }
}
impl SourceIn {
    pub(crate) fn into_core(self) -> WireResult<SourceReference> {
        Ok(SourceReference {
            entry_id: self.entry_id,
            content_digest: self.content_digest,
            parent_entry_id: self.parent_entry_id,
            sequence: self.sequence.as_deref().map(unsigned).transpose()?,
            timestamp: self.timestamp.into_core()?,
        })
    }
}
pub(crate) fn create(input: &str) -> WireResult<OwnedRecorder> {
    let r: Creation = serde_json::from_str(input).map_err(|_| "INVALID_REQUEST")?;
    if r.wire_version != 1 {
        return Err("INCOMPATIBLE_WIRE");
    }
    if r.references.len() > MAX_REFERENCES {
        return Err("TOO_LARGE");
    }
    let scope: ScopeIdentity = r.scope.into();
    if matches!(
        r.stage,
        StageIn::ObservationMaintenance | StageIn::ReflectionMaintenance
    ) {
        let kind = if matches!(r.stage, StageIn::ObservationMaintenance) {
            RecordKind::Observation
        } else {
            RecordKind::Reflection
        };
        let reads = r
            .references
            .into_iter()
            .map(|reference| match reference {
                ReferenceIn::FullRead {
                    scope,
                    id,
                    record_kind,
                    state,
                } => Ok(crate::maintenance_recording_wire::OwnedRead {
                    scope: scope.into(),
                    id,
                    kind: match record_kind {
                        KindIn::Observation => RecordKind::Observation,
                        KindIn::Reflection => RecordKind::Reflection,
                    },
                    state: state.into_core(),
                }),
                _ => Err("INVALID_REQUEST"),
            })
            .collect::<WireResult<Vec<_>>>()?;
        return maintenance::MaintenanceDraftRecorder::new(
            &scope,
            kind,
            &reads.iter().map(|r| r.borrow()).collect::<Vec<_>>(),
        )
        .map(OwnedRecorder::Maintenance)
        .map_err(|e| error_code(e).0);
    }
    let references = r
        .references
        .into_iter()
        .map(|reference| {
            Ok(match reference {
                ReferenceIn::Source { scope, source: s } => {
                    OwnedReference::Source(scope.into(), s.into_core()?)
                }
                ReferenceIn::Memory {
                    scope,
                    id,
                    record_kind,
                } => OwnedReference::Memory(
                    scope.into(),
                    id,
                    match record_kind {
                        KindIn::Observation => RecordKind::Observation,
                        KindIn::Reflection => RecordKind::Reflection,
                    },
                ),
                ReferenceIn::FullRead { .. } => return Err("INVALID_REQUEST"),
            })
        })
        .collect::<WireResult<Vec<_>>>()?;
    let borrowed = references
        .iter()
        .map(|r| match r {
            OwnedReference::Source(scope, source) => ReferenceInput::Source { scope, source },
            OwnedReference::Memory(scope, id, kind) => ReferenceInput::Memory {
                scope,
                id,
                kind: *kind,
            },
        })
        .collect::<Vec<_>>();
    DraftRecorder::new(
        &scope,
        match r.stage {
            StageIn::Observer => Stage::Observer,
            StageIn::Reflector => Stage::Reflector,
            _ => unreachable!(),
        },
        &borrowed,
    )
    .map(OwnedRecorder::Extraction)
    .map_err(|e| error_code(e).0)
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Preflight {
    wire_version: u32,
    ids: Vec<String>,
}
pub(crate) fn preflight(recorder: &OwnedRecorder, input: &str) -> String {
    let r: Preflight = match serde_json::from_str(input) {
        Ok(r) => r,
        Err(_) => return error("INVALID_REQUEST", None),
    };
    if r.wire_version != 1 {
        return error("INCOMPATIBLE_WIRE", None);
    }
    let ids = r.ids.iter().map(String::as_str).collect::<Vec<_>>();
    match match recorder {
        OwnedRecorder::Extraction(r) => r.preflight(&ids),
        OwnedRecorder::OwnerReflector(r) => r.preflight(&ids),
        OwnedRecorder::Maintenance(r) => r.preflight(&ids),
        OwnedRecorder::OwnerMaintenance(r) => r.preflight(&ids),
    } {
        Ok(()) => "{\"wireVersion\":1,\"status\":\"ok\"}".into(),
        Err(e) => recording_error(e),
    }
}
fn error_code(e: RecordingError) -> (&'static str, Option<usize>) {
    match e {
        RecordingError::InvalidScope => ("INVALID_SCOPE", None),
        RecordingError::TooLarge => ("TOO_LARGE", None),
        RecordingError::InvalidJson => ("INVALID_JSON", None),
        RecordingError::ForeignScope { index } => ("FOREIGN_SCOPE", Some(index)),
        RecordingError::InvalidReference { index } => ("INVALID_REFERENCE", Some(index)),
        RecordingError::DuplicateReference { index } => ("DUPLICATE_REFERENCE", Some(index)),
        RecordingError::InvalidDraft { index } => ("INVALID_DRAFT", Some(index)),
        RecordingError::InvalidClassification { index } => ("INVALID_CLASSIFICATION", Some(index)),
        RecordingError::InvalidCitation { index } => ("INVALID_CITATION", Some(index)),
        RecordingError::UnknownCitation { index } => ("UNKNOWN_CITATION", Some(index)),
        RecordingError::WrongKind { index } => ("WRONG_KIND", Some(index)),
        RecordingError::DuplicateCitation { index } => ("DUPLICATE_CITATION", Some(index)),
    }
}
pub(crate) fn error(code: &'static str, index: Option<usize>) -> String {
    match index {
        Some(i) => {
            format!("{{\"wireVersion\":1,\"status\":\"error\",\"code\":\"{code}\",\"index\":{i}}}")
        }
        None => format!("{{\"wireVersion\":1,\"status\":\"error\",\"code\":\"{code}\"}}"),
    }
}
pub(crate) fn recording_error(e: RecordingError) -> String {
    let (code, index) = error_code(e);
    error(code, index)
}
pub(crate) fn submit(recorder: &mut OwnedRecorder, input: &str) -> String {
    let result = match recorder {
        OwnedRecorder::OwnerMaintenance(r) => {
            return crate::installed_maintenance_wire::submit(r, input)
        }
        OwnedRecorder::Extraction(r) => r.submit(input),
        OwnedRecorder::OwnerReflector(r) => r.submit(input),
        OwnedRecorder::Maintenance(r) => {
            return crate::maintenance_recording_wire::submit(r, input)
        }
    };
    match result {
        Ok(SubmissionStatus::Complete { count }) => {
            format!("{{\"wireVersion\":1,\"status\":\"complete\",\"count\":{count}}}")
        }
        Ok(SubmissionStatus::Incomplete) => "{\"wireVersion\":1,\"status\":\"incomplete\"}".into(),
        Ok(SubmissionStatus::CannotFit) => "{\"wireVersion\":1,\"status\":\"cannot_fit\"}".into(),
        Err(e) => recording_error(e),
    }
}
pub(crate) fn terminal(s: &str) -> WireResult<TerminalStatus> {
    match s {
        "clean" => Ok(TerminalStatus::Clean),
        "failure" => Ok(TerminalStatus::Failure),
        "cancelled" => Ok(TerminalStatus::Cancelled),
        "length" => Ok(TerminalStatus::Length),
        "nonterminal" => Ok(TerminalStatus::Nonterminal),
        _ => Err("INVALID_REQUEST"),
    }
}
pub(crate) fn terminal_name(s: TerminalStatus) -> &'static str {
    match s {
        TerminalStatus::Clean => "clean",
        TerminalStatus::Failure => "failure",
        TerminalStatus::Cancelled => "cancelled",
        TerminalStatus::Length => "length",
        TerminalStatus::Nonterminal => "nonterminal",
    }
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ScopeOut<'a> {
    host_namespace: &'a str,
    persistence_domain: &'a str,
    agent_id: &'a str,
    native_store_id: &'a str,
    session_key: &'a str,
    session_id: &'a str,
    lineage_id: &'a str,
    native_generation: Option<&'a str>,
    plugin_scope_epoch: &'a str,
}
pub(crate) fn scope_out(s: &ScopeIdentity) -> ScopeOut<'_> {
    ScopeOut {
        host_namespace: &s.host_namespace,
        persistence_domain: &s.persistence_domain,
        agent_id: &s.agent_id,
        native_store_id: &s.native_store_id,
        session_key: &s.session_key,
        session_id: &s.session_id,
        lineage_id: &s.lineage_id,
        native_generation: s.native_generation.as_deref(),
        plugin_scope_epoch: &s.plugin_scope_epoch,
    }
}
#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum TimeOut {
    Unknown {},
    UnixMillis { value: String },
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SourceOut<'a> {
    entry_id: &'a str,
    content_digest: &'a str,
    parent_entry_id: Option<&'a str>,
    sequence: Option<String>,
    timestamp: TimeOut,
}
pub(crate) fn source_out(s: &SourceReference) -> SourceOut<'_> {
    SourceOut {
        entry_id: &s.entry_id,
        content_digest: &s.content_digest,
        parent_entry_id: s.parent_entry_id.as_deref(),
        sequence: s.sequence.map(|v| v.to_string()),
        timestamp: match s.timestamp {
            EvidenceTime::Unknown => TimeOut::Unknown {},
            EvidenceTime::UnixMillis(v) => TimeOut::UnixMillis {
                value: v.to_string(),
            },
        },
    }
}
fn basis(b: &ClassificationBasis) -> &'static str {
    match b {
        ClassificationBasis::Inherited => "inherited",
        ClassificationBasis::Inferred => "inferred",
        ClassificationBasis::Mixed => "mixed",
    }
}
#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub(crate) enum ClassificationOut<'a> {
    NotConfigured {},
    #[serde(rename_all = "camelCase")]
    Classified {
        catalog_id: &'a str,
        label_ids: &'a [String],
        basis: &'static str,
        explanation: Option<&'a str>,
    },
    #[serde(rename_all = "camelCase")]
    Uncertain {
        catalog_id: Option<&'a str>,
        label_ids: &'a [String],
        basis: Option<&'static str>,
        explanation: &'a str,
    },
}
pub(crate) fn classification_out(c: &Classification) -> ClassificationOut<'_> {
    match c {
        Classification::NotConfigured => ClassificationOut::NotConfigured {},
        Classification::Classified {
            catalog_id,
            label_ids,
            basis: b,
            explanation,
        } => ClassificationOut::Classified {
            catalog_id,
            label_ids,
            basis: basis(b),
            explanation: explanation.as_deref(),
        },
        Classification::Uncertain {
            catalog_id,
            label_ids,
            basis: b,
            explanation,
        } => ClassificationOut::Uncertain {
            catalog_id: catalog_id.as_deref(),
            label_ids,
            basis: b.as_ref().map(basis),
            explanation,
        },
    }
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ObservationOut<'a> {
    scope: ScopeOut<'a>,
    id: &'a str,
    record_kind: &'static str,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct DraftOut<'a> {
    text: &'a str,
    importance: &'static str,
    proposed_classification: ClassificationOut<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    sources: Option<Vec<SourceOut<'a>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    observations: Option<Vec<ObservationOut<'a>>>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BatchOut<'a> {
    wire_version: u32,
    status: &'static str,
    scope: ScopeOut<'a>,
    stage: &'static str,
    records: Vec<DraftOut<'a>>,
}
// A capped writer bounds encoded wire expansion without cloning protected strings.
pub(crate) struct Encoded(pub(crate) Vec<u8>);
impl Write for Encoded {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_ENCODED_BYTES - self.0.len() {
            return Err(io::Error::other("bound"));
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
pub(crate) fn owner_binding_out(b: &owner_reflector::OwnerReflectorBinding) -> serde_json::Value {
    let o = b.owner();
    serde_json::json!({"version":1,"owner":{"owner":crate::installed_intake_wire::owner(&o.owner),
        "activeWindow":o.active_window.get().to_string()},"pageDigest":b.page_digest(),"observationIds":b.observation_ids()})
}
fn finish_owner(
    r: owner_reflector::OwnerReflectorRecorder,
    terminal: TerminalStatus,
) -> WireResult<String> {
    use owner_reflector::OwnerReflectorFinishOutcome as Outcome;
    let binding = owner_binding_out(r.binding());
    let mut result =
        serde_json::json!({"wireVersion":3,"stage":"installed_reflector","binding":binding});
    let outcome = r.finish(terminal);
    result["status"] = match &outcome {
        Outcome::Draft(_) => "draft",
        Outcome::NoSubmission => "no_submission",
        Outcome::Rejected => "rejected",
        Outcome::Incomplete => "incomplete",
        Outcome::CannotFit => "cannot_fit",
        Outcome::Withheld(_) => "withheld",
    }
    .into();
    match outcome {
        Outcome::Withheld(reason) => result["reason"] = terminal_name(reason).into(),
        Outcome::Draft(batch) => result["records"] = serde_json::Value::Array(batch.drafts().iter().map(|d| {
            let c = d.content();
            serde_json::json!({"text":c.text(),"importance":match c.importance() {
                Importance::Critical => "critical", Importance::High => "high", Importance::Medium => "medium", Importance::Low => "low" },
                "proposedClassification":classification_out(c.proposed_classification()),
                "observationIndices":d.observation_indices().iter().map(usize::to_string).collect::<Vec<_>>()})
        }).collect()),
        _ => {},
    }
    let mut output = Encoded(Vec::new());
    serde_json::to_writer(&mut output, &result).map_err(|_| "TOO_LARGE")?;
    String::from_utf8(output.0).map_err(|_| "NATIVE_FAILURE")
}
pub(crate) fn finish(recorder: OwnedRecorder, terminal: TerminalStatus) -> WireResult<String> {
    let recorder = match recorder {
        OwnedRecorder::OwnerMaintenance(r) => {
            return crate::installed_maintenance_wire::finish(r, terminal)
        }
        OwnedRecorder::Extraction(r) => r,
        OwnedRecorder::OwnerReflector(r) => return finish_owner(r, terminal),
        OwnedRecorder::Maintenance(r) => {
            return crate::maintenance_recording_wire::finish(r, terminal)
        }
    };
    let batch = match recorder.finish(terminal) {
        FinishOutcome::Draft(batch) => batch,
        FinishOutcome::Withheld(reason) => {
            return Ok(format!(
                "{{\"wireVersion\":1,\"status\":\"withheld\",\"reason\":\"{}\"}}",
                terminal_name(reason)
            ))
        }
        other => {
            return Ok(format!(
                "{{\"wireVersion\":1,\"status\":\"{}\"}}",
                match other {
                    FinishOutcome::NoSubmission => "no_submission",
                    FinishOutcome::Rejected => "rejected",
                    FinishOutcome::Incomplete => "incomplete",
                    FinishOutcome::CannotFit => "cannot_fit",
                    _ => unreachable!(),
                }
            ))
        }
    };
    let records = batch
        .drafts()
        .iter()
        .map(|draft| {
            let c = draft.content();
            let (sources, observations) = match draft {
                UnadmittedDraft::Observer { sources, .. } => {
                    (Some(sources.iter().map(source_out).collect()), None)
                }
                UnadmittedDraft::Reflector { observations, .. } => (
                    None,
                    Some(
                        observations
                            .iter()
                            .map(|o| ObservationOut {
                                scope: scope_out(o.scope()),
                                id: o.id(),
                                record_kind: "observation",
                            })
                            .collect(),
                    ),
                ),
            };
            DraftOut {
                text: c.text(),
                importance: match c.importance() {
                    Importance::Critical => "critical",
                    Importance::High => "high",
                    Importance::Medium => "medium",
                    Importance::Low => "low",
                },
                proposed_classification: classification_out(c.proposed_classification()),
                sources,
                observations,
            }
        })
        .collect();
    let result = BatchOut {
        wire_version: 1,
        status: "draft",
        scope: scope_out(batch.scope()),
        stage: match batch.stage() {
            Stage::Observer => "observer",
            Stage::Reflector => "reflector",
        },
        records,
    };
    let mut output = Encoded(Vec::new());
    serde_json::to_writer(&mut output, &result).map_err(|_| "TOO_LARGE")?;
    String::from_utf8(output.0).map_err(|_| "NATIVE_FAILURE")
}
