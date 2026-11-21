//! Explicit runtime wire adapters. No workflow, policy or retained handles.
use crate::{
    admission_read::ScopeWire,
    recording_wire::{classification_out, source_out, SourceIn, TimeIn},
    runtime_store::{scope_value, Target},
};
use om_core::{records::*, store::*};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{json, Value};
type Result<T> = std::result::Result<T, &'static str>;
fn nullable<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> std::result::Result<Option<T>, D::Error> {
    Option::<T>::deserialize(d)
}
#[derive(Clone, Copy)]
pub(crate) struct Decimal(pub u64);
impl<'de> Deserialize<'de> for Decimal {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        let n = s.parse::<u64>().map_err(serde::de::Error::custom)?;
        if n.to_string() != s {
            return Err(serde::de::Error::custom("decimal"));
        }
        Ok(Self(n))
    }
}
impl Serialize for Decimal {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.serialize_str(&self.0.to_string())
    }
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum ClassificationIn {
    NotConfigured {},
    #[serde(rename_all = "camelCase")]
    Classified {
        catalog_id: String,
        label_ids: Vec<String>,
        basis: Basis,
        #[serde(deserialize_with = "nullable")]
        explanation: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    Uncertain {
        #[serde(deserialize_with = "nullable")]
        catalog_id: Option<String>,
        label_ids: Vec<String>,
        #[serde(deserialize_with = "nullable")]
        basis: Option<Basis>,
        explanation: String,
    },
}
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Basis {
    Inherited,
    Inferred,
    Mixed,
}
impl From<Basis> for ClassificationBasis {
    fn from(b: Basis) -> Self {
        match b {
            Basis::Inherited => Self::Inherited,
            Basis::Inferred => Self::Inferred,
            Basis::Mixed => Self::Mixed,
        }
    }
}
impl From<ClassificationIn> for Classification {
    fn from(c: ClassificationIn) -> Self {
        match c {
            ClassificationIn::NotConfigured {} => Self::NotConfigured,
            ClassificationIn::Classified {
                catalog_id,
                label_ids,
                basis,
                explanation,
            } => Self::Classified {
                catalog_id,
                label_ids,
                basis: basis.into(),
                explanation,
            },
            ClassificationIn::Uncertain {
                catalog_id,
                label_ids,
                basis,
                explanation,
            } => Self::Uncertain {
                catalog_id,
                label_ids,
                basis: basis.map(Into::into),
                explanation,
            },
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum ImportanceIn {
    Critical,
    High,
    Medium,
    Low,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct MetadataIn {
    source_time: TimeIn,
    event_time: TimeIn,
    importance: ImportanceIn,
    proposed_classification: ClassificationIn,
    admitted_classification: ClassificationIn,
    #[serde(deserialize_with = "nullable")]
    policy_revision: Option<String>,
    #[serde(deserialize_with = "nullable")]
    explanation: Option<String>,
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum DerivationIn {
    Observation {
        sources: Vec<SourceIn>,
    },
    ConsolidatedObservation {
        #[serde(rename = "observationIds")]
        observation_ids: Vec<String>,
    },
    Reflection {
        #[serde(rename = "observationIds")]
        observation_ids: Vec<String>,
    },
    ConsolidatedReflection {
        #[serde(rename = "reflectionIds")]
        reflection_ids: Vec<String>,
    },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RecordIn {
    id: String,
    text: String,
    metadata: MetadataIn,
    derivation: DerivationIn,
}
impl RecordIn {
    pub(crate) fn core(self) -> Result<MemoryRecord> {
        let m = self.metadata;
        Ok(MemoryRecord {
            id: self.id,
            text: self.text,
            metadata: RecordMetadata {
                source_time: m.source_time.into_core()?,
                event_time: m.event_time.into_core()?,
                importance: match m.importance {
                    ImportanceIn::Critical => Importance::Critical,
                    ImportanceIn::High => Importance::High,
                    ImportanceIn::Medium => Importance::Medium,
                    ImportanceIn::Low => Importance::Low,
                },
                proposed_classification: m.proposed_classification.into(),
                admitted_classification: m.admitted_classification.into(),
                policy_revision: m.policy_revision,
                explanation: m.explanation,
            },
            derivation: match self.derivation {
                DerivationIn::Observation { sources } => Derivation::Observation {
                    sources: sources
                        .into_iter()
                        .map(SourceIn::into_core)
                        .collect::<Result<_>>()?,
                },
                DerivationIn::ConsolidatedObservation { observation_ids } => {
                    Derivation::ConsolidatedObservation { observation_ids }
                }
                DerivationIn::Reflection { observation_ids } => {
                    Derivation::Reflection { observation_ids }
                }
                DerivationIn::ConsolidatedReflection { reflection_ids } => {
                    Derivation::ConsolidatedReflection { reflection_ids }
                }
            },
        })
    }
}
fn time(t: &EvidenceTime) -> Value {
    match t {
        EvidenceTime::Unknown => json!({"kind":"unknown"}),
        EvidenceTime::UnixMillis(v) => json!({"kind":"unix_millis","value":v.to_string()}),
    }
}
pub(crate) fn record(r: &MemoryRecord) -> Value {
    let m = &r.metadata;
    let d = match &r.derivation {
        Derivation::Observation { sources } => {
            json!({"kind":"observation","sources":sources.iter().map(source_out).collect::<Vec<_>>()})
        }
        Derivation::ConsolidatedObservation { observation_ids } => {
            json!({"kind":"consolidated_observation","observationIds":observation_ids})
        }
        Derivation::Reflection { observation_ids } => {
            json!({"kind":"reflection","observationIds":observation_ids})
        }
        Derivation::ConsolidatedReflection { reflection_ids } => {
            json!({"kind":"consolidated_reflection","reflectionIds":reflection_ids})
        }
    };
    json!({"id":r.id,"text":r.text,"metadata":{"sourceTime":time(&m.source_time),"eventTime":time(&m.event_time),"importance":match m.importance{Importance::Critical=>"critical",Importance::High=>"high",Importance::Medium=>"medium",Importance::Low=>"low"},"proposedClassification":classification_out(&m.proposed_classification),"admittedClassification":classification_out(&m.admitted_classification),"policyRevision":m.policy_revision,"explanation":m.explanation},"derivation":d})
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PositionIn {
    segment: Decimal,
    item: Decimal,
    message: Decimal,
    fragment: Decimal,
}
impl From<PositionIn> for SourcePosition {
    fn from(p: PositionIn) -> Self {
        Self {
            segment: p.segment.0,
            item: p.item.0,
            message: p.message.0,
            fragment: p.fragment.0,
        }
    }
}
fn position(p: &SourcePosition) -> Value {
    json!({"segment":Decimal(p.segment),"item":Decimal(p.item),"message":Decimal(p.message),"fragment":Decimal(p.fragment)})
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BoundsIn {
    start: PositionIn,
    end: PositionIn,
}
impl From<BoundsIn> for SourceBounds {
    fn from(b: BoundsIn) -> Self {
        Self {
            start: b.start.into(),
            end: b.end.into(),
        }
    }
}
pub(crate) fn bounds(b: &SourceBounds) -> Value {
    json!({"start":position(&b.start),"end":position(&b.end)})
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum OriginIn {
    AcceptedDelivery {
        #[serde(rename = "advancementId")]
        advancement_id: String,
        #[serde(rename = "capturedRevision")]
        captured_revision: Decimal,
        #[serde(rename = "messageIndex")]
        message_index: Decimal,
        #[serde(rename = "messageDigest")]
        message_digest: String,
    },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BindingIn {
    source: SourceIn,
    origin: OriginIn,
}
impl BindingIn {
    pub(crate) fn core(self) -> Result<AcceptedSourceBinding> {
        Ok(AcceptedSourceBinding {
            source: self.source.into_core()?,
            origin: match self.origin {
                OriginIn::AcceptedDelivery {
                    advancement_id,
                    captured_revision,
                    message_index,
                    message_digest,
                } => AcceptedOrigin::AcceptedDelivery {
                    advancement_id,
                    captured_revision: captured_revision.0,
                    message_index: message_index.0,
                    message_digest,
                },
            },
        })
    }
}
pub(crate) fn binding(b: &AcceptedSourceBinding) -> Value {
    let AcceptedOrigin::AcceptedDelivery {
        advancement_id,
        captured_revision,
        message_index,
        message_digest,
    } = &b.origin;
    json!({"source":source_out(&b.source),"origin":{"kind":"accepted_delivery","advancementId":advancement_id,"capturedRevision":Decimal(*captured_revision),"messageIndex":Decimal(*message_index),"messageDigest":message_digest}})
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CoordinateIn {
    revision: Decimal,
    ordinal: Decimal,
}
impl CoordinateIn {
    fn core(self) -> Result<CreationCoordinate> {
        Ok(CreationCoordinate {
            revision: self.revision.0,
            ordinal: usize::try_from(self.ordinal.0).map_err(|_| "INVALID_REQUEST")?,
        })
    }
}
fn coordinate(c: &CreationCoordinate) -> Value {
    json!({"revision":Decimal(c.revision),"ordinal":c.ordinal.to_string()})
}
pub(crate) fn cursor(c: &StageCursor) -> Value {
    match c {
        StageCursor::Observer { captured_revision } => {
            json!({"stage":"observer","capturedRevision":Decimal(*captured_revision)})
        }
        StageCursor::Reflector { after } => {
            json!({"stage":"reflector","after":after.as_ref().map(coordinate)})
        }
    }
}
pub(crate) fn result(r: &StageCommitResult) -> Value {
    json!({"stageRevision":Decimal(r.stage_revision),"scopeRevision":Decimal(r.scope_revision),"cursor":cursor(&r.cursor),"recordIds":r.record_ids})
}
#[derive(Deserialize)]
#[serde(tag = "stage", rename_all = "snake_case", deny_unknown_fields)]
enum CursorIn {
    Observer {
        #[serde(rename = "capturedRevision")]
        captured_revision: Decimal,
    },
    Reflector {
        #[serde(deserialize_with = "nullable")]
        after: Option<CoordinateIn>,
    },
}
impl CursorIn {
    fn core(self) -> Result<StageCursor> {
        Ok(match self {
            Self::Observer { captured_revision } => StageCursor::Observer {
                captured_revision: captured_revision.0,
            },
            Self::Reflector { after } => StageCursor::Reflector {
                after: after.map(CoordinateIn::core).transpose()?,
            },
        })
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ResultIn {
    stage_revision: Decimal,
    scope_revision: Decimal,
    cursor: CursorIn,
    record_ids: crate::source_json::Bounded<String, 64>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ProgressIn {
    stage: Stage,
    processing_start: Decimal,
    revision: Decimal,
    cursor: CursorIn,
    #[serde(deserialize_with = "nullable")]
    last_batch_id: Option<String>,
    #[serde(deserialize_with = "nullable")]
    last_batch_digest: Option<String>,
    #[serde(deserialize_with = "nullable")]
    last_result: Option<ResultIn>,
}
impl ProgressIn {
    pub(crate) fn core(self) -> Result<StageProgress> {
        Ok(StageProgress {
            stage: self.stage,
            processing_start: self.processing_start.0,
            revision: self.revision.0,
            cursor: self.cursor.core()?,
            last_batch_id: self.last_batch_id,
            last_batch_digest: self.last_batch_digest,
            last_result: self
                .last_result
                .map(|r| {
                    Ok(StageCommitResult {
                        stage_revision: r.stage_revision.0,
                        scope_revision: r.scope_revision.0,
                        cursor: r.cursor.core()?,
                        record_ids: r.record_ids.0,
                    })
                })
                .transpose()?,
        })
    }
}
pub(crate) fn progress(p: &StageProgress) -> Value {
    json!({"stage":p.stage,"processingStart":Decimal(p.processing_start),"revision":Decimal(p.revision),"cursor":cursor(&p.cursor),"lastBatchId":p.last_batch_id,"lastBatchDigest":p.last_batch_digest,"lastResult":p.last_result.as_ref().map(result)})
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct MessageIn {
    raw_json: String,
    binding: BindingIn,
    position: PositionIn,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ObserverIn {
    scope: ScopeWire,
    processing_start: Decimal,
    expected_stage_revision: Decimal,
    after_revision: Decimal,
    captured_revision: Decimal,
    target: Target,
    messages: Vec<MessageIn>,
    max_bytes: u32,
}
impl ObserverIn {
    pub(crate) fn core(self) -> Result<ObserverInput> {
        Ok(ObserverInput {
            scope: self.scope.into(),
            processing_start: self.processing_start.0,
            expected_stage_revision: self.expected_stage_revision.0,
            after_revision: self.after_revision.0,
            captured_revision: self.captured_revision.0,
            target: self.target.core()?,
            messages: self
                .messages
                .into_iter()
                .map(|m| {
                    Ok(AcceptedMessage {
                        raw_json: m.raw_json,
                        binding: m.binding.core()?,
                        position: m.position.into(),
                    })
                })
                .collect::<Result<_>>()?,
            max_bytes: self.max_bytes as usize,
        })
    }
}
pub(crate) fn observer(i: &ObserverInput) -> Value {
    let t = crate::admission_read::recorded(om_core::admission::RecordedAdmissionTarget {
        target: i.target.clone(),
        recorded_revision: i.captured_revision,
    });
    json!({"scope":scope_value(&i.scope),"processingStart":Decimal(i.processing_start),"expectedStageRevision":Decimal(i.expected_stage_revision),"afterRevision":Decimal(i.after_revision),"capturedRevision":Decimal(i.captured_revision),"target":t["target"],"messages":i.messages.iter().map(|m|json!({"rawJson":m.raw_json,"binding":binding(&m.binding),"position":position(&m.position)})).collect::<Vec<_>>(),"maxBytes":i.max_bytes})
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ObservationIn {
    coordinate: CoordinateIn,
    record: RecordIn,
    content_digest: String,
    bounds: BoundsIn,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ReflectorIn {
    scope: ScopeWire,
    processing_start: Decimal,
    expected_stage_revision: Decimal,
    #[serde(deserialize_with = "nullable")]
    after: Option<CoordinateIn>,
    upper_revision: Decimal,
    limit: u32,
    max_bytes: u32,
    observations: Vec<ObservationIn>,
}
impl ReflectorIn {
    pub(crate) fn core(self) -> Result<ReflectorInput> {
        Ok(ReflectorInput {
            scope: self.scope.into(),
            processing_start: self.processing_start.0,
            expected_stage_revision: self.expected_stage_revision.0,
            after: self.after.map(CoordinateIn::core).transpose()?,
            upper_revision: self.upper_revision.0,
            limit: self.limit as usize,
            max_bytes: self.max_bytes as usize,
            observations: self
                .observations
                .into_iter()
                .map(|o| {
                    Ok(ReflectionInputRecord {
                        coordinate: o.coordinate.core()?,
                        record: o.record.core()?,
                        content_digest: o.content_digest,
                        bounds: o.bounds.into(),
                    })
                })
                .collect::<Result<_>>()?,
        })
    }
}
fn positioned_record(o: &ReflectionInputRecord) -> Value {
    json!({"coordinate":coordinate(&o.coordinate),"record":record(&o.record),"contentDigest":o.content_digest,"bounds":bounds(&o.bounds)})
}
pub(crate) fn window_memory(i: &WindowMemory) -> Value {
    json!({"processingStart":Decimal(i.processing_start),"revision":Decimal(i.revision),"records":i.records.iter().map(positioned_record).collect::<Vec<_>>()})
}
pub(crate) fn reflector(i: &ReflectorInput) -> Value {
    json!({"scope":scope_value(&i.scope),"processingStart":Decimal(i.processing_start),"expectedStageRevision":Decimal(i.expected_stage_revision),"after":i.after.as_ref().map(coordinate),"upperRevision":Decimal(i.upper_revision),"limit":i.limit,"maxBytes":i.max_bytes,"observations":i.observations.iter().map(positioned_record).collect::<Vec<_>>()})
}
