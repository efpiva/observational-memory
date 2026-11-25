//! Strict development wire. All parsing/construction runs in the shared pure-JSON task.
use crate::{
    admission_read::ScopeWire,
    recording_wire::{SourceIn, TimeIn},
    source_json::{Bounded, PrepareSource},
};
use om_core::{records::*, stage_candidate::*};
use serde::{Deserialize, Deserializer};
fn nullable<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<Option<T>, D::Error> {
    Option::<T>::deserialize(d)
}
// An absent field defaults to None; an explicit null must deserialize as the
// exact provenance enum and therefore refuses, unlike ordinary Option parsing.
fn provenance<'de, D: Deserializer<'de>>(d: D) -> Result<Option<CandidateProvenance>, D::Error> {
    CandidateProvenance::deserialize(d).map(Some)
}
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Kind {
    Observation,
    Reflection,
}
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Weight {
    Critical,
    High,
    Medium,
    Low,
}
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Basis {
    Inherited,
    Inferred,
    Mixed,
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Policy {
    NotConfigured {},
    #[serde(rename_all = "camelCase")]
    Classified {
        catalog_id: String,
        label_ids: Bounded<String, 128>,
        basis: Basis,
        #[serde(deserialize_with = "nullable")]
        explanation: Option<String>,
    },
    #[serde(rename_all = "camelCase")]
    Uncertain {
        #[serde(deserialize_with = "nullable")]
        catalog_id: Option<String>,
        label_ids: Bounded<String, 128>,
        #[serde(deserialize_with = "nullable")]
        basis: Option<Basis>,
        explanation: String,
    },
}
impl Basis {
    fn core(self) -> ClassificationBasis {
        match self {
            Self::Inherited => ClassificationBasis::Inherited,
            Self::Inferred => ClassificationBasis::Inferred,
            Self::Mixed => ClassificationBasis::Mixed,
        }
    }
}
impl Policy {
    fn core(self) -> Classification {
        match self {
            Self::NotConfigured {} => Classification::NotConfigured,
            Self::Classified {
                catalog_id,
                label_ids,
                basis,
                explanation,
            } => Classification::Classified {
                catalog_id,
                label_ids: label_ids.0,
                basis: basis.core(),
                explanation,
            },
            Self::Uncertain {
                catalog_id,
                label_ids,
                basis,
                explanation,
            } => Classification::Uncertain {
                catalog_id,
                label_ids: label_ids.0,
                basis: basis.map(Basis::core),
                explanation,
            },
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct View {
    scope: ScopeWire,
    id: String,
    record_kind: Kind,
    text: String,
    content_digest: String,
    source_time: TimeIn,
    event_time: TimeIn,
    importance: Weight,
    classification: Policy,
}
impl View {
    fn core(self) -> Result<MemoryView, &'static str> {
        Ok(MemoryView {
            scope: self.scope.into(),
            id: self.id,
            record_kind: match self.record_kind {
                Kind::Observation => RecordKind::Observation,
                Kind::Reflection => RecordKind::Reflection,
            },
            text: self.text,
            content_digest: self.content_digest,
            source_time: self.source_time.into_core()?,
            event_time: self.event_time.into_core()?,
            importance: match self.importance {
                Weight::Critical => Importance::Critical,
                Weight::High => Importance::High,
                Weight::Medium => Importance::Medium,
                Weight::Low => Importance::Low,
            },
            classification: self.classification.core(),
        })
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Source {
    fields: PrepareSource,
    scope: ScopeWire,
    source: SourceIn,
    classification: Policy,
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    NotConfigured,
    Required,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct OwnerIdentity {
    owner: crate::installed_intake_wire::OwnerIn,
    window: crate::stage_store_wire::Decimal,
    cut: crate::stage_store_wire::Decimal,
    view_version: crate::stage_store_wire::Decimal,
    snapshot_digest: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct HeaderBinding {
    birth_window: crate::stage_store_wire::Decimal,
    created_revision: crate::stage_store_wire::Decimal,
    append_ordinal: crate::stage_store_wire::Decimal,
    payload_digest: String,
    integrity_digest: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct OwnerView {
    id: String,
    record_kind: Kind,
    text: String,
    source_time: TimeIn,
    event_time: TimeIn,
    importance: Weight,
    classification: Policy,
    header_binding: HeaderBinding,
}
impl OwnerView {
    fn core(self) -> Result<OwnerPriorMemory, &'static str> {
        Ok(OwnerPriorMemory {
            id: self.id,
            record_kind: match self.record_kind {
                Kind::Observation => RecordKind::Observation,
                Kind::Reflection => RecordKind::Reflection,
            },
            text: self.text,
            source_time: self.source_time.into_core()?,
            event_time: self.event_time.into_core()?,
            importance: match self.importance {
                Weight::Critical => Importance::Critical,
                Weight::High => Importance::High,
                Weight::Medium => Importance::Medium,
                Weight::Low => Importance::Low,
            },
            classification: self.classification.core(),
            birth_window: MemoryWindowId::try_from(self.header_binding.birth_window.0)
                .map_err(|_| "INVALID_REQUEST")?,
            created_revision: self.header_binding.created_revision.0,
            append_ordinal: usize::try_from(self.header_binding.append_ordinal.0)
                .map_err(|_| "INVALID_REQUEST")?,
            payload_digest: self.header_binding.payload_digest,
            integrity_digest: self.header_binding.integrity_digest,
        })
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Orientation {
    purpose: String,
    identity: OwnerIdentity,
    selected: Bounded<OwnerView, 64>,
}
impl Orientation {
    fn core(self) -> Result<OwnerOrientation, &'static str> {
        let i = self.identity;
        Ok(OwnerOrientation {
            purpose: self.purpose,
            identity: om_core::memory_render::CapturedOwnerMemoryIdentity {
                owner: i.owner.core(),
                window: MemoryWindowId::try_from(i.window.0).map_err(|_| "INVALID_REQUEST")?,
                cut: i.cut.0,
                view_version: i.view_version.0,
                snapshot_digest: i.snapshot_digest,
            },
            selected: self
                .selected
                .0
                .into_iter()
                .map(OwnerView::core)
                .collect::<Result<_, _>>()?,
        })
    }
}
#[derive(Deserialize)]
#[serde(tag = "stage", rename_all_fields = "camelCase", deny_unknown_fields)]
enum OwnerRequest {
    #[serde(rename = "installed_reflector")]
    Reflector {
        wire_version: u32,
        expected: crate::installed_intake_wire::BindingIn,
        page: crate::installed_stage_wire::Page,
        bodies: Bounded<OwnerBody, 64>,
        owner_orientation: Orientation,
        classification_mode: Mode,
        max_output_bytes: usize,
    },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct OwnerBody {
    header: crate::installed_stage_wire::Header,
    record: crate::stage_store_wire::RecordIn,
}
pub(crate) fn prepare_owner(
    input: &str,
) -> Result<
    (
        String,
        om_core::recording::owner_reflector::OwnerReflectorRecorder,
    ),
    &'static str,
> {
    if input.len() > MAX_WIRE_BYTES {
        return Err("CANNOT_FIT");
    }
    let OwnerRequest::Reflector {
        wire_version,
        expected,
        page,
        bodies,
        owner_orientation,
        classification_mode,
        max_output_bytes,
    } = serde_json::from_str(input).map_err(|_| "INVALID_REQUEST")?;
    if wire_version != 3 {
        return Err("INCOMPATIBLE_WIRE");
    }
    let expected = expected.core()?;
    let page = page.core_owner(&expected.owner)?;
    let mut prepared = prepare_installed_reflector_candidate(InstalledReflectorInput {
        expected,
        page,
        bodies: bodies
            .0
            .into_iter()
            .map(|b| {
                Ok(om_core::store::BoundOwnerRecord {
                    header: b.header.core()?,
                    record: b.record.core()?,
                })
            })
            .collect::<Result<_, &'static str>>()?,
        owner_orientation: owner_orientation.core()?,
        classification_mode: match classification_mode {
            Mode::NotConfigured => ClassificationMode::NotConfigured,
            Mode::Required => ClassificationMode::Required,
        },
        max_output_bytes,
    })
    .map_err(CandidateError::code)?;
    prepared.candidate.stage = "installed_reflector";
    prepared.candidate.recorder_request = serde_json::json!({"profile":"installed_owner_reflector_v1",
        "binding":crate::recording_wire::owner_binding_out(prepared.recorder.binding())});
    Ok((
        encode_bounded(&prepared.candidate, MAX_WIRE_BYTES).map_err(CandidateError::code)?,
        prepared.recorder,
    ))
}
#[derive(Deserialize)]
#[serde(tag = "stage", rename_all = "lowercase", deny_unknown_fields)]
enum Request {
    #[serde(rename = "installed_observer", rename_all = "camelCase")]
    InstalledObserver {
        wire_version: u32,
        expected: crate::installed_intake_wire::BindingIn,
        scope: ScopeWire,
        classification_mode: Mode,
        #[serde(default, deserialize_with = "provenance")]
        provenance: Option<CandidateProvenance>,
        owner_orientation: Orientation,
        max_output_bytes: usize,
        sources: Bounded<Source, 16>,
    },
    #[serde(rename_all = "camelCase")]
    Observer {
        wire_version: u32,
        scope: ScopeWire,
        classification_mode: Mode,
        #[serde(default, deserialize_with = "provenance")]
        provenance: Option<CandidateProvenance>,
        orientation: Bounded<View, 64>,
        max_output_bytes: usize,
        sources: Bounded<Source, 16>,
    },
    #[serde(rename_all = "camelCase")]
    Reflector {
        wire_version: u32,
        scope: ScopeWire,
        classification_mode: Mode,
        #[serde(default, deserialize_with = "provenance")]
        provenance: Option<CandidateProvenance>,
        orientation: Bounded<View, 64>,
        max_output_bytes: usize,
        observations: Bounded<View, 64>,
    },
}
pub(crate) fn prepare(input: &str) -> Result<String, &'static str> {
    if input.len() > MAX_WIRE_BYTES {
        return Err("CANNOT_FIT");
    }
    let r: Request = serde_json::from_str(input).map_err(|_| "INVALID_REQUEST")?;
    let (version, scope, mode, provenance, orientation, max_output_bytes, evidence) = match r {
        Request::InstalledObserver {
            wire_version,
            expected,
            scope,
            classification_mode,
            provenance,
            owner_orientation: o,
            max_output_bytes,
            sources,
        } => {
            if wire_version != 2 {
                return Err("INCOMPATIBLE_WIRE");
            }
            let candidate = prepare_installed_observer_candidate(InstalledObserverInput {
                expected: expected.core()?,
                scope: scope.into(),
                provenance,
                classification_mode: match classification_mode {
                    Mode::NotConfigured => ClassificationMode::NotConfigured,
                    Mode::Required => ClassificationMode::Required,
                },
                owner_orientation: o.core()?,
                sources: sources
                    .0
                    .into_iter()
                    .map(|s| {
                        Ok(SourceInput {
                            fields: s.fields.into_core(),
                            scope: s.scope.into(),
                            source: s.source.into_core()?,
                            classification: s.classification.core(),
                        })
                    })
                    .collect::<Result<_, &'static str>>()?,
                max_output_bytes,
            })
            .map_err(CandidateError::code)?;
            return encode_bounded(&candidate, MAX_WIRE_BYTES).map_err(CandidateError::code);
        }
        Request::Observer {
            wire_version,
            scope,
            classification_mode,
            provenance,
            orientation,
            max_output_bytes,
            sources,
        } => {
            let sources = sources
                .0
                .into_iter()
                .map(|s| {
                    Ok(SourceInput {
                        fields: s.fields.into_core(),
                        scope: s.scope.into(),
                        source: s.source.into_core()?,
                        classification: s.classification.core(),
                    })
                })
                .collect::<Result<Vec<_>, &'static str>>()?;
            (
                wire_version,
                scope,
                classification_mode,
                provenance,
                orientation,
                max_output_bytes,
                Evidence::Observer(sources),
            )
        }
        Request::Reflector {
            wire_version,
            scope,
            classification_mode,
            provenance,
            orientation,
            max_output_bytes,
            observations,
        } => (
            wire_version,
            scope,
            classification_mode,
            provenance,
            orientation,
            max_output_bytes,
            Evidence::Reflector(
                observations
                    .0
                    .into_iter()
                    .map(View::core)
                    .collect::<Result<_, _>>()?,
            ),
        ),
    };
    if version != 1 {
        return Err("INCOMPATIBLE_WIRE");
    }
    let candidate = prepare_stage_candidate(CandidateInput {
        scope: scope.into(),
        provenance,
        classification_mode: match mode {
            Mode::NotConfigured => ClassificationMode::NotConfigured,
            Mode::Required => ClassificationMode::Required,
        },
        evidence,
        orientation: orientation
            .0
            .into_iter()
            .map(View::core)
            .collect::<Result<_, _>>()?,
        max_output_bytes,
    })
    .map_err(CandidateError::code)?;
    encode_bounded(&candidate, MAX_WIRE_BYTES).map_err(CandidateError::code)
}
