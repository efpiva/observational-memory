//! Pure captured-input rendering. No store, policy or host authority.
use crate::{
    admission_read::ScopeWire,
    membership_store_wire::{positioned, ProposalIn, SnapshotIn},
    runtime_store::{scope_value, HeaderIn},
    source_json::Bounded,
    stage_store_wire::{Decimal, RecordIn},
};
use om_core::{
    maintenance_candidate::{prepare_maintenance_candidate, MaintenanceCandidateOptions},
    memory_render::*,
    records::{RecordKind, ScopeIdentity},
    stage_candidate::{encode_bounded, ClassificationMode, MAX_WIRE_BYTES},
    store::BoundRecord,
};
use serde::Deserialize;
use serde_json::{json, Value};

pub(crate) const WIRE_BYTES: usize = 12 * 1024 * 1024;
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BodyIn {
    header: HeaderIn,
    record: RecordIn,
}
#[derive(Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    CompareOwnerMaintenance {
        #[serde(rename = "wireVersion")]
        wire_version: u32,
        snapshot: crate::owner_memory_wire::Snapshot,
        bodies: Bounded<crate::owner_memory_wire::Body, 4096>,
        proposal: crate::owner_memory_wire::Proposal,
        #[serde(rename = "supportBodies")]
        support_bodies: Bounded<crate::owner_memory_wire::Body, 128>,
        #[serde(rename = "targetTokens")]
        target_tokens: Decimal,
    },
    OwnerRender {
        #[serde(rename = "wireVersion")]
        wire_version: u32,
        snapshot: crate::owner_memory_wire::Snapshot,
        bodies: Bounded<crate::owner_memory_wire::Body, 4096>,
    },
    OwnerOrientation {
        #[serde(rename = "wireVersion")]
        wire_version: u32,
        snapshot: crate::owner_memory_wire::Snapshot,
        bodies: Bounded<crate::owner_memory_wire::Body, 4096>,
        #[serde(rename = "maxRecords")]
        max_records: usize,
        #[serde(rename = "maxTextBytes")]
        max_text_bytes: usize,
    },
    CompareProjectionCost {
        #[serde(rename = "wireVersion")]
        wire_version: u32,
        scope: ScopeWire,
        next: crate::projection_cost_wire::SelectionIn,
        baseline: crate::projection_cost_wire::BaselineIn,
        originals: Bounded<crate::projection_cost_wire::MessageIn, 128>,
    },
    MaintenanceCandidate {
        #[serde(rename = "wireVersion")]
        wire_version: u32,
        scope: ScopeWire,
        snapshot: SnapshotIn,
        bodies: Bounded<BodyIn, 4096>,
        #[serde(rename = "recordKind")]
        record_kind: CandidateKind,
        #[serde(rename = "classificationMode")]
        classification_mode: CandidateClassification,
        #[serde(rename = "pressureTokens")]
        pressure_tokens: Decimal,
        #[serde(rename = "targetTokens")]
        target_tokens: Decimal,
        #[serde(rename = "maxCandidates")]
        max_candidates: usize,
        #[serde(rename = "maxCandidateTextBytes")]
        max_candidate_text_bytes: usize,
        #[serde(rename = "maxOrientationRecords")]
        max_orientation_records: usize,
        #[serde(rename = "maxOrientationTextBytes")]
        max_orientation_text_bytes: usize,
        #[serde(rename = "maxOutputBytes")]
        max_output_bytes: usize,
    },
    Render {
        #[serde(rename = "wireVersion")]
        wire_version: u32,
        scope: ScopeWire,
        snapshot: SnapshotIn,
        bodies: Bounded<BodyIn, 4096>,
    },
    CompareMaintenance {
        #[serde(rename = "wireVersion")]
        wire_version: u32,
        scope: ScopeWire,
        snapshot: SnapshotIn,
        bodies: Bounded<BodyIn, 4096>,
        proposal: ProposalIn,
        #[serde(rename = "supportBodies")]
        support_bodies: Bounded<BodyIn, 128>,
        #[serde(rename = "targetTokens")]
        target_tokens: Decimal,
    },
    Orientation {
        #[serde(rename = "wireVersion")]
        wire_version: u32,
        scope: ScopeWire,
        snapshot: SnapshotIn,
        bodies: Bounded<BodyIn, 4096>,
        #[serde(rename = "maxRecords")]
        max_records: usize,
        #[serde(rename = "maxTextBytes")]
        max_text_bytes: usize,
    },
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum CandidateKind {
    Observation,
    Reflection,
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum CandidateClassification {
    NotConfigured,
    Required,
}
fn identity(i: &CapturedMemoryIdentity) -> Value {
    json!({"scope":scope_value(&i.scope),"processingStart":Decimal(i.processing_start),"cut":Decimal(i.cut),"viewVersion":Decimal(i.view_version),"snapshotDigest":i.snapshot_digest})
}
pub(crate) fn summary(s: &MemoryPressureSummary) -> Value {
    json!({"textSha256":s.text_sha256,"emittedBytes":s.emitted_bytes,"estimatedTokens":s.estimated_tokens,"selectedIds":s.selected_ids})
}
fn body(b: BodyIn) -> Result<BoundRecord, &'static str> {
    Ok(BoundRecord {
        header: b.header.core()?,
        record: b.record.core()?,
    })
}
pub(crate) fn code(e: MemoryRenderError) -> &'static str {
    match e {
        MemoryRenderError::InvalidInput | MemoryRenderError::InvalidOrientationLimits => {
            "INVALID_REQUEST"
        }
        MemoryRenderError::LimitExceeded => "CANNOT_FIT",
        MemoryRenderError::Encoding => "NATIVE_FAILURE",
    }
}
pub(crate) fn prepare(input: &str) -> Result<String, &'static str> {
    if input.len() > WIRE_BYTES {
        return Err("CANNOT_FIT");
    }
    let r: Request = serde_json::from_str(input).map_err(|_| "INVALID_REQUEST")?;
    let (version, scope, snapshot, bodies, limits, comparison, candidate) = match r {
        Request::CompareOwnerMaintenance {
            wire_version,
            snapshot,
            bodies,
            proposal,
            support_bodies,
            target_tokens,
        } => {
            return crate::owner_memory_wire::compare(
                wire_version,
                snapshot,
                bodies,
                proposal,
                support_bodies,
                target_tokens,
            )
        }
        Request::OwnerRender {
            wire_version,
            snapshot,
            bodies,
        } => return crate::owner_memory_wire::prepare(wire_version, snapshot, bodies, None),
        Request::OwnerOrientation {
            wire_version,
            snapshot,
            bodies,
            max_records,
            max_text_bytes,
        } => {
            return crate::owner_memory_wire::prepare(
                wire_version,
                snapshot,
                bodies,
                Some((max_records, max_text_bytes)),
            )
        }
        Request::CompareProjectionCost {
            wire_version,
            scope,
            next,
            baseline,
            originals,
        } => {
            return crate::projection_cost_wire::prepare(
                wire_version,
                scope,
                next,
                baseline,
                originals,
                input,
            );
        }
        Request::MaintenanceCandidate {
            wire_version,
            scope,
            snapshot,
            bodies,
            record_kind,
            classification_mode,
            pressure_tokens,
            target_tokens,
            max_candidates,
            max_candidate_text_bytes,
            max_orientation_records,
            max_orientation_text_bytes,
            max_output_bytes,
        } => (
            wire_version,
            scope,
            snapshot,
            bodies,
            None,
            None,
            Some(MaintenanceCandidateOptions {
                kind: match record_kind {
                    CandidateKind::Observation => RecordKind::Observation,
                    CandidateKind::Reflection => RecordKind::Reflection,
                },
                classification_mode: match classification_mode {
                    CandidateClassification::NotConfigured => ClassificationMode::NotConfigured,
                    CandidateClassification::Required => ClassificationMode::Required,
                },
                pressure_tokens: pressure_tokens.0,
                target_tokens: target_tokens.0,
                max_candidates,
                max_candidate_text_bytes,
                max_orientation_records,
                max_orientation_text_bytes,
                max_output_bytes,
            }),
        ),
        Request::Render {
            wire_version,
            scope,
            snapshot,
            bodies,
        } => (wire_version, scope, snapshot, bodies, None, None, None),
        Request::CompareMaintenance {
            wire_version,
            scope,
            snapshot,
            bodies,
            proposal,
            support_bodies,
            target_tokens,
        } => (
            wire_version,
            scope,
            snapshot,
            bodies,
            None,
            Some((proposal, support_bodies, target_tokens)),
            None,
        ),
        Request::Orientation {
            wire_version,
            scope,
            snapshot,
            bodies,
            max_records,
            max_text_bytes,
        } => (
            wire_version,
            scope,
            snapshot,
            bodies,
            Some((max_records, max_text_bytes)),
            None,
            None,
        ),
    };
    if version != 1 {
        return Err("INCOMPATIBLE_WIRE");
    }
    let scope: ScopeIdentity = scope.into();
    let captured = CapturedMemoryInput {
        snapshot: snapshot.core(&scope)?,
        bodies: bodies
            .0
            .into_iter()
            .map(body)
            .collect::<Result<_, &'static str>>()?,
    };
    if let Some(options) = candidate {
        let result = prepare_maintenance_candidate(&captured, options).map_err(|e| e.code())?;
        return encode_bounded(&result, MAX_WIRE_BYTES).map_err(|e| e.code());
    }
    let reply = if let Some((proposal, supports, target)) = comparison {
        let proposal = proposal.core(&scope)?;
        let supports = supports
            .0
            .into_iter()
            .map(body)
            .collect::<Result<Vec<_>, _>>()?;
        let r = compare_maintenance(&captured, &proposal, &supports, target.0).map_err(code)?;
        json!({"wireVersion":1,"status":"compared","result":{
            "identity":identity(&r.identity),"proposalDigest":r.proposal_digest,"targetTokens":Decimal(r.target_tokens),
            "rendererVersion":r.renderer_version,"estimatorVersion":r.estimator_version,
            "before":summary(&r.before),"hypotheticalAfter":summary(&r.after),
            "beforeExcess":r.before_excess,"afterExcess":r.after_excess,"noWorse":r.no_worse
        }})
    } else {
        match limits {
            None => {
                let r = render_current_memory(&captured).map_err(code)?;
                json!({"wireVersion":1,"status":"rendered","result":{"identity":identity(&r.identity),"rendererVersion":r.renderer_version,"estimatorVersion":r.estimator_version,"text":r.text,"textSha256":r.text_sha256,"emittedBytes":r.emitted_bytes,"estimatedTokens":r.estimated_tokens,"selectedIds":r.selected_ids}})
            }
            Some((records, bytes)) => {
                let r = select_memory_orientation(&captured, records, bytes).map_err(code)?;
                json!({"wireVersion":1,"status":"orientation","result":{"purpose":r.purpose,"identity":identity(&r.identity),"selected":r.selected.iter().map(positioned).collect::<Vec<_>>(),"selectedTextBytes":r.selected_text_bytes,"totalCounts":r.total_counts,"selectedCounts":r.selected_counts,"omittedCounts":r.omitted_counts}})
            }
        }
    };
    let reply = serde_json::to_string(&reply).map_err(|_| "NATIVE_FAILURE")?;
    if reply.len() > WIRE_BYTES {
        return Err("CANNOT_FIT");
    }
    Ok(reply)
}
