//! Installed-owner maintenance over one complete mixed-origin captured cut.
use super::*;
use crate::{
    memory_render::{
        render_owner_current_memory, select_owner_memory_orientation, CapturedOwnerMemoryInput,
    },
    recording::owner_maintenance::OwnerMaintenanceRecorder,
    stage_candidate::{owner_body_view, owner_view_wire, request_size},
    store::{OwnerSourceBounds, OwnerSourcePosition, OwnerSourceSegment},
};

pub struct InstalledMaintenanceCandidate {
    pub candidate: StageCandidate,
    pub recorder: OwnerMaintenanceRecorder,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct OwnerCandidateRecord<'a> {
    id: &'a str,
    record_kind: &'static str,
    content_digest: &'a str,
    integrity_digest: &'a str,
    position_digest: &'a str,
    state: &'static str,
    source_bounds: Value,
    record: &'a MemoryRecord,
}
fn owner_position_wire(p: OwnerSourcePosition) -> Value {
    json!({"window":p.window.get().to_string(),"segment":match p.segment { OwnerSourceSegment::History => "history", OwnerSourceSegment::Accepted => "accepted" },"item":p.item.to_string(),"message":p.message.to_string(),"fragment":p.fragment.map(|f| f.to_string())})
}
fn owner_bounds_wire(b: &OwnerSourceBounds) -> Value {
    json!({"start":owner_position_wire(b.start),"end":owner_position_wire(b.end)})
}
/// Pure construction, not pressure, issuance, delivered-input accounting or policy.
/// The owned recorder is fixed to this input even if returned descriptors are edited.
pub fn prepare_installed_maintenance_candidate(
    input: &CapturedOwnerMemoryInput,
    o: MaintenanceCandidateOptions,
) -> Result<InstalledMaintenanceCandidate> {
    validate_options(o)?;
    let rendered = render_owner_current_memory(input).map_err(render_error)?;
    // Validate classifications across the entire pool, including omitted/opposite kind.
    for b in &input.bodies {
        bare(&b.record.metadata.proposed_classification)?;
        bare(&b.record.metadata.admitted_classification)?;
    }
    let bodies: BTreeMap<_, _> = input
        .bodies
        .iter()
        .map(|b| (b.header.id.as_str(), b))
        .collect();
    let eligible = input
        .snapshot
        .active
        .iter()
        .filter(|p| p.header.kind == o.kind);
    let eligible_count = eligible.clone().count();
    let (selected, text_bytes) = select_candidates(
        eligible.map(|p| {
            (
                p.header.id.as_str(),
                bodies[p.header.id.as_str()].record.text.len(),
            )
        }),
        o,
    );
    let orientation = select_owner_memory_orientation(
        input,
        o.max_orientation_records,
        o.max_orientation_text_bytes.min(65536 - text_bytes),
    )
    .map_err(render_error)?;
    // Same whole-record selector and no refill after overlap removal as legacy.
    let orientation: Vec<_> = orientation
        .selected
        .iter()
        .filter(|p| !selected.contains(p.header.id.as_str()))
        .collect();
    let positions: BTreeMap<_, _> = input
        .snapshot
        .active
        .iter()
        .map(|p| (p.header.id.as_str(), p))
        .collect();
    let ordered: Vec<_> = rendered
        .selected_ids
        .iter()
        .filter(|id| selected.contains(id.as_str()))
        .map(|id| positions[id.as_str()])
        .collect();
    let recorder = OwnerMaintenanceRecorder::new(
        rendered.identity.clone(),
        o.kind,
        &input.snapshot.active,
        &ordered
            .iter()
            .map(|p| p.header.id.as_str())
            .collect::<Vec<_>>(),
    )
    .map_err(reference_error)?;
    let (stage, prompt_version, prompt) = maintenance_profile(o.kind);
    let mut input_inventory = Vec::new();
    let mut inventory = |p: &crate::store::PositionedOwnerRecord, role: &str, citable: bool| {
        input_inventory.push(json!({"role":role,"citable":citable,"id":p.header.id,"recordKind":kind(p.header.kind),"contentDigest":p.header.payload_digest,"integrityDigest":p.header.integrity_digest,"positionDigest":p.position_digest,"classification":{"kind":"not_configured"}}));
    };
    let records = ordered
        .iter()
        .map(|p| {
            let h = &p.header;
            inventory(p, kind(o.kind), true);
            OwnerCandidateRecord {
                id: &h.id,
                record_kind: kind(h.kind),
                content_digest: &h.payload_digest,
                integrity_digest: &h.integrity_digest,
                position_digest: &p.position_digest,
                state: "active",
                source_bounds: owner_bounds_wire(&p.bounds),
                record: &bodies[h.id.as_str()].record,
            }
        })
        .collect();
    let orientation_wire = orientation
        .iter()
        .map(|p| {
            inventory(p, "orientation", false);
            owner_view_wire(&owner_body_view(bodies[p.header.id.as_str()]))
        })
        .collect();
    let identity = &rendered.identity;
    let body = encode_bounded(
        &Body {
            format: "om-owner-maintenance-input-v1",
            stage,
            classification_mode: "not_configured",
            memory_identity: serde_json::to_value(identity)
                .map_err(|_| CandidateError::InvalidRequest)?,
            budget: json!({"pressureTokens":o.pressure_tokens.to_string(),"targetTokens":o.target_tokens.to_string(),"estimatedTokens":rendered.estimated_tokens,"rendererVersion":rendered.renderer_version,"estimatorVersion":rendered.estimator_version}),
            selection: json!({"eligibleCandidateCount":eligible_count,"selectedCandidateCount":ordered.len(),"omittedCandidateCount":eligible_count-ordered.len(),"selectedOrientationCount":orientation.len(),"unshownActiveCount":input.snapshot.active.len()-ordered.len()-orientation.len()}),
            records,
            orientation: orientation_wire,
        },
        o.max_output_bytes,
    )?;
    let tools = tools(o.kind);
    let request_bytes = request_size(prompt, &body, &tools, o.max_output_bytes)?;
    let candidate = StageCandidate {
        wire_version: 3,
        status: "candidate",
        completeness: "unassessed",
        input_accounting: "constructed_candidate_only",
        token_fit: "unassessed",
        stage,
        prompt_version,
        system_prompt: prompt,
        body,
        request_bytes,
        tools,
        recorder_request: json!({"profile":"installed_owner_maintenance_v1","binding":recorder.binding(),"references":recorder.references()}),
        input_inventory,
        excluded: Vec::new(),
        owner_orientation_binding: None,
    };
    encode_bounded(&candidate, MAX_WIRE_BYTES)?;
    Ok(InstalledMaintenanceCandidate {
        candidate,
        recorder,
    })
}
