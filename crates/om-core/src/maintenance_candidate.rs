//! Pure maintenance candidates, not delivery, full-read proof, policy or publication.
use crate::{
    membership::MembershipState,
    memory_render::{
        render_current_memory, select_memory_orientation, CapturedMemoryInput, MemoryRenderError,
    },
    recording::maintenance::{FullReadInput, MaintenanceDraftRecorder},
    records::*,
    stage_candidate::{
        bare, classification_schema, encode_bounded, ids, inventory, kind, object, reference_error,
        scope_wire, string, view_wire, CandidateError, ClassificationMode, MemoryView,
        StageCandidate, MAX_REQUEST_BYTES, MAX_WIRE_BYTES,
    },
    store::{SourceBounds, SourcePosition},
};
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashSet};

mod owner;
pub use owner::*;

pub const OBSERVATION_MAINTENANCE_PROMPT: &str =
    include_str!("../prompts/om-observation-maintenance-v1.txt");
pub const REFLECTION_MAINTENANCE_PROMPT: &str =
    include_str!("../prompts/om-reflection-maintenance-v1.txt");

/// Transient construction ceilings, not runtime settings or model-token admission.
#[derive(Clone, Copy)]
pub struct MaintenanceCandidateOptions {
    pub kind: RecordKind,
    pub classification_mode: ClassificationMode,
    pub pressure_tokens: u64,
    pub target_tokens: u64,
    pub max_candidates: usize,
    pub max_candidate_text_bytes: usize,
    pub max_orientation_records: usize,
    pub max_orientation_text_bytes: usize,
    pub max_output_bytes: usize,
}

type Result<T> = std::result::Result<T, CandidateError>;
fn render_error(error: MemoryRenderError) -> CandidateError {
    match error {
        MemoryRenderError::LimitExceeded => CandidateError::CannotFit,
        _ => CandidateError::InvalidRequest,
    }
}
fn position_wire(p: SourcePosition) -> Value {
    json!({"segment":p.segment,"item":p.item.to_string(),"message":p.message.to_string(),"fragment":p.fragment.to_string()})
}
fn bounds_wire(b: &SourceBounds) -> Value {
    json!({"start":position_wire(b.start),"end":position_wire(b.end)})
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct CandidateRecord<'a> {
    id: &'a str,
    record_kind: &'static str,
    content_digest: &'a str,
    state: &'static str,
    source_bounds: Value,
    // Borrow the exact validated immutable payload, including canonical integer spelling.
    record: &'a MemoryRecord,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Body<R> {
    format: &'static str,
    stage: &'static str,
    classification_mode: &'static str,
    memory_identity: Value,
    budget: Value,
    selection: Value,
    records: Vec<R>,
    orientation: Vec<Value>,
}

/// Validates the complete captured view even when both selected subsets are empty.
/// The established UTF8 ceil(byte/4) pressure heuristic is not native token-fit authority.
pub fn prepare_maintenance_candidate(
    input: &CapturedMemoryInput,
    options: MaintenanceCandidateOptions,
) -> Result<StageCandidate> {
    let o = options;
    validate_options(o)?;
    let rendered = render_current_memory(input).map_err(render_error)?;
    // Refuse incompatible evidence anywhere, not just in the chosen subsets.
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
    let orientation = select_memory_orientation(
        input,
        o.max_orientation_records,
        o.max_orientation_text_bytes.min(65536 - text_bytes),
    )
    .map_err(render_error)?;
    // Deliberately do not refill after overlap removal.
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
    let full_reads: Vec<_> = ordered
        .iter()
        .map(|p| FullReadInput {
            scope: &p.header.scope,
            id: &p.header.id,
            kind: p.header.kind,
            state: &MembershipState::Active,
        })
        .collect();
    drop(
        MaintenanceDraftRecorder::new(&input.snapshot.scope, o.kind, &full_reads)
            .map_err(reference_error)?,
    );
    let (stage, prompt_version, prompt) = maintenance_profile(o.kind);
    let mut input_inventory = Vec::new();
    let records = ordered
        .iter()
        .map(|p| {
            let h = &p.header;
            input_inventory.push(inventory(kind(o.kind), &h.id, &h.scope, &h.payload_digest));
            CandidateRecord {
                id: &h.id,
                record_kind: kind(h.kind),
                content_digest: &h.payload_digest,
                state: "active",
                source_bounds: bounds_wire(&p.bounds),
                record: &bodies[h.id.as_str()].record,
            }
        })
        .collect();
    let orientation_wire = orientation
        .iter()
        .map(|p| {
            let h = &p.header;
            let r = &bodies[h.id.as_str()].record;
            input_inventory.push(inventory("orientation", &h.id, &h.scope, &h.payload_digest));
            view_wire(&MemoryView {
                scope: h.scope.clone(),
                id: h.id.clone(),
                record_kind: h.kind,
                text: r.text.clone(),
                content_digest: h.payload_digest.clone(),
                source_time: r.metadata.source_time.clone(),
                event_time: r.metadata.event_time.clone(),
                importance: r.metadata.importance.clone(),
                classification: r.metadata.admitted_classification.clone(),
            })
        })
        .collect();
    let identity = &rendered.identity;
    let body = encode_bounded(
        &Body {
            format: "om-maintenance-input-v1",
            stage,
            classification_mode: "not_configured",
            memory_identity: json!({"scope":scope_wire(&identity.scope),"processingStart":identity.processing_start.to_string(),"cut":identity.cut.to_string(),"viewVersion":identity.view_version.to_string(),"snapshotDigest":identity.snapshot_digest}),
            budget: json!({"pressureTokens":o.pressure_tokens.to_string(),"targetTokens":o.target_tokens.to_string(),"estimatedTokens":rendered.estimated_tokens,"rendererVersion":rendered.renderer_version,"estimatorVersion":rendered.estimator_version}),
            selection: json!({"eligibleCandidateCount":eligible_count,"selectedCandidateCount":ordered.len(),"omittedCandidateCount":eligible_count-ordered.len(),"selectedOrientationCount":orientation.len(),"unshownActiveCount":input.snapshot.active.len()-ordered.len()-orientation.len()}),
            records,
            orientation: orientation_wire,
        },
        o.max_output_bytes,
    )?;
    let tools = tools(o.kind);
    let request_bytes =
        crate::stage_candidate::request_size(prompt, &body, &tools, o.max_output_bytes)?;
    let references: Vec<_> = ordered.iter().map(|p| json!({"kind":"full_read","scope":scope_wire(&p.header.scope),"id":p.header.id,"recordKind":kind(p.header.kind),"state":"active"})).collect();
    let candidate = StageCandidate {
        wire_version: 1,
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
        recorder_request: json!({"wireVersion":1,"scope":scope_wire(&input.snapshot.scope),"stage":stage,"references":references}),
        input_inventory,
        excluded: vec![],
        owner_orientation_binding: None,
    };
    encode_bounded(&candidate, MAX_WIRE_BYTES)?;
    Ok(candidate)
}

fn nonblank(max: usize) -> Value {
    let mut schema = string(max);
    schema["pattern"] = json!("\\S");
    schema
}
fn retrieval_ids() -> Value {
    json!({"type":"array","items":nonblank(1024),"minItems":1,"maxItems":8,"uniqueItems":true})
}
fn tools(own_kind: RecordKind) -> Vec<Value> {
    let replacement = json!({"oneOf":[
        object(json!({"kind":{"const":"existing"},"id":string(1024)}), &["kind","id"]),
        object(json!({"kind":{"const":"addition"},"localKey":string(1024)}), &["kind","localKey"])
    ]});
    let replacements = |min| json!({"type":"array","items":replacement,"minItems":min,"maxItems":128,"uniqueItems":true});
    let action = json!({"oneOf":[
        object(json!({"action":{"const":"remove"},"reason":{"enum":["duplicate","superseded"]},"rationale":nonblank(4096),"replacements":replacements(1)}), &["action","reason","rationale","replacements"]),
        object(json!({"action":{"const":"remove"},"reason":{"const":"low_value"},"rationale":nonblank(4096),"replacements":replacements(0)}), &["action","reason","rationale","replacements"]),
        object(json!({"action":{"const":"restore"},"rationale":nonblank(4096)}), &["action","rationale"])
    ]});
    let addition = object(
        json!({"localKey":string(1024),"text":string(65536),"importance":{"enum":["critical","high","medium","low"]},"proposedClassification":classification_schema(),"parentIds":ids(2)}),
        &[
            "localKey",
            "text",
            "importance",
            "proposedClassification",
            "parentIds",
        ],
    );
    let change = object(
        json!({"recordId":string(1024),"action":action}),
        &["recordId", "action"],
    );
    let (validate, record) = match own_kind {
        RecordKind::Observation => (
            "validate_observation_maintenance",
            "record_observation_maintenance",
        ),
        RecordKind::Reflection => (
            "validate_reflection_maintenance",
            "record_reflection_maintenance",
        ),
    };
    vec![
        json!({"name":"search_memory","description":"Bounded same-scope search; omitted kind searches both; inactive includes removed and archived-by-reset; snippets are not full reads","inputSchema":object(json!({"query":nonblank(4096),"kind":{"enum":["observation","reflection"]},"state":{"enum":["active","inactive","all"],"default":"all"},"limit":{"type":"integer","minimum":1,"maximum":8,"default":8}}), &["query"])}),
        json!({"name":"read_memory","description":"Read exact scoped memory roots; graph and source continuations retain the same roots, scope and cut; no filesystem access","inputSchema":object(json!({"ids":retrieval_ids(),"cursor":nonblank(1024)}), &["ids"])}),
        json!({"name":validate,"description":"Optional read-only check of exact registered reference IDs; not authorization or semantic support","inputSchema":object(json!({"ids":ids(0)}), &["ids"])}),
        json!({"name":record,"description":"Replace the complete staged maintenance proposal; committed parents and addition local keys are distinct namespaces; not persistence","inputSchema":{"type":"object","allOf":[{"oneOf":[
            object(json!({"outcome":{"const":"complete"},"additions":{"type":"array","items":addition,"maxItems":64},"changes":{"type":"array","items":change,"maxItems":64}}), &["outcome","additions","changes"]),
            object(json!({"outcome":{"enum":["incomplete","cannot_fit"]}}), &["outcome"])
        ]}]}}),
    ]
}

fn validate_options(o: MaintenanceCandidateOptions) -> Result<()> {
    if o.classification_mode != ClassificationMode::NotConfigured {
        return Err(CandidateError::UnsupportedPolicy);
    }
    if o.pressure_tokens == 0
        || o.pressure_tokens > i64::MAX as u64
        || o.target_tokens == 0
        || o.target_tokens > o.pressure_tokens
        || o.max_candidates > 64
        || o.max_candidate_text_bytes > 65536
        || o.max_orientation_records > 64
        || o.max_orientation_text_bytes > 65536
        || o.max_output_bytes == 0
        || o.max_output_bytes > MAX_REQUEST_BYTES
    {
        return Err(CandidateError::InvalidRequest);
    }
    Ok(())
}
/// Creation-order whole records, one byte/count budget across every source origin.
fn select_candidates<'a>(
    eligible: impl Iterator<Item = (&'a str, usize)>,
    o: MaintenanceCandidateOptions,
) -> (HashSet<&'a str>, usize) {
    let mut selected = HashSet::new();
    let mut text_bytes = 0;
    for (id, bytes) in eligible {
        if selected.len() == o.max_candidates {
            break;
        }
        if bytes <= o.max_candidate_text_bytes - text_bytes {
            text_bytes += bytes;
            selected.insert(id);
        }
    }
    (selected, text_bytes)
}
fn maintenance_profile(kind: RecordKind) -> (&'static str, &'static str, &'static str) {
    match kind {
        RecordKind::Observation => (
            "observation_maintenance",
            "om-observation-maintenance-v1",
            OBSERVATION_MAINTENANCE_PROMPT,
        ),
        RecordKind::Reflection => (
            "reflection_maintenance",
            "om-reflection-maintenance-v1",
            REFLECTION_MAINTENANCE_PROMPT,
        ),
    }
}
