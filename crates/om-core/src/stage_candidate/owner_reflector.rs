//! One installed Reflector over a frozen common owner/window observation page.
//! No database, source eligibility, model, delivery or publication effects.
use super::*;
use crate::{
    recording::owner_reflector::{OwnerReflectorBinding, OwnerReflectorRecorder},
    store::{
        matches_owner_lineage, owner_record_integrity_digest, record_payload_digest,
        validate_record, BoundOwnerRecord, CreationCoordinate, OwnerReflectorFrontier,
        OwnerReflectorPage, MAX_APPEND_ENCODED_BYTES, MAX_APPEND_RECORDS, MAX_REFLECTOR_RECORDS,
    },
};
use sha2::{Digest, Sha256};

#[derive(Serialize)]
pub struct InstalledReflectorInput {
    pub expected: MemoryOwnerBinding,
    pub page: OwnerReflectorPage,
    /// Exactly one verified body for each frozen header, in header order.
    pub bodies: Vec<BoundOwnerRecord>,
    pub classification_mode: ClassificationMode,
    pub owner_orientation: OwnerOrientation,
    pub max_output_bytes: usize,
}
/// Internal profile v3. This does not enable any external addon wire protocol.
pub struct InstalledReflectorCandidate {
    pub candidate: StageCandidate,
    pub recorder: OwnerReflectorRecorder,
}
fn coordinate(revision: u64, ordinal: usize) -> CreationCoordinate {
    CreationCoordinate { revision, ordinal }
}
fn valid_coordinate(c: CreationCoordinate, upper: u64) -> bool {
    c.revision > 0 && c.revision <= upper && c.ordinal < MAX_APPEND_RECORDS
}
fn exact_overlap(v: &OwnerPriorMemory, b: &BoundOwnerRecord) -> bool {
    let h = &b.header;
    let r = &b.record;
    v.id == h.id
        && v.record_kind == h.kind
        && v.text == r.text
        && v.source_time == r.metadata.source_time
        && v.event_time == r.metadata.event_time
        && v.importance == r.metadata.importance
        && v.classification == h.admitted_classification
        && v.birth_window == h.birth_window
        && v.created_revision == h.created_revision
        && v.append_ordinal == h.append_ordinal
        && v.payload_digest == h.payload_digest
        && v.integrity_digest == h.integrity_digest
}
pub(crate) fn owner_body_view(b: &BoundOwnerRecord) -> OwnerPriorMemory {
    OwnerPriorMemory {
        id: b.header.id.clone(),
        record_kind: b.header.kind,
        text: b.record.text.clone(),
        source_time: b.record.metadata.source_time.clone(),
        event_time: b.record.metadata.event_time.clone(),
        importance: b.record.metadata.importance.clone(),
        classification: b.header.admitted_classification.clone(),
        birth_window: b.header.birth_window,
        created_revision: b.header.created_revision,
        append_ordinal: b.header.append_ordinal,
        payload_digest: b.header.payload_digest.clone(),
        integrity_digest: b.header.integrity_digest.clone(),
    }
}
pub fn prepare_installed_reflector_candidate(
    input: InstalledReflectorInput,
) -> Result<InstalledReflectorCandidate> {
    if input.classification_mode != ClassificationMode::NotConfigured {
        return Err(CandidateError::UnsupportedPolicy);
    }
    if input.max_output_bytes == 0 || input.max_output_bytes > MAX_REQUEST_BYTES {
        return Err(CandidateError::InvalidRequest);
    }
    if input.page.headers().len() > MAX_REFLECTOR_RECORDS
        || input.bodies.len() > MAX_REFLECTOR_RECORDS
        || input.owner_orientation.selected.len() > 64
    {
        return Err(CandidateError::CannotFit);
    }
    encode_bounded(&input, MAX_WIRE_BYTES)?;
    let page_json = encode_bounded(&input.page, MAX_WIRE_BYTES)?;
    let p = input.page.checkpoint_transport();
    input
        .expected
        .owner
        .validate()
        .map_err(|_| CandidateError::InvalidRequest)?;
    if p.binding != input.expected {
        return Err(CandidateError::ForeignScope);
    }
    if p.headers.is_empty()
        || p.headers.len() != input.bodies.len()
        || p.upper_graph_revision > i64::MAX as u64
        || p.expected_revision > i64::MAX as u64
        || (p.expected_revision == 0) != p.after.is_none()
        || p.after
            .is_some_and(|c| !valid_coordinate(c, p.upper_graph_revision))
    {
        return Err(CandidateError::InvalidReference);
    }
    let mut previous = p.after;
    let mut ids = HashSet::new();
    let mut text_bytes = 0usize;
    let mut page_bytes = page_json.len();
    // Validate the entire input before copying text or constructing the ID table.
    for (h, b) in p.headers.iter().zip(&input.bodies) {
        let c = coordinate(h.created_revision, h.append_ordinal);
        check_id(&mut ids, &h.id)?;
        if h.owner != p.binding.owner || h.birth_window != p.binding.active_window {
            return Err(CandidateError::ForeignScope);
        }
        if h != &b.header
            || h.kind != RecordKind::Observation
            || !valid_coordinate(c, p.upper_graph_revision)
            || previous.is_some_and(|v| v >= c)
            || owner_record_integrity_digest(h).map_err(|_| CandidateError::InvalidReference)?
                != h.integrity_digest
        {
            return Err(CandidateError::InvalidReference);
        }
        bare(&h.admitted_classification)?;
        bare(&b.record.metadata.admitted_classification)?;
        bare(&b.record.metadata.proposed_classification)?;
        let payload = encode_bounded(&b.record, MAX_APPEND_ENCODED_BYTES)?;
        validate_record(&b.record).map_err(|_| CandidateError::InvalidReference)?;
        if b.record.id != h.id
            || !matches!(b.record.derivation, Derivation::Observation { .. })
            || b.record.kind() != h.kind
            || !matches_owner_lineage(&b.record, &h.lineage)
            || record_payload_digest(&payload) != h.payload_digest
        {
            return Err(CandidateError::InvalidReference);
        }
        text_bytes = text_bytes
            .checked_add(b.record.text.len())
            .ok_or(CandidateError::CannotFit)?;
        page_bytes = page_bytes
            .checked_add(payload.len())
            .ok_or(CandidateError::CannotFit)?;
        if text_bytes > 65536 || page_bytes > p.max_bytes {
            return Err(CandidateError::CannotFit);
        }
        previous = Some(c);
    }
    if let OwnerReflectorFrontier::Blocked { at } = p.frontier {
        if !valid_coordinate(at, p.upper_graph_revision) || previous.is_some_and(|c| c >= at) {
            return Err(CandidateError::InvalidReference);
        }
    }
    let orientation_binding = validate_orientation(
        &input.expected,
        &input.owner_orientation,
        std::iter::empty(),
    )?;
    let mut orientation = Vec::new();
    for v in &input.owner_orientation.selected {
        if let Some(b) = input.bodies.iter().find(|b| b.header.id == v.id) {
            if !exact_overlap(v, b) {
                return Err(CandidateError::InvalidReference);
            }
            // Exact overlap is evidence, rendered and text-charged only once.
            continue;
        }
        text_bytes = text_bytes
            .checked_add(v.text.len())
            .ok_or(CandidateError::CannotFit)?;
        if text_bytes > 65536 {
            return Err(CandidateError::CannotFit);
        }
        orientation.push(owner_view_wire(v));
    }
    // Domain-separated digest of the exact bounded canonical page plus the
    // ordered citable table. Source provenance is committed, never interpreted.
    let observation_ids = p.headers.iter().map(|h| h.id.clone()).collect::<Vec<_>>();
    let table_json = encode_bounded(&observation_ids, crate::recording::MAX_ENCODED_BYTES)?;
    let mut hash = Sha256::new();
    hash.update(b"om-owner-reflector-page-v1\0");
    hash.update((page_json.len() as u64).to_be_bytes());
    hash.update(page_json.as_bytes());
    hash.update(table_json.as_bytes());
    let binding = OwnerReflectorBinding::new(
        input.expected,
        format!("{:x}", hash.finalize()),
        observation_ids,
    )
    .map_err(reference_error)?;
    let body = encode_bounded(
        &json!({
            "format":"om-stage-input-v1", "stage":"reflector", "classificationMode":"not_configured",
            "observations":input.bodies.iter().map(|b| owner_view_wire(&owner_body_view(b))).collect::<Vec<_>>(),
            "orientation":orientation
        }),
        input.max_output_bytes,
    )?;
    let tools = tools(Stage::Reflector);
    let request_bytes = request_size(REFLECTOR_PROMPT, &body, &tools, input.max_output_bytes)?;
    let candidate = StageCandidate {
        wire_version: 3,
        status: "candidate",
        completeness: "unassessed",
        input_accounting: "constructed_candidate_only",
        token_fit: "unassessed",
        stage: "reflector",
        prompt_version: "om-reflector-v5",
        system_prompt: REFLECTOR_PROMPT,
        body,
        request_bytes,
        tools,
        recorder_request: json!({"profile":"installed_owner_reflector_v1","binding":binding}),
        input_inventory: p
            .headers
            .iter()
            .map(|h| {
                json!({"role":"observation","citable":true,
            "id":h.id,"recordKind":"observation","contentDigest":h.payload_digest,
            "classification":{"kind":"not_configured"}})
            })
            .collect(),
        excluded: Vec::new(),
        owner_orientation_binding: Some(orientation_binding),
    };
    encode_bounded(&candidate, MAX_WIRE_BYTES)?;
    Ok(InstalledReflectorCandidate {
        candidate,
        recorder: OwnerReflectorRecorder::new(binding),
    })
}
