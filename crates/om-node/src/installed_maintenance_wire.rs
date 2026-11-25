//! Constructor-owned installed maintenance. No factory accepts an echoed binding.
use crate::{
    owner_memory_wire as owner, recording_wire as wire, source_json::Bounded,
    stage_store_wire::Decimal,
};
use om_core::{
    maintenance_candidate::*,
    memory_render::CapturedOwnerMemoryInput,
    recording::{maintenance::MaintenanceSubmissionStatus, owner_maintenance::*, TerminalStatus},
    records::*,
};
use serde::Deserialize;
use serde_json::{json, Value};
type Result<T> = std::result::Result<T, &'static str>;
pub(crate) const INPUT_BYTES: usize = 12 * 1024 * 1024;
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Mode {
    NotConfigured,
    Required,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    wire_version: u32,
    stage: Stage,
    snapshot: owner::Snapshot,
    bodies: Bounded<owner::Body, 4096>,
    record_kind: crate::membership_store_wire::Kind,
    classification_mode: Mode,
    pressure_tokens: Decimal,
    target_tokens: Decimal,
    max_candidates: usize,
    max_candidate_text_bytes: usize,
    max_orientation_records: usize,
    max_orientation_text_bytes: usize,
    max_output_bytes: usize,
}
#[derive(Deserialize)]
enum Stage {
    #[serde(rename = "installed_maintenance")]
    InstalledMaintenance,
}
pub(crate) fn binding(b: &OwnerMaintenanceBinding) -> Value {
    json!({"identity":owner::identity(b.identity()),"recordKind":kind(b.kind())})
}
fn kind(k: RecordKind) -> &'static str {
    match k {
        RecordKind::Observation => "observation",
        RecordKind::Reflection => "reflection",
    }
}
fn reference(r: &OwnerFullReadReference) -> Value {
    json!({"id":r.id(),"recordKind":kind(r.kind()),"birthWindow":r.birth_window().get().to_string(),"createdRevision":r.created_revision().to_string(),"appendOrdinal":r.append_ordinal().to_string(),"integrityDigest":r.integrity_digest(),"positionDigest":r.position_digest(),"membershipEventDigest":r.membership_event_digest(),"state":match r.state() { om_core::membership::MembershipState::Active=>"active", om_core::membership::MembershipState::Removed=>"removed", om_core::membership::MembershipState::ArchivedByReset=>"archived_by_reset", _=>unreachable!() }})
}
pub(crate) fn prepare(input: &str) -> Result<(String, OwnerMaintenanceRecorder)> {
    if input.len() > INPUT_BYTES {
        return Err("CANNOT_FIT");
    }
    let r: Request = serde_json::from_str(input).map_err(|_| "INVALID_REQUEST")?;
    if r.wire_version != 3 {
        return Err("INCOMPATIBLE_WIRE");
    }
    let _stage = r.stage;
    let input = CapturedOwnerMemoryInput {
        snapshot: r.snapshot.core()?,
        bodies: r
            .bodies
            .0
            .into_iter()
            .map(owner::Body::core)
            .collect::<Result<_>>()?,
    };
    let mut p = prepare_installed_maintenance_candidate(
        &input,
        MaintenanceCandidateOptions {
            kind: r.record_kind.into(),
            classification_mode: match r.classification_mode {
                Mode::NotConfigured => om_core::stage_candidate::ClassificationMode::NotConfigured,
                Mode::Required => om_core::stage_candidate::ClassificationMode::Required,
            },
            pressure_tokens: r.pressure_tokens.0,
            target_tokens: r.target_tokens.0,
            max_candidates: r.max_candidates,
            max_candidate_text_bytes: r.max_candidate_text_bytes,
            max_orientation_records: r.max_orientation_records,
            max_orientation_text_bytes: r.max_orientation_text_bytes,
            max_output_bytes: r.max_output_bytes,
        },
    )
    .map_err(om_core::stage_candidate::CandidateError::code)?;
    // Body is an opaque exact Rust string, including canonical 64-bit numbers.
    p.candidate.recorder_request = json!({"profile":"installed_owner_maintenance_v1","binding":binding(p.recorder.binding()),"references":p.recorder.references().iter().map(reference).collect::<Vec<_>>()});
    let encoded = om_core::stage_candidate::encode_bounded(
        &p.candidate,
        om_core::stage_candidate::MAX_WIRE_BYTES,
    )
    .map_err(om_core::stage_candidate::CandidateError::code)?;
    Ok((encoded, p.recorder))
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Read {
    membership: owner::Membership,
    body: owner::Body,
}
#[derive(Deserialize)]
enum Profile {
    #[serde(rename = "installed_owner_maintenance_v1")]
    Installed,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Registration {
    wire_version: u32,
    profile: Profile,
    identity: owner::Identity,
    reads: Bounded<Read, 128>,
}
pub(crate) fn register(recorder: &mut OwnerMaintenanceRecorder, input: &str) -> Result<String> {
    if input.len() > INPUT_BYTES {
        return Err("TOO_LARGE");
    }
    let r: Registration = serde_json::from_str(input).map_err(|_| "INVALID_REQUEST")?;
    if r.wire_version != 3 {
        return Err("INCOMPATIBLE_WIRE");
    }
    let _profile = r.profile;
    let identity = r.identity.core()?;
    let reads = r
        .reads
        .0
        .into_iter()
        .map(|r| Ok((r.membership.core()?, r.body.core()?)))
        .collect::<Result<Vec<_>>>()?;
    let reads = reads
        .iter()
        .map(|(membership, body)| OwnerFullReadInput {
            identity: &identity,
            membership,
            body,
        })
        .collect::<Vec<_>>();
    Ok(match recorder.register_full_reads(&reads) {
        Ok(()) => "{\"wireVersion\":1,\"status\":\"ok\"}".into(),
        Err(e) => wire::recording_error(e),
    })
}
pub(crate) fn submit(r: &mut OwnerMaintenanceRecorder, input: &str) -> String {
    match r.submit(input) {
        Ok(MaintenanceSubmissionStatus::Complete { additions,changes })=>format!("{{\"wireVersion\":1,\"status\":\"complete\",\"additions\":{additions},\"changes\":{changes}}}"),
        Ok(MaintenanceSubmissionStatus::Incomplete)=>"{\"wireVersion\":1,\"status\":\"incomplete\"}".into(),
        Ok(MaintenanceSubmissionStatus::CannotFit)=>"{\"wireVersion\":1,\"status\":\"cannot_fit\"}".into(),Err(e)=>wire::recording_error(e),
    }
}
pub(crate) fn finish(r: OwnerMaintenanceRecorder, terminal: TerminalStatus) -> Result<String> {
    use OwnerMaintenanceFinishOutcome as Outcome;
    let mut result =
        json!({"wireVersion":3,"stage":"installed_maintenance","binding":binding(r.binding())});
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
        Outcome::Withheld(reason) => result["reason"] = wire::terminal_name(reason).into(),
        Outcome::Draft(batch) => {
            result["additions"]=json!(batch.additions().iter().map(|a| {
                let c=a.content();
                json!({"localKey":a.local_key(),"text":c.text(),"importance":match c.importance() { Importance::Critical=>"critical",Importance::High=>"high",Importance::Medium=>"medium",Importance::Low=>"low" },"proposedClassification":wire::classification_out(c.proposed_classification()),"parents":a.parents().iter().map(reference).collect::<Vec<_>>()})
            }).collect::<Vec<_>>());
            result["changes"]=json!(batch.changes().iter().map(|c|json!({"target":reference(c.target()),"action":match c.action() {
                OwnerDraftAction::Restore { rationale }=>json!({"action":"restore","rationale":rationale}),
                OwnerDraftAction::Remove { reason,rationale,replacements }=>json!({"action":"remove","reason":reason,"rationale":rationale,"replacements":replacements.iter().map(|r|match r { OwnerReplacement::Existing { reference:r }=>json!({"kind":"existing","reference":reference(r)}),OwnerReplacement::Addition { local_key }=>json!({"kind":"addition","localKey":local_key}) }).collect::<Vec<_>>()})
            }})).collect::<Vec<_>>());
        }
        _ => {}
    }
    let mut encoded = wire::Encoded(Vec::new());
    serde_json::to_writer(&mut encoded, &result).map_err(|_| "TOO_LARGE")?;
    String::from_utf8(encoded.0).map_err(|_| "NATIVE_FAILURE")
}
