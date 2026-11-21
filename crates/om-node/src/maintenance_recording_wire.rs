//! Maintenance variant of the owned recording wire. No admission or delivery authority.
use crate::{
    admission_read::ScopeWire,
    recording_wire::{self as wire, WireResult},
};
use om_core::{
    membership::{MembershipState, RemovalReason},
    recording::{maintenance::*, TerminalStatus, MAX_REFERENCES},
    records::*,
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum StateIn {
    Active,
    Removed,
    ArchivedByReset,
}
impl StateIn {
    pub(crate) fn into_core(self) -> MembershipState {
        match self {
            Self::Active => MembershipState::Active,
            Self::Removed => MembershipState::Removed,
            Self::ArchivedByReset => MembershipState::ArchivedByReset,
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum KindIn {
    Observation,
    Reflection,
}
#[derive(Deserialize)]
#[serde(tag = "kind", deny_unknown_fields)]
enum ReadIn {
    #[serde(rename = "full_read")]
    FullRead {
        scope: ScopeWire,
        id: String,
        #[serde(rename = "recordKind")]
        record_kind: KindIn,
        state: StateIn,
    },
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Registration {
    wire_version: u32,
    references: Vec<ReadIn>,
}
pub(crate) struct OwnedRead {
    pub scope: ScopeIdentity,
    pub id: String,
    pub kind: RecordKind,
    pub state: MembershipState,
}
impl OwnedRead {
    pub(crate) fn borrow(&self) -> FullReadInput<'_> {
        FullReadInput {
            scope: &self.scope,
            id: &self.id,
            kind: self.kind,
            state: &self.state,
        }
    }
}
// Parsing/version failure returns Err so the task drops ownership. Core refusal returns
// a typed reply and the still-owned recorder with its original inventory and rejected slot.
pub(crate) fn register(recorder: &mut MaintenanceDraftRecorder, input: &str) -> WireResult<String> {
    let r: Registration = serde_json::from_str(input).map_err(|_| "INVALID_REQUEST")?;
    if r.wire_version != 1 {
        return Err("INCOMPATIBLE_WIRE");
    }
    if r.references.len() > MAX_REFERENCES {
        return Err("TOO_LARGE");
    }
    let reads = r
        .references
        .into_iter()
        .map(|r| match r {
            ReadIn::FullRead {
                scope,
                id,
                record_kind,
                state,
            } => OwnedRead {
                scope: scope.into(),
                id,
                kind: match record_kind {
                    KindIn::Observation => RecordKind::Observation,
                    KindIn::Reflection => RecordKind::Reflection,
                },
                state: state.into_core(),
            },
        })
        .collect::<Vec<_>>();
    Ok(
        match recorder.register_full_reads(&reads.iter().map(OwnedRead::borrow).collect::<Vec<_>>())
        {
            Ok(()) => "{\"wireVersion\":1,\"status\":\"ok\"}".into(),
            Err(e) => wire::recording_error(e),
        },
    )
}
pub(crate) fn submit(recorder: &mut MaintenanceDraftRecorder, input: &str) -> String {
    match recorder.submit(input) {
        Ok(MaintenanceSubmissionStatus::Complete { additions, changes }) => format!("{{\"wireVersion\":1,\"status\":\"complete\",\"additions\":{additions},\"changes\":{changes}}}"),
        Ok(MaintenanceSubmissionStatus::Incomplete) => "{\"wireVersion\":1,\"status\":\"incomplete\"}".into(),
        Ok(MaintenanceSubmissionStatus::CannotFit) => "{\"wireVersion\":1,\"status\":\"cannot_fit\"}".into(),
        Err(e) => wire::recording_error(e),
    }
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ReadOut<'a> {
    scope: wire::ScopeOut<'a>,
    id: &'a str,
    record_kind: &'static str,
    state: &'static str,
}
fn read_out(r: &FullReadReference) -> ReadOut<'_> {
    ReadOut {
        scope: wire::scope_out(r.scope()),
        id: r.id(),
        record_kind: kind(r.kind()),
        state: match r.state() {
            MembershipState::Active => "active",
            MembershipState::Removed => "removed",
            MembershipState::ArchivedByReset => "archived_by_reset",
            MembershipState::NotYetInWindow => unreachable!(),
        },
    }
}
fn kind(k: RecordKind) -> &'static str {
    match k {
        RecordKind::Observation => "observation",
        RecordKind::Reflection => "reflection",
    }
}
#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum ReplacementOut<'a> {
    Existing {
        reference: ReadOut<'a>,
    },
    Addition {
        #[serde(rename = "localKey")]
        local_key: &'a str,
    },
}
#[derive(Serialize)]
#[serde(tag = "action", rename_all = "snake_case")]
enum ActionOut<'a> {
    Remove {
        reason: &'static str,
        rationale: &'a str,
        replacements: Vec<ReplacementOut<'a>>,
    },
    Restore {
        rationale: &'a str,
    },
}
#[derive(Serialize)]
struct ChangeOut<'a> {
    target: ReadOut<'a>,
    action: ActionOut<'a>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AdditionOut<'a> {
    local_key: &'a str,
    text: &'a str,
    importance: &'static str,
    proposed_classification: wire::ClassificationOut<'a>,
    parents: Vec<ReadOut<'a>>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct BatchOut<'a> {
    wire_version: u32,
    status: &'static str,
    scope: wire::ScopeOut<'a>,
    stage: &'static str,
    additions: Vec<AdditionOut<'a>>,
    changes: Vec<ChangeOut<'a>>,
}
pub(crate) fn finish(
    recorder: MaintenanceDraftRecorder,
    terminal: TerminalStatus,
) -> WireResult<String> {
    let batch = match recorder.finish(terminal) {
        MaintenanceFinishOutcome::Draft(batch) => batch,
        MaintenanceFinishOutcome::Withheld(reason) => {
            return Ok(format!(
                "{{\"wireVersion\":1,\"status\":\"withheld\",\"reason\":\"{}\"}}",
                wire::terminal_name(reason)
            ))
        }
        other => {
            return Ok(format!(
                "{{\"wireVersion\":1,\"status\":\"{}\"}}",
                match other {
                    MaintenanceFinishOutcome::NoSubmission => "no_submission",
                    MaintenanceFinishOutcome::Rejected => "rejected",
                    MaintenanceFinishOutcome::Incomplete => "incomplete",
                    MaintenanceFinishOutcome::CannotFit => "cannot_fit",
                    _ => unreachable!(),
                }
            ))
        }
    };
    let additions = batch
        .additions()
        .iter()
        .map(|a| {
            let c = a.content();
            AdditionOut {
                local_key: a.local_key(),
                text: c.text(),
                importance: match c.importance() {
                    Importance::Critical => "critical",
                    Importance::High => "high",
                    Importance::Medium => "medium",
                    Importance::Low => "low",
                },
                proposed_classification: wire::classification_out(c.proposed_classification()),
                parents: a.parents().iter().map(read_out).collect(),
            }
        })
        .collect();
    let changes = batch
        .changes()
        .iter()
        .map(|c| ChangeOut {
            target: read_out(c.target()),
            action: match c.action() {
                DraftAction::Restore { rationale } => ActionOut::Restore { rationale },
                DraftAction::Remove {
                    reason,
                    rationale,
                    replacements,
                } => ActionOut::Remove {
                    reason: match reason {
                        RemovalReason::Duplicate => "duplicate",
                        RemovalReason::Superseded => "superseded",
                        RemovalReason::LowValue => "low_value",
                    },
                    rationale,
                    replacements: replacements
                        .iter()
                        .map(|r| match r {
                            Replacement::Existing { reference } => ReplacementOut::Existing {
                                reference: read_out(reference),
                            },
                            Replacement::Addition { local_key } => {
                                ReplacementOut::Addition { local_key }
                            }
                        })
                        .collect(),
                },
            },
        })
        .collect();
    let output = BatchOut {
        wire_version: 1,
        status: "draft",
        scope: wire::scope_out(batch.scope()),
        stage: match batch.kind() {
            RecordKind::Observation => "observation_maintenance",
            RecordKind::Reflection => "reflection_maintenance",
        },
        additions,
        changes,
    };
    let mut encoded = wire::Encoded(Vec::new());
    serde_json::to_writer(&mut encoded, &output).map_err(|_| "TOO_LARGE")?;
    String::from_utf8(encoded.0).map_err(|_| "NATIVE_FAILURE")
}
