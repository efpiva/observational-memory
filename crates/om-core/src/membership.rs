//! Protected structural maintenance assertions, not read, policy, model or budget authority.
use crate::{
    records::*,
    store::{CreationCoordinate, RecordHeader, SourceBounds},
};
use serde::{Deserialize, Serialize};
use std::fmt;

pub const MAX_MEMBERSHIP_INPUTS: usize = 128;
pub const MAX_MEMBERSHIP_CHANGES: usize = 64;
pub const MAX_ACTIVE_RECORDS: usize = 4096;
pub const MAX_MEMBERSHIP_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_MEMBERSHIP_NODES: usize = 16384;
pub const MAX_MEMBERSHIP_WORK_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CreationOrigin {
    Observer,
    Reflector,
    Maintenance,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PositionedRecord {
    pub header: RecordHeader,
    pub birth_window: u64,
    pub bounds: SourceBounds,
    pub origin: CreationOrigin,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RemovalReason {
    Duplicate,
    Superseded,
    LowValue,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum MembershipAction {
    Remove {
        reason: RemovalReason,
        rationale: String,
        replacements: Vec<String>,
    },
    /// Must address the prior removal or reset. This does not make an old claim current.
    Restore { rationale: String },
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MembershipChange {
    pub record_id: String,
    pub action: MembershipAction,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MembershipEvent {
    pub batch_id: String,
    pub revision: u64,
    pub ordinal: usize,
    pub action: MembershipAction,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum MembershipState {
    Active,
    Removed,
    ArchivedByReset,
    NotYetInWindow,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordMembership {
    pub record: PositionedRecord,
    pub state: MembershipState,
    pub event: Option<MembershipEvent>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActiveMemorySnapshot {
    pub scope: ScopeIdentity,
    pub processing_start: u64,
    pub cut: u64,
    pub view_version: u64,
    pub active: Vec<PositionedRecord>,
}
/// Supplied by trusted code. Positivity/identity checks do not prove pressure,
/// estimator correctness, effective policy or operator authorization.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceIdentity {
    pub pressure: u64,
    pub target: u64,
    pub renderer: String,
    pub estimator: String,
    pub policy: String,
    pub operator_retry: Option<String>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceAttempt {
    pub scope: ScopeIdentity,
    pub processing_start: u64,
    pub kind: RecordKind,
    pub id: String,
    pub revision: u64,
    pub trigger_digest: String,
    pub snapshot_digest: String,
    pub view_version: u64,
    pub cut: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MaintenanceOutcome {
    Started,
    Failed,
    NoProgress,
    Completed,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceProgress {
    pub attempt: MaintenanceAttempt,
    pub outcome: MaintenanceOutcome,
    pub batch_id: Option<String>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceProposal {
    pub attempt: MaintenanceAttempt,
    pub snapshot: ActiveMemorySnapshot,
    pub batch_id: String,
    /// Exact fully-read assertions. The core cannot establish actual delivery.
    pub fully_read: Vec<RecordMembership>,
    pub additions: Vec<MemoryRecord>,
    pub changes: Vec<MembershipChange>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaintenanceBatch<A = MaintenanceAttempt> {
    pub batch_id: String,
    pub digest: String,
    pub attempt: A,
    pub before_version: u64,
    pub after_version: u64,
    pub committed_revision: u64,
    pub added_ids: Vec<String>,
    pub changes: Vec<MembershipChange>,
    pub outcome: MaintenanceOutcome,
}
// Immutable examination evidence is private to the store. Parent headers bind
// exact immediate ancestry; inherited witnesses refer to the committed batch.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExaminedParent {
    pub record: PositionedRecord,
    pub witness: ExaminationWitness,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "origin", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum ExaminationWitness {
    Observer {
        stage_revision: u64,
        frontier: CreationCoordinate,
    },
    Maintenance {
        batch_id: String,
        batch_digest: String,
    },
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct InheritedExamination {
    pub record: PositionedRecord,
    pub parents: Vec<ExaminedParent>,
}
macro_rules! protected_debug { ($($t:ty),+) => { $(impl fmt::Debug for $t {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(concat!(stringify!($t), "(<protected>)")) }
})+ }; }
protected_debug!(
    PositionedRecord,
    MembershipAction,
    MembershipChange,
    MembershipEvent,
    MembershipState,
    RecordMembership,
    ActiveMemorySnapshot,
    MaintenanceIdentity,
    MaintenanceAttempt,
    MaintenanceProgress,
    MaintenanceProposal,
    MaintenanceBatch
);
