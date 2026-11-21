//! Structural membership transport only. No policy, work owner or retained handle.
use crate::{
    admission_read::ScopeWire,
    runtime_store::{header_value, scope_value, HeaderIn},
    stage_store_wire::{bounds, BoundsIn, Decimal, RecordIn},
};
use om_core::{
    membership::*,
    records::{RecordKind, ScopeIdentity},
    store::MemoryStore,
};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};
use std::path::Path;
type Result<T> = std::result::Result<T, &'static str>;
fn nullable<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> std::result::Result<Option<T>, D::Error> {
    Option::<T>::deserialize(d)
}
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Kind {
    Observation,
    Reflection,
}
impl From<Kind> for RecordKind {
    fn from(k: Kind) -> Self {
        match k {
            Kind::Observation => Self::Observation,
            Kind::Reflection => Self::Reflection,
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct PositionedIn {
    header: HeaderIn,
    birth_window: Decimal,
    bounds: BoundsIn,
    origin: CreationOrigin,
}
impl PositionedIn {
    fn core(self, s: &ScopeIdentity) -> Result<PositionedRecord> {
        let header = self.header.core()?;
        if header.scope != *s {
            return Err("INVALID_REQUEST");
        }
        Ok(PositionedRecord {
            header,
            birth_window: self.birth_window.0,
            bounds: self.bounds.into(),
            origin: self.origin,
        })
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct EventIn {
    batch_id: String,
    revision: Decimal,
    ordinal: Decimal,
    action: MembershipAction,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MembershipIn {
    record: PositionedIn,
    state: StateIn,
    #[serde(deserialize_with = "nullable")]
    event: Option<EventIn>,
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum StateIn {
    Active,
    Removed,
    ArchivedByReset,
    NotYetInWindow,
}
impl From<StateIn> for MembershipState {
    fn from(s: StateIn) -> Self {
        match s {
            StateIn::Active => Self::Active,
            StateIn::Removed => Self::Removed,
            StateIn::ArchivedByReset => Self::ArchivedByReset,
            StateIn::NotYetInWindow => Self::NotYetInWindow,
        }
    }
}
impl MembershipIn {
    fn core(self, s: &ScopeIdentity) -> Result<RecordMembership> {
        Ok(RecordMembership {
            record: self.record.core(s)?,
            state: self.state.into(),
            event: self
                .event
                .map(|e| {
                    Ok(MembershipEvent {
                        batch_id: e.batch_id,
                        revision: e.revision.0,
                        ordinal: usize::try_from(e.ordinal.0).map_err(|_| "INVALID_REQUEST")?,
                        action: e.action,
                    })
                })
                .transpose()?,
        })
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SnapshotIn {
    scope: ScopeWire,
    processing_start: Decimal,
    cut: Decimal,
    view_version: Decimal,
    active: crate::source_json::Bounded<PositionedIn, 4096>,
}
impl SnapshotIn {
    pub(crate) fn core(self, s: &ScopeIdentity) -> Result<ActiveMemorySnapshot> {
        let scope: ScopeIdentity = self.scope.into();
        if scope != *s {
            return Err("INVALID_REQUEST");
        }
        Ok(ActiveMemorySnapshot {
            scope,
            processing_start: self.processing_start.0,
            cut: self.cut.0,
            view_version: self.view_version.0,
            active: self
                .active
                .0
                .into_iter()
                .map(|r| r.core(s))
                .collect::<Result<_>>()?,
        })
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct IdentityIn {
    pressure: Decimal,
    target: Decimal,
    renderer: String,
    estimator: String,
    policy: String,
    #[serde(deserialize_with = "nullable")]
    operator_retry: Option<String>,
}
impl From<IdentityIn> for MaintenanceIdentity {
    fn from(i: IdentityIn) -> Self {
        Self {
            pressure: i.pressure.0,
            target: i.target.0,
            renderer: i.renderer,
            estimator: i.estimator,
            policy: i.policy,
            operator_retry: i.operator_retry,
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct AttemptIn {
    scope: ScopeWire,
    processing_start: Decimal,
    kind: Kind,
    id: String,
    revision: Decimal,
    trigger_digest: String,
    snapshot_digest: String,
    view_version: Decimal,
    cut: Decimal,
}
impl AttemptIn {
    fn core(self, s: &ScopeIdentity) -> Result<MaintenanceAttempt> {
        let scope: ScopeIdentity = self.scope.into();
        if scope != *s {
            return Err("INVALID_REQUEST");
        }
        Ok(MaintenanceAttempt {
            scope,
            processing_start: self.processing_start.0,
            kind: self.kind.into(),
            id: self.id,
            revision: self.revision.0,
            trigger_digest: self.trigger_digest,
            snapshot_digest: self.snapshot_digest,
            view_version: self.view_version.0,
            cut: self.cut.0,
        })
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ChangeIn {
    record_id: String,
    action: MembershipAction,
}
impl From<ChangeIn> for MembershipChange {
    fn from(c: ChangeIn) -> Self {
        Self {
            record_id: c.record_id,
            action: c.action,
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ProposalIn {
    attempt: AttemptIn,
    snapshot: SnapshotIn,
    batch_id: String,
    fully_read: crate::source_json::Bounded<MembershipIn, 128>,
    additions: crate::source_json::Bounded<RecordIn, 64>,
    changes: crate::source_json::Bounded<ChangeIn, 64>,
}
impl ProposalIn {
    pub(crate) fn core(self, s: &ScopeIdentity) -> Result<MaintenanceProposal> {
        Ok(MaintenanceProposal {
            attempt: self.attempt.core(s)?,
            snapshot: self.snapshot.core(s)?,
            batch_id: self.batch_id,
            fully_read: self
                .fully_read
                .0
                .into_iter()
                .map(|m| m.core(s))
                .collect::<Result<_>>()?,
            additions: self
                .additions
                .0
                .into_iter()
                .map(RecordIn::core)
                .collect::<Result<_>>()?,
            changes: self.changes.0.into_iter().map(Into::into).collect(),
        })
    }
}
#[derive(Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Command {
    ReadMemberships {
        scope: ScopeWire,
        #[serde(rename = "processingStart")]
        processing_start: Decimal,
        cut: Decimal,
        headers: Vec<HeaderIn>,
    },
    ReadActiveMemorySnapshot {
        scope: ScopeWire,
        #[serde(rename = "processingStart")]
        processing_start: Decimal,
    },
    BeginMaintenance {
        scope: ScopeWire,
        snapshot: SnapshotIn,
        kind: Kind,
        #[serde(rename = "attemptId")]
        attempt_id: String,
        identity: IdentityIn,
    },
    ReadMaintenanceProgress {
        scope: ScopeWire,
        #[serde(rename = "processingStart")]
        processing_start: Decimal,
        kind: Kind,
    },
    ReadMaintenanceAttempt {
        scope: ScopeWire,
        #[serde(rename = "processingStart")]
        processing_start: Decimal,
        kind: Kind,
        #[serde(rename = "attemptId")]
        attempt_id: String,
    },
    FailMaintenance {
        scope: ScopeWire,
        attempt: AttemptIn,
    },
    PublishMaintenance {
        scope: ScopeWire,
        proposal: ProposalIn,
    },
    ReadMaintenanceBatch {
        scope: ScopeWire,
        #[serde(rename = "processingStart")]
        processing_start: Decimal,
        #[serde(rename = "batchId")]
        batch_id: String,
        #[serde(rename = "expectedDigest")]
        expected_digest: String,
    },
}
fn kind(k: RecordKind) -> &'static str {
    match k {
        RecordKind::Observation => "observation",
        RecordKind::Reflection => "reflection",
    }
}
pub(crate) fn positioned(r: &PositionedRecord) -> Value {
    json!({"header":header_value(&r.header),"birthWindow":Decimal(r.birth_window),"bounds":bounds(&r.bounds),"origin":r.origin})
}
fn membership(m: &RecordMembership) -> Value {
    json!({"record":positioned(&m.record),"state":match m.state{MembershipState::Active=>"active",MembershipState::Removed=>"removed",MembershipState::ArchivedByReset=>"archived_by_reset",MembershipState::NotYetInWindow=>"not_yet_in_window"},"event":m.event.as_ref().map(|e|json!({"batchId":e.batch_id,"revision":Decimal(e.revision),"ordinal":e.ordinal.to_string(),"action":e.action}))})
}
pub(crate) fn snapshot(s: &ActiveMemorySnapshot) -> Value {
    json!({"scope":scope_value(&s.scope),"processingStart":Decimal(s.processing_start),"cut":Decimal(s.cut),"viewVersion":Decimal(s.view_version),"active":s.active.iter().map(positioned).collect::<Vec<_>>()})
}
fn attempt(a: &MaintenanceAttempt) -> Value {
    json!({"scope":scope_value(&a.scope),"processingStart":Decimal(a.processing_start),"kind":kind(a.kind),"id":a.id,"revision":Decimal(a.revision),"triggerDigest":a.trigger_digest,"snapshotDigest":a.snapshot_digest,"viewVersion":Decimal(a.view_version),"cut":Decimal(a.cut)})
}
fn progress(p: &MaintenanceProgress) -> Value {
    json!({"attempt":attempt(&p.attempt),"outcome":p.outcome,"batchId":p.batch_id})
}
fn batch(b: &MaintenanceBatch) -> Value {
    json!({"batchId":b.batch_id,"digest":b.digest,"attempt":attempt(&b.attempt),"beforeVersion":Decimal(b.before_version),"afterVersion":Decimal(b.after_version),"committedRevision":Decimal(b.committed_revision),"addedIds":b.added_ids,"changes":b.changes.iter().map(|c|json!({"recordId":c.record_id,"action":c.action})).collect::<Vec<_>>(),"outcome":b.outcome})
}
pub(crate) fn execute(path: &Path, c: Command) -> Result<String> {
    use crate::runtime_store::stage_code as code;
    let (operation, scope, result) = match c {
        Command::ReadMemberships {
            scope,
            processing_start,
            cut,
            headers,
        } => {
            let scope: ScopeIdentity = scope.into();
            let headers = headers
                .into_iter()
                .map(|h| {
                    let h = h.core()?;
                    if h.scope != scope {
                        return Err("INVALID_REQUEST");
                    }
                    Ok(h)
                })
                .collect::<Result<Vec<_>>>()?;
            let s = MemoryStore::open_managed_read_only(path, scope).map_err(code)?;
            let v = s
                .read_memberships(processing_start.0, cut.0, &headers)
                .map_err(code)?;
            (
                "read_memberships",
                scope_value(s.scope()),
                json!(v.iter().map(membership).collect::<Vec<_>>()),
            )
        }
        Command::ReadActiveMemorySnapshot {
            scope,
            processing_start,
        } => {
            let s = MemoryStore::open_managed_read_only(path, scope.into()).map_err(code)?;
            let v = s
                .read_active_memory_snapshot(processing_start.0)
                .map_err(code)?;
            (
                "read_active_memory_snapshot",
                scope_value(s.scope()),
                snapshot(&v),
            )
        }
        Command::BeginMaintenance {
            scope,
            snapshot,
            kind,
            attempt_id,
            identity,
        } => {
            let scope: ScopeIdentity = scope.into();
            let snap = snapshot.core(&scope)?;
            let mut s = MemoryStore::open_managed(path, scope).map_err(code)?;
            let v = s
                .begin_maintenance(&snap, kind.into(), &attempt_id, &identity.into())
                .map_err(code)?;
            ("begin_maintenance", scope_value(s.scope()), attempt(&v))
        }
        Command::ReadMaintenanceProgress {
            scope,
            processing_start,
            kind,
        } => {
            let s = MemoryStore::open_managed_read_only(path, scope.into()).map_err(code)?;
            let v = s
                .read_maintenance_progress(processing_start.0, kind.into())
                .map_err(code)?;
            (
                "read_maintenance_progress",
                scope_value(s.scope()),
                v.as_ref().map(progress).unwrap_or(Value::Null),
            )
        }
        Command::ReadMaintenanceAttempt {
            scope,
            processing_start,
            kind,
            attempt_id,
        } => {
            let s = MemoryStore::open_managed_read_only(path, scope.into()).map_err(code)?;
            let v = s
                .read_maintenance_attempt(processing_start.0, kind.into(), &attempt_id)
                .map_err(code)?;
            (
                "read_maintenance_attempt",
                scope_value(s.scope()),
                v.as_ref().map(progress).unwrap_or(Value::Null),
            )
        }
        Command::FailMaintenance { scope, attempt } => {
            let scope: ScopeIdentity = scope.into();
            let a = attempt.core(&scope)?;
            let mut s = MemoryStore::open_managed(path, scope).map_err(code)?;
            let v = s.fail_maintenance(&a).map_err(code)?;
            ("fail_maintenance", scope_value(s.scope()), progress(&v))
        }
        Command::PublishMaintenance { scope, proposal } => {
            let scope: ScopeIdentity = scope.into();
            let p = proposal.core(&scope)?;
            let mut s = MemoryStore::open_managed(path, scope).map_err(code)?;
            let v = s.publish_maintenance(&p).map_err(code)?;
            ("publish_maintenance", scope_value(s.scope()), batch(&v))
        }
        Command::ReadMaintenanceBatch {
            scope,
            processing_start,
            batch_id,
            expected_digest,
        } => {
            let s = MemoryStore::open_managed_read_only(path, scope.into()).map_err(code)?;
            let v = s
                .read_maintenance_batch(processing_start.0, &batch_id, &expected_digest)
                .map_err(code)?;
            (
                "read_maintenance_batch",
                scope_value(s.scope()),
                v.as_ref().map(batch).unwrap_or(Value::Null),
            )
        }
    };
    crate::runtime_store::reply(
        json!({"wireVersion":2,"status":"ok","operation":operation,"scope":scope,"result":result}),
    )
}
