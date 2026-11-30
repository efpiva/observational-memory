//! Shared owner view codec. Owner identity is never a source scope.
#[cfg(test)]
#[path = "owner_memory_wire_tests.rs"]
mod tests;
use crate::{
    installed_intake_wire::{owner, OwnerIn},
    installed_stage_wire::{header, Header},
    source_json::Bounded,
    stage_store_wire::{Decimal, RecordIn},
};
use om_core::{memory_render::*, records::MemoryWindowId, store::*};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};
type Result<T> = std::result::Result<T, &'static str>;
fn nullable<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> std::result::Result<Option<T>, D::Error> {
    Option::<T>::deserialize(d)
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Segment {
    History,
    Accepted,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Position {
    window: Decimal,
    segment: Segment,
    item: Decimal,
    message: Decimal,
    #[serde(deserialize_with = "nullable")]
    fragment: Option<Decimal>,
}
impl Position {
    fn core(self) -> Result<OwnerSourcePosition> {
        Ok(OwnerSourcePosition {
            window: MemoryWindowId::try_from(self.window.0).map_err(|_| "INVALID_REQUEST")?,
            segment: match self.segment {
                Segment::History => OwnerSourceSegment::History,
                Segment::Accepted => OwnerSourceSegment::Accepted,
            },
            item: self.item.0,
            message: self.message.0,
            fragment: self
                .fragment
                .map(|v| usize::try_from(v.0).map_err(|_| "INVALID_REQUEST"))
                .transpose()?,
        })
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Bounds {
    start: Position,
    end: Position,
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Origin {
    Observer,
    Reflector,
    Maintenance,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Positioned {
    header: Header,
    bounds: Bounds,
    origin: Origin,
    position_digest: String,
}
impl Positioned {
    fn core(self) -> Result<PositionedOwnerRecord> {
        Ok(PositionedOwnerRecord {
            header: self.header.core()?,
            bounds: OwnerSourceBounds {
                start: self.bounds.start.core()?,
                end: self.bounds.end.core()?,
            },
            origin: match self.origin {
                Origin::Observer => om_core::membership::CreationOrigin::Observer,
                Origin::Reflector => om_core::membership::CreationOrigin::Reflector,
                Origin::Maintenance => om_core::membership::CreationOrigin::Maintenance,
            },
            position_digest: self.position_digest,
        })
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Snapshot {
    owner: OwnerIn,
    window: Decimal,
    cut: Decimal,
    view_version: Decimal,
    active: Bounded<Positioned, 4096>,
}
impl Snapshot {
    pub(crate) fn core(self) -> Result<OwnerActiveMemorySnapshot> {
        Ok(OwnerActiveMemorySnapshot {
            owner: self.owner.core(),
            window: MemoryWindowId::try_from(self.window.0).map_err(|_| "INVALID_REQUEST")?,
            cut: self.cut.0,
            view_version: self.view_version.0,
            active: self
                .active
                .0
                .into_iter()
                .map(Positioned::core)
                .collect::<Result<_>>()?,
        })
    }
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Body {
    header: Header,
    record: RecordIn,
}
pub(crate) fn position(p: &OwnerSourcePosition) -> Value {
    json!({"window":Decimal(p.window.get()),"segment":p.segment,"item":Decimal(p.item),"message":Decimal(p.message),"fragment":p.fragment.map(|v|v.to_string())})
}
pub(crate) fn positioned(p: &PositionedOwnerRecord) -> Value {
    json!({"header":header(&p.header),"bounds":{"start":position(&p.bounds.start),"end":position(&p.bounds.end)},"origin":p.origin,"positionDigest":p.position_digest})
}
pub(crate) fn snapshot(s: &OwnerActiveMemorySnapshot) -> Value {
    json!({"owner":owner(&s.owner),"window":Decimal(s.window.get()),"cut":Decimal(s.cut),"viewVersion":Decimal(s.view_version),"active":s.active.iter().map(positioned).collect::<Vec<_>>()})
}
pub(crate) fn identity(i: &CapturedOwnerMemoryIdentity) -> Value {
    json!({"owner":owner(&i.owner),"window":Decimal(i.window.get()),"cut":Decimal(i.cut),"viewVersion":Decimal(i.view_version),"snapshotDigest":i.snapshot_digest})
}
impl Body {
    pub(crate) fn core(self) -> Result<BoundOwnerRecord> {
        Ok(BoundOwnerRecord {
            header: self.header.core()?,
            record: self.record.core()?,
        })
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Attempt {
    owner: OwnerIn,
    window: Decimal,
    kind: crate::membership_store_wire::Kind,
    id: String,
    revision: Decimal,
    trigger_digest: String,
    snapshot_digest: String,
    view_version: Decimal,
    cut: Decimal,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Membership {
    record: Positioned,
    state: crate::membership_store_wire::StateIn,
    #[serde(deserialize_with = "nullable")]
    event: Option<crate::membership_store_wire::EventIn>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Proposal {
    attempt: Attempt,
    snapshot: Snapshot,
    batch_id: String,
    fully_read: Bounded<Membership, 128>,
    additions: Bounded<RecordIn, 64>,
    changes: Bounded<crate::membership_store_wire::ChangeIn, 64>,
}
impl Proposal {
    pub(crate) fn core(self) -> Result<OwnerMaintenanceProposal> {
        Ok(OwnerMaintenanceProposal {
            attempt: self.attempt.core()?,
            snapshot: self.snapshot.core()?,
            batch_id: self.batch_id,
            fully_read: self
                .fully_read
                .0
                .into_iter()
                .map(Membership::core)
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
impl Attempt {
    pub(crate) fn core(self) -> Result<OwnerMaintenanceAttempt> {
        Ok(OwnerMaintenanceAttempt {
            owner: self.owner.core(),
            window: MemoryWindowId::try_from(self.window.0).map_err(|_| "INVALID_REQUEST")?,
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
impl Membership {
    pub(crate) fn core(self) -> Result<OwnerRecordMembership> {
        Ok(OwnerRecordMembership {
            record: self.record.core()?,
            state: self.state.into(),
            event: self
                .event
                .map(crate::membership_store_wire::EventIn::core)
                .transpose()?,
        })
    }
}
pub(crate) fn attempt(a: &OwnerMaintenanceAttempt) -> Value {
    json!({"owner":owner(&a.owner),"window":Decimal(a.window.get()),"kind":match a.kind { om_core::records::RecordKind::Observation => "observation", om_core::records::RecordKind::Reflection => "reflection" },"id":a.id,"revision":Decimal(a.revision),"triggerDigest":a.trigger_digest,"snapshotDigest":a.snapshot_digest,"viewVersion":Decimal(a.view_version),"cut":Decimal(a.cut)})
}
pub(crate) fn membership(m: &OwnerRecordMembership) -> Value {
    json!({"record":positioned(&m.record),"state":match m.state { om_core::membership::MembershipState::Active=>"active",om_core::membership::MembershipState::Removed=>"removed",om_core::membership::MembershipState::ArchivedByReset=>"archived_by_reset",om_core::membership::MembershipState::NotYetInWindow=>"not_yet_in_window" },"event":m.event.as_ref().map(|e|json!({"batchId":e.batch_id,"revision":Decimal(e.revision),"ordinal":e.ordinal.to_string(),"action":e.action}))})
}
pub(crate) fn compare(
    version: u32,
    snapshot: Snapshot,
    bodies: Bounded<Body, 4096>,
    proposal: Proposal,
    support: Bounded<Body, 128>,
    target: Decimal,
) -> Result<String> {
    if version != 1 {
        return Err("INCOMPATIBLE_WIRE");
    }
    let input = CapturedOwnerMemoryInput {
        snapshot: snapshot.core()?,
        bodies: bodies
            .0
            .into_iter()
            .map(Body::core)
            .collect::<Result<_>>()?,
    };
    let proposal = proposal.core()?;
    let support = support
        .0
        .into_iter()
        .map(Body::core)
        .collect::<Result<Vec<_>>>()?;
    let r = compare_owner_maintenance(&input, &proposal, &support, target.0)
        .map_err(super::memory_view::code)?;
    let reply = serde_json::to_string(&json!({"wireVersion":1,"status":"owner_compared","result":{
        "identity":identity(&r.identity),"proposalDigest":r.proposal_digest,"targetTokens":Decimal(r.target_tokens),
        "rendererVersion":r.renderer_version,"estimatorVersion":r.estimator_version,
        "before":super::memory_view::summary(&r.before),"hypotheticalAfter":super::memory_view::summary(&r.after),
        "beforeExcess":r.before_excess,"afterExcess":r.after_excess,"noWorse":r.no_worse
    }})).map_err(|_| "NATIVE_FAILURE")?;
    if reply.len() > super::memory_view::WIRE_BYTES {
        return Err("CANNOT_FIT");
    }
    Ok(reply)
}
pub(crate) fn prepare(
    version: u32,
    s: Snapshot,
    bodies: Bounded<Body, 4096>,
    limits: Option<(usize, usize)>,
) -> Result<String> {
    if version != 1 {
        return Err("INCOMPATIBLE_WIRE");
    }
    let input = CapturedOwnerMemoryInput {
        snapshot: s.core()?,
        bodies: bodies
            .0
            .into_iter()
            .map(Body::core)
            .collect::<Result<_>>()?,
    };
    let reply = if let Some((records, bytes)) = limits {
        let r = select_owner_memory_orientation(&input, records, bytes)
            .map_err(super::memory_view::code)?;
        json!({"wireVersion":1,"status":"owner_orientation","result":{"purpose":r.purpose,"identity":identity(&r.identity),"selected":r.selected.iter().map(positioned).collect::<Vec<_>>(),"selectedTextBytes":r.selected_text_bytes,"totalCounts":r.total_counts,"selectedCounts":r.selected_counts,"omittedCounts":r.omitted_counts}})
    } else {
        let r = render_owner_current_memory(&input).map_err(super::memory_view::code)?;
        json!({"wireVersion":1,"status":"owner_rendered","result":{"identity":identity(&r.identity),"rendererVersion":r.renderer_version,"estimatorVersion":r.estimator_version,"text":r.text,"textSha256":r.text_sha256,"emittedBytes":r.emitted_bytes,"estimatedTokens":r.estimated_tokens,"selectedIds":r.selected_ids}})
    };
    let reply = serde_json::to_string(&reply).map_err(|_| "NATIVE_FAILURE")?;
    if reply.len() > super::memory_view::WIRE_BYTES {
        return Err("CANNOT_FIT");
    }
    Ok(reply)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Identity {
    owner: OwnerIn,
    window: Decimal,
    cut: Decimal,
    view_version: Decimal,
    snapshot_digest: String,
}
impl Identity {
    pub(crate) fn core(self) -> Result<CapturedOwnerMemoryIdentity> {
        Ok(CapturedOwnerMemoryIdentity {
            owner: self.owner.core(),
            window: MemoryWindowId::try_from(self.window.0).map_err(|_| "INVALID_REQUEST")?,
            cut: self.cut.0,
            view_version: self.view_version.0,
            snapshot_digest: self.snapshot_digest,
        })
    }
}
