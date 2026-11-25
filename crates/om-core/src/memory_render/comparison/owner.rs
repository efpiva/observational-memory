//! Exact owner-bound, pure hypothetical comparison. No persistence or authorization.
use super::*;
use crate::memory_render::owner::{
    candidates, identity, validate_bound_body, validate_position_in, OWNER_PREAMBLE,
};

#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct OwnerMaintenanceProposal {
    pub attempt: OwnerMaintenanceAttempt,
    pub snapshot: OwnerActiveMemorySnapshot,
    pub batch_id: String,
    /// Supplied exact full reads, not proof of model delivery.
    pub fully_read: Vec<OwnerRecordMembership>,
    pub additions: Vec<MemoryRecord>,
    pub changes: Vec<MembershipChange>,
}
pub type OwnerMaintenancePressureComparison =
    MaintenancePressureComparison<CapturedOwnerMemoryIdentity>;
protected_debug!(OwnerMaintenanceProposal, OwnerMaintenancePressureComparison);

fn membership(s: &OwnerActiveMemorySnapshot, m: &OwnerRecordMembership) -> Result<()> {
    // Window IDs must never be compared to graph revisions.
    let expected = match &m.event {
        None if m.record.header.birth_window == s.window => MembershipState::Active,
        None => MembershipState::ArchivedByReset,
        Some(e) => {
            valid(validate_action(&e.action))?;
            if !valid_id(&e.batch_id)
                || e.ordinal >= MAX_MEMBERSHIP_CHANGES
                || e.revision <= m.record.header.created_revision
                || e.revision > s.cut
                || e.revision > s.view_version
            {
                return Err(MemoryRenderError::InvalidInput);
            }
            match e.action {
                MembershipAction::Remove { .. } => MembershipState::Removed,
                MembershipAction::Restore { .. } => MembershipState::Active,
            }
        }
    };
    if m.state != expected {
        return Err(MemoryRenderError::InvalidInput);
    }
    Ok(())
}

/// Exact bounded commitment shared by comparison and structural persistence.
/// Computing it is not evidence of delivery, comparison or publication authority.
pub fn owner_maintenance_proposal_digest(proposal: &OwnerMaintenanceProposal) -> Result<String> {
    bounded(proposal, MAX_MEMORY_RENDER_BYTES)?;
    let identity = identity(&proposal.snapshot)?;
    bounded(&(&identity, proposal), MAX_MEMORY_RENDER_BYTES)?;
    let encoded =
        serde_json::to_vec(&(&identity, proposal)).map_err(|_| MemoryRenderError::Encoding)?;
    let mut digest = Sha256::new();
    digest.update(b"om-owner-maintenance-comparison-proposal-v1\0");
    digest.update(encoded);
    Ok(format!("{:x}", digest.finalize()))
}

/// Compare complete canonical pre/post memory. Supplied metadata is not certified
/// absence, freshness, examination, semantic preservation or publication authority.
pub fn compare_owner_maintenance(
    input: &CapturedOwnerMemoryInput,
    proposal: &OwnerMaintenanceProposal,
    support_bodies: &[BoundOwnerRecord],
    target_tokens: u64,
) -> Result<OwnerMaintenancePressureComparison> {
    if input.snapshot.active.len() > MAX_ACTIVE_RECORDS
        || input.bodies.len() > MAX_ACTIVE_RECORDS
        || proposal.snapshot.active.len() > MAX_ACTIVE_RECORDS
        || proposal.fully_read.len() > MAX_MEMBERSHIP_INPUTS
        || support_bodies.len() > MAX_MEMBERSHIP_INPUTS
        || proposal.additions.len() > MAX_APPEND_RECORDS
        || proposal.changes.len() > MAX_MEMBERSHIP_CHANGES
    {
        return Err(MemoryRenderError::LimitExceeded);
    }
    if target_tokens == 0 || target_tokens > i64::MAX as u64 {
        return Err(MemoryRenderError::InvalidInput);
    }
    bounded(
        &(input, proposal, support_bodies, target_tokens),
        MAX_MEMORY_RENDER_BYTES,
    )?;
    let s = &input.snapshot;
    let a = &proposal.attempt;
    let identity = identity(s)?;
    let hash_valid = |s: &str| {
        s.len() == 64
            && s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    };
    if proposal.snapshot != *s
        || support_bodies.len() != proposal.fully_read.len()
        || a.owner != s.owner
        || a.window != s.window
        || a.cut != s.cut
        || a.view_version != s.view_version
        || a.snapshot_digest != identity.snapshot_digest
        || !valid_id(&a.id)
        || !valid_id(&proposal.batch_id)
        || a.revision == 0
        || a.revision > i64::MAX as u64
        || !hash_valid(&a.trigger_digest)
    {
        return Err(MemoryRenderError::InvalidInput);
    }
    let current = candidates(input)?;
    let mut known = BTreeMap::new();
    let mut coordinates = BTreeMap::new();
    for &(p, b) in &current {
        known.insert(p.header.id.as_str(), (p, b));
        coordinates.insert(
            (p.header.created_revision, p.header.append_ordinal),
            p.header.id.as_str(),
        );
    }
    let mut bodies = BTreeMap::new();
    for b in support_bodies {
        if bodies.insert(b.header.id.as_str(), b).is_some() {
            return Err(MemoryRenderError::InvalidInput);
        }
    }
    let mut inventory = BTreeMap::new();
    for m in &proposal.fully_read {
        let p = &m.record;
        let id = p.header.id.as_str();
        let b = *bodies.get(id).ok_or(MemoryRenderError::InvalidInput)?;
        validate_position_in(s, p)?;
        validate_bound_body(p, b)?;
        membership(s, m)?;
        if p.header.kind != a.kind {
            return Err(MemoryRenderError::InvalidInput);
        }
        if let Some(&(existing, body)) = known.get(id) {
            if existing != p || body != b || m.state != MembershipState::Active {
                return Err(MemoryRenderError::InvalidInput);
            }
        } else if m.state == MembershipState::Active {
            return Err(MemoryRenderError::InvalidInput);
        }
        if coordinates
            .insert((p.header.created_revision, p.header.append_ordinal), id)
            .is_some_and(|prior| prior != id)
        {
            return Err(MemoryRenderError::InvalidInput);
        }
        known.insert(id, (p, b));
        if inventory
            .insert(
                id,
                PressureMember {
                    state: &m.state,
                    row: DisplayRow {
                        record: &b.record,
                        bounds: &p.bounds,
                        order: RowOrder::Committed(
                            p.header.created_revision,
                            p.header.append_ordinal,
                        ),
                    },
                },
            )
            .is_some()
        {
            return Err(MemoryRenderError::InvalidInput);
        }
    }
    let mut text = 0;
    let mut bytes = 0;
    for r in &proposal.additions {
        text += r.text.len();
        bytes += encoded_size(r, MAX_APPEND_ENCODED_BYTES)
            .map_err(|_| MemoryRenderError::LimitExceeded)?;
        if text > MAX_APPEND_TEXT_BYTES || bytes > MAX_APPEND_ENCODED_BYTES {
            return Err(MemoryRenderError::LimitExceeded);
        }
    }
    for r in &proposal.additions {
        valid(validate_record(r))?;
        if r.kind() != a.kind
            || !matches!(
                r.derivation,
                Derivation::ConsolidatedObservation { .. }
                    | Derivation::ConsolidatedReflection { .. }
            )
        {
            return Err(MemoryRenderError::InvalidInput);
        }
        let (parents, _) = memory_parents(&r.derivation).ok_or(MemoryRenderError::InvalidInput)?;
        if parents.len() < 2 || parents.iter().collect::<BTreeSet<_>>().len() != parents.len() {
            return Err(MemoryRenderError::InvalidInput);
        }
    }
    let mut changed = BTreeSet::new();
    for ch in &proposal.changes {
        valid(validate_action(&ch.action))?;
        if !valid_id(&ch.record_id) || !changed.insert(&ch.record_id) {
            return Err(MemoryRenderError::InvalidInput);
        }
    }
    let ChangePlan {
        bounds,
        removed,
        restored,
    } = plan_changes(
        &known.keys().copied().collect(),
        &inventory,
        &proposal.additions,
        &proposal.changes,
        |bounds| OwnerSourceBounds {
            start: bounds.iter().map(|b| b.start).min().unwrap(),
            end: bounds.iter().map(|b| b.end).max().unwrap(),
        },
    )?;
    let count = checked_count(
        current.len(),
        removed.len(),
        restored.len(),
        proposal.additions.len(),
    )?;
    fn row<'a>(
        (p, b): (&'a PositionedOwnerRecord, &'a BoundOwnerRecord),
    ) -> DisplayRow<'a, OwnerSourceBounds> {
        DisplayRow {
            record: &b.record,
            bounds: &p.bounds,
            order: RowOrder::Committed(p.header.created_revision, p.header.append_ordinal),
        }
    }
    let before = summarize_in(
        current.iter().copied().map(row).collect(),
        &identity,
        OWNER_MEMORY_RENDERER_VERSION,
        OWNER_PREAMBLE,
    )?;
    let mut rows = Vec::with_capacity(count);
    rows.extend(
        current
            .into_iter()
            .filter(|(p, _)| !removed.contains(p.header.id.as_str()))
            .map(row),
    );
    rows.extend(restored);
    rows.extend(proposal.additions.iter().zip(&bounds).enumerate().map(
        |(ordinal, (record, bounds))| DisplayRow {
            record,
            bounds,
            order: RowOrder::Pending(ordinal),
        },
    ));
    let after = summarize_in(
        rows,
        &identity,
        OWNER_MEMORY_RENDERER_VERSION,
        OWNER_PREAMBLE,
    )?;
    let before_excess = (before.estimated_tokens as u64).saturating_sub(target_tokens);
    let after_excess = (after.estimated_tokens as u64).saturating_sub(target_tokens);
    // Bind exact finalized proposal and captured identity, not a fabricated next snapshot.
    let proposal_digest = owner_maintenance_proposal_digest(proposal)?;
    let result = OwnerMaintenancePressureComparison {
        identity,
        proposal_digest,
        target_tokens,
        renderer_version: OWNER_MEMORY_RENDERER_VERSION,
        estimator_version: MEMORY_ESTIMATOR_VERSION,
        before,
        after,
        before_excess,
        after_excess,
        no_worse: after_excess <= before_excess,
    };
    bounded(&result, MAX_MEMORY_RENDER_BYTES)?;
    Ok(result)
}
