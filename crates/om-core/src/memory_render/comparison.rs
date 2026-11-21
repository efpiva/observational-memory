//! Hypothetical pressure only. Supplied support is not the historical replacement
//! graph, an examination witness, policy acceptance, freshness or publication authority.
use super::*;

#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct MemoryPressureSummary {
    pub text_sha256: String,
    pub emitted_bytes: usize,
    pub estimated_tokens: usize,
    /// Presentation order, observations then reflections.
    pub selected_ids: Vec<String>,
}
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct MaintenancePressureComparison {
    pub identity: CapturedMemoryIdentity,
    pub proposal_digest: String,
    pub target_tokens: u64,
    pub renderer_version: &'static str,
    pub estimator_version: &'static str,
    pub before: MemoryPressureSummary,
    pub after: MemoryPressureSummary,
    pub before_excess: u64,
    pub after_excess: u64,
    pub no_worse: bool,
}
protected_debug!(MemoryPressureSummary, MaintenancePressureComparison);

fn validate_membership(s: &ActiveMemorySnapshot, m: &RecordMembership) -> Result<()> {
    let expected = match &m.event {
        None if m.record.birth_window == s.processing_start => MembershipState::Active,
        None => MembershipState::ArchivedByReset,
        Some(e) => {
            valid(validate_action(&e.action))?;
            if !valid_id(&e.batch_id)
                || e.ordinal >= MAX_MEMBERSHIP_CHANGES
                || e.revision <= m.record.header.created_revision
                || e.revision <= s.processing_start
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

// Private size-only envelope matches the existing full renderer's encoded cost.
// This is still bound to the baseline, not a fabricated successor current view.
#[derive(Serialize)]
struct PressureEnvelope<'a> {
    identity: &'a CapturedMemoryIdentity,
    renderer_version: &'static str,
    estimator_version: &'static str,
    text: &'a str,
    #[serde(flatten)]
    summary: &'a MemoryPressureSummary,
}
fn summarize(
    rows: Vec<DisplayRow<'_>>,
    identity: &CapturedMemoryIdentity,
) -> Result<MemoryPressureSummary> {
    let (text, summary) = render_rows(rows)?;
    bounded(
        &PressureEnvelope {
            identity,
            renderer_version: MEMORY_RENDERER_VERSION,
            estimator_version: MEMORY_ESTIMATOR_VERSION,
            text: &text,
            summary: &summary,
        },
        MAX_MEMORY_RENDER_BYTES,
    )?;
    Ok(summary)
}

/// Compare a complete captured view with explicitly proposed changes. Worsening
/// pressure is a successful computation with `no_worse: false`, not a refusal.
/// No store access, source progress, examination, policy or persistence permission
/// is provided. Publication must independently validate its complete stored graph.
pub fn compare_maintenance(
    input: &CapturedMemoryInput,
    proposal: &MaintenanceProposal,
    support_bodies: &[BoundRecord],
    target_tokens: u64,
) -> Result<MaintenancePressureComparison> {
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
    // Includes repeated snapshots, support metadata and bodies, before payload
    // validation, canonical digest work, or retaining any proportional content.
    bounded(
        &(input, proposal, support_bodies, target_tokens),
        MAX_MEMORY_RENDER_BYTES,
    )?;
    if proposal.snapshot != input.snapshot || support_bodies.len() != proposal.fully_read.len() {
        return Err(MemoryRenderError::InvalidInput);
    }
    let mut addition_text = 0;
    let mut addition_bytes = 0;
    for r in &proposal.additions {
        addition_text += r.text.len();
        addition_bytes += encoded_size(r, MAX_APPEND_ENCODED_BYTES)
            .map_err(|_| MemoryRenderError::LimitExceeded)?;
    }
    if addition_text > MAX_APPEND_TEXT_BYTES || addition_bytes > MAX_APPEND_ENCODED_BYTES {
        return Err(MemoryRenderError::LimitExceeded);
    }
    valid(validate_proposal(proposal, &input.snapshot.scope))?;
    let current = candidates(input)?;
    let identity = identity(&input.snapshot)?;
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
        validate_position(&input.snapshot, p)?;
        validate_body(p, b)?;
        validate_membership(&input.snapshot, m)?;
        if let Some(&(existing, body)) = known.get(id) {
            if existing != p || body != b || m.state != MembershipState::Active {
                return Err(MemoryRenderError::InvalidInput);
            }
        } else if m.state == MembershipState::Active {
            return Err(MemoryRenderError::InvalidInput);
        }
        let coordinate = (p.header.created_revision, p.header.append_ordinal);
        if coordinates
            .insert(coordinate, id)
            .is_some_and(|prior| prior != id)
        {
            return Err(MemoryRenderError::InvalidInput);
        }
        known.insert(id, (p, b));
        inventory.insert(id, (m, b));
    }
    let mut added = BTreeSet::new();
    let mut used = BTreeSet::new();
    let mut bounds = Vec::with_capacity(proposal.additions.len());
    for r in &proposal.additions {
        if known.contains_key(r.id.as_str()) || !added.insert(r.id.as_str()) {
            return Err(MemoryRenderError::InvalidInput);
        }
        let (parents, _) = memory_parents(&r.derivation).ok_or(MemoryRenderError::InvalidInput)?;
        let mut start = None;
        let mut end = None;
        for id in parents {
            let (m, _) = inventory
                .get(id.as_str())
                .ok_or(MemoryRenderError::InvalidInput)?;
            used.insert(id.as_str());
            start = Some(start.map_or(m.record.bounds.start, |s: SourcePosition| {
                s.min(m.record.bounds.start)
            }));
            end = Some(end.map_or(m.record.bounds.end, |e: SourcePosition| {
                e.max(m.record.bounds.end)
            }));
        }
        bounds.push(SourceBounds {
            start: start.ok_or(MemoryRenderError::InvalidInput)?,
            end: end.ok_or(MemoryRenderError::InvalidInput)?,
        });
    }
    let mut removed = BTreeSet::new();
    let mut restored = Vec::new();
    for ch in &proposal.changes {
        let (m, b) = inventory
            .get(ch.record_id.as_str())
            .ok_or(MemoryRenderError::InvalidInput)?;
        used.insert(ch.record_id.as_str());
        match &ch.action {
            MembershipAction::Remove { replacements, .. } => {
                if m.state != MembershipState::Active {
                    return Err(MemoryRenderError::InvalidInput);
                }
                removed.insert(ch.record_id.as_str());
                // Presence/kind only. Complete replacement chains and removal
                // eligibility are intentionally left to unchanged publication.
                for id in replacements {
                    if !added.contains(id.as_str()) {
                        if !inventory.contains_key(id.as_str()) {
                            return Err(MemoryRenderError::InvalidInput);
                        }
                        used.insert(id.as_str());
                    }
                }
            }
            MembershipAction::Restore { .. } => {
                if !matches!(
                    m.state,
                    MembershipState::Removed | MembershipState::ArchivedByReset
                ) {
                    return Err(MemoryRenderError::InvalidInput);
                }
                restored.push(DisplayRow::from((&m.record, *b)));
            }
        }
    }
    if used.len() != inventory.len() {
        return Err(MemoryRenderError::InvalidInput);
    }
    let count = current.len() - removed.len() + restored.len() + proposal.additions.len();
    if count > MAX_ACTIVE_RECORDS {
        return Err(MemoryRenderError::LimitExceeded);
    }
    let before = summarize(
        current.iter().copied().map(DisplayRow::from).collect(),
        &identity,
    )?;
    let mut after_rows = Vec::with_capacity(count);
    after_rows.extend(
        current
            .into_iter()
            .filter(|(p, _)| !removed.contains(p.header.id.as_str()))
            .map(DisplayRow::from),
    );
    after_rows.extend(restored);
    after_rows.extend(proposal.additions.iter().zip(&bounds).enumerate().map(
        |(ordinal, (record, bounds))| DisplayRow {
            record,
            bounds,
            order: RowOrder::Pending(ordinal),
        },
    ));
    let after = summarize(after_rows, &identity)?;
    let before_excess = (before.estimated_tokens as u64).saturating_sub(target_tokens);
    let after_excess = (after.estimated_tokens as u64).saturating_sub(target_tokens);
    let result = MaintenancePressureComparison {
        identity,
        proposal_digest: valid(maintenance_proposal_digest(proposal))?,
        target_tokens,
        renderer_version: MEMORY_RENDERER_VERSION,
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
