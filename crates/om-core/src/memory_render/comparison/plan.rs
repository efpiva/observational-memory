//! Shared hypothetical row planning. Not a complete replacement graph validator.
use super::*;

pub(super) struct PressureMember<'a, B> {
    pub state: &'a MembershipState,
    pub row: DisplayRow<'a, B>,
}
pub(super) struct ChangePlan<'a, B> {
    pub bounds: Vec<B>,
    pub removed: BTreeSet<&'a str>,
    pub restored: Vec<DisplayRow<'a, B>>,
}
pub(super) fn checked_count(
    current: usize,
    removed: usize,
    restored: usize,
    added: usize,
) -> Result<usize> {
    let count = current
        .checked_sub(removed)
        .ok_or(MemoryRenderError::InvalidInput)?
        + restored
        + added;
    if count > MAX_ACTIVE_RECORDS {
        return Err(MemoryRenderError::LimitExceeded);
    }
    Ok(count)
}
pub(super) fn plan_changes<'a, B>(
    known: &BTreeSet<&str>,
    inventory: &BTreeMap<&'a str, PressureMember<'a, B>>,
    additions: &'a [MemoryRecord],
    changes: &'a [MembershipChange],
    union: impl Fn(Vec<&B>) -> B,
) -> Result<ChangePlan<'a, B>> {
    let mut added = BTreeSet::new();
    let mut used = BTreeSet::new();
    let mut bounds = Vec::with_capacity(additions.len());
    for r in additions {
        if known.contains(r.id.as_str()) || !added.insert(r.id.as_str()) {
            return Err(MemoryRenderError::InvalidInput);
        }
        let (parents, _) = memory_parents(&r.derivation).ok_or(MemoryRenderError::InvalidInput)?;
        let mut spans = Vec::with_capacity(parents.len());
        for id in parents {
            let m = inventory
                .get(id.as_str())
                .ok_or(MemoryRenderError::InvalidInput)?;
            used.insert(id.as_str());
            spans.push(m.row.bounds);
        }
        if spans.is_empty() {
            return Err(MemoryRenderError::InvalidInput);
        }
        bounds.push(union(spans));
    }
    let mut removed = BTreeSet::new();
    let mut restored = Vec::new();
    for ch in changes {
        let m = inventory
            .get(ch.record_id.as_str())
            .ok_or(MemoryRenderError::InvalidInput)?;
        used.insert(ch.record_id.as_str());
        match &ch.action {
            MembershipAction::Remove { replacements, .. } => {
                if *m.state != MembershipState::Active {
                    return Err(MemoryRenderError::InvalidInput);
                }
                removed.insert(ch.record_id.as_str());
                // Full historical replacement eligibility remains publication's job.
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
                restored.push(DisplayRow {
                    record: m.row.record,
                    bounds: m.row.bounds,
                    order: m.row.order,
                });
            }
        }
    }
    if used.len() != inventory.len() {
        return Err(MemoryRenderError::InvalidInput);
    }
    Ok(ChangePlan {
        bounds,
        removed,
        restored,
    })
}
