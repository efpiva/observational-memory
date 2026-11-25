//! Checkpoint-driven selection. Arrival revision is never source order.
use super::*;

fn successor(a: &AdmissionTarget, b: &AdmissionTarget) -> bool {
    let x = &a.terminal;
    let y = &b.admission.anchor;
    x.native_generation.is_some()
        && x.native_generation == y.native_generation
        && y.effective_parent_id.as_ref() == Some(&x.entry_id)
        && x.entry_id != y.entry_id
        && x.sequence
            .and_then(|n| n.checked_add(1))
            .is_some_and(|n| Some(n) == y.sequence)
        && x.message_position
            .and_then(|n| n.checked_add(1))
            .is_some_and(|n| Some(n) == y.message_position)
}

/// Metadata only. Indexed seeks are bounded independently of the committed
/// prefix. The caller must reprove this selection before hydration.
pub(super) fn select(
    c: &Connection,
    key: &str,
    route: &Route,
    p: &StageProgress,
) -> Result<InstalledObserverSelection> {
    let b = &route.boundary;
    if frontier::conflicted(c, key)? {
        return Ok(InstalledObserverSelection::UnsupportedPendingDelivery);
    }
    let previous = if p.revision == 0 {
        None
    } else {
        Some(read_receipt(c, key, p.revision)?.target)
    };
    let selected = if let Some(previous) = &previous {
        // Parent identity has an index. A repeated parent was durably marked
        // conflicting in the capture transaction, including late arrivals.
        let mut stmt = c.prepare(
            "SELECT captured_revision FROM delivery_order WHERE scope=?1 AND parent=?2 LIMIT 2",
        )?;
        let rows = stmt
            .query_map(params![key, previous.terminal.entry_id], |r| {
                r.get::<_, u64>(0)
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        if rows.len() > 1 {
            return Ok(InstalledObserverSelection::UnsupportedPendingDelivery);
        }
        if let Some(rev) = rows.first() {
            let target = frontier::target(c, key, *rev, &b.capture_scope)?;
            if successor(previous, &target) {
                Some((*rev, target))
            } else {
                None
            }
        } else {
            None
        }
    } else {
        // Never skip an earlier retained delivery to adopt the activation cut.
        let first: Option<u64> = c.query_row("SELECT recorded_revision FROM admission_targets WHERE scope=?1 AND capture_format IS NOT NULL ORDER BY recorded_revision LIMIT 1", [key], |r|r.get(0)).optional()?;
        if first != Some(b.recorded_revision) {
            return Ok(InstalledObserverSelection::UnsupportedPendingDelivery);
        }
        let target = frontier::target(c, key, b.recorded_revision, &b.capture_scope)?;
        if target != b.target {
            return Err(StoreError::InvalidStoredData);
        }
        Some((b.recorded_revision, target))
    };
    let Some((rev, target)) = selected else {
        let unexamined: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM delivery_order WHERE owner_locator=?1 AND pending=1)",
            [NativeSessionLocator::from_scope(&b.capture_scope).key()?],
            |r| r.get(0),
        )?;
        return Ok(if unexamined {
            InstalledObserverSelection::UnsupportedPendingDelivery
        } else {
            InstalledObserverSelection::Drained
        });
    };
    if frontier::pending_not_after(c, key, rev, previous.as_ref().unwrap_or(&b.target))? {
        return Ok(InstalledObserverSelection::UnsupportedPendingDelivery);
    }
    let already: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM accepted_receipts WHERE scope=?1 AND captured_revision=?2)",
        params![key, rev as i64],
        |r| r.get(0),
    )?;
    let pending: bool = c.query_row(
        "SELECT pending FROM delivery_order WHERE scope=?1 AND captured_revision=?2",
        params![key, rev as i64],
        |r| r.get(0),
    )?;
    if already || !pending {
        return Err(StoreError::InvalidStoredData);
    }
    let StageCursor::Observer {
        captured_revision: after,
    } = p.cursor
    else {
        return Err(StoreError::InvalidStoredData);
    };
    Ok(InstalledObserverSelection::Ready(
        InstalledObserverBinding {
            owner: MemoryOwnerBinding {
                owner: b.owner.clone(),
                active_window: b.window,
            },
            scope: b.capture_scope.clone(),
            processing_start: p.processing_start,
            expected_stage_revision: p.revision,
            after_revision: after,
            captured_revision: rev,
            target,
            capture_format: CAPTURE_FORMAT.into(),
        },
    ))
}

/// Only called with a selection proven in this same transaction/snapshot.
pub(super) fn hydrate(
    c: &Connection,
    key: &str,
    binding: &InstalledObserverBinding,
    max_bytes: usize,
) -> Result<ObserverInput> {
    let capture = runtime::captured_exact(
        c,
        key,
        &binding.scope,
        &binding.target.advancement_id,
        revision(c, key)?,
    )?
    .ok_or(StoreError::InvalidStoredData)?;
    if capture.recorded_revision != binding.captured_revision
        || capture.target != binding.target
        || capture.capture_format != binding.capture_format
    {
        return Err(StoreError::InvalidStoredData);
    }
    let mut messages = accepted_messages(&binding.scope, &capture)?;
    for message in &mut messages {
        message.position.item = next_revision(binding.expected_stage_revision)?;
    }
    let input = ObserverInput {
        scope: binding.scope.clone(),
        processing_start: binding.processing_start,
        expected_stage_revision: binding.expected_stage_revision,
        after_revision: binding.after_revision,
        captured_revision: capture.recorded_revision,
        target: capture.target,
        messages,
        max_bytes,
    };
    bounded_encoding(&input, max_bytes)?;
    Ok(input)
}
