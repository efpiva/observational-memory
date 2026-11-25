//! Saved input is examined in durable OM read order, not native chronology.
use super::*;

/// Metadata only. Indexed seeks are bounded independently of the committed
/// prefix. The caller must reprove this selection before hydration.
pub(super) fn select(
    c: &Connection,
    key: &str,
    route: &Route,
    p: &StageProgress,
) -> Result<InstalledObserverSelection> {
    let b = &route.boundary;
    if p.revision == 0 {
        // Never skip an earlier retained delivery to adopt the activation cut.
        let first: Option<u64> = c.query_row("SELECT recorded_revision FROM admission_targets WHERE scope=?1 AND capture_format IS NOT NULL ORDER BY recorded_revision LIMIT 1", [key], |r|r.get(0)).optional()?;
        if first != Some(b.recorded_revision) {
            return Ok(InstalledObserverSelection::UnsupportedPendingDelivery);
        }
    }
    // Route validation binds this exact scope to the initial active window.
    // Pending membership also covers old stores whose receipts were committed
    // in native order and thus have nonmonotonic capture revisions.
    let rev: Option<u64> = c.query_row(
        "SELECT captured_revision FROM delivery_order WHERE scope=?1 AND pending=1 ORDER BY captured_revision LIMIT 1",
        [key], |r| r.get(0),
    ).optional()?;
    let Some(rev) = rev else {
        // A foreign generation's pending wake must not be reported as drained.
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
    let target = frontier::target(c, key, rev, &b.capture_scope)?;
    if p.revision == 0 && (rev != b.recorded_revision || target != b.target) {
        return Err(StoreError::InvalidStoredData);
    }
    let already: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM accepted_receipts WHERE scope=?1 AND captured_revision=?2)",
        params![key, rev as i64],
        |r| r.get(0),
    )?;
    if already {
        return Err(StoreError::InvalidStoredData);
    }
    // Malformed single-turn identity is not a cross-turn conflict. Save/ACK it,
    // but refuse examination of this unit without poisoning earlier work.
    if target.admission.anchor.entry_id == target.terminal.entry_id {
        return held_unit(c, key, b);
    }
    if b.history {
        let link = route
            .history
            .as_ref()
            .ok_or(StoreError::InvalidStoredData)?;
        let d = &link.storage.descriptor;
        let overlap: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM historical_entries WHERE scope=?1 AND import_id=?2 AND native_entry_id IN (?3,?4))",
            params![scope_key(&d.scope)?,d.import_id,target.admission.anchor.entry_id,target.terminal.entry_id],
            |r| r.get(0),
        )?;
        if overlap {
            // Possible sealed-prefix overlap is not an installed disposition.
            return held_unit(c, key, b);
        }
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

/// A proven same-scope unit hold does not revoke prior committed observations.
/// Only an actually eligible common Reflector page permits the existing positive
/// handoff status. Other unsupported routes never enter this path.
fn held_unit(c: &Connection, key: &str, b: &Activation) -> Result<InstalledObserverSelection> {
    let prior = owner_reflector::prepare(
        c,
        &b.capture_scope,
        key,
        &MemoryOwnerBinding {
            owner: b.owner.clone(),
            active_window: b.window,
        },
        1,
        MAX_REFLECTOR_INPUT_BYTES,
    )?;
    Ok(if prior.headers().is_empty() {
        InstalledObserverSelection::UnsupportedPendingDelivery
    } else {
        InstalledObserverSelection::PendingReflector
    })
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
