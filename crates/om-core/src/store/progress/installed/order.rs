//! Bounded complete metadata domain. Arrival revision is never source order.
use super::*;

fn overlaps(a: Option<u64>, b: Option<u64>, c: Option<u64>, d: Option<u64>) -> bool {
    matches!((a,b,c,d), (Some(a),Some(b),Some(c),Some(d)) if a<=d && c<=b)
}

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

/// Metadata only. Complete-domain overflow refuses rather than turning a partial
/// scan into order authority. The caller must reprove this selection before hydration.
pub(super) fn select(
    c: &Connection,
    key: &str,
    route: &Route,
    p: &StageProgress,
) -> Result<InstalledObserverSelection> {
    let b = &route.boundary;
    let mut stmt = c.prepare("SELECT CASE WHEN typeof(advancement_id)='text' AND length(CAST(advancement_id AS BLOB))<=1024 THEN advancement_id END,recorded_revision,CASE WHEN typeof(payload)='text' AND length(CAST(payload AS BLOB))<=32768 THEN payload END FROM admission_targets WHERE scope=?1 AND capture_format IS NOT NULL ORDER BY recorded_revision LIMIT ?2")?;
    let candidates = stmt
        .query_map(params![key, (MAX_ORDERED_DELIVERIES + 1) as i64], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, u64>(1)?,
                r.get::<_, String>(2)?,
            ))
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    if candidates.len() > MAX_ORDERED_DELIVERIES {
        return Ok(InstalledObserverSelection::UnsupportedPendingDelivery);
    }
    let mut deliveries = Vec::new();
    for (id, rev, encoded) in candidates {
        let t: AdmissionTarget = decode(&encoded)?;
        crate::admission::validate(&t, &b.capture_scope)
            .map_err(|_| StoreError::InvalidStoredData)?;
        if id != t.advancement_id || rev == 0 || rev > revision(c, key)? {
            return Err(StoreError::InvalidStoredData);
        }
        deliveries.push((rev, t));
    }
    // Endpoints are identities, not convenient labels. A competing successor or
    // reused endpoint invalidates prepared work, even if it arrived afterwards.
    for (i, (_, a)) in deliveries.iter().enumerate() {
        if a.admission.anchor.entry_id == a.terminal.entry_id {
            return Ok(InstalledObserverSelection::UnsupportedPendingDelivery);
        }
        for (_, z) in &deliveries[..i] {
            let aa = &a.admission.anchor;
            let za = &z.admission.anchor;
            if [aa.entry_id.as_str(), a.terminal.entry_id.as_str()]
                .iter()
                .any(|id| *id == za.entry_id || *id == z.terminal.entry_id)
                || (aa.effective_parent_id.is_some()
                    && aa.effective_parent_id == za.effective_parent_id)
                || overlaps(
                    aa.sequence,
                    a.terminal.sequence,
                    za.sequence,
                    z.terminal.sequence,
                )
                || overlaps(
                    aa.message_position,
                    a.terminal.message_position,
                    za.message_position,
                    z.terminal.message_position,
                )
            {
                return Ok(InstalledObserverSelection::UnsupportedPendingDelivery);
            }
        }
    }
    // Recheck every already accepted join. Late contradictory metadata holds
    // subsequent progression but never rewrites committed examination evidence.
    let mut previous: Option<AdmissionTarget> = None;
    for ordinal in 1..=p.revision {
        let receipt = read_receipt(c, key, ordinal)?;
        let (_, target) = deliveries
            .iter()
            .find(|(r, _)| *r == receipt.captured_revision)
            .ok_or(StoreError::InvalidStoredData)?;
        if previous.as_ref().is_some_and(|a| !successor(a, target)) {
            return Err(StoreError::InvalidStoredData);
        }
        previous = Some(target.clone());
    }
    let selected = if let Some(previous) = &previous {
        let mut successors = deliveries.iter().filter(|(_, t)| successor(previous, t));
        let first = successors.next();
        if successors.next().is_some() {
            return Ok(InstalledObserverSelection::UnsupportedPendingDelivery);
        }
        first
    } else {
        // Never skip an earlier retained delivery to adopt the activation cut.
        if deliveries.first().map(|(r, _)| *r) != Some(b.recorded_revision) {
            return Ok(InstalledObserverSelection::UnsupportedPendingDelivery);
        }
        deliveries
            .iter()
            .find(|(r, t)| *r == b.recorded_revision && *t == b.target)
    };
    let Some((rev, target)) = selected else {
        let unexamined: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM scopes s JOIN admission_targets a ON a.scope=s.identity WHERE s.managed_locator=?1 AND a.capture_format IS NOT NULL AND NOT EXISTS(SELECT 1 FROM accepted_receipts r WHERE r.scope=a.scope AND r.captured_revision=a.recorded_revision))", [NativeSessionLocator::from_scope(&b.capture_scope).key()?], |r| r.get(0))?;
        return Ok(if unexamined {
            InstalledObserverSelection::UnsupportedPendingDelivery
        } else {
            InstalledObserverSelection::Drained
        });
    };
    let predecessor = previous.as_ref().unwrap_or(&b.target);
    for (other_revision, other) in &deliveries {
        if other_revision == rev {
            continue;
        }
        let examined: bool = c.query_row("SELECT EXISTS(SELECT 1 FROM accepted_receipts WHERE scope=?1 AND captured_revision=?2)",params![key,*other_revision as i64],|r|r.get(0))?;
        if examined {
            continue;
        }
        // Only a positively later, comparable range is irrelevant to this join.
        // An unknown or reversed late arrival must not hide behind a valid next
        // candidate. Pre-cut overlap disposition needs its own authority.
        if !matches!((predecessor.terminal.sequence, other.admission.anchor.sequence), (Some(a),Some(b)) if a<b)
            || !matches!((predecessor.terminal.message_position, other.admission.anchor.message_position), (Some(a),Some(b)) if a<b)
        {
            return Ok(InstalledObserverSelection::UnsupportedPendingDelivery);
        }
    }
    let already: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM accepted_receipts WHERE scope=?1 AND captured_revision=?2)",
        params![key, *rev as i64],
        |r| r.get(0),
    )?;
    if already {
        return Err(StoreError::InvalidStoredData);
    }
    let capture_format: String = c.query_row(
        "SELECT CASE WHEN typeof(capture_format)='text' AND length(CAST(capture_format AS BLOB))<=64 THEN capture_format END FROM admission_targets WHERE scope=?1 AND advancement_id=?2 AND recorded_revision=?3",
        params![key, target.advancement_id, *rev as i64], |r| r.get(0),
    )?;
    if capture_format != CAPTURE_FORMAT {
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
            captured_revision: *rev,
            target: target.clone(),
            capture_format,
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
