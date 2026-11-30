//! Synthetic fixtures only. Seeded transitions are test-only, never comparison effects.
use super::*;

fn proposal(input: &CapturedOwnerMemoryInput, kind: RecordKind) -> OwnerMaintenanceProposal {
    let s = &input.snapshot;
    OwnerMaintenanceProposal {
        attempt: OwnerMaintenanceAttempt {
            owner: s.owner.clone(),
            window: s.window,
            kind,
            id: "attempt".into(),
            revision: 1,
            trigger_digest: "a".repeat(64),
            snapshot_digest: owner_snapshot_digest(s).unwrap(),
            view_version: s.view_version,
            cut: s.cut,
        },
        snapshot: s.clone(),
        batch_id: "proposal".into(),
        fully_read: vec![],
        additions: vec![],
        changes: vec![],
    }
}
fn support(f: &Fixture, p: &mut OwnerMaintenanceProposal, ids: &[&str]) -> Vec<BoundOwnerRecord> {
    let headers: Vec<_> = ids
        .iter()
        .map(|id| {
            f.historical
                .read_owner_record_header(
                    &p.snapshot.owner,
                    id,
                    Some(p.snapshot.cut),
                    MAX_OWNER_HEADER_BYTES,
                )
                .unwrap()
                .header
                .unwrap()
        })
        .collect();
    p.fully_read = f
        .historical
        .read_owner_memberships(
            &p.snapshot.owner,
            p.snapshot.window,
            p.snapshot.cut,
            &headers,
        )
        .unwrap();
    headers
        .iter()
        .map(|h| {
            f.historical
                .read_owner_record_bound(h, p.snapshot.cut, MAX_OWNER_BODY_BYTES)
                .unwrap()
                .unwrap()
        })
        .collect()
}
fn same(summary: &MemoryPressureSummary, canonical: &CurrentOwnerMemoryRendering) {
    assert_eq!(summary.text_sha256, canonical.text_sha256);
    assert_eq!(summary.emitted_bytes, canonical.text.len());
    assert_eq!(summary.estimated_tokens, canonical.text.len().div_ceil(4));
    assert_eq!(summary.selected_ids, canonical.selected_ids);
}
pub(super) fn empty_witness(input: &CapturedOwnerMemoryInput) {
    let p = proposal(input, RecordKind::Observation);
    let c = compare_owner_maintenance(input, &p, &[], 1).unwrap();
    same(&c.before, &render_owner_current_memory(input).unwrap());
    assert_eq!(c.before, c.after);
    assert!(c.no_worse);
    assert_eq!(
        c.identity,
        render_owner_current_memory(input).unwrap().identity
    );
}

/// Exercise the same proposed union against actual mixed/fragment stage positions.
pub(super) fn typed_union_witness(input: &CapturedOwnerMemoryInput) {
    let mut p = proposal(input, RecordKind::Observation);
    let positions: Vec<_> = input
        .snapshot
        .active
        .iter()
        .filter(|r| r.header.kind == RecordKind::Observation)
        .collect();
    assert!(positions.len() >= 2);
    let positions = &positions[..2];
    p.fully_read = positions
        .iter()
        .map(|r| OwnerRecordMembership {
            record: (*r).clone(),
            state: MembershipState::Active,
            event: None,
        })
        .collect();
    let bodies: Vec<_> = positions
        .iter()
        .map(|r| {
            input
                .bodies
                .iter()
                .find(|b| b.header == r.header)
                .unwrap()
                .clone()
        })
        .collect();
    let addition = MemoryRecord {
        derivation: Derivation::ConsolidatedObservation {
            observation_ids: positions
                .iter()
                .rev()
                .map(|p| p.header.id.clone())
                .collect(),
        },
        ..record("typed-union", vec![])
    };
    p.additions.push(addition);
    let bounds = OwnerSourceBounds {
        start: positions.iter().map(|p| p.bounds.start).min().unwrap(),
        end: positions.iter().map(|p| p.bounds.end).max().unwrap(),
    };
    let baseline = render_owner_current_memory(input).unwrap();
    let row = format!("{{\"id\":\"typed-union\",\"text\":\"synthetic observation typed-union\",\"source_bounds\":{},\"source_time\":\"Unknown\",\"event_time\":\"Unknown\",\"importance\":\"Medium\",\"classification\":\"NotConfigured\"}}\n", encode(&bounds).unwrap());
    let expected =
        baseline
            .text
            .replacen("\n## Reflections\n", &format!("{row}\n## Reflections\n"), 1);
    let c = compare_owner_maintenance(input, &p, &bodies, 1).unwrap();
    same(&c.before, &baseline);
    assert_eq!(
        c.after.text_sha256,
        format!("{:x}", Sha256::digest(expected.as_bytes()))
    );
    assert_eq!(c.after.emitted_bytes, expected.len());
    assert_eq!(c.after.estimated_tokens, expected.len().div_ceil(4));
}

#[test]
fn owner_pressure_seeded_removal_restore_matches_independent_canonical_views() {
    let mut f = populated();
    reflect(&mut f, "reflection", &["b", "a"]);
    let input = captured(&f.historical, snapshot(&f, MemoryWindowId::INITIAL, None));
    let mut p = proposal(&input, RecordKind::Observation);
    let bodies = support(&f, &mut p, &["a"]);
    p.changes.push(MembershipChange {
        record_id: "a".into(),
        action: remove(),
    });
    let comparison = compare_owner_maintenance(&input, &p, &bodies, 1).unwrap();
    same(
        &comparison.before,
        &render_owner_current_memory(&input).unwrap(),
    );
    seed_transition(&mut f, MemoryWindowId::INITIAL, "a", remove());
    let removed = captured(&f.historical, snapshot(&f, MemoryWindowId::INITIAL, None));
    same(
        &comparison.after,
        &render_owner_current_memory(&removed).unwrap(),
    );
    assert!(comparison.no_worse);
    let mut p = proposal(&removed, RecordKind::Observation);
    let bodies = support(&f, &mut p, &["a"]);
    p.changes.push(MembershipChange {
        record_id: "a".into(),
        action: restore(),
    });
    let restored = compare_owner_maintenance(&removed, &p, &bodies, 1).unwrap();
    assert!(!restored.no_worse); // Worsening is a successful result.
    assert!(restored.after_excess > restored.before_excess);
    seed_transition(&mut f, MemoryWindowId::INITIAL, "a", restore());
    same(
        &restored.after,
        &render_owner_current_memory(&captured(
            &f.historical,
            snapshot(&f, MemoryWindowId::INITIAL, None),
        ))
        .unwrap(),
    );
    assert_eq!(restored.after.selected_ids, vec!["a", "b", "reflection"]);
    let threshold = restored.after.estimated_tokens as u64;
    let under = compare_owner_maintenance(&removed, &p, &bodies, threshold).unwrap();
    assert!(under.no_worse);
    assert_eq!((under.before_excess, under.after_excess), (0, 0));
    assert_eq!(under.proposal_digest, restored.proposal_digest);
    let mut changed = p.clone();
    changed.batch_id.push('x');
    assert_ne!(
        compare_owner_maintenance(&removed, &changed, &bodies, 1)
            .unwrap()
            .proposal_digest,
        restored.proposal_digest
    );
    assert!(compare_owner_maintenance(&removed, &p, &bodies, 0).is_err());
}

#[test]
fn owner_pressure_consolidation_union_pending_ties_and_exact_support_refusals() {
    let mut f = populated();
    reflect(&mut f, "reflection", &["b", "a"]);
    let input = captured(&f.historical, snapshot(&f, MemoryWindowId::INITIAL, None));
    let mut p = proposal(&input, RecordKind::Observation);
    let bodies = support(&f, &mut p, &["b", "a"]);
    let consolidated = |id: &str| MemoryRecord {
        derivation: Derivation::ConsolidatedObservation {
            observation_ids: vec!["b".into(), "a".into()],
        },
        ..record(id, vec![])
    };
    p.additions = vec![consolidated("z-first"), consolidated("a-second")];
    let c = compare_owner_maintenance(&input, &p, &bodies, 1).unwrap();
    assert_eq!(
        c.after.selected_ids,
        vec!["a", "b", "z-first", "a-second", "reflection"]
    );
    assert!(!c.no_worse);
    let expected_bounds = OwnerSourceBounds {
        start: input.snapshot.active[0].bounds.start,
        end: input.snapshot.active[1].bounds.end,
    };
    // Independently spell the emitted rows to catch lost bounds, overhead, and rounding.
    let before = render_owner_current_memory(&input).unwrap();
    let extra: String = p.additions.iter().map(|r| format!("{{\"id\":{},\"text\":{},\"source_bounds\":{},\"source_time\":\"Unknown\",\"event_time\":\"Unknown\",\"importance\":\"Medium\",\"classification\":\"NotConfigured\"}}\n", encode(&r.id).unwrap(), encode(&r.text).unwrap(), encode(&expected_bounds).unwrap())).collect();
    let expected = before.text.replacen(
        "\n## Reflections\n",
        &format!("{extra}\n## Reflections\n"),
        1,
    );
    assert_eq!(
        c.after.text_sha256,
        format!("{:x}", Sha256::digest(expected.as_bytes()))
    );
    assert_eq!(c.after.emitted_bytes, expected.len());
    assert_eq!(c.after.estimated_tokens, expected.len().div_ceil(4));
    p.changes = ["a", "b"]
        .iter()
        .map(|id| MembershipChange {
            record_id: id.to_string(),
            action: MembershipAction::Remove {
                reason: RemovalReason::Superseded,
                rationale: "synthetic consolidation".into(),
                replacements: vec!["z-first".into()],
            },
        })
        .collect();
    assert_eq!(
        compare_owner_maintenance(&input, &p, &bodies, 1)
            .unwrap()
            .after
            .selected_ids,
        vec!["z-first", "a-second", "reflection"]
    );
    for variant in 0..15 {
        let mut bad = p.clone();
        let mut bs = bodies.clone();
        match variant {
            0 => {
                bs.pop();
            }
            1 => bs[0].record.text.push('x'),
            2 => bad.fully_read[0].record.bounds.end.item += 1,
            3 => bad.fully_read[0].record.header.append_ordinal += 1,
            4 => bad.attempt.kind = RecordKind::Reflection,
            5 => bad.attempt.snapshot_digest = "f".repeat(64),
            6 => bad.attempt.cut += 1,
            7 => bad.attempt.window = MemoryWindowId::try_from(9).unwrap(),
            8 => bad.fully_read[0].state = MembershipState::Removed,
            9 => {
                bad.additions[0].derivation = Derivation::ConsolidatedObservation {
                    observation_ids: vec!["a".into(), "a".into()],
                }
            }
            10 => {
                bad.additions[0].derivation = Derivation::ConsolidatedObservation {
                    observation_ids: vec!["a".into(), "missing".into()],
                }
            }
            11 => bad.fully_read[0].record.header.owner.agent_id.push('x'),
            12 => {
                bad.fully_read.push(bad.fully_read[0].clone());
                bs.push(bs[0].clone());
            }
            13 => bad.additions[0].text = "x".repeat(MAX_APPEND_TEXT_BYTES + 1),
            _ => bad.changes.push(bad.changes[0].clone()),
        }
        assert!(
            compare_owner_maintenance(&input, &bad, &bs, 1).is_err(),
            "variant {variant}"
        );
    }
    let mut unused = proposal(&input, RecordKind::Observation);
    let bs = support(&f, &mut unused, &["a"]);
    assert!(compare_owner_maintenance(&input, &unused, &bs, 1).is_err());
}

#[test]
fn owner_pressure_reflections_retained_support_and_envelope_limits() {
    let mut f = populated();
    let page = f
        .historical
        .prepare_owner_reflector(&f.expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap();
    let records: Vec<_> = [("r1", "a"), ("r2", "b")]
        .iter()
        .map(|(id, parent)| MemoryRecord {
            derivation: Derivation::Reflection {
                observation_ids: vec![parent.to_string()],
            },
            ..record(id, vec![])
        })
        .collect();
    f.historical
        .commit_owner_reflector("reflections", &page, &records)
        .unwrap();
    let input = captured(&f.historical, snapshot(&f, MemoryWindowId::INITIAL, None));
    let mut p = proposal(&input, RecordKind::Reflection);
    let bs = support(&f, &mut p, &["r2", "r1"]);
    p.additions.push(MemoryRecord {
        derivation: Derivation::ConsolidatedReflection {
            reflection_ids: vec!["r2".into(), "r1".into()],
        },
        ..record("merged", vec![])
    });
    let c = compare_owner_maintenance(&input, &p, &bs, 1).unwrap();
    assert_eq!(c.after.selected_ids, vec!["a", "b", "r1", "r2", "merged"]);
    p.additions.clear();
    p.changes.push(MembershipChange {
        record_id: "r1".into(),
        action: MembershipAction::Remove {
            reason: RemovalReason::Duplicate,
            rationale: "retained support".into(),
            replacements: vec!["r2".into()],
        },
    });
    assert_eq!(
        compare_owner_maintenance(&input, &p, &bs, 1)
            .unwrap()
            .after
            .selected_ids,
        vec!["a", "b", "r2"]
    );
    let mut missing = p.clone();
    missing.fully_read.pop();
    assert!(compare_owner_maintenance(&input, &missing, &bs[..1], 1).is_err());
    let mut oversized = input.clone();
    oversized.snapshot.active = vec![input.snapshot.active[0].clone(); MAX_ACTIVE_RECORDS + 1];
    assert_eq!(
        compare_owner_maintenance(&oversized, &p, &bs, 1).unwrap_err(),
        MemoryRenderError::LimitExceeded
    );
    let mut oversized = p.clone();
    oversized.fully_read = vec![p.fully_read[0].clone(); MAX_MEMBERSHIP_INPUTS + 1];
    assert_eq!(
        compare_owner_maintenance(&input, &oversized, &bs, 1).unwrap_err(),
        MemoryRenderError::LimitExceeded
    );
    let mut oversized = p.clone();
    oversized.batch_id = "x".repeat(MAX_MEMORY_RENDER_BYTES);
    assert_eq!(
        compare_owner_maintenance(&input, &oversized, &bs, 1).unwrap_err(),
        MemoryRenderError::LimitExceeded
    );
    // Aggregate appended text limit, with individually bounded records.
    let mut oversized = proposal(&input, RecordKind::Reflection);
    let bs = support(&f, &mut oversized, &["r1", "r2"]);
    oversized.additions = (0..2)
        .map(|i| MemoryRecord {
            text: "x".repeat(MAX_APPEND_TEXT_BYTES / 2 + 1),
            derivation: Derivation::ConsolidatedReflection {
                reflection_ids: vec!["r1".into(), "r2".into()],
            },
            ..record(&format!("big-{i}"), vec![])
        })
        .collect();
    assert_eq!(
        compare_owner_maintenance(&input, &oversized, &bs, 1).unwrap_err(),
        MemoryRenderError::LimitExceeded
    );
}

#[test]
fn owner_pressure_reset_window_is_not_graph_revision_and_restoration_keeps_position() {
    let mut f = populated();
    let original = captured(&f.historical, snapshot(&f, MemoryWindowId::INITIAL, None));
    // Empty resets advance window IDs without advancing graph revision.
    for _ in 0..5 {
        MemoryStore::reset_locator(&path(&f.dir), &locator()).unwrap();
    }
    let binding = f.historical.read_memory_owner_binding().unwrap();
    let input = captured(&f.historical, snapshot(&f, binding.active_window, None));
    assert!(input.snapshot.window.get() > input.snapshot.cut);
    let mut p = proposal(&input, RecordKind::Observation);
    let bodies = support(&f, &mut p, &["a"]);
    assert_eq!(p.fully_read[0].state, MembershipState::ArchivedByReset);
    p.changes.push(MembershipChange {
        record_id: "a".into(),
        action: restore(),
    });
    let c = compare_owner_maintenance(&input, &p, &bodies, 1).unwrap();
    seed_transition(&mut f, binding.active_window, "a", restore());
    let active = captured(&f.historical, snapshot(&f, binding.active_window, None));
    assert_eq!(active.snapshot.active[0], original.snapshot.active[0]);
    same(&c.after, &render_owner_current_memory(&active).unwrap());
    let mut remove_p = proposal(&active, RecordKind::Observation);
    let bs = support(&f, &mut remove_p, &["a"]);
    assert!(remove_p.fully_read[0].event.as_ref().unwrap().revision < binding.active_window.get());
    remove_p.changes.push(MembershipChange {
        record_id: "a".into(),
        action: remove(),
    });
    assert!(
        compare_owner_maintenance(&active, &remove_p, &bs, 1)
            .unwrap()
            .no_worse
    );
    let mut unseen = p.clone();
    unseen.fully_read[0].state = MembershipState::NotYetInWindow;
    assert!(compare_owner_maintenance(&input, &unseen, &bodies, 1).is_err());
}
