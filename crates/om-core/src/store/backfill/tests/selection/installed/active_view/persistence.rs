//! Real automatic attempts and structural writes. No seeded membership results.
use super::*;
mod owner_index;

fn writer(f: &Fixture) -> MemoryStore {
    MemoryStore::open_managed(&path(&f.dir), f.boundary.capture_scope.clone()).unwrap()
}
fn identity(target: u64) -> MaintenanceIdentity {
    MaintenanceIdentity {
        pressure: 10000,
        target,
        renderer: OWNER_MEMORY_RENDERER_VERSION.into(),
        estimator: MEMORY_ESTIMATOR_VERSION.into(),
        policy: "synthetic-policy-v1".into(),
        operator_retry: None,
    }
}
fn begin(
    f: &Fixture,
    w: &mut MemoryStore,
    kind: RecordKind,
    id: &str,
    target: u64,
) -> OwnerMaintenanceProposal {
    let s = snapshot(f, f.expected.active_window, None);
    let attempt = w
        .begin_owner_maintenance(&s, kind, id, &identity(target))
        .unwrap();
    OwnerMaintenanceProposal {
        attempt,
        snapshot: s,
        batch_id: id.into(),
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
fn merged(id: &str, kind: RecordKind, parents: &[&str]) -> MemoryRecord {
    let ids = parents.iter().map(|id| id.to_string()).collect();
    MemoryRecord {
        text: "short".into(),
        derivation: match kind {
            RecordKind::Observation => Derivation::ConsolidatedObservation {
                observation_ids: ids,
            },
            RecordKind::Reflection => Derivation::ConsolidatedReflection {
                reflection_ids: ids,
            },
        },
        ..record(id, vec![])
    }
}
fn remove_to(id: &str, replacement: &str) -> MembershipChange {
    MembershipChange {
        record_id: id.into(),
        action: MembershipAction::Remove {
            reason: RemovalReason::Superseded,
            rationale: "synthetic consolidation".into(),
            replacements: vec![replacement.into()],
        },
    }
}
fn digest(p: &OwnerMaintenanceProposal) -> String {
    owner_maintenance_proposal_digest(p).unwrap()
}
fn publish(w: &mut MemoryStore, p: &OwnerMaintenanceProposal) -> OwnerMaintenanceBatch {
    w.publish_owner_maintenance(p, &digest(p)).unwrap()
}
fn clean_examine(f: &mut Fixture) {
    let p = f
        .historical
        .prepare_owner_reflector(&f.expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap();
    let id = format!(
        "clean-{}",
        f.historical
            .read_owner_reflector_progress(&f.expected)
            .unwrap()
            .revision
    );
    f.historical.commit_owner_reflector(&id, &p, &[]).unwrap();
}
fn source_state(
    f: &Fixture,
    w: &MemoryStore,
) -> (
    HistoricalStageProgress,
    StageProgress,
    OwnerReflectorProgress,
    ProcessingCheckpoint,
) {
    (
        progress(f),
        w.read_stage_progress(0, Stage::Observer).unwrap(),
        f.historical
            .read_owner_reflector_progress(&f.expected)
            .unwrap(),
        f.historical.read_checkpoint().unwrap(),
    )
}

#[test]
fn owner_maintenance_real_both_kinds_compare_reopen_and_inherited_examination() {
    let mut f = populated();
    let page = f
        .historical
        .prepare_owner_reflector(&f.expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap();
    let reflections: Vec<_> = ["r1", "r2"]
        .iter()
        .map(|id| MemoryRecord {
            derivation: Derivation::Reflection {
                observation_ids: vec!["a".into()],
            },
            ..record(id, vec![])
        })
        .collect();
    f.historical
        .commit_owner_reflector("reflect", &page, &reflections)
        .unwrap();
    let mut w = writer(&f);
    let checkpoints = source_state(&f, &w);
    let fixed = snapshot(&f, f.expected.active_window, None);
    let fixed_render =
        render_owner_current_memory(&captured(&f.historical, fixed.clone())).unwrap();
    for (kind, parents, id) in [
        (RecordKind::Observation, ["a", "b"], "o-merged"),
        (RecordKind::Reflection, ["r1", "r2"], "r-merged"),
    ] {
        let mut p = begin(&f, &mut w, kind, id, 1);
        let bodies = support(&f, &mut p, &parents);
        p.additions = vec![merged(id, kind, &parents)];
        p.changes = parents.iter().map(|parent| remove_to(parent, id)).collect();
        let input = captured(&f.historical, p.snapshot.clone());
        let compared = compare_owner_maintenance(&input, &p, &bodies, 1).unwrap();
        assert_eq!(compared.proposal_digest, digest(&p));
        assert!(compared.no_worse);
        let before = snapshot(&f, f.expected.active_window, None);
        let reads = deny_bodies(&w.connection);
        let b = w
            .publish_owner_maintenance(&p, &compared.proposal_digest)
            .unwrap();
        assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
        w.connection
            .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
        assert_eq!(b.outcome, MaintenanceOutcome::Completed);
        assert_eq!(b.before_version, before.view_version);
        assert_eq!(b.after_version, b.committed_revision);
        assert_eq!(publish(&mut w, &p), b);
        let mut changed = p.clone();
        changed.additions[0].text.push('x');
        assert!(w
            .publish_owner_maintenance(&changed, &compared.proposal_digest)
            .is_err());
        assert!(w
            .publish_owner_maintenance(&changed, &digest(&changed))
            .is_err());
        w = writer(&f);
        assert_eq!(
            w.read_owner_maintenance_batch(
                &f.expected.owner,
                f.expected.active_window,
                id,
                &compared.proposal_digest
            )
            .unwrap(),
            Some(b)
        );
        assert!(w
            .read_owner_maintenance_batch(
                &f.expected.owner,
                f.expected.active_window,
                id,
                &"0".repeat(64)
            )
            .is_err());
        let actual = render_owner_current_memory(&captured(
            &f.historical,
            snapshot(&f, f.expected.active_window, None),
        ))
        .unwrap();
        assert_eq!(actual.text_sha256, compared.after.text_sha256);
        assert_eq!(actual.emitted_bytes, compared.after.emitted_bytes);
        assert_eq!(actual.selected_ids, compared.after.selected_ids);
        assert_eq!(source_state(&f, &w), checkpoints);
        assert_eq!(
            snapshot(&f, f.expected.active_window, Some(fixed.cut)),
            fixed
        );
        assert_eq!(
            render_owner_current_memory(&captured(&f.historical, fixed.clone())).unwrap(),
            fixed_render
        );
        // Our own graph result, lower pressure and a fresh random ID do not rearm.
        let s = snapshot(&f, f.expected.active_window, None);
        let mut same_policy = identity(1);
        same_policy.pressure = 2000;
        assert_eq!(
            w.begin_owner_maintenance(&s, kind, "own-output", &same_policy),
            Err(StoreError::Validation(
                ValidationError::UnchangedMaintenanceTrigger
            ))
        );
    }
    // Consolidate an examined consolidation with an inactive original. The
    // inherited witness, not a fictional terminal citation, supplies eligibility.
    let mut p = begin(&f, &mut w, RecordKind::Observation, "second-generation", 2);
    support(&f, &mut p, &["o-merged", "b"]);
    p.additions = vec![merged(
        "second-generation",
        RecordKind::Observation,
        &["o-merged", "b"],
    )];
    p.changes = vec![remove_to("o-merged", "second-generation")];
    publish(&mut w, &p);
    reopen(&mut f);
    let h = f
        .historical
        .read_owner_record_header(
            &f.expected.owner,
            "second-generation",
            None,
            MAX_OWNER_HEADER_BYTES,
        )
        .unwrap()
        .header
        .unwrap();
    assert!(h
        .lineage
        .iter()
        .all(|e| matches!(e, OwnerRecordEdge::Memory { .. })));
    let mut third = begin(&f, &mut w, RecordKind::Observation, "third-generation", 3);
    support(&f, &mut third, &["second-generation", "a"]);
    third.additions = vec![merged(
        "third-generation",
        RecordKind::Observation,
        &["second-generation", "a"],
    )];
    third.changes = vec![remove_to("second-generation", "third-generation")];
    let reads = deny_bodies(&w.connection);
    publish(&mut w, &third);
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    w.connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    assert_eq!(source_state(&f, &w), checkpoints);
}

#[test]
fn owner_maintenance_clean_empty_examination_is_required_not_display_or_citation() {
    let mut f = populated();
    let mut w = writer(&f);
    let mut p = begin(&f, &mut w, RecordKind::Observation, "unexamined", 1);
    let bodies = support(&f, &mut p, &["a"]);
    p.changes.push(MembershipChange {
        record_id: "a".into(),
        action: remove(),
    });
    // Pure comparison and a body read do not confer actual examination.
    assert!(compare_owner_maintenance(
        &captured(&f.historical, p.snapshot.clone()),
        &p,
        &bodies,
        1
    )
    .is_ok());
    assert_eq!(
        w.publish_owner_maintenance(&p, &digest(&p)),
        Err(StoreError::Validation(
            ValidationError::UnexaminedObservation
        ))
    );
    clean_examine(&mut f);
    // First examination makes this still-exact frozen view eligible. It need
    // not equal source-state counters frozen at begin.
    publish(&mut w, &p);
    assert_eq!(
        ids(&snapshot(&f, f.expected.active_window, None)),
        vec!["b"]
    );
}

#[test]
fn owner_maintenance_failure_empty_and_new_frontiers_have_exact_trigger_semantics() {
    let mut f = populated();
    let mut w = writer(&f);
    let before = snapshot(&f, f.expected.active_window, None);
    let p = begin(&f, &mut w, RecordKind::Observation, "failed", 1);
    let failed = w.fail_owner_maintenance(&p.attempt).unwrap();
    assert_eq!(w.fail_owner_maintenance(&p.attempt).unwrap(), failed);
    assert_eq!(
        w.read_owner_maintenance_attempt(
            &f.expected.owner,
            f.expected.active_window,
            RecordKind::Observation,
            "failed"
        )
        .unwrap(),
        Some(failed)
    );
    assert!(w.publish_owner_maintenance(&p, &digest(&p)).is_err());
    assert_eq!(snapshot(&f, f.expected.active_window, None), before);
    drop(w);
    let mut w = writer(&f);
    let redone = begin(&f, &mut w, RecordKind::Observation, "again", 1);
    assert_eq!(redone.attempt.trigger_digest, p.attempt.trigger_digest);
    assert!(redone.attempt.revision > p.attempt.revision);
    assert!(w.publish_owner_maintenance(&p, &digest(&p)).is_err());
    assert!(w.fail_owner_maintenance(&p.attempt).is_err());
    // Kind is independent. A no-progress batch journals but keeps the view.
    let empty = begin(&f, &mut w, RecordKind::Reflection, "empty", 1);
    let b = publish(&mut w, &empty);
    assert_eq!(b.outcome, MaintenanceOutcome::NoProgress);
    let after = snapshot(&f, f.expected.active_window, None);
    assert!(after.cut > before.cut);
    assert_eq!(after.view_version, before.view_version);
    assert_eq!(after.active, before.active);
    assert_eq!(publish(&mut w, &empty), b);
    assert!(w
        .begin_owner_maintenance(&after, RecordKind::Reflection, "again", &identity(1))
        .is_err());
    clean_examine(&mut f); // Genuine common source examination rearms.
    let later = begin(&f, &mut w, RecordKind::Observation, "later", 1);
    assert_ne!(later.attempt.trigger_digest, p.attempt.trigger_digest);
    let changed_budget = begin(&f, &mut w, RecordKind::Observation, "budget", 2);
    assert_ne!(
        later.attempt.trigger_digest,
        changed_budget.attempt.trigger_digest
    );
    assert!(w.fail_owner_maintenance(&later.attempt).is_err());
    assert!(w
        .publish_owner_maintenance(&later, &digest(&later))
        .is_err());
    assert_eq!(
        w.fail_owner_maintenance(&changed_budget.attempt)
            .unwrap()
            .outcome,
        MaintenanceOutcome::Failed
    );
}

#[test]
fn owner_maintenance_reopened_abandoned_begin_redoes_without_duplicate_publication() {
    let f = populated();
    let mut w = writer(&f);
    let abandoned = begin(&f, &mut w, RecordKind::Reflection, "abandoned", 1);
    drop(w); // Lost begin reply or crash before publication.
    let mut w = writer(&f);
    assert!(w
        .read_owner_maintenance_batch(
            &f.expected.owner,
            f.expected.active_window,
            &abandoned.batch_id,
            &digest(&abandoned)
        )
        .unwrap()
        .is_none());
    let redo = begin(&f, &mut w, RecordKind::Reflection, "redo", 1);
    assert_eq!(
        redo.attempt.trigger_digest,
        abandoned.attempt.trigger_digest
    );
    assert!(redo.attempt.revision > abandoned.attempt.revision);
    assert!(w
        .publish_owner_maintenance(&abandoned, &digest(&abandoned))
        .is_err());
    let batch = publish(&mut w, &redo);
    drop(w); // Lost publication reply, but the transaction committed.
    let mut w = writer(&f);
    assert_eq!(
        w.read_owner_maintenance_batch(
            &f.expected.owner,
            f.expected.active_window,
            &redo.batch_id,
            &digest(&redo)
        )
        .unwrap(),
        Some(batch.clone())
    );
    assert_eq!(publish(&mut w, &redo), batch);
    let s = snapshot(&f, f.expected.active_window, None);
    let mut policy = identity(1);
    policy.pressure -= 1;
    assert_eq!(
        w.begin_owner_maintenance(&s, RecordKind::Reflection, "duplicate", &policy),
        Err(StoreError::Validation(
            ValidationError::UnchangedMaintenanceTrigger
        ))
    );
    let count: i64 = w
        .connection
        .query_row("SELECT count(*) FROM maintenance_batches", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 1);
}

#[test]
fn owner_maintenance_committed_batch_independently_fences_corrupt_attempt_reclaim() {
    for mutation in [
        "UPDATE maintenance_attempts SET outcome='failed',batch_id=NULL",
        "DELETE FROM maintenance_attempts",
    ] {
        let f = populated();
        let mut w = writer(&f);
        let mut p = begin(&f, &mut w, RecordKind::Reflection, "attempt", 1);
        p.batch_id = "caller-chosen-not-attempt-id".into();
        let batch = publish(&mut w, &p);
        assert_eq!(batch.outcome, MaintenanceOutcome::NoProgress);
        let original: String = w
            .connection
            .query_row("SELECT result FROM maintenance_batches", [], |r| r.get(0))
            .unwrap();
        w.connection.execute_batch(mutation).unwrap();
        drop(w);
        let mut w = writer(&f);
        let s = snapshot(&f, f.expected.active_window, None);
        assert_eq!(
            w.begin_owner_maintenance(&s, p.attempt.kind, "duplicate", &identity(1)),
            Err(StoreError::InvalidStoredData),
            "{mutation}"
        );
        let mut duplicate = p.clone();
        duplicate.attempt.id = "duplicate".into();
        duplicate.batch_id = "second".into();
        assert!(w
            .publish_owner_maintenance(&duplicate, &digest(&duplicate))
            .is_err());
        assert!(w
            .read_owner_maintenance_attempt(
                &f.expected.owner,
                f.expected.active_window,
                p.attempt.kind,
                "duplicate"
            )
            .unwrap()
            .is_none());
        let results: Vec<String> = w
            .connection
            .prepare("SELECT result FROM maintenance_batches")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(results, vec![original]);
    }
}

#[test]
fn owner_maintenance_unreadable_checkpoint_does_not_grant_redo() {
    for committed in [false, true] {
        let f = populated();
        let mut w = writer(&f);
        let p = begin(&f, &mut w, RecordKind::Reflection, "unreadable", 1);
        if committed {
            publish(&mut w, &p);
            w.connection
                .execute(
                    "UPDATE maintenance_batches SET result='{}' WHERE batch_id=?1",
                    [&p.batch_id],
                )
                .unwrap();
            // A different latest attempt must not hide an unreadable checkpoint
            // on the trigger being considered for redo.
            begin(&f, &mut w, RecordKind::Reflection, "other-policy", 2);
        } else {
            w.connection
                .execute(
                    "UPDATE maintenance_attempts SET descriptor='{}' WHERE attempt_id=?1",
                    [&p.attempt.id],
                )
                .unwrap();
        }
        drop(w);
        let mut w = writer(&f);
        let s = snapshot(&f, f.expected.active_window, None);
        assert!(w
            .begin_owner_maintenance(&s, RecordKind::Reflection, "blind", &identity(1))
            .is_err());
        assert_eq!(
            w.connection
                .query_row(
                    "SELECT count(*) FROM maintenance_attempts WHERE attempt_id='blind'",
                    [],
                    |r| r.get::<_, i64>(0)
                )
                .unwrap(),
            0
        );
    }
}

#[test]
fn owner_maintenance_atomic_failure_after_rows_rolls_back_every_effect() {
    let mut f = populated();
    clean_examine(&mut f);
    let mut w = writer(&f);
    let mut p = begin(&f, &mut w, RecordKind::Observation, "rollback", 1);
    support(&f, &mut p, &["a", "b"]);
    p.additions = vec![merged("merged", RecordKind::Observation, &["a", "b"])];
    p.changes = vec![remove_to("a", "merged"), remove_to("b", "merged")];
    // This trigger runs after graph, position, batch, evidence and events were
    // inserted. Its refusal must unwind all of them and leave the attempt open.
    w.connection.execute_batch("CREATE TRIGGER fail_maintenance BEFORE UPDATE OF outcome ON maintenance_attempts WHEN NEW.outcome='completed' BEGIN SELECT RAISE(ABORT,'synthetic'); END").unwrap();
    let before = std::fs::read(path(&f.dir)).unwrap();
    assert!(w.publish_owner_maintenance(&p, &digest(&p)).is_err());
    assert_eq!(std::fs::read(path(&f.dir)).unwrap(), before);
    for table in [
        "membership_events",
        "maintenance_batches",
        "maintenance_examination",
    ] {
        assert_eq!(count(&w.connection, table), 0);
    }
    assert_eq!(
        w.read_owner_maintenance_attempt(
            &f.expected.owner,
            f.expected.active_window,
            RecordKind::Observation,
            "rollback"
        )
        .unwrap()
        .unwrap()
        .outcome,
        MaintenanceOutcome::Started
    );
    w.connection
        .execute_batch("DROP TRIGGER fail_maintenance")
        .unwrap();
    publish(&mut w, &p);
}

#[test]
fn owner_maintenance_scope_staleness_complete_inventory_and_replacement_closure_refuse() {
    let mut f = populated();
    clean_examine(&mut f);
    let mut w = writer(&f);
    let s = snapshot(&f, f.expected.active_window, None);
    assert!(f
        .historical
        .begin_owner_maintenance(&s, RecordKind::Observation, "wrong-source", &identity(1))
        .is_err());
    let mut incomplete = s.clone();
    incomplete.active.pop();
    assert!(w
        .begin_owner_maintenance(
            &incomplete,
            RecordKind::Observation,
            "incomplete",
            &identity(1)
        )
        .is_err());
    let mut wrong_policy = identity(1);
    wrong_policy.operator_retry = Some("retry".into());
    assert!(w
        .begin_owner_maintenance(&s, RecordKind::Observation, "retry", &wrong_policy)
        .is_err());
    let mut p = begin(&f, &mut w, RecordKind::Observation, "closure", 1);
    support(&f, &mut p, &["a", "b"]);
    p.changes = vec![remove_to("a", "b"), remove_to("b", "a")];
    assert!(w.publish_owner_maintenance(&p, &digest(&p)).is_err());
    p.changes = vec![
        remove_to("a", "b"),
        MembershipChange {
            record_id: "b".into(),
            action: remove(),
        },
    ];
    assert!(w.publish_owner_maintenance(&p, &digest(&p)).is_err());
    p.changes = vec![remove_to("a", "missing")];
    assert!(w.publish_owner_maintenance(&p, &digest(&p)).is_err());
    p.changes = vec![MembershipChange {
        record_id: "a".into(),
        action: remove(),
    }]; // unused b
    assert!(w.publish_owner_maintenance(&p, &digest(&p)).is_err());
    p.fully_read.pop();
    // Scope variation is exercised through the other real managed generation.
    let mut foreign = acquire(&f.dir, "foreign");
    assert!(foreign.publish_owner_maintenance(&p, &digest(&p)).is_err());
    publish(&mut w, &p);
    assert!(w
        .begin_owner_maintenance(&s, RecordKind::Reflection, "stale", &identity(1))
        .is_err());
    let mut stale = p.clone();
    stale.batch_id = "stale".into();
    assert!(w
        .publish_owner_maintenance(&stale, &digest(&stale))
        .is_err());
}

#[test]
fn owner_maintenance_partial_fragment_requires_completed_event_and_actual_first_examination() {
    let (mut f, mut input) = fragment_fixture_at(true, 1);
    let r = fragment_record(&input, "partial");
    f.historical
        .commit_installed_historical_observer_fragment(&f.expected, "part-0", &input, &[r])
        .unwrap();
    input.expected_stage_revision += 1;
    input.fragment_index += 1;
    let page = f
        .historical
        .prepare_owner_reflector(&f.expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap();
    assert_eq!(
        page.headers()
            .iter()
            .map(|h| h.id.as_str())
            .collect::<Vec<_>>(),
        vec!["prefix"]
    );
    f.historical
        .commit_owner_reflector("prefix-examined", &page, &[])
        .unwrap();
    let mut w = writer(&f);
    let mut p = begin(&f, &mut w, RecordKind::Observation, "partial-attempt", 1);
    support(&f, &mut p, &["partial"]);
    p.changes = vec![MembershipChange {
        record_id: "partial".into(),
        action: remove(),
    }];
    assert!(w.publish_owner_maintenance(&p, &digest(&p)).is_err());
    let old_frontier = p.attempt.trigger_digest.clone();
    for id in ["part-1", "part-2"] {
        f.historical
            .commit_installed_historical_observer_fragment(&f.expected, id, &input, &[])
            .unwrap();
        input.expected_stage_revision += 1;
        input.fragment_index += 1;
        assert!(w.publish_owner_maintenance(&p, &digest(&p)).is_err());
    }
    let after_completion = begin(&f, &mut w, RecordKind::Observation, "completed-source", 1);
    assert_ne!(after_completion.attempt.trigger_digest, old_frontier);
    // Merely completing the event did not examine its observation. A real
    // clean-empty common Reflector transaction does, with no view-version bump.
    let view = snapshot(&f, f.expected.active_window, None);
    clean_examine(&mut f);
    assert_eq!(snapshot(&f, f.expected.active_window, None), view);
    let mut p = begin(&f, &mut w, RecordKind::Observation, "examined-partial", 1);
    support(&f, &mut p, &["partial"]);
    p.changes = vec![MembershipChange {
        record_id: "partial".into(),
        action: remove(),
    }];
    let reads = deny_bodies(&w.connection);
    publish(&mut w, &p);
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[test]
fn owner_maintenance_accepted_frontier_not_capture_arrival_rearms_and_keeps_progress() {
    let mut f = populated();
    clean_examine(&mut f);
    let mut w = writer(&f);
    let first = begin(&f, &mut w, RecordKind::Observation, "initial", 1);
    w.fail_owner_maintenance(&first.attempt).unwrap();
    let InstalledObserverPreparation::Ready(input) = w
        .prepare_installed_observer(&f.expected, MAX_STAGE_INPUT_BYTES)
        .unwrap()
    else {
        panic!("expected accepted input");
    };
    w.commit_installed_observer(
        &f.expected,
        "accepted-source",
        &input,
        &[record(
            "accepted",
            vec![input.messages[0].binding.source.clone()],
        )],
    )
    .unwrap();
    let mut p = begin(&f, &mut w, RecordKind::Observation, "accepted-attempt", 1);
    assert_ne!(first.attempt.trigger_digest, p.attempt.trigger_digest);
    support(&f, &mut p, &["accepted"]);
    p.changes = vec![MembershipChange {
        record_id: "accepted".into(),
        action: remove(),
    }];
    assert!(w.publish_owner_maintenance(&p, &digest(&p)).is_err());
    let t = target(&w, "later-arrival", "[{}]");
    w.capture_turn(&t, CAPTURE_FORMAT, "[{}]").unwrap();
    let s = snapshot(&f, f.expected.active_window, None);
    let redo = w
        .begin_owner_maintenance(&s, RecordKind::Observation, "arrival-only", &identity(1))
        .unwrap();
    // Capture arrival did not rearm the frontier, but the unpublished attempt
    // can still be recomputed. Its old proposal is no longer publishable.
    assert_eq!(redo.trigger_digest, p.attempt.trigger_digest);
    assert!(w.publish_owner_maintenance(&p, &digest(&p)).is_err());
    p.attempt = redo;
    p.snapshot = s;
    clean_examine(&mut f);
    let checkpoint = source_state(&f, &w);
    let reads = deny_bodies(&w.connection);
    publish(&mut w, &p);
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    w.connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    assert_eq!(source_state(&f, &w), checkpoint);
}

#[test]
fn owner_maintenance_inherited_evidence_and_exact_batch_corruption_refuse() {
    for mutation in [
        "UPDATE maintenance_examination SET evidence=json_set(evidence,'$.parents[0].record.coordinate.revision',999)",
        "UPDATE maintenance_examination SET evidence=json_set(evidence,'$.parents[0].record.position_digest','wrong')",
        "UPDATE maintenance_examination SET evidence=json_set(evidence,'$.parents[0].witness.first_revision',999)",
        "UPDATE maintenance_examination SET batch_id='nonexistent'",
        "DELETE FROM maintenance_examination",
        "DELETE FROM owner_reflector_examinations WHERE id='a'",
    ] {
        let mut f = populated(); clean_examine(&mut f);
        let mut w = writer(&f);
        let mut p = begin(&f,&mut w,RecordKind::Observation,"one",1);
        support(&f,&mut p,&["a","b"]);
        p.additions = vec![merged("merged",RecordKind::Observation,&["a","b"])];
        p.changes = vec![remove_to("a","merged"),remove_to("b","merged")];
        publish(&mut w,&p);
        let mut second = begin(&f,&mut w,RecordKind::Observation,"two",2);
        support(&f,&mut second,&["merged","a"]);
        second.additions = vec![merged("second",RecordKind::Observation,&["merged","a"])];
        second.changes = vec![remove_to("merged","second")];
        // A corrupt foreign-key attachment cannot be introduced through normal
        // SQLite writes, so that variant proves the schema refuses it directly.
        if mutation.contains("nonexistent") { assert!(w.connection.execute_batch(mutation).is_err()); continue; }
        w.connection.execute_batch(mutation).unwrap();
        let before = std::fs::read(path(&f.dir)).unwrap();
        assert!(w.publish_owner_maintenance(&second,&digest(&second)).is_err(),"{mutation}");
        assert_eq!(std::fs::read(path(&f.dir)).unwrap(),before);
    }
    for mutation in [
        "UPDATE maintenance_batches SET digest='ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff'",
        "UPDATE maintenance_batches SET result=json_set(result,'$.attempt.view_version',999)",
        "UPDATE maintenance_attempts SET descriptor=json_set(descriptor,'$.snapshot_digest','wrong')",
        "UPDATE maintenance_attempts SET outcome='failed',batch_id=NULL",
    ] {
        let mut f = populated(); clean_examine(&mut f);
        let mut w = writer(&f);
        let mut p = begin(&f,&mut w,RecordKind::Observation,"one",1);
        support(&f,&mut p,&["a"]);
        p.changes = vec![MembershipChange { record_id:"a".into(),action:remove() }];
        let saved = publish(&mut w,&p);
        w.connection.execute_batch(mutation).unwrap();
        assert!(w.read_owner_maintenance_batch(&f.expected.owner,f.expected.active_window,"one",&saved.digest).is_err(),"{mutation}");
    }
}

#[test]
fn owner_maintenance_restores_exact_original_and_consolidated_memberships() {
    let mut f = populated();
    clean_examine(&mut f);
    let mut w = writer(&f);
    let mut first = begin(&f, &mut w, RecordKind::Observation, "first", 1);
    support(&f, &mut first, &["a", "b"]);
    first.additions = vec![merged("merged", RecordKind::Observation, &["a", "b"])];
    first.changes = vec![remove_to("a", "merged"), remove_to("b", "merged")];
    publish(&mut w, &first);
    let mut second = begin(&f, &mut w, RecordKind::Observation, "second", 2);
    support(&f, &mut second, &["merged"]);
    second.changes = vec![MembershipChange {
        record_id: "merged".into(),
        action: remove(),
    }];
    // Existing a/b replacement claims may not end at a low-value removal.
    assert!(w
        .publish_owner_maintenance(&second, &digest(&second))
        .is_err());
    support(&f, &mut second, &["merged", "a", "b"]);
    second.changes.extend(["a", "b"].map(|id| MembershipChange {
        record_id: id.into(),
        action: restore(),
    }));
    publish(&mut w, &second);
    let checkpoints = source_state(&f, &w);
    let mut third = begin(&f, &mut w, RecordKind::Observation, "third", 3);
    support(&f, &mut third, &["merged"]);
    third.changes = vec![MembershipChange {
        record_id: "merged".into(),
        action: restore(),
    }];
    let reads = deny_bodies(&w.connection);
    publish(&mut w, &third);
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    w.connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    let active = snapshot(&f, f.expected.active_window, None);
    assert_eq!(ids(&active), vec!["a", "b", "merged"]);
    assert_eq!(active.active[0], first.snapshot.active[0]);
    let mut fourth = begin(&f, &mut w, RecordKind::Observation, "fourth", 4);
    support(&f, &mut fourth, &["merged", "a"]);
    fourth.additions = vec![merged(
        "restored-parent",
        RecordKind::Observation,
        &["merged", "a"],
    )];
    fourth.changes = vec![remove_to("merged", "restored-parent")];
    publish(&mut w, &fourth);
    assert_eq!(source_state(&f, &w), checkpoints);
}

#[test]
fn owner_maintenance_requires_positive_activation_and_supports_initial_live_route() {
    let dir = tempfile::tempdir().unwrap();
    let mut w = acquire(&dir, "live");
    let binding = w.read_memory_owner_binding().unwrap();
    let s = w
        .read_owner_active_memory_snapshot(&binding.owner, binding.active_window, None)
        .unwrap();
    assert_eq!(
        w.begin_owner_maintenance(&s, RecordKind::Observation, "not-activated", &identity(1)),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(count(&w.connection, "maintenance_attempts"), 0);
    let t = target(&w, "live", "[{}]");
    w.capture_turn_installed_live(&t, CAPTURE_FORMAT, "[{}]", &binding, &setup())
        .unwrap();
    let a = w
        .begin_owner_maintenance(&s, RecordKind::Observation, "live-empty", &identity(1))
        .unwrap();
    let p = OwnerMaintenanceProposal {
        attempt: a,
        snapshot: s,
        batch_id: "live-empty".into(),
        fully_read: vec![],
        additions: vec![],
        changes: vec![],
    };
    let checkpoint = w.read_stage_progress(0, Stage::Observer).unwrap();
    let b = publish(&mut w, &p);
    assert_eq!(b.outcome, MaintenanceOutcome::NoProgress);
    assert_eq!(b.after_version, 0);
    assert_eq!(
        w.read_stage_progress(0, Stage::Observer).unwrap(),
        checkpoint
    );
}

#[test]
fn owner_maintenance_reset_keeps_archives_but_never_invents_a_new_writer_route() {
    let mut f = populated();
    clean_examine(&mut f);
    let mut w = writer(&f);
    let mut p = begin(&f, &mut w, RecordKind::Observation, "removed", 1);
    support(&f, &mut p, &["a"]);
    p.changes = vec![MembershipChange {
        record_id: "a".into(),
        action: remove(),
    }];
    let b = publish(&mut w, &p);
    let fixed = p.snapshot.clone();
    MemoryStore::reset_locator(&path(&f.dir), &locator()).unwrap();
    assert!(w.publish_owner_maintenance(&p, &b.digest).is_err());
    assert!(w.fail_owner_maintenance(&p.attempt).is_err());
    let binding = w.read_memory_owner_binding().unwrap();
    let active = w
        .read_owner_active_memory_snapshot(&binding.owner, binding.active_window, None)
        .unwrap();
    assert!(active.active.is_empty());
    assert!(w
        .begin_owner_maintenance(
            &active,
            RecordKind::Observation,
            "unsupported-reset-route",
            &identity(2)
        )
        .is_err());
    assert_eq!(snapshot(&f, fixed.window, Some(fixed.cut)), fixed);
    let h = &fixed.active[0].header;
    assert!(f
        .historical
        .read_owner_record_bound(h, fixed.cut, MAX_OWNER_BODY_BYTES)
        .unwrap()
        .is_some());
    assert_eq!(
        w.read_owner_maintenance_batch(&binding.owner, p.attempt.window, "removed", &b.digest)
            .unwrap(),
        Some(b)
    );
    assert_eq!(
        w.read_owner_maintenance_attempt(
            &binding.owner,
            p.attempt.window,
            RecordKind::Observation,
            "removed"
        )
        .unwrap()
        .unwrap()
        .outcome,
        MaintenanceOutcome::Completed
    );
    w.retire().unwrap();
    assert!(w
        .read_owner_maintenance_batch(&binding.owner, p.attempt.window, "removed", &digest(&p))
        .is_err());
    assert!(w
        .begin_owner_maintenance(&active, RecordKind::Observation, "retired", &identity(2))
        .is_err());
}
