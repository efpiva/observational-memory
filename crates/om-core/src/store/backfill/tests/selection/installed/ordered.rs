use super::*;
#[path = "receipt_source.rs"]
mod receipt_source;

// Native endpoints span variable raw ranges. Neither range size nor the join
// claims that each opaque delivered array element is one native event.
fn turn(s: &MemoryStore, id: &str, parent: &str, n: u64, body: &str) -> AdmissionTarget {
    let mut t = target(s, id, body);
    t.admission.anchor.entry_id = format!("{id}-user");
    t.admission.anchor.effective_parent_id = Some(parent.into());
    t.admission.anchor.sequence = Some(10 + n * 5);
    t.admission.anchor.message_position = Some(20 + n * 3);
    t.admission.logical_turn_id = format!("logical-{id}");
    t.terminal.entry_id = format!("{id}-terminal");
    t.terminal.sequence = Some(14 + n * 5);
    t.terminal.message_position = Some(22 + n * 3);
    t
}
fn next(s: &MemoryStore, expected: &MemoryOwnerBinding) -> ObserverInput {
    let InstalledObserverPreparation::Ready(p) = s
        .prepare_installed_observer(expected, MAX_STAGE_INPUT_BYTES)
        .unwrap()
    else {
        panic!("expected proven next delivery");
    };
    let before = s.read_stage_progress(0, Stage::Observer).unwrap();
    let checkpoint = s.read_checkpoint().unwrap();
    let reads = deny_bodies(&s.connection);
    let InstalledObserverSelection::Ready(binding) = s.select_installed_observer(expected).unwrap()
    else {
        panic!("expected metadata-only next delivery");
    };
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    s.connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    assert_eq!(
        s.prepare_installed_observer_bound(&binding, MAX_STAGE_INPUT_BYTES)
            .unwrap(),
        p
    );
    assert_eq!(s.read_stage_progress(0, Stage::Observer).unwrap(), before);
    assert_eq!(s.read_checkpoint().unwrap(), checkpoint);
    p
}
fn observed(input: &ObserverInput, id: &str) -> MemoryRecord {
    record(
        id,
        input
            .messages
            .iter()
            .map(|m| m.binding.source.clone())
            .collect(),
    )
}

fn journey(history: bool) {
    let mut historical = history.then(|| {
        let mut f = Fixture::with_first(&setup(), |s| turn(s, "A", "previous", 0, "[{}]"));
        install(&mut f);
        drain(&mut f);
        f
    });
    let dir = (!history).then(|| tempfile::tempdir().unwrap());
    let d = if let Some(f) = &historical {
        &f.dir
    } else {
        dir.as_ref().unwrap()
    };
    let mut s = acquire(d, "live");
    let expected = s.read_memory_owner_binding().unwrap();
    let a = turn(&s, "A", "previous", 0, "[{}]");
    if !history {
        s.capture_turn_installed_live(&a, CAPTURE_FORMAT, "[{}]", &expected, &setup())
            .unwrap();
    }
    let imports = count(&s.connection, "historical_imports");
    assert_eq!(imports, i64::from(history));
    // Descriptor-only/store revisions are not captured holes in the frontier.
    let metadata = target(&s, "metadata-only", "[{}]");
    s.record_admission(s.revision().unwrap(), &metadata)
        .unwrap();
    let ap = next(&s, &expected);
    let ar = vec![observed(&ap, "A-output")];
    let aresult = s
        .commit_installed_observer(&expected, "A-batch", &ap, &ar)
        .unwrap();
    let frozen = s
        .prepare_owner_reflector(&expected, 1, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap();
    assert_eq!(frozen.headers()[0].id, "A-output");

    let c = turn(&s, "C", "B-terminal", 2, "[{},{}]");
    s.capture_turn(&c, CAPTURE_FORMAT, "[{},{}]").unwrap();
    let scope = s.scope.clone();
    drop(s);
    let mut s = MemoryStore::open_managed(&path(d), scope).unwrap();
    // Reopen before commit: saved C is available even though B has never arrived.
    let cp = next(&s, &expected);
    assert_eq!(cp.target, c);
    assert_eq!(cp.messages[0].position.item, 2);
    let cr = vec![observed(&cp, "C-output")];
    let cresult = s
        .commit_installed_observer(&expected, "C-batch", &cp, &cr)
        .unwrap();
    assert_eq!(s.read_checkpoint().unwrap().current, cp.captured_revision);

    let b = turn(&s, "B", "A-terminal", 1, "[{},{},{}]");
    s.capture_turn(&b, CAPTURE_FORMAT, "[{},{},{}]").unwrap();
    let bp = next(&s, &expected);
    assert_eq!(bp.target, b);
    assert_eq!(bp.messages.len(), 3);
    assert_eq!(bp.messages[0].position.item, 3);
    assert_ne!(bp.captured_revision, bp.messages[0].position.item);
    let bresult = s
        .commit_installed_observer(&expected, "B-empty", &bp, &[])
        .unwrap();
    // A,C,B is examination order, not a claim about a native prefix.
    assert_eq!(s.read_checkpoint().unwrap().current, bp.captured_revision);
    assert_eq!(
        s.read_projection_state().unwrap().observer.cursor,
        bresult.cursor
    );
    assert_eq!(bp.after_revision, cp.captured_revision);
    assert!(cp.captured_revision < bp.captured_revision);
    assert_eq!(s.read_checkpoint().unwrap().current, bp.captured_revision);
    assert_eq!(
        s.prepare_installed_observer(&expected, MAX_STAGE_INPUT_BYTES)
            .unwrap(),
        InstalledObserverPreparation::Drained
    );
    assert_eq!(count(&s.connection, "accepted_receipts"), 3);
    assert_eq!(count(&s.connection, "accepted_owner_outputs"), 2);
    assert_eq!(count(&s.connection, "historical_imports"), imports);
    // Both populated and clean-empty old results survive last_result changes.
    assert_eq!(
        s.commit_installed_observer(&expected, "A-batch", &ap, &ar)
            .unwrap(),
        aresult
    );
    assert_eq!(
        s.commit_installed_observer(&expected, "B-empty", &bp, &[])
            .unwrap(),
        bresult
    );
    assert_eq!(
        s.commit_installed_observer(&expected, "C-batch", &cp, &cr)
            .unwrap(),
        cresult
    );
    assert_eq!(
        s.commit_installed_observer(&expected, "B-empty", &bp, &[observed(&bp, "not-empty")]),
        Err(invalid(ValidationError::AdmissionConflict))
    );
    let mut conflict = ar.clone();
    conflict[0].text.push('x');
    assert_eq!(
        s.commit_installed_observer(&expected, "A-batch", &ap, &conflict),
        Err(invalid(ValidationError::AdmissionConflict))
    );
    assert_eq!(
        s.commit_observer("A-batch", &ap, &ar),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(
        s.get_source_binding(&cp.messages[0].binding.source.entry_id)
            .unwrap(),
        Some(cp.messages[0].binding.clone())
    );
    let count_payloads: i64 = s
        .connection
        .query_row(
            "SELECT count(*) FROM records WHERE id IN ('A-output','C-output')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count_payloads, 2);
    assert_eq!(
        count(&s.connection, "record_positions"),
        2 + i64::from(history)
    );
    assert_eq!(
        s.connection
            .query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| r
                .get::<_, i64>(
                0
            ))
            .unwrap(),
        0
    );

    // Lagged preparation validates each exact old publication batch, without
    // capture/result bodies, and includes the ordered positions rather than
    // arrival revisions. The older frozen page remains valid after graph growth.
    deny_bodies(&s.connection);
    let lagged = s
        .prepare_owner_reflector(&expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap();
    assert_eq!(
        lagged
            .headers()
            .iter()
            .map(|h| h.id.as_str())
            .collect::<Vec<_>>(),
        vec!["A-output", "C-output"]
    );
    let positions: Vec<SourceBounds> = s
        .connection
        .prepare("SELECT bounds FROM accepted_owner_outputs ORDER BY observer_revision")
        .unwrap()
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .map(|r| decode(&r.unwrap()).unwrap())
        .collect();
    assert_eq!(positions[0].start.item, 1);
    assert_eq!(positions[1].end.item, 2);
    assert_eq!(
        s.read_stage_progress(0, Stage::Observer).unwrap().revision,
        3
    );
    s.connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    s.commit_owner_reflector("frozen-A", &frozen, &[]).unwrap();
    let remaining = s
        .prepare_owner_reflector(&expected, 1, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap();
    assert_eq!(remaining.headers()[0].id, "C-output");
    assert!(remaining.headers()[0].created_revision > frozen.upper_graph_revision());
    s.commit_owner_reflector("later-C", &remaining, &[])
        .unwrap();
    assert!(s
        .prepare_owner_reflector(&expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .headers()
        .is_empty());
    assert_eq!(
        count(&s.connection, "owner_reflector_examinations"),
        2 + i64::from(history)
    );
    drop(s);
    let mut s = acquire(d, "live");
    assert_eq!(
        s.commit_installed_observer(&expected, "B-empty", &bp, &[])
            .unwrap(),
        bresult
    );
    assert_eq!(
        s.prepare_installed_observer(&expected, MAX_STAGE_INPUT_BYTES)
            .unwrap(),
        InstalledObserverPreparation::Drained
    );
    s.retire().unwrap();
    assert_eq!(count(&s.connection, "accepted_receipts"), 0);
    assert_eq!(count(&s.connection, "accepted_activations"), 0);
    // Retain the fixture until its temp database is no longer in use.
    historical.take();
}
#[test]
fn read_order_history_first_acb_uses_common_memory_and_exact_older_batches() {
    journey(true);
}
#[test]
fn read_order_live_only_acb_uses_common_memory_without_history_imports() {
    journey(false);
}

fn fresh() -> (TempDir, MemoryStore, MemoryOwnerBinding) {
    let d = tempfile::tempdir().unwrap();
    let mut s = acquire(&d, "live");
    let expected = s.read_memory_owner_binding().unwrap();
    let a = turn(&s, "A", "previous", 0, "[{}]");
    s.capture_turn_installed_live(&a, CAPTURE_FORMAT, "[{}]", &expected, &setup())
        .unwrap();
    (d, s, expected)
}

#[test]
fn ordered_later_overlap_does_not_poison_prepared_work_and_single_turn_is_refused() {
    for variant in 0..10 {
        let (d, mut s, expected) = fresh();
        let ap = next(&s, &expected);
        let saved = s
            .commit_installed_observer(&expected, "A", &ap, &[])
            .unwrap();
        let b = turn(&s, "B", "A-terminal", 1, "[{}]");
        s.capture_turn(&b, CAPTURE_FORMAT, "[{}]").unwrap();
        let prepared = next(&s, &expected);
        let InstalledObserverSelection::Ready(binding) =
            s.select_installed_observer(&expected).unwrap()
        else {
            panic!("B metadata");
        };
        let mut z = turn(&s, "late", "unrelated-parent", 3, "[{}]");
        match variant {
            0 => z = turn(&s, "competing-B", "A-terminal", 1, "[{}]"),
            1 => {
                z.admission.anchor.sequence = Some(0);
                z.terminal.sequence = Some(4);
                z.admission.anchor.message_position = Some(0);
                z.terminal.message_position = Some(2);
            }
            2 => {
                z.admission.anchor.sequence = None;
                z.terminal.sequence = None;
            }
            3 => z.admission.anchor.entry_id = "A-user".into(),
            4 => z.terminal.entry_id = "A-terminal".into(),
            5 => z.admission.anchor.sequence = Some(12),
            6 => z.admission.anchor.message_position = Some(21),
            7 => z.terminal.entry_id = z.admission.anchor.entry_id.clone(),
            8 => z.terminal.entry_id = "A-user".into(),
            _ => z.admission.anchor.entry_id = "A-terminal".into(),
        }
        s.capture_turn(&z, CAPTURE_FORMAT, "[{}]").unwrap();
        assert_eq!(
            s.select_installed_observer(&expected).unwrap(),
            InstalledObserverSelection::Ready(binding.clone())
        );
        assert_eq!(
            s.prepare_installed_observer_bound(&binding, MAX_STAGE_INPUT_BYTES)
                .unwrap(),
            prepared
        );
        s.commit_installed_observer(&expected, "B", &prepared, &[])
            .unwrap();
        let before = std::fs::read(path(&d)).unwrap();
        if variant == 7 {
            assert_eq!(
                s.prepare_installed_observer(&expected, MAX_STAGE_INPUT_BYTES)
                    .unwrap(),
                InstalledObserverPreparation::UnsupportedPendingDelivery
            );
        } else {
            assert_eq!(next(&s, &expected).target, z);
        }
        assert_eq!(std::fs::read(path(&d)).unwrap(), before);
        assert_eq!(
            s.commit_installed_observer(&expected, "A", &ap, &[])
                .unwrap(),
            saved
        );
        assert_eq!(count(&s.connection, "accepted_receipts"), 2);
        assert_eq!(count(&s.connection, "accepted_owner_outputs"), 0);
    }
}

#[test]
fn ordered_receipt_failure_rolls_back_graph_sources_and_checkpoint() {
    for trigger in [
        "CREATE TRIGGER fail BEFORE INSERT ON accepted_receipts BEGIN SELECT RAISE(ABORT,'test'); END",
        "CREATE TRIGGER fail BEFORE INSERT ON accepted_receipts BEGIN SELECT RAISE(IGNORE); END",
        "CREATE TRIGGER fail BEFORE UPDATE ON delivery_order BEGIN SELECT RAISE(IGNORE); END",
        "CREATE TRIGGER fail BEFORE INSERT ON accepted_owner_outputs BEGIN SELECT RAISE(IGNORE); END",
        "CREATE TRIGGER fail BEFORE INSERT ON record_positions BEGIN SELECT RAISE(IGNORE); END",
        "CREATE TRIGGER fail BEFORE UPDATE OF processed_through ON scopes BEGIN SELECT RAISE(IGNORE); END",
    ] {
        let (d, mut s, expected) = fresh();
        let ap = next(&s, &expected);
        s.connection.execute_batch(trigger).unwrap();
        let before = std::fs::read(path(&d)).unwrap();
        assert!(s.commit_installed_observer(&expected, "A", &ap, &[observed(&ap, "A-output")]).is_err(), "{trigger}");
        assert_eq!(std::fs::read(path(&d)).unwrap(), before);
        for table in ["records", "record_positions", "source_bindings", "accepted_owner_outputs", "accepted_receipts"] {
            assert_eq!(count(&s.connection, table), 0);
        }
        assert_eq!(s.read_checkpoint().unwrap().current, 0);
        assert_eq!(s.read_stage_progress(0, Stage::Observer).unwrap().revision, 0);
        s.connection.execute_batch("DROP TRIGGER fail").unwrap();
        s.commit_installed_observer(&expected, "A", &ap, &[]).unwrap();
    }
}

#[test]
fn ordered_unrelated_future_does_not_stale_selection_but_foreign_generation_is_not_adopted() {
    let (d, mut s, expected) = fresh();
    let ap = next(&s, &expected);
    s.commit_installed_observer(&expected, "A", &ap, &[])
        .unwrap();
    let b = turn(&s, "B", "A-terminal", 1, "[{}]");
    s.capture_turn(&b, CAPTURE_FORMAT, "[{}]").unwrap();
    let bp = next(&s, &expected);
    let InstalledObserverSelection::Ready(binding) =
        s.select_installed_observer(&expected).unwrap()
    else {
        panic!("B metadata");
    };
    let future = turn(&s, "D", "C-terminal", 3, "[{}]");
    s.capture_turn(&future, CAPTURE_FORMAT, "[{}]").unwrap();
    let scope = s.scope.clone();
    drop(s);
    let mut s = MemoryStore::open_managed(&path(&d), scope).unwrap();
    assert_eq!(
        s.select_installed_observer(&expected).unwrap(),
        InstalledObserverSelection::Ready(binding.clone())
    );
    assert_eq!(
        s.prepare_installed_observer_bound(&binding, MAX_STAGE_INPUT_BYTES)
            .unwrap(),
        bp
    );
    s.commit_installed_observer(&expected, "B", &bp, &[])
        .unwrap();
    let mut foreign = acquire(&d, "foreign");
    let c = turn(&foreign, "C", "B-terminal", 2, "[{}]");
    foreign.capture_turn(&c, CAPTURE_FORMAT, "[{}]").unwrap();
    assert!(foreign
        .prepare_installed_observer(&expected, MAX_STAGE_INPUT_BYTES)
        .is_err());
    let dp = next(&s, &expected);
    assert_eq!(dp.target, future);
    s.commit_installed_observer(&expected, "D", &dp, &[])
        .unwrap();
    assert_eq!(
        s.prepare_installed_observer(&expected, MAX_STAGE_INPUT_BYTES)
            .unwrap(),
        InstalledObserverPreparation::UnsupportedPendingDelivery
    );
    assert_eq!(foreign.read_checkpoint().unwrap().current, 0);
    assert_eq!(count(&s.connection, "accepted_receipts"), 3);
}

#[test]
fn ordered_inter_turn_links_and_coordinates_are_not_selection_gates() {
    for variant in 0..6 {
        let (_d, mut s, expected) = fresh();
        let ap = next(&s, &expected);
        s.commit_installed_observer(&expected, "A", &ap, &[])
            .unwrap();
        let mut b = turn(&s, "B", "A-terminal", 1, "[{}]");
        match variant {
            0 => b.admission.anchor.effective_parent_id = Some("unproven-parent".into()),
            1 => b.admission.anchor.sequence = Some(16),
            2 => b.admission.anchor.message_position = Some(24),
            3 => b.admission.anchor.sequence = None,
            4 => b.admission.anchor.message_position = None,
            _ => b.admission.anchor.entry_id = "A-terminal".into(),
        }
        s.capture_turn(&b, CAPTURE_FORMAT, "[{}]").unwrap();
        assert_eq!(next(&s, &expected).target, b);
        assert_eq!(count(&s.connection, "accepted_receipts"), 1);
    }
    let d = tempfile::tempdir().unwrap();
    let mut s = acquire(&d, "live");
    let expected = s.read_memory_owner_binding().unwrap();
    let mut a = turn(&s, "A", "previous", 0, "[{}]");
    a.admission.anchor.sequence = Some(u64::MAX - 4);
    a.terminal.sequence = Some(u64::MAX);
    s.capture_turn_installed_live(&a, CAPTURE_FORMAT, "[{}]", &expected, &setup())
        .unwrap();
    let p = next(&s, &expected);
    s.commit_installed_observer(&expected, "A", &p, &[])
        .unwrap();
    // Previous u64::MAX imposes no cross-turn successor arithmetic.
    let mut b = turn(&s, "B", "A-terminal", 1, "[{}]");
    b.admission.anchor.sequence = None;
    b.terminal.sequence = None;
    s.capture_turn(&b, CAPTURE_FORMAT, "[{}]").unwrap();
    assert_eq!(next(&s, &expected).target, b);
}

#[test]
fn ordered_late_competing_predecessor_preserves_commits_and_saved_read_order() {
    let (d, mut s, expected) = fresh();
    let ap = next(&s, &expected);
    s.commit_installed_observer(&expected, "A", &ap, &[])
        .unwrap();
    let b = turn(&s, "B", "A-terminal", 1, "[{}]");
    s.capture_turn(&b, CAPTURE_FORMAT, "[{}]").unwrap();
    let bp = next(&s, &expected);
    let saved = s
        .commit_installed_observer(&expected, "B", &bp, &[])
        .unwrap();
    let c = turn(&s, "C", "B-terminal", 2, "[{}]");
    s.capture_turn(&c, CAPTURE_FORMAT, "[{}]").unwrap();
    let cp = next(&s, &expected);
    let conflict = turn(&s, "late-B", "A-terminal", 1, "[{}]");
    s.capture_turn(&conflict, CAPTURE_FORMAT, "[{}]").unwrap();
    let before = std::fs::read(path(&d)).unwrap();
    assert_eq!(next(&s, &expected), cp);
    assert_eq!(std::fs::read(path(&d)).unwrap(), before);
    s.commit_installed_observer(&expected, "C", &cp, &[])
        .unwrap();
    assert_eq!(next(&s, &expected).target, conflict);
    assert_eq!(
        s.commit_installed_observer(&expected, "B", &bp, &[])
            .unwrap(),
        saved
    );
    assert_eq!(count(&s.connection, "accepted_receipts"), 3);
}

#[test]
fn ordered_older_output_metadata_cannot_hide_behind_the_latest_receipt() {
    let (d, mut s, expected) = fresh();
    for (n, id, parent) in [(0, "A", "previous"), (1, "B", "A-terminal")] {
        if n > 0 {
            let t = turn(&s, id, parent, n, "[{}]");
            s.capture_turn(&t, CAPTURE_FORMAT, "[{}]").unwrap();
        }
        let p = next(&s, &expected);
        s.commit_installed_observer(&expected, id, &p, &[observed(&p, &format!("{id}-output"))])
            .unwrap();
    }
    let c = db(&d);
    c.execute_batch("DROP TRIGGER accepted_owner_output_immutable; UPDATE accepted_owner_outputs SET bounds=json_set(bounds,'$.start.item',2) WHERE observer_revision=1").unwrap();
    let before = std::fs::read(path(&d)).unwrap();
    deny_bodies(&s.connection);
    assert!(s
        .prepare_owner_reflector(&expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .is_err());
    assert_eq!(std::fs::read(path(&d)).unwrap(), before);
}

#[test]
fn ordered_bound_prepare_refuses_forged_and_stale_bindings_before_payload_lookup() {
    let (d, mut s, expected) = fresh();
    let InstalledObserverSelection::Ready(binding) =
        s.select_installed_observer(&expected).unwrap()
    else {
        panic!("A metadata");
    };
    assert_eq!(
        format!("{binding:?}"),
        "InstalledObserverBinding(<protected>)"
    );
    let before = std::fs::read(path(&d)).unwrap();
    let reads = deny_bodies(&s.connection);
    // Both endpoints are complete protected identities, not convenient labels.
    for variant in 0..15 {
        let mut forged = binding.clone();
        match variant {
            0 => forged.owner.owner.lineage_id.push_str("-other"),
            1 => forged.owner.active_window = MemoryWindowId::try_from(2).unwrap(),
            2 => forged.scope.native_generation = Some("other".into()),
            3 => forged.processing_start += 1,
            4 => forged.expected_stage_revision += 1,
            5 => forged.after_revision += 1,
            6 => forged.captured_revision += 1,
            7 => forged.target.advancement_id.push_str("-other"),
            8 => forged.target.owner.engine_id.push_str("-other"),
            9 => forged.target.admission.anchor.idempotency_key = Some("other".into()),
            10 => forged.target.terminal.effective_parent_id = Some("other".into()),
            11 => forged.target.admission.logical_turn_id.push_str("-other"),
            12 => forged.target.delivered_messages_digest.value = "0".repeat(64),
            13 => forged.capture_format.push_str("-other"),
            _ => forged.target.terminal.message_position = Some(999),
        }
        assert_eq!(
            s.prepare_installed_observer_bound(&forged, MAX_STAGE_INPUT_BYTES),
            Err(StoreError::ReadBindingMismatch),
            "variant {variant}"
        );
    }
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    // Positive control proves this guard observes an actual hydration attempt.
    assert!(matches!(
        s.prepare_installed_observer_bound(&binding, MAX_STAGE_INPUT_BYTES),
        Err(StoreError::Storage { .. })
    ));
    assert!(reads.load(std::sync::atomic::Ordering::SeqCst) > 0);
    s.connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    assert_eq!(std::fs::read(path(&d)).unwrap(), before);
    let p = s
        .prepare_installed_observer_bound(&binding, MAX_STAGE_INPUT_BYTES)
        .unwrap();
    assert!(s.prepare_installed_observer_bound(&binding, 1).is_err());
    s.commit_installed_observer(&expected, "A", &p, &[])
        .unwrap();
    let b = turn(&s, "B", "A-terminal", 1, "[{\"later\":true}]");
    s.capture_turn(&b, CAPTURE_FORMAT, "[{\"later\":true}]")
        .unwrap();
    let reads = deny_bodies(&s.connection);
    assert_eq!(
        s.prepare_installed_observer_bound(&binding, MAX_STAGE_INPUT_BYTES),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    s.connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    assert_eq!(next(&s, &expected).target, b);
}

#[test]
fn ordered_bound_prepare_allows_gapped_turn_but_refuses_old_binding() {
    let (_d, mut s, expected) = fresh();
    let InstalledObserverSelection::Ready(binding) =
        s.select_installed_observer(&expected).unwrap()
    else {
        panic!("A metadata");
    };
    let p = s
        .prepare_installed_observer_bound(&binding, MAX_STAGE_INPUT_BYTES)
        .unwrap();
    s.commit_installed_observer(&expected, "A", &p, &[])
        .unwrap();
    let c = turn(&s, "C", "B-terminal", 2, "[{}]");
    s.capture_turn(&c, CAPTURE_FORMAT, "[{}]").unwrap();
    let reads = deny_bodies(&s.connection);
    let InstalledObserverSelection::Ready(selected) =
        s.select_installed_observer(&expected).unwrap()
    else {
        panic!("gapped turn must be selectable")
    };
    assert_eq!(selected.target, c);
    assert_eq!(
        s.prepare_installed_observer_bound(&binding, MAX_STAGE_INPUT_BYTES),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[test]
fn ordered_large_gapped_pending_domain_uses_indexed_read_order() {
    let (_d, mut s, expected) = fresh();
    let InstalledObserverSelection::Ready(binding) =
        s.select_installed_observer(&expected).unwrap()
    else {
        panic!("A metadata");
    };
    let ap = next(&s, &expected);
    s.commit_installed_observer(&expected, "A", &ap, &[])
        .unwrap();
    for n in 1..=260 {
        let id = format!("turn-{n}");
        let parent = if n == 1 {
            "B-terminal".into()
        } else {
            format!("turn-{}-terminal", n - 1)
        };
        let t = turn(&s, &id, &parent, n + 1, "[{}]");
        s.capture_turn(&t, CAPTURE_FORMAT, "[{}]").unwrap();
    }
    let reads = deny_bodies(&s.connection);
    let InstalledObserverSelection::Ready(selected) =
        s.select_installed_observer(&expected).unwrap()
    else {
        panic!("oldest saved turn")
    };
    assert_eq!(selected.target.advancement_id, "turn-1");
    assert_eq!(
        s.prepare_installed_observer_bound(&binding, MAX_STAGE_INPUT_BYTES),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    s.connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    // A late predecessor cannot skip 260 already saved pending captures.
    let b = turn(&s, "B", "A-terminal", 1, "[{}]");
    s.capture_turn(&b, CAPTURE_FORMAT, "[{}]").unwrap();
    let bp = next(&s, &expected);
    assert_eq!(bp.target.advancement_id, "turn-1");
    s.commit_installed_observer(&expected, "turn-1", &bp, &[])
        .unwrap();
    assert_eq!(next(&s, &expected).target.advancement_id, "turn-2");
}

#[test]
fn ordered_capture_preserves_native_u64_metadata_above_sqlite_integer_range() {
    let d = tempfile::tempdir().unwrap();
    let mut s = acquire(&d, "live");
    let expected = s.read_memory_owner_binding().unwrap();
    for (n, id, parent) in [(0, "A", "previous"), (1, "B", "A-terminal")] {
        let mut t = turn(&s, id, parent, n, "[{}]");
        t.admission.anchor.sequence = Some(u64::MAX - 9 + 5 * n);
        t.terminal.sequence = Some(u64::MAX - 5 + 5 * n);
        t.admission.anchor.message_position = Some(u64::MAX - 5 + 3 * n);
        t.terminal.message_position = Some(u64::MAX - 3 + 3 * n);
        if n == 0 {
            s.capture_turn_installed_live(&t, CAPTURE_FORMAT, "[{}]", &expected, &setup())
                .unwrap();
        } else {
            s.capture_turn(&t, CAPTURE_FORMAT, "[{}]").unwrap();
        }
        let input = next(&s, &expected);
        assert_eq!(input.target, t);
        s.commit_installed_observer(&expected, id, &input, &[])
            .unwrap();
    }
    assert_eq!(
        s.prepare_installed_observer(&expected, MAX_STAGE_INPUT_BYTES)
            .unwrap(),
        InstalledObserverPreparation::Drained
    );
}

#[test]
fn ordered_capture_metadata_failure_rolls_back_capture_and_frontier() {
    let (d, mut s, expected) = fresh();
    let before = std::fs::read(path(&d)).unwrap();
    s.connection.execute_batch("CREATE TEMP TRIGGER fail BEFORE INSERT ON delivery_order BEGIN SELECT RAISE(IGNORE); END").unwrap();
    let b = turn(&s, "B", "A-terminal", 1, "[{}]");
    assert!(s.capture_turn(&b, CAPTURE_FORMAT, "[{}]").is_err());
    assert_eq!(std::fs::read(path(&d)).unwrap(), before);
    assert_eq!(count(&s.connection, "delivery_order"), 1);
    assert_eq!(next(&s, &expected).target.advancement_id, "A");
    s.connection.execute_batch("DROP TRIGGER fail").unwrap();
    s.capture_turn(&b, CAPTURE_FORMAT, "[{}]").unwrap();
    assert_eq!(count(&s.connection, "delivery_order"), 2);
}

#[test]
fn ordered_live_checkpoint_crosses_256_reopens_reconciles_and_continues() {
    let (d, mut s, expected) = fresh();
    let mut last = None;
    let mut early_work = None;
    for n in 0..260 {
        if n > 0 {
            let parent = if n == 1 {
                "A-terminal".into()
            } else {
                format!("turn-{}-terminal", n - 1)
            };
            let t = turn(&s, &format!("turn-{n}"), &parent, n, "[{}]");
            s.capture_turn(&t, CAPTURE_FORMAT, "[{}]").unwrap();
        }
        if n == 31 || n == 259 {
            let ticks = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let measured = ticks.clone();
            s.connection.progress_handler(
                100,
                Some(move || {
                    measured.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    false
                }),
            );
            assert!(matches!(
                s.select_installed_observer(&expected).unwrap(),
                InstalledObserverSelection::Ready(_)
            ));
            s.connection.progress_handler(0, None::<fn() -> bool>);
            let work = ticks.load(std::sync::atomic::Ordering::SeqCst);
            if let Some(early) = early_work {
                assert!(work <= early + 20, "selection replayed the committed prefix: {early} -> {work} hundred VM instructions");
            } else {
                early_work = Some(work);
            }
        }
        let input = next(&s, &expected);
        assert_eq!(input.messages[0].position.item, n + 1);
        let batch = format!("batch-{n}");
        let records = if n >= 255 {
            vec![observed(&input, &format!("output-{n}"))]
        } else {
            vec![]
        };
        let result = s
            .commit_installed_observer(&expected, &batch, &input, &records)
            .unwrap();
        assert_eq!(result.stage_revision, n + 1);
        assert_eq!(
            s.read_checkpoint().unwrap().current,
            input.captured_revision
        );
        last = Some((batch, input, records, result));
    }
    let (batch, input, records, result) = last.unwrap();
    // Lose the reply, reopen, and replay the exact old operation once. Neither
    // publication nor examination advances a second time.
    let scope = s.scope.clone();
    drop(s);
    let mut s = MemoryStore::open_managed(&path(&d), scope).unwrap();
    assert_eq!(
        s.commit_installed_observer(&expected, &batch, &input, &records)
            .unwrap(),
        result
    );
    assert_eq!(count(&s.connection, "accepted_receipts"), 260);
    assert_eq!(count(&s.connection, "accepted_owner_outputs"), 5);
    let t = turn(&s, "continued", "turn-259-terminal", 260, "[{}]");
    s.capture_turn(&t, CAPTURE_FORMAT, "[{}]").unwrap();
    let continued = next(&s, &expected);
    assert_eq!(continued.target, t);
    assert_eq!(continued.messages[0].position.item, 261);
    s.commit_installed_observer(
        &expected,
        "continued",
        &continued,
        &[observed(&continued, "continued-output")],
    )
    .unwrap();
    assert_eq!(count(&s.connection, "accepted_receipts"), 261);
    assert_eq!(
        s.prepare_installed_observer(&expected, MAX_STAGE_INPUT_BYTES)
            .unwrap(),
        InstalledObserverPreparation::Drained
    );
    // Loading the accepted positions also exercises the former secondary cap.
    let page = s
        .prepare_owner_reflector(&expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap();
    assert_eq!(page.headers().len(), 6);
}

#[test]
fn saved_turn_after_bookkeeping_gap_reopens_and_duplicate_callback_does_not_republish() {
    let d = tempfile::tempdir().unwrap();
    let mut s = acquire(&d, "live");
    let expected = s.read_memory_owner_binding().unwrap();
    let mut a = turn(&s, "A", "previous", 0, "[{}]");
    a.admission.anchor.sequence = Some(9);
    a.terminal.sequence = Some(10);
    a.admission.anchor.message_position = Some(9);
    a.terminal.message_position = Some(10);
    s.capture_turn_installed_live(&a, CAPTURE_FORMAT, "[{}]", &expected, &setup())
        .unwrap();
    let ap = next(&s, &expected);
    s.commit_installed_observer(&expected, "A", &ap, &[])
        .unwrap();
    let mut b = turn(&s, "B", "bookkeeping-11", 1, "[{}]");
    b.admission.anchor.sequence = Some(12);
    b.terminal.sequence = Some(13);
    b.admission.anchor.message_position = Some(12);
    b.terminal.message_position = Some(13);
    s.capture_turn(&b, CAPTURE_FORMAT, "[{}]").unwrap();
    let scope = s.scope.clone();
    drop(s); // crash before inference/commit
    let mut s = MemoryStore::open_managed(&path(&d), scope.clone()).unwrap();
    let input = next(&s, &expected);
    assert_eq!(input.target, b);
    let before = s.revision().unwrap();
    s.capture_turn(&b, CAPTURE_FORMAT, "[{}]").unwrap();
    assert_eq!(s.revision().unwrap(), before);
    let result = s
        .commit_installed_observer(&expected, "B", &input, &[])
        .unwrap();
    drop(s); // lose successful reply
    let mut s = MemoryStore::open_managed(&path(&d), scope).unwrap();
    assert_eq!(
        s.commit_installed_observer(&expected, "B", &input, &[])
            .unwrap(),
        result
    );
    assert_eq!(
        s.read_accepted_receipts(&expected, 1024 * 1024)
            .unwrap()
            .receipts
            .iter()
            .map(|r| r.target.advancement_id.as_str())
            .collect::<Vec<_>>(),
        ["A", "B"]
    );
    assert_eq!(
        s.prepare_installed_observer(&expected, MAX_STAGE_INPUT_BYTES)
            .unwrap(),
        InstalledObserverPreparation::Drained
    );
}

#[test]
fn history_first_delayed_prefix_endpoints_remain_pending_without_body_reads() {
    for variant in 0..4 {
        let mut f = Fixture::with_first(&setup(), |s| turn(s, "A", "previous", 0, "[{}]"));
        install(&mut f);
        drain(&mut f);
        let mut s = acquire(&f.dir, "live");
        let ap = next(&s, &f.expected);
        s.commit_installed_observer(&f.expected, "A", &ap, &[])
            .unwrap();
        let mut t = turn(&s, "delayed", "unrelated-parent", 1, "[{}]");
        match variant {
            0 => {
                t.admission.anchor.entry_id = "older-a".into();
                t.terminal.entry_id = "older-b".into();
            }
            1 => t.admission.anchor.entry_id = "older-b".into(),
            2 => t.terminal.entry_id = "older-a".into(),
            _ => {}
        }
        s.capture_turn(&t, CAPTURE_FORMAT, "[{}]").unwrap();
        let progress = s.read_stage_progress(0, Stage::Observer).unwrap();
        let checkpoint = s.read_checkpoint().unwrap();
        let reads = deny_bodies(&s.connection);
        let selected = s.select_installed_observer(&f.expected).unwrap();
        if variant < 3 {
            assert_eq!(
                selected,
                InstalledObserverSelection::UnsupportedPendingDelivery
            );
        } else {
            let InstalledObserverSelection::Ready(binding) = selected else {
                panic!("ordinary post-boundary turn")
            };
            assert_eq!(binding.target, t);
        }
        assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(s.read_stage_progress(0, Stage::Observer).unwrap(), progress);
        assert_eq!(s.read_checkpoint().unwrap(), checkpoint);
        assert_eq!(count(&s.connection, "accepted_receipts"), 1);
    }
}

#[test]
fn pending_receipt_contradiction_is_not_silently_skipped() {
    let (_d, mut s, expected) = fresh();
    let ap = next(&s, &expected);
    s.commit_installed_observer(&expected, "A", &ap, &[])
        .unwrap();
    s.connection
        .execute(
            "UPDATE delivery_order SET pending=1 WHERE captured_revision=?1",
            [ap.captured_revision as i64],
        )
        .unwrap();
    assert_eq!(
        s.select_installed_observer(&expected),
        Err(StoreError::InvalidStoredData)
    );
}

#[test]
fn legacy_nonmonotonic_receipts_keep_lower_pending_capture_and_do_not_replay_higher() {
    let (d, mut s, expected) = fresh();
    let ap = next(&s, &expected);
    s.commit_installed_observer(&expected, "A", &ap, &[])
        .unwrap();
    let c = turn(&s, "C", "B-terminal", 2, "[{}]");
    s.capture_turn(&c, CAPTURE_FORMAT, "[{}]").unwrap();
    let cr = s.revision().unwrap();
    let b = turn(&s, "B", "A-terminal", 1, "[{}]");
    s.capture_turn(&b, CAPTURE_FORMAT, "[{}]").unwrap();
    // Construct the schema-23 legacy state: native-order B was examined while
    // earlier-arriving C was pending. No production selector skips C now.
    s.connection
        .execute(
            "UPDATE delivery_order SET pending=0 WHERE captured_revision=?1",
            [cr as i64],
        )
        .unwrap();
    s.connection
        .execute(
            "UPDATE scopes SET processed_through=?1 WHERE identity=?2",
            params![cr as i64, s.scope_key],
        )
        .unwrap();
    let bp = next(&s, &expected);
    assert_eq!(bp.target, b);
    s.commit_installed_observer(&expected, "B", &bp, &[])
        .unwrap();
    s.connection
        .execute(
            "UPDATE delivery_order SET pending=1 WHERE captured_revision=?1",
            [cr as i64],
        )
        .unwrap();
    s.connection
        .execute(
            "UPDATE scopes SET processed_through=?1 WHERE identity=?2",
            params![ap.captured_revision as i64, s.scope_key],
        )
        .unwrap();
    // A legacy sticky overlap flag is compatibility residue, not an ordering gate.
    s.connection
        .execute("UPDATE delivery_order SET conflict=1", [])
        .unwrap();
    let scope = s.scope.clone();
    drop(s);
    let mut s = MemoryStore::open_managed(&path(&d), scope).unwrap();
    let cp = next(&s, &expected);
    assert_eq!(cp.target, c);
    assert!(cp.captured_revision < cp.after_revision);
    s.commit_installed_observer(&expected, "C", &cp, &[])
        .unwrap();
    assert_eq!(s.read_checkpoint().unwrap().current, bp.captured_revision);
    let scope = s.scope.clone();
    drop(s);
    let s = MemoryStore::open_managed(&path(&d), scope).unwrap();
    let receipts = s.read_accepted_receipts(&expected, 1024 * 1024).unwrap();
    assert_eq!(
        receipts
            .receipts
            .iter()
            .map(|r| (r.ordinal, r.captured_revision))
            .collect::<Vec<_>>(),
        [
            (1, ap.captured_revision),
            (2, bp.captured_revision),
            (3, cp.captured_revision)
        ]
    );
    assert_eq!(
        s.prepare_installed_observer(&expected, MAX_STAGE_INPUT_BYTES)
            .unwrap(),
        InstalledObserverPreparation::Drained
    );
}
