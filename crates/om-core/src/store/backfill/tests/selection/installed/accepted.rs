use super::*;
#[path = "activation.rs"]
mod activation;
#[path = "accepted_integrity.rs"]
mod integrity;
#[path = "ordered.rs"]
mod ordered;

fn live(f: &Fixture) -> MemoryStore {
    MemoryStore::open_managed(&path(&f.dir), f.boundary.capture_scope.clone()).unwrap()
}
fn preparation(f: &Fixture) -> InstalledObserverPreparation {
    let s = live(f);
    let prepared = s
        .prepare_installed_observer(&f.expected, MAX_STAGE_INPUT_BYTES)
        .unwrap();
    let reads = deny_bodies(&s.connection);
    let selected = s.select_installed_observer(&f.expected).unwrap();
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    s.connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    match (selected, &prepared) {
        (
            InstalledObserverSelection::PendingHistory,
            InstalledObserverPreparation::PendingHistory,
        )
        | (
            InstalledObserverSelection::PendingReflector,
            InstalledObserverPreparation::PendingReflector,
        )
        | (
            InstalledObserverSelection::UnsupportedPendingDelivery,
            InstalledObserverPreparation::UnsupportedPendingDelivery,
        )
        | (InstalledObserverSelection::Drained, InstalledObserverPreparation::Drained) => {}
        (
            InstalledObserverSelection::Ready(binding),
            InstalledObserverPreparation::Ready(input),
        ) => {
            assert_eq!(
                s.prepare_installed_observer_bound(&binding, MAX_STAGE_INPUT_BYTES)
                    .unwrap(),
                *input
            );
        }
        _ => panic!("selection and preparation disagree"),
    }
    prepared
}
fn input(f: &Fixture) -> ObserverInput {
    let InstalledObserverPreparation::Ready(input) = preparation(f) else {
        panic!("first accepted delivery must be ready")
    };
    input
}
fn drain(f: &mut Fixture) {
    let p = prepare(f, 2);
    commit(
        f,
        "history",
        &p,
        &[record("history", vec![p.entries[0].source.clone()])],
    );
    let p = f
        .historical
        .prepare_owner_reflector(&f.expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap();
    f.historical
        .commit_owner_reflector("history-reflector", &p, &[])
        .unwrap();
}
fn output(input: &ObserverInput) -> MemoryRecord {
    record("accepted", vec![input.messages[0].binding.source.clone()])
}

#[test]
fn first_accepted_waits_for_intake_observer_fragments_and_common_reflector() {
    let mut f = Fixture::new();
    // Even an exact caller-constructed public manifest cannot bypass barriers.
    let s = live(&f);
    let capture = runtime::captured_exact(
        &s.connection,
        &s.scope_key,
        &s.scope,
        &f.boundary.target.advancement_id,
        s.revision().unwrap(),
    )
    .unwrap()
    .unwrap();
    let raw: Vec<&serde_json::value::RawValue> =
        serde_json::from_str(&capture.messages_json).unwrap();
    let blocked = ObserverInput {
        scope: s.scope.clone(),
        processing_start: 0,
        expected_stage_revision: 0,
        after_revision: 0,
        captured_revision: capture.recorded_revision,
        target: capture.target.clone(),
        max_bytes: MAX_STAGE_INPUT_BYTES,
        messages: raw
            .iter()
            .enumerate()
            .map(|(i, r)| progress::accepted_message(&s.scope, &capture, i, r).unwrap())
            .collect(),
    };
    assert_eq!(
        preparation(&f),
        InstalledObserverPreparation::PendingHistory
    );
    assert_eq!(
        live(&f).prepare_observer(0, MAX_STAGE_INPUT_BYTES),
        Err(StoreError::ReadBindingMismatch)
    );
    // The reservation covers other associated generations as well.
    assert_eq!(
        f.historical.prepare_observer(0, MAX_STAGE_INPUT_BYTES),
        Err(StoreError::ReadBindingMismatch)
    );
    f.bind().unwrap();
    f.historical
        .append_historical_entries(&f.descriptor, 0, &f.entries[..1])
        .unwrap();
    assert_eq!(
        preparation(&f),
        InstalledObserverPreparation::PendingHistory
    );
    f.historical
        .append_historical_entries(&f.descriptor, 1, &f.entries[1..])
        .unwrap();
    f.historical.seal_historical_import(&f.descriptor).unwrap();
    assert_eq!(
        preparation(&f),
        InstalledObserverPreparation::PendingHistory
    );
    assert_eq!(
        live(&f).commit_installed_observer(&f.expected, "blocked-history", &blocked, &[]),
        Err(StoreError::InvalidCursor)
    );
    let p = prepare(&f, 1);
    commit(&mut f, "partial-history", &p, &[]);
    assert_eq!(
        preparation(&f),
        InstalledObserverPreparation::PendingHistory
    );
    let p = prepare(&f, 1);
    commit(
        &mut f,
        "history-done",
        &p,
        &[record("history", vec![p.entries[0].source.clone()])],
    );
    assert_eq!(
        preparation(&f),
        InstalledObserverPreparation::PendingReflector
    );
    assert_eq!(
        live(&f).commit_installed_observer(&f.expected, "blocked-reflector", &blocked, &[]),
        Err(StoreError::InvalidCursor)
    );
    let p = f
        .historical
        .prepare_owner_reflector(&f.expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap();
    f.historical
        .commit_owner_reflector("reflect", &p, &[])
        .unwrap();
    assert!(matches!(
        preparation(&f),
        InstalledObserverPreparation::Ready(_)
    ));
    assert_eq!(
        live(&f)
            .read_stage_progress(0, Stage::Observer)
            .unwrap()
            .revision,
        0
    );
    assert_eq!(live(&f).read_checkpoint().unwrap().current, 0);

    let (mut f, mut fragment) = fragment_fixture();
    f.historical
        .commit_installed_historical_observer_fragment(
            &f.expected,
            "fragment",
            &fragment,
            &[fragment_record(&fragment, "fragment")],
        )
        .unwrap();
    // The same helper denies all four payload columns and asserts zero attempts.
    assert_eq!(
        preparation(&f),
        InstalledObserverPreparation::PendingHistory
    );
    for index in 1..fragment.plan.fragments.len() {
        fragment.fragment_index = index;
        fragment.expected_stage_revision = index as u64;
        f.historical
            .commit_installed_historical_observer_fragment(
                &f.expected,
                &format!("fragment-{index}"),
                &fragment,
                &[fragment_record(&fragment, &format!("fragment-{index}"))],
            )
            .unwrap();
        assert_eq!(
            preparation(&f),
            InstalledObserverPreparation::PendingHistory
        );
    }
    let remaining = prepare(&f, 16);
    commit(&mut f, "remaining-history", &remaining, &[]);
    assert_eq!(
        preparation(&f),
        InstalledObserverPreparation::PendingReflector
    );
    let page = f
        .historical
        .prepare_owner_reflector(&f.expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap();
    f.historical
        .commit_owner_reflector("fragment-reflection", &page, &[])
        .unwrap();
    let plain = input(&f);
    let s = live(&f);
    let reads = deny_bodies(&s.connection);
    let InstalledObserverSelection::Ready(binding) =
        s.select_installed_observer(&f.expected).unwrap()
    else {
        panic!("completed fragment history must be ready");
    };
    let mut forged = binding.clone();
    forged.target.terminal.idempotency_key = Some("forged".into());
    assert_eq!(
        s.prepare_installed_observer_bound(&forged, MAX_STAGE_INPUT_BYTES),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    // The same deny guard must still catch an actual accepted-body lookup.
    assert!(matches!(
        s.prepare_installed_observer_bound(&binding, MAX_STAGE_INPUT_BYTES),
        Err(StoreError::Storage { .. })
    ));
    assert!(reads.load(std::sync::atomic::Ordering::SeqCst) > 0);
    s.connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    assert_eq!(
        s.prepare_installed_observer_bound(&binding, MAX_STAGE_INPUT_BYTES)
            .unwrap(),
        plain
    );
    drop(s);
    live(&f)
        .commit_installed_observer(&f.expected, "accepted-after-fragments", &plain, &[])
        .unwrap();
    let s = live(&f);
    let reads = deny_bodies(&s.connection);
    assert_eq!(
        s.prepare_installed_observer_bound(&binding, MAX_STAGE_INPUT_BYTES),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[test]
fn first_accepted_reopens_in_one_graph_then_same_reflector_without_history_reexamination() {
    let mut f = Fixture::with_first(&setup(), |s| {
        let mut t = target(s, "first", "[{}]");
        t.admission.anchor.sequence = Some(10);
        t.terminal.sequence = Some(14);
        t.admission.anchor.message_position = Some(20);
        t.terminal.message_position = Some(22);
        t
    });
    install(&mut f);
    let checkpoint = live(&f).read_checkpoint().unwrap();
    drain(&mut f);
    let history_progress = progress(&f);
    assert_eq!(live(&f).read_checkpoint().unwrap(), checkpoint);
    let p = input(&f);
    assert_eq!(p.scope, f.boundary.capture_scope);
    assert_eq!(p.target, f.boundary.target);
    assert_eq!(p.captured_revision, f.boundary.recorded_revision);
    assert_eq!(p.after_revision, 0);
    let records = vec![output(&p)];
    let InstalledObserverSelection::Ready(binding) =
        live(&f).select_installed_observer(&f.expected).unwrap()
    else {
        panic!("first accepted metadata");
    };
    let unrelated = target(&f.historical, "unrelated-history-source", "[{}]");
    f.historical
        .capture_turn(&unrelated, CAPTURE_FORMAT, "[{}]")
        .unwrap();
    // Later valid arrivals cannot invalidate this exact boundary preparation.
    let mut s = live(&f);
    let mut later = target(&s, "later", "[{}]");
    later.admission.anchor.entry_id = "unrelated-admission".into();
    later.admission.anchor.effective_parent_id = Some("unrelated-parent".into());
    later.admission.anchor.sequence = Some(20);
    later.admission.anchor.message_position = Some(26);
    later.terminal.entry_id = "unrelated-terminal".into();
    later.terminal.sequence = Some(24);
    later.terminal.message_position = Some(28);
    s.capture_turn(&later, CAPTURE_FORMAT, "[{}]").unwrap();
    drop(s);
    let mut s = live(&f);
    assert_eq!(
        s.select_installed_observer(&f.expected).unwrap(),
        InstalledObserverSelection::Ready(binding.clone())
    );
    assert_eq!(
        s.prepare_installed_observer_bound(&binding, MAX_STAGE_INPUT_BYTES)
            .unwrap(),
        p
    );
    let source_before = s.revision().unwrap();
    let saved = s
        .commit_installed_observer(&f.expected, "accepted", &p, &records)
        .unwrap();
    assert_eq!(saved.stage_revision, 1);
    assert_eq!(saved.scope_revision, source_before + 1);
    assert_eq!(graph_revision(&f), 2);
    assert_ne!(saved.scope_revision, graph_revision(&f) as u64);
    assert_eq!(s.read_checkpoint().unwrap().current, p.captured_revision);
    assert_eq!(
        s.read_stage_progress(0, Stage::Reflector).unwrap().revision,
        0
    );
    assert_eq!(s.get_record_position("accepted").unwrap(), None);
    assert_eq!(
        s.get_source_binding(&p.messages[0].binding.source.entry_id)
            .unwrap(),
        Some(p.messages[0].binding.clone())
    );
    assert_eq!(count(&s.connection, "accepted_owner_outputs"), 1);
    assert_eq!(count(&s.connection, "historical_records"), 0);
    assert_eq!(count(&s.connection, "record_positions"), 2);
    let payloads: i64 = s
        .connection
        .query_row(
            "SELECT count(*) FROM records WHERE id='accepted'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(payloads, 1);
    drop(s);
    let mut s = live(&f);
    assert_eq!(
        s.read_stage_progress(0, Stage::Observer)
            .unwrap()
            .last_result,
        Some(saved.clone())
    );
    assert_eq!(
        s.commit_installed_observer(&f.expected, "accepted", &p, &records)
            .unwrap(),
        saved
    );
    let mut conflict = records.clone();
    conflict[0].text.push('x');
    assert_eq!(
        s.commit_installed_observer(&f.expected, "accepted", &p, &conflict),
        Err(invalid(ValidationError::AdmissionConflict))
    );
    assert!(s
        .commit_installed_observer(&f.expected, "stale", &p, &records)
        .is_err());
    assert_eq!(
        s.commit_observer("accepted", &p, &records),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(
        s.prepare_observer(0, MAX_STAGE_INPUT_BYTES),
        Err(StoreError::ReadBindingMismatch)
    );
    // A native link gap does not block the next complete saved turn.
    let InstalledObserverPreparation::Ready(next) = preparation(&f) else {
        panic!("saved later turn")
    };
    assert_eq!(next.target, later);
    let page = s
        .prepare_owner_reflector(&f.expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap();
    assert_eq!(
        page.headers()
            .iter()
            .map(|h| h.id.as_str())
            .collect::<Vec<_>>(),
        vec!["accepted"]
    );
    let h = &page.headers()[0];
    assert!(h.created_revision > 1);
    let OwnerRecordEdge::Terminal { reference } = &h.lineage[0] else {
        panic!("terminal")
    };
    assert_eq!(reference.scope, p.scope);
    assert_eq!(reference.source, p.messages[0].binding.source);
    assert_eq!(
        reference.origin,
        TerminalSourceOrigin::Accepted {
            delivery: p.messages[0].binding.origin.clone()
        }
    );
    let r = MemoryRecord {
        derivation: Derivation::Reflection {
            observation_ids: vec!["accepted".into()],
        },
        ..record("accepted-reflection", vec![])
    };
    let reflected = s
        .commit_owner_reflector("accepted-reflector", &page, &[r.clone()])
        .unwrap();
    assert_eq!(reflected.reflector_revision, 2);
    assert_eq!(reflected.graph_revision, 3);
    drop(s);
    let mut s = live(&f);
    assert_eq!(
        s.commit_owner_reflector("accepted-reflector", &page, &[r])
            .unwrap(),
        reflected
    );
    assert_eq!(count(&s.connection, "owner_reflector_examinations"), 2);
    assert!(s
        .prepare_owner_reflector(&f.expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .headers()
        .is_empty());
    assert_eq!(progress(&f), history_progress);
    assert_eq!(s.read_checkpoint().unwrap().current, p.captured_revision);
    for table in ["projection_heads", "projection_manifests"] {
        assert_eq!(count(&s.connection, table), 0);
    }
    let current = s.read_stage_progress(0, Stage::Observer).unwrap();
    MemoryStore::reset_locator(&path(&f.dir), &locator()).unwrap();
    assert_eq!(
        s.commit_installed_observer(&f.expected, "accepted", &p, &records),
        Err(StoreError::ReadBindingMismatch)
    );
    let binding = s.read_memory_owner_binding().unwrap();
    assert!(s
        .prepare_owner_reflector(&binding, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .headers()
        .is_empty());
    assert!(s
        .prepare_installed_observer(&binding, MAX_STAGE_INPUT_BYTES)
        .is_err());
    assert!(current.revision > 0);
    s.retire().unwrap();
    assert_eq!(count(&db(&f.dir), "accepted_owner_outputs"), 0);
}

#[test]
fn first_accepted_empty_advances_only_examination_and_later_generations_remain_pending() {
    let mut f = Fixture::new();
    install(&mut f);
    drain(&mut f);
    let p = input(&f);
    let before = graph_revision(&f);
    let saved = live(&f)
        .commit_installed_observer(&f.expected, "empty", &p, &[])
        .unwrap();
    assert_eq!(graph_revision(&f), before);
    assert_eq!(count(&f.historical.connection, "accepted_owner_outputs"), 0);
    assert_eq!(
        live(&f)
            .read_stage_progress(0, Stage::Observer)
            .unwrap()
            .last_result,
        Some(saved.clone())
    );
    assert_eq!(
        live(&f)
            .commit_installed_observer(&f.expected, "empty", &p, &[])
            .unwrap(),
        saved
    );
    assert_eq!(preparation(&f), InstalledObserverPreparation::Drained);
    let mut other = acquire(&f.dir, "later-generation");
    let later = target(&other, "later-generation", "[{}]");
    other.capture_turn(&later, CAPTURE_FORMAT, "[{}]").unwrap();
    assert_eq!(
        preparation(&f),
        InstalledObserverPreparation::UnsupportedPendingDelivery
    );
    assert_eq!(other.read_checkpoint().unwrap().current, 0);
}

#[test]
fn first_accepted_route_scope_cursor_and_transaction_failures_leave_all_frontiers_unchanged() {
    let mut f = Fixture::new();
    install(&mut f);
    drain(&mut f);
    let p = input(&f);
    let records = vec![output(&p)];
    assert!(f
        .historical
        .commit_installed_observer(&f.expected, "wrong-scope", &p, &records)
        .is_err());
    let mut wrong = f.expected.clone();
    wrong.active_window = MemoryWindowId::try_from(2).unwrap();
    assert!(live(&f)
        .commit_installed_observer(&wrong, "wrong-window", &p, &records)
        .is_err());
    let mut forged = p.clone();
    forged.target.advancement_id = "not-boundary".into();
    assert!(live(&f)
        .commit_installed_observer(&f.expected, "forged", &forged, &records)
        .is_err());
    let mut forged = p.clone();
    forged.messages[0].raw_json = "{\"forged\":true}".into();
    assert!(live(&f)
        .commit_installed_observer(&f.expected, "forged-body", &forged, &records)
        .is_err());
    let mut foreign = p.messages[0].binding.source.clone();
    foreign.content_digest = "a".repeat(64);
    assert!(live(&f)
        .commit_installed_observer(
            &f.expected,
            "bad-source",
            &p,
            &[record("bad", vec![foreign])]
        )
        .is_err());
    let c = db(&f.dir);
    c.execute_batch("CREATE TRIGGER fail BEFORE UPDATE ON stage_progress WHEN NEW.stage='observer' BEGIN SELECT RAISE(ABORT,'test'); END").unwrap();
    let before = std::fs::read(path(&f.dir)).unwrap();
    let rev = graph_revision(&f);
    assert!(live(&f)
        .commit_installed_observer(&f.expected, "rollback", &p, &records)
        .is_err());
    assert_eq!(std::fs::read(path(&f.dir)).unwrap(), before);
    assert_eq!(graph_revision(&f), rev);
    for table in ["accepted_owner_outputs", "source_bindings"] {
        assert_eq!(count(&c, table), 0);
    }
    assert_eq!(live(&f).read_checkpoint().unwrap().current, 0);
    c.execute_batch("DROP TRIGGER fail").unwrap();
    live(&f)
        .commit_installed_observer(&f.expected, "works", &p, &records)
        .unwrap();
    // Missing or damaged mapping cannot be reconciled via graph presence.
    c.execute_batch("DELETE FROM accepted_owner_outputs")
        .unwrap();
    assert!(live(&f).read_stage_progress(0, Stage::Observer).is_err());
    assert!(live(&f)
        .commit_installed_observer(&f.expected, "works", &p, &records)
        .is_err());
    assert!(f
        .historical
        .prepare_owner_reflector(&f.expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .is_err());
}

#[test]
fn first_accepted_reflector_preparation_is_metadata_only_and_charges_final_page_plus_body() {
    let mut f = Fixture::new();
    install(&mut f);
    drain(&mut f);
    let p = input(&f);
    let records = vec![output(&p)];
    live(&f)
        .commit_installed_observer(&f.expected, "accepted", &p, &records)
        .unwrap();
    let body_bytes = serde_json::to_vec(&records[0]).unwrap().len();
    let s = live(&f);
    deny_bodies(&s.connection);
    let full = s
        .prepare_owner_reflector(&f.expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap();
    let mut limit = MAX_REFLECTOR_INPUT_BYTES;
    loop {
        let mut measured = serde_json::to_value(&full).unwrap();
        measured["max_bytes"] = serde_json::json!(limit);
        let next = serde_json::to_vec(&measured).unwrap().len() + body_bytes;
        if next == limit {
            break;
        }
        limit = next;
    }
    let exact = s.prepare_owner_reflector(&f.expected, 64, limit).unwrap();
    assert_eq!(exact.headers().len(), 1);
    assert_eq!(
        serde_json::to_vec(&exact).unwrap().len() + body_bytes,
        limit
    );
    assert!(s
        .prepare_owner_reflector(&f.expected, 64, limit - 1)
        .is_err());
    assert_eq!(
        s.read_stage_progress(0, Stage::Observer).unwrap().revision,
        1
    );
}
