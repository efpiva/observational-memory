use super::*;

#[test]
fn ordered_live_activation_is_atomic_immutable_and_does_not_change_to_history() {
    let d = tempfile::tempdir().unwrap();
    let mut s = acquire(&d, "live");
    let expected = s.read_memory_owner_binding().unwrap();
    let first = target(&s, "first", "[{}]");
    s.connection.execute_batch("CREATE TRIGGER fail BEFORE INSERT ON accepted_activations BEGIN SELECT RAISE(ABORT,'test'); END").unwrap();
    let before = std::fs::read(path(&d)).unwrap();
    assert!(s
        .capture_turn_installed_live(&first, CAPTURE_FORMAT, "[{}]", &expected, &setup())
        .is_err());
    assert_eq!(std::fs::read(path(&d)).unwrap(), before);
    assert_eq!(s.revision().unwrap(), 0);
    assert_eq!(count(&s.connection, "admission_targets"), 0);
    s.connection.execute_batch("DROP TRIGGER fail").unwrap();
    assert_eq!(
        s.capture_turn_installed_live(&first, CAPTURE_FORMAT, "[{}]", &expected, &setup())
            .unwrap(),
        AdmissionOutcome::Recorded {
            recorded_revision: 1
        }
    );
    let mut changed = setup();
    changed.config_id = "new-config".into();
    assert_eq!(
        s.capture_turn_installed_live(&first, CAPTURE_FORMAT, "[{}]", &expected, &changed)
            .unwrap(),
        AdmissionOutcome::Duplicate {
            recorded_revision: 1
        }
    );
    let saved: (String, String) = s
        .connection
        .query_row("SELECT mode,setup FROM accepted_activations", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert_eq!(saved.0, "live");
    assert_eq!(decode::<BackfillSetup>(&saved.1).unwrap(), setup());
    let outcome = s
        .capture_turn_with_backfill(&first, CAPTURE_FORMAT, "[{}]", &expected, &changed)
        .unwrap();
    assert_eq!(
        outcome.setup,
        BackfillSetupOutcome::Unavailable(BackfillUnavailable::PriorExaminationOrResults)
    );
    for table in [
        "historical_imports",
        "backfill_boundaries",
        "backfill_import_bindings",
    ] {
        assert_eq!(count(&s.connection, table), 0);
    }
    for mutation in [
        "UPDATE accepted_activations SET mode='history'",
        "UPDATE admission_targets SET messages_json='changed'",
        "DELETE FROM admission_targets",
    ] {
        assert!(s.connection.execute_batch(mutation).is_err());
    }
    assert_eq!(
        s.prepare_observer(0, MAX_STAGE_INPUT_BYTES),
        Err(StoreError::ReadBindingMismatch)
    );
    let InstalledObserverPreparation::Ready(input) = s
        .prepare_installed_observer(&expected, MAX_STAGE_INPUT_BYTES)
        .unwrap()
    else {
        panic!("initial live capture");
    };
    s.commit_installed_observer(&expected, "first-empty", &input, &[])
        .unwrap();
    MemoryStore::reset_locator(&path(&d), &locator()).unwrap();
    let reset = s.read_memory_owner_binding().unwrap();
    let later = target(&s, "later", "[{}]");
    let before = std::fs::read(path(&d)).unwrap();
    assert!(s
        .capture_turn_installed_live(&later, CAPTURE_FORMAT, "[{}]", &reset, &setup())
        .is_err());
    assert!(s.prepare_observer(0, MAX_STAGE_INPUT_BYTES).is_err());
    assert!(s
        .commit_installed_observer(&expected, "first-empty", &input, &[])
        .is_err());
    assert_eq!(std::fs::read(path(&d)).unwrap(), before);
    // Deliberate later legacy window remains operational, never the selected 0.
    s.capture_turn(&later, CAPTURE_FORMAT, "[{}]").unwrap();
    let start = s.read_checkpoint().unwrap().start;
    let input = s
        .prepare_observer(start, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .unwrap();
    s.commit_observer("new-legacy-window", &input, &[]).unwrap();
}

#[test]
fn ordered_live_does_not_adopt_unbound_duplicates_or_legacy_clean_empty_examination() {
    for examined in [false, true] {
        let d = tempfile::tempdir().unwrap();
        let mut s = acquire(&d, "live");
        let expected = s.read_memory_owner_binding().unwrap();
        let t = target(&s, "old", "[{}]");
        s.capture_turn(&t, CAPTURE_FORMAT, "[{}]").unwrap();
        if examined {
            let input = s
                .prepare_observer(0, MAX_STAGE_INPUT_BYTES)
                .unwrap()
                .unwrap();
            s.commit_observer("legacy-empty", &input, &[]).unwrap();
        }
        let proposed = if examined {
            target(&s, "new", "[{}]")
        } else {
            t
        };
        let before = std::fs::read(path(&d)).unwrap();
        assert!(s
            .capture_turn_installed_live(&proposed, CAPTURE_FORMAT, "[{}]", &expected, &setup())
            .is_err());
        assert_eq!(std::fs::read(path(&d)).unwrap(), before);
        assert_eq!(count(&s.connection, "accepted_activations"), 0);
        assert_eq!(count(&s.connection, "accepted_receipts"), 0);
        assert!(s
            .prepare_installed_observer(&expected, MAX_STAGE_INPUT_BYTES)
            .is_err());
    }
}

#[test]
fn ordered_history_startup_cannot_be_changed_to_live_before_intake() {
    let f = Fixture::new();
    let mut s = live(&f);
    let before = std::fs::read(path(&f.dir)).unwrap();
    assert!(s
        .capture_turn_installed_live(
            &f.boundary.target,
            CAPTURE_FORMAT,
            "[{}]",
            &f.expected,
            &setup()
        )
        .is_err());
    assert_eq!(std::fs::read(path(&f.dir)).unwrap(), before);
    assert_eq!(
        preparation(&f),
        InstalledObserverPreparation::PendingHistory
    );
}
