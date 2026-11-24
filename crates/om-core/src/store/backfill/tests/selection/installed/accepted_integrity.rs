use super::*;

#[test]
fn first_accepted_never_skips_an_existing_prior_capture_to_reach_the_boundary() {
    let mut f = Fixture::new();
    let dir = tempfile::tempdir().unwrap();
    let mut s = acquire(&dir, "live");
    let prior = target(&s, "prior", "[{}]");
    s.capture_turn(&prior, CAPTURE_FORMAT, "[{}]").unwrap();
    let boundary = bound(save(&mut s, "first", &setup()));
    f.expected = s.read_memory_owner_binding().unwrap();
    f.historical = MemoryStore::acquire(&path(&dir), &locator(), None).unwrap();
    f.boundary = boundary;
    f.descriptor.scope = f.historical.scope.clone();
    f.descriptor.import_id = f.boundary.import_id.clone();
    f.prefix.boundary_entry_id = f.boundary.target.admission.anchor.entry_id.clone();
    f.dir = dir;
    install(&mut f);
    drain(&mut f);
    let before = std::fs::read(path(&f.dir)).unwrap();
    assert_eq!(
        preparation(&f),
        InstalledObserverPreparation::UnsupportedPendingDelivery
    );
    assert_eq!(s.read_checkpoint().unwrap().current, 0);
    assert_eq!(std::fs::read(path(&f.dir)).unwrap(), before);
}

#[test]
fn first_accepted_output_destination_metadata_cannot_be_substituted_on_reopen_or_replay() {
    for mutation in [
        "UPDATE accepted_owner_outputs SET bounds=json_set(bounds,'$.start.message',1)",
        "UPDATE accepted_owner_outputs SET source_revision=source_revision+1",
        "UPDATE accepted_owner_outputs SET encoded_bytes=0",
        "UPDATE source_bindings SET origin=json_set(origin,'$.advancement_id','wrong')",
        "DELETE FROM backfill_import_bindings",
    ] {
        let mut f = Fixture::new();
        install(&mut f);
        drain(&mut f);
        let p = input(&f);
        let records = vec![output(&p)];
        live(&f)
            .commit_installed_observer(&f.expected, "accepted", &p, &records)
            .unwrap();
        let c = db(&f.dir);
        c.pragma_update(None, "foreign_keys", false).unwrap();
        c.pragma_update(None, "ignore_check_constraints", true)
            .unwrap();
        c.execute_batch("DROP TRIGGER accepted_owner_output_immutable")
            .unwrap();
        c.execute_batch(mutation).unwrap();
        let before = std::fs::read(path(&f.dir)).unwrap();
        assert!(
            live(&f).read_stage_progress(0, Stage::Observer).is_err(),
            "{mutation}"
        );
        assert!(
            live(&f)
                .commit_installed_observer(&f.expected, "accepted", &p, &records)
                .is_err(),
            "{mutation}"
        );
        assert!(
            f.historical
                .prepare_owner_reflector(&f.expected, 64, MAX_REFLECTOR_INPUT_BYTES)
                .is_err(),
            "{mutation}"
        );
        assert_eq!(std::fs::read(path(&f.dir)).unwrap(), before);
    }
}
