use super::*;
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
use tempfile::TempDir;
mod selection;

fn locator() -> NativeSessionLocator {
    NativeSessionLocator {
        host_namespace: "host".into(),
        agent_id: "agent".into(),
        native_store_id: "store".into(),
        session_key: "key".into(),
        session_id: "session".into(),
    }
}
fn path(d: &TempDir) -> std::path::PathBuf {
    d.path().join("memory.sqlite")
}
fn acquire(d: &TempDir, generation: &str) -> MemoryStore {
    MemoryStore::acquire(&path(d), &locator(), Some(generation.into())).unwrap()
}
fn db(d: &TempDir) -> Connection {
    Connection::open(path(d)).unwrap()
}
fn setup() -> BackfillSetup {
    BackfillSetup {
        setup_id: "setup-v1".into(),
        profile_id: "profile-v1".into(),
        config_id: "config-v1".into(),
        source_format: BACKFILL_SOURCE_FORMAT.into(),
        lookback_cutoff_ms: Some(-1_234_567),
    }
}
fn target(s: &MemoryStore, id: &str, body: &str) -> AdmissionTarget {
    let scope = s.scope();
    let anchor = AdmissionAnchor {
        agent_id: scope.agent_id.clone(),
        native_store_id: scope.native_store_id.clone(),
        session_key: scope.session_key.clone(),
        session_id: scope.session_id.clone(),
        native_generation: scope.native_generation.clone(),
        entry_id: "admission".into(),
        sequence: Some(u64::MAX),
        effective_parent_id: Some("effective-parent".into()),
        message_position: Some(7),
        idempotency_key: Some("key".into()),
    };
    let mut terminal = anchor.clone();
    terminal.entry_id = "terminal".into();
    AdmissionTarget {
        advancement_id: id.into(),
        owner: AdmissionOwner {
            engine_id: "engine".into(),
            plugin_id: Some("plugin".into()),
        },
        admission: UserAdmission {
            anchor,
            logical_turn_id: "logical-turn".into(),
            role: AdmissionRole::User,
        },
        terminal,
        delivered_messages_digest: DeliveredMessageDigest {
            scheme: DeliveredMessageDigestScheme::DeliveredMessagesJsonV1Sha256,
            value: format!(
                "{:x}",
                Sha256::new()
                    .chain_update(b"om-delivered-messages-json-v1\0")
                    .chain_update(body.as_bytes())
                    .finalize()
            ),
        },
    }
}
fn save(s: &mut MemoryStore, id: &str, setup: &BackfillSetup) -> BackfillCaptureOutcome {
    let t = target(s, id, "[{}]");
    let owner = s.read_memory_owner_binding().unwrap();
    s.capture_turn_with_backfill(&t, CAPTURE_FORMAT, "[{}]", &owner, setup)
        .unwrap()
}
fn bound(outcome: BackfillCaptureOutcome) -> BackfillBoundary {
    let BackfillSetupOutcome::Bound {
        boundary,
        proposed_setup_matches: true,
    } = outcome.setup
    else {
        panic!("expected unchanged saved boundary");
    };
    boundary
}
fn count(c: &Connection, table: &str) -> i64 {
    c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}

#[test]
fn first_capture_and_boundary_are_atomic_even_when_boundary_effect_or_verification_fails() {
    for (trigger, expected_error) in [
        ("CREATE TRIGGER fail BEFORE INSERT ON backfill_boundaries BEGIN SELECT RAISE(ABORT,'test'); END;", StoreError::Storage { sqlite_code: Some(1811) }),
        // Post-effect verification rejects corruption before SQLite's deferred FK.
        ("CREATE TRIGGER fail AFTER INSERT ON backfill_boundaries BEGIN UPDATE memory_owners SET active_window=2; END;", StoreError::InvalidStoredData),
    ] {
        let d = tempfile::tempdir().unwrap();
        let mut s = acquire(&d, "a");
        let owner = s.read_memory_owner_binding().unwrap();
        let t = target(&s, "first", "[{}]");
        let c = db(&d);
        c.execute_batch(trigger).unwrap();
        let before = std::fs::read(path(&d)).unwrap();
        let failed = s.capture_turn_with_backfill(&t, CAPTURE_FORMAT, "[{}]", &owner, &setup());
        assert_eq!(failed, Err(expected_error));
        assert_eq!(s.revision().unwrap(), 0);
        assert_eq!(count(&c, "admission_targets"), 0);
        assert_eq!(count(&c, "backfill_boundaries"), 0);
        assert_eq!(s.read_memory_owner_binding().unwrap(), owner);
        assert_eq!(std::fs::read(path(&d)).unwrap(), before);
        c.execute_batch("DROP TRIGGER fail").unwrap();
        let outcome = save(&mut s, "first", &setup());
        assert_eq!(outcome.capture, AdmissionOutcome::Recorded { recorded_revision: 1 });
        let boundary = bound(outcome);
        assert_eq!(boundary.recorded_revision, 1);
        assert_eq!(boundary.target, t);
        assert_eq!(boundary.capture_scope, *s.scope());
        assert_eq!(boundary.window, MemoryWindowId::INITIAL);
        assert_eq!(boundary.setup, setup());
        assert_eq!(count(&c, "backfill_boundaries"), 1);
        assert_eq!(count(&c, "historical_imports"), 0);
        assert_eq!(count(&c, "records"), 0);
        assert_eq!(c.query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
    }
}

#[test]
fn capture_commit_failure_rolls_back_both_capture_and_boundary_without_retry() {
    let d = tempfile::tempdir().unwrap();
    let mut s = acquire(&d, "a");
    let expected = s.read_memory_owner_binding().unwrap();
    let obstruction = db(&d);
    obstruction
        .execute_batch("BEGIN; SELECT count(*) FROM admission_targets;")
        .unwrap();
    let t = target(&s, "first", "[{}]");
    assert_eq!(
        s.capture_turn_with_backfill(&t, CAPTURE_FORMAT, "[{}]", &expected, &setup()),
        Err(StoreError::Storage {
            sqlite_code: Some(5)
        })
    );
    assert_eq!(s.revision().unwrap(), 0);
    assert_eq!(count(&obstruction, "admission_targets"), 0);
    assert_eq!(count(&obstruction, "backfill_boundaries"), 0);
    obstruction.execute_batch("ROLLBACK").unwrap();
    bound(save(&mut s, "first", &setup()));
}

#[test]
fn reopened_exact_metadata_read_denies_all_source_and_result_bodies() {
    let d = tempfile::tempdir().unwrap();
    let mut s = acquire(&d, "generation-a");
    let mut config = setup();
    config.lookback_cutoff_ms = None;
    let boundary = bound(save(&mut s, "first", &config));
    let expected = s.read_memory_owner_binding().unwrap();
    let scope = s.scope().clone();
    drop(s);
    let reader = MemoryStore::open_managed_read_only(&path(&d), scope).unwrap();
    reader
        .connection
        .authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
            AuthAction::Read {
                table_name,
                column_name,
            } if (table_name == "admission_targets" && column_name == "messages_json")
                || (table_name == "historical_entries" && column_name == "raw_json")
                || (table_name == "records" && column_name == "payload") =>
            {
                Authorization::Deny
            }
            _ => Authorization::Allow,
        }));
    let before = std::fs::read(path(&d)).unwrap();
    assert_eq!(
        reader.read_backfill_boundary(&expected).unwrap(),
        Some(boundary.clone())
    );
    assert_eq!(std::fs::read(path(&d)).unwrap(), before);
    assert_eq!(format!("{boundary:?}"), "BackfillBoundary(<protected>)");
    assert_eq!(
        format!("{:?}", boundary.setup),
        "BackfillSetup(<protected>)"
    );
    assert!(!format!("{boundary:?}").contains("session"));
}

#[test]
fn unrelated_concurrent_capture_reopen_duplicate_and_new_generation_keep_the_first_cut() {
    let d = tempfile::tempdir().unwrap();
    let mut a = acquire(&d, "a");
    let first = bound(save(&mut a, "first", &setup()));
    let expected = a.read_memory_owner_binding().unwrap();
    let scope = a.scope().clone();
    // Synthetic WAL permits real neighbor writes concurrent with metadata reads,
    // without adding a retry or altering the production rollback-journal profile.
    db(&d).execute_batch("PRAGMA journal_mode=WAL").unwrap();
    let p = path(&d);
    // Establish both WAL connections before racing reads against neighbor writes,
    // so synthetic WAL recovery is setup rather than part of the concurrency test.
    let mut l = locator();
    l.session_id = "neighbor".into();
    let mut other = MemoryStore::acquire(&p, &l, None).unwrap();
    assert_eq!(
        a.read_backfill_boundary(&expected).unwrap(),
        Some(first.clone())
    );
    std::thread::scope(|threads| {
        threads.spawn(move || {
            for id in ["other-1", "other-2"] {
                save(&mut other, id, &setup());
            }
        });
        for _ in 0..16 {
            assert_eq!(
                a.read_backfill_boundary(&expected).unwrap(),
                Some(first.clone())
            );
        }
    });
    drop(a);
    let mut a = MemoryStore::open_managed(&p, scope).unwrap();
    let duplicate = save(&mut a, "first", &setup());
    assert_eq!(
        duplicate.capture,
        AdmissionOutcome::Duplicate {
            recorded_revision: 1
        }
    );
    assert_eq!(bound(duplicate), first);
    let mut changed = setup();
    changed.lookback_cutoff_ms = Some(i64::MAX);
    changed.config_id = "later-config".into();
    let later = save(&mut a, "later", &changed);
    assert_eq!(
        later.capture,
        AdmissionOutcome::Recorded {
            recorded_revision: 2
        }
    );
    assert_eq!(
        later.setup,
        BackfillSetupOutcome::Bound {
            boundary: first.clone(),
            proposed_setup_matches: false
        }
    );
    let mut b = acquire(&d, "b");
    let later_generation = save(&mut b, "first", &changed);
    assert_eq!(
        later_generation.capture,
        AdmissionOutcome::Recorded {
            recorded_revision: 1
        }
    );
    assert_eq!(
        later_generation.setup,
        BackfillSetupOutcome::Bound {
            boundary: first.clone(),
            proposed_setup_matches: false
        }
    );
    assert_eq!(b.read_backfill_boundary(&expected).unwrap(), Some(first));
}

#[test]
fn conflicts_invalid_config_and_foreign_owner_window_do_not_save_or_rebind() {
    let d = tempfile::tempdir().unwrap();
    let mut s = acquire(&d, "a");
    let first = bound(save(&mut s, "first", &setup()));
    let owner = s.read_memory_owner_binding().unwrap();
    let conflict = target(&s, "first", "[{\"changed\":true}]");
    let before = std::fs::read(path(&d)).unwrap();
    assert_eq!(
        s.capture_turn_with_backfill(
            &conflict,
            CAPTURE_FORMAT,
            "[{\"changed\":true}]",
            &owner,
            &setup(),
        ),
        Err(invalid(ValidationError::AdmissionConflict))
    );
    let fresh = target(&s, "later", "[{}]");
    for config in [
        BackfillSetup {
            profile_id: " ".into(),
            ..setup()
        },
        BackfillSetup {
            config_id: "x".repeat(MAX_ID_BYTES + 1),
            ..setup()
        },
        BackfillSetup {
            source_format: "unpinned".into(),
            ..setup()
        },
        BackfillSetup {
            setup_id: "\n".repeat(MAX_SETUP_BYTES + 1),
            ..setup()
        },
    ] {
        assert!(s
            .capture_turn_with_backfill(&fresh, CAPTURE_FORMAT, "[{}]", &owner, &config,)
            .is_err());
    }
    for wrong in [
        MemoryOwnerBinding {
            owner: MemoryOwnerIdentity {
                session_id: "foreign".into(),
                ..owner.owner.clone()
            },
            ..owner.clone()
        },
        MemoryOwnerBinding {
            active_window: MemoryWindowId::try_from(2).unwrap(),
            ..owner.clone()
        },
    ] {
        assert_eq!(
            s.capture_turn_with_backfill(&fresh, CAPTURE_FORMAT, "[{}]", &wrong, &setup(),),
            Err(StoreError::ReadBindingMismatch)
        );
        assert_eq!(
            s.read_backfill_boundary(&wrong),
            Err(StoreError::ReadBindingMismatch)
        );
    }
    assert_eq!(s.revision().unwrap(), 1);
    assert_eq!(s.read_backfill_boundary(&owner).unwrap(), Some(first));
    assert_eq!(std::fs::read(path(&d)).unwrap(), before);
}

#[test]
fn disabled_and_unbound_duplicates_are_not_first_activation_but_new_captures_can_be() {
    let d = tempfile::tempdir().unwrap();
    let mut a = acquire(&d, "a");
    let t = target(&a, "preexisting", "[{}]");
    a.capture_turn(&t, CAPTURE_FORMAT, "[{}]").unwrap();
    let owner = a.read_memory_owner_binding().unwrap();
    assert_eq!(a.read_backfill_boundary(&owner).unwrap(), None);
    let result = save(&mut a, "preexisting", &setup());
    assert_eq!(
        result.capture,
        AdmissionOutcome::Duplicate {
            recorded_revision: 1
        }
    );
    assert_eq!(
        result.setup,
        BackfillSetupOutcome::Unavailable(BackfillUnavailable::UnboundDuplicate)
    );
    // An unexamined earlier generation is retained, not skipped or adopted.
    let mut b = acquire(&d, "b");
    let boundary = bound(save(&mut b, "new-activation", &setup()));
    assert_eq!(boundary.capture_scope, *b.scope());
    assert_eq!(
        a.get_capture("preexisting").unwrap().target.unwrap().target,
        t
    );
    // Disabled calls remain exactly the old live-only contract, with no updates.
    let later = target(&a, "disabled-later", "[{}]");
    assert_eq!(
        a.capture_turn(&later, CAPTURE_FORMAT, "[{}]").unwrap(),
        AdmissionOutcome::Recorded {
            recorded_revision: 2
        }
    );
    assert_eq!(a.read_backfill_boundary(&owner).unwrap(), Some(boundary));
}

#[test]
fn examination_without_records_in_another_generation_refuses_setup_but_saves_capture() {
    let d = tempfile::tempdir().unwrap();
    let mut old = acquire(&d, "old");
    let t = target(&old, "old", "[{}]");
    old.capture_turn(&t, CAPTURE_FORMAT, "[{}]").unwrap();
    let input = old
        .prepare_observer(0, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .unwrap();
    old.commit_observer("clean-empty", &input, &[]).unwrap();
    assert_eq!(count(&db(&d), "records"), 0);
    let mut s = acquire(&d, "new");
    let result = save(&mut s, "new", &setup());
    assert_eq!(
        result.capture,
        AdmissionOutcome::Recorded {
            recorded_revision: 1
        }
    );
    assert_eq!(
        result.setup,
        BackfillSetupOutcome::Unavailable(BackfillUnavailable::PriorExaminationOrResults)
    );
    assert!(s.get_capture("new").unwrap().target.is_some());
    assert_eq!(count(&db(&d), "backfill_boundaries"), 0);
}

#[test]
fn whole_owner_metadata_guards_do_not_query_historical_bodies_or_other_sessions() {
    for mutation in [
        "UPDATE stage_progress SET revision=1,last_batch_id='empty',last_batch_digest='digest',last_result='{}' WHERE scope IN (SELECT identity FROM scopes WHERE json_extract(identity,'$.native_generation')='old')",
        "UPDATE memory_owners SET graph_revision=1",
        // An ordinary clean-empty maintenance result is still a prior result.
        "INSERT INTO maintenance_batches(scope,processing_start,batch_id,committed_revision,digest,result) SELECT identity,0,'empty-maintenance',1,'digest','unreadable' FROM scopes WHERE json_extract(identity,'$.native_generation')='old'",
        // Result presence itself is sufficient, without trusting a body decoder.
        "INSERT INTO records(scope,id,kind,payload,admitted_classification,payload_digest,created_revision,append_ordinal) SELECT identity,'old',0,'unreadable','null','x',1,0 FROM scopes WHERE json_extract(identity,'$.native_generation')='old'",
        // Metadata-only evidence for old isolated historical examination.
        "INSERT INTO historical_imports SELECT identity,'old-import','{}',0,0,1 FROM scopes WHERE json_extract(identity,'$.native_generation')='old'; INSERT INTO historical_progress SELECT identity,'old-import','observer',1,'{}','empty','digest','{}' FROM scopes WHERE json_extract(identity,'$.native_generation')='old'",
    ] {
        let d = tempfile::tempdir().unwrap();
        let _old = acquire(&d, "old");
        let mut s = acquire(&d, "new");
        db(&d).execute_batch(mutation).unwrap();
        let result = save(&mut s, "new", &setup());
        assert_eq!(result.capture, AdmissionOutcome::Recorded { recorded_revision: 1 });
        assert_eq!(result.setup, BackfillSetupOutcome::Unavailable(BackfillUnavailable::PriorExaminationOrResults));
    }
    // A neighbor's clean-empty examination must not deny this owner setup.
    let d = tempfile::tempdir().unwrap();
    let mut l = locator();
    l.session_id = "neighbor".into();
    let mut n = MemoryStore::acquire(&path(&d), &l, None).unwrap();
    let t = target(&n, "old", "[{}]");
    n.capture_turn(&t, CAPTURE_FORMAT, "[{}]").unwrap();
    let input = n
        .prepare_observer(0, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .unwrap();
    n.commit_observer("empty", &input, &[]).unwrap();
    let mut s = acquire(&d, "new");
    bound(save(&mut s, "new", &setup()));
}

#[test]
fn missing_or_corrupt_initial_metadata_in_another_generation_is_not_fresh_setup() {
    for mutation in [
        "DELETE FROM managed_source_owners WHERE json_extract(scope,'$.native_generation')='old'",
        "DELETE FROM stage_progress WHERE json_extract(scope,'$.native_generation')='old'",
        "UPDATE stage_progress SET cursor='unreadable' WHERE json_extract(scope,'$.native_generation')='old'",
    ] {
        let d = tempfile::tempdir().unwrap();
        let _old = acquire(&d, "old");
        let mut s = acquire(&d, "new");
        let owner = s.read_memory_owner_binding().unwrap();
        let c = db(&d);
        c.execute_batch(mutation).unwrap();
        let t = target(&s, "first", "[{}]");
        assert_eq!(s.capture_turn_with_backfill(&t, CAPTURE_FORMAT, "[{}]", &owner, &setup()), Err(StoreError::InvalidStoredData), "{mutation}");
        assert_eq!(s.revision().unwrap(), 0);
        assert_eq!(count(&c, "admission_targets"), 0);
        assert_eq!(count(&c, "backfill_boundaries"), 0);
    }
}

#[test]
fn matching_unattached_import_is_never_adopted() {
    let d = tempfile::tempdir().unwrap();
    let mut s = acquire(&d, "a");
    let binding = s.read_memory_owner_binding().unwrap();
    let id = import_id(&binding.owner, binding.active_window).unwrap();
    // Deliberately unreadable isolated descriptor. Only the identity is queried.
    db(&d).execute("INSERT INTO historical_imports(scope,import_id,descriptor,stored_event_count,stored_encoded_bytes,sealed) VALUES (?1,?2,'unreadable',0,0,0)", params![s.scope_key, id]).unwrap();
    let result = save(&mut s, "first", &setup());
    assert_eq!(
        result.capture,
        AdmissionOutcome::Recorded {
            recorded_revision: 1
        }
    );
    assert_eq!(
        result.setup,
        BackfillSetupOutcome::Unavailable(BackfillUnavailable::ImportIdentityCollision)
    );
    assert_eq!(count(&db(&d), "backfill_boundaries"), 0);
    assert_eq!(count(&db(&d), "historical_imports"), 1);
}

#[test]
fn reset_archives_boundary_and_stale_active_requests_cannot_rebind() {
    let d = tempfile::tempdir().unwrap();
    let mut s = acquire(&d, "a");
    let first = bound(save(&mut s, "first", &setup()));
    let old = s.read_memory_owner_binding().unwrap();
    MemoryStore::reset_locator(&path(&d), &locator()).unwrap();
    let current = s.read_memory_owner_binding().unwrap();
    assert_eq!(current.active_window.get(), 2);
    assert_eq!(
        s.read_backfill_boundary(&old),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(s.read_backfill_boundary(&current).unwrap(), None);
    assert_eq!(
        s.read_archived_backfill_boundary(&old.owner, old.active_window)
            .unwrap(),
        Some(first.clone())
    );
    assert_eq!(
        s.read_archived_backfill_boundary(&old.owner, current.active_window),
        Err(StoreError::ReadBindingMismatch)
    );
    let fresh = target(&s, "stale", "[{}]");
    assert_eq!(
        s.capture_turn_with_backfill(&fresh, CAPTURE_FORMAT, "[{}]", &old, &setup(),),
        Err(StoreError::ReadBindingMismatch)
    );
    assert!(s.get_capture("stale").unwrap().target.is_none());
    for id in ["first", "later"] {
        let result = save(&mut s, id, &setup());
        assert_eq!(
            result.setup,
            BackfillSetupOutcome::Unavailable(BackfillUnavailable::PostResetWindow)
        );
    }
    assert_eq!(
        s.read_archived_backfill_boundary(&old.owner, old.active_window)
            .unwrap(),
        Some(first)
    );
    // Reset before any opt-in also permanently disallows a fresh boundary.
    let mut l = locator();
    l.session_id = "reset-empty".into();
    let mut empty = MemoryStore::acquire(&path(&d), &l, None).unwrap();
    MemoryStore::reset_locator(&path(&d), &l).unwrap();
    assert_eq!(
        save(&mut empty, "first", &setup()).setup,
        BackfillSetupOutcome::Unavailable(BackfillUnavailable::PostResetWindow)
    );
}

#[test]
fn retirement_deletes_exact_dependency_atomically_and_fences_old_handles() {
    for by_handle in [false, true] {
        let d = tempfile::tempdir().unwrap();
        let mut s = acquire(&d, "a");
        save(&mut s, "first", &setup());
        let old = s.read_memory_owner_binding().unwrap();
        let generation = acquire(&d, "b");
        let reader = MemoryStore::open_managed_read_only(&path(&d), s.scope().clone()).unwrap();
        let mut l = locator();
        l.session_id = "neighbor".into();
        let mut n = MemoryStore::acquire(&path(&d), &l, None).unwrap();
        let neighbor = bound(save(&mut n, "neighbor", &setup()));
        let c = db(&d);
        c.execute_batch("CREATE TRIGGER fail BEFORE DELETE ON admission_targets BEGIN SELECT RAISE(ABORT,'test'); END;").unwrap();
        assert!(s.retire().is_err());
        assert_eq!(count(&c, "backfill_boundaries"), 2);
        assert!(s.read_backfill_boundary(&old).unwrap().is_some());
        c.execute_batch("DROP TRIGGER fail").unwrap();
        if by_handle {
            s.retire().unwrap();
        } else {
            MemoryStore::retire_locator(&path(&d), &locator()).unwrap();
        }
        for handle in [&s, &reader, &generation] {
            assert_eq!(
                handle.read_backfill_boundary(&old),
                Err(StoreError::RetiredScope)
            );
            assert_eq!(
                handle.read_archived_backfill_boundary(&old.owner, old.active_window),
                Err(StoreError::RetiredScope)
            );
        }
        let t = target(&s, "stale", "[{}]");
        assert_eq!(
            s.capture_turn_with_backfill(&t, CAPTURE_FORMAT, "[{}]", &old, &setup(),),
            Err(StoreError::RetiredScope)
        );
        assert!(matches!(
            MemoryStore::acquire(&path(&d), &locator(), None),
            Err(StoreError::RetiredScope)
        ));
        assert_eq!(count(&c, "backfill_boundaries"), 1);
        assert_eq!(
            n.read_backfill_boundary(&n.read_memory_owner_binding().unwrap())
                .unwrap(),
            Some(neighbor)
        );
        assert_eq!(
            c.query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| r
                .get::<_, i64>(
                0
            ))
            .unwrap(),
            0
        );
    }
}

#[test]
fn stored_capture_boundary_and_source_association_corruption_fail_closed() {
    for mutation in [
        "DROP TRIGGER backfill_boundary_immutable; UPDATE backfill_boundaries SET integrity_digest=printf('%064d',0)",
        "DROP TRIGGER backfill_boundary_immutable; UPDATE backfill_boundaries SET setup='{}'",
        "DROP TRIGGER backfill_boundary_immutable; UPDATE backfill_boundaries SET captured_revision=2",
        "DROP TRIGGER backfill_boundary_immutable; UPDATE backfill_boundaries SET scope='{}'",
        "DROP TRIGGER backfill_capture_immutable; UPDATE admission_targets SET payload=json_set(payload,'$.owner.engine_id','changed')",
        "DROP TRIGGER backfill_capture_immutable; UPDATE admission_targets SET capture_format='other'",
        "DELETE FROM admission_targets",
        "DELETE FROM managed_source_owners",
    ] {
        let d = tempfile::tempdir().unwrap();
        let mut s = acquire(&d, "a");
        save(&mut s, "first", &setup());
        let owner = s.read_memory_owner_binding().unwrap();
        let c = db(&d);
        c.pragma_update(None, "foreign_keys", false).unwrap(); // Corruption fixture only.
        c.execute_batch("DROP TRIGGER accepted_capture_immutable").unwrap();
        c.execute_batch(mutation).unwrap();
        let before = std::fs::read(path(&d)).unwrap();
        assert!(s.read_backfill_boundary(&owner).is_err(), "{mutation}");
        let t = target(&s, "later", "[{}]");
        assert!(s.capture_turn_with_backfill(&t, CAPTURE_FORMAT, "[{}]", &owner, &setup()).is_err(), "{mutation}");
        assert_eq!(s.revision().unwrap(), 1);
        assert_eq!(std::fs::read(path(&d)).unwrap(), before, "{mutation}");
    }
}

#[test]
fn schema_enforces_immutable_complete_exact_capture_references() {
    let d = tempfile::tempdir().unwrap();
    let mut s = acquire(&d, "a");
    save(&mut s, "first", &setup());
    let c = db(&d);
    c.pragma_update(None, "foreign_keys", true).unwrap();
    for sql in [
        "UPDATE backfill_boundaries SET setup='{}'",
        "UPDATE admission_targets SET messages_json='changed'",
        "UPDATE admission_targets SET payload='changed'",
        "DELETE FROM admission_targets",
        "DELETE FROM memory_windows",
        "DELETE FROM managed_source_owners",
    ] {
        assert!(c.execute_batch(sql).is_err(), "{sql}");
    }
    let mut nloc = locator();
    nloc.session_id = "other".into();
    let mut n = MemoryStore::acquire(&path(&d), &nloc, None).unwrap();
    let metadata = target(&n, "metadata-only", "[{}]");
    n.record_admission(0, &metadata).unwrap();
    // The boundary's capture must belong to its exact owner and be complete.
    for capture_scope in [&n.scope_key, &s.scope_key] {
        assert!(c.execute("INSERT INTO backfill_boundaries SELECT ?1,1,?2,'metadata-only',1,setup,import_id||'x',integrity_digest FROM backfill_boundaries", params![NativeSessionLocator::from_scope(n.scope()).key().unwrap(), capture_scope]).is_err());
    }
}
