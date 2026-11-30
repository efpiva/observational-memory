use om_core::{admission::*, records::*, store::*};
use rusqlite::{params, Connection};
use sha2::{Digest, Sha256};
use std::path::Path;

fn locator() -> NativeSessionLocator {
    NativeSessionLocator {
        host_namespace: "host".into(),
        agent_id: "agent".into(),
        native_store_id: "native".into(),
        session_key: "key".into(),
        session_id: "session".into(),
    }
}
fn acquire(path: &Path, generation: Option<&str>) -> MemoryStore {
    MemoryStore::acquire(path, &locator(), generation.map(str::to_owned)).unwrap()
}
fn capture(s: &mut MemoryStore, id: &str) {
    let scope = s.scope();
    let anchor = AdmissionAnchor {
        agent_id: scope.agent_id.clone(),
        native_store_id: scope.native_store_id.clone(),
        session_key: scope.session_key.clone(),
        session_id: scope.session_id.clone(),
        native_generation: scope.native_generation.clone(),
        entry_id: "user".into(),
        sequence: None,
        effective_parent_id: None,
        message_position: None,
        idempotency_key: None,
    };
    let body = "[{\"role\":\"user\",\"content\":\"synthetic\"}]";
    let digest = format!(
        "{:x}",
        Sha256::new()
            .chain_update(b"om-delivered-messages-json-v1\0")
            .chain_update(body.as_bytes())
            .finalize()
    );
    let target = AdmissionTarget {
        advancement_id: id.into(),
        owner: AdmissionOwner {
            engine_id: "engine".into(),
            plugin_id: None,
        },
        admission: UserAdmission {
            anchor: anchor.clone(),
            logical_turn_id: "turn".into(),
            role: AdmissionRole::User,
        },
        terminal: anchor,
        delivered_messages_digest: DeliveredMessageDigest {
            scheme: DeliveredMessageDigestScheme::DeliveredMessagesJsonV1Sha256,
            value: digest,
        },
    };
    s.capture_turn(&target, CAPTURE_FORMAT, body).unwrap();
}
fn count(c: &Connection, table: &str) -> i64 {
    c.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
        .unwrap()
}

#[test]
fn exact_generations_share_only_their_stored_session_owner() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("memory.sqlite");
    let a = acquire(&path, None);
    let binding = a.read_memory_owner_binding().unwrap();
    assert_eq!(binding.active_window, MemoryWindowId::INITIAL);
    for generation in [Some("a"), Some("b")] {
        let source = acquire(&path, generation);
        assert_ne!(source.scope(), a.scope());
        assert_eq!(source.read_memory_owner_binding().unwrap(), binding);
    }
    for field in ["session", "store"] {
        let mut other = locator();
        if field == "session" {
            other.session_id = "replacement".into();
        } else {
            other.native_store_id = "other-store".into();
        }
        let other = MemoryStore::acquire(&path, &other, None).unwrap();
        assert_ne!(
            other.read_memory_owner_binding().unwrap().owner,
            binding.owner
        );
    }
    let db = Connection::open(&path).unwrap();
    assert_eq!(count(&db, "memory_owners"), 3);
    assert_eq!(count(&db, "memory_windows"), 3);
    assert_eq!(count(&db, "managed_source_owners"), 5);
    assert_eq!(
        db.query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| r
            .get::<_, i64>(
            0
        ))
        .unwrap(),
        0
    );
}

#[test]
fn restart_and_read_only_reads_do_not_hydrate_or_change_source_results() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("memory.sqlite");
    let mut store = acquire(&path, Some("a"));
    capture(&mut store, "seed");
    let input = store
        .prepare_observer(0, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .unwrap();
    store.commit_observer("empty-result", &input, &[]).unwrap();
    MemoryStore::reset_locator(&path, &locator()).unwrap();
    let binding = store.read_memory_owner_binding().unwrap();
    let scope = store.scope().clone();
    let checkpoint = store.read_checkpoint().unwrap();
    let revision = store.revision().unwrap();
    drop(store);
    let db = Connection::open(&path).unwrap();
    // These are protected result/source bodies, deliberately undecodable. Owner
    // lookup must only read metadata, not prepare progress or load a capture.
    db.execute_batch("UPDATE admission_targets SET payload='invalid',messages_json='invalid'; UPDATE stage_progress SET last_result='invalid' WHERE revision>0;").unwrap();
    let before = std::fs::read(&path).unwrap();
    for store in [
        MemoryStore::open_managed(&path, scope.clone()).unwrap(),
        MemoryStore::open_managed_read_only(&path, scope.clone()).unwrap(),
        acquire(&path, Some("a")),
    ] {
        assert_eq!(store.read_memory_owner_binding().unwrap(), binding);
        assert_eq!(store.read_checkpoint().unwrap(), checkpoint);
        assert_eq!(store.revision().unwrap(), revision);
    }
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[test]
fn existing_binding_is_read_first_under_a_reserved_writer_but_creation_is_zero_wait() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("memory.sqlite");
    let store = acquire(&path, None);
    let binding = store.read_memory_owner_binding().unwrap();
    let reader = MemoryStore::open_managed_read_only(&path, store.scope().clone()).unwrap();
    let db = Connection::open(&path).unwrap();
    let before = std::fs::read(&path).unwrap();
    db.execute_batch("BEGIN IMMEDIATE; UPDATE memory_owners SET identity='uncommitted';")
        .unwrap();
    assert_eq!(store.read_memory_owner_binding().unwrap(), binding);
    assert_eq!(reader.read_memory_owner_binding().unwrap(), binding);
    assert_eq!(
        acquire(&path, None).read_memory_owner_binding().unwrap(),
        binding
    );
    let mut other = locator();
    other.session_id = "new".into();
    for (l, generation) in [(locator(), Some("new".into())), (other, None)] {
        let start = std::time::Instant::now();
        assert!(matches!(
            MemoryStore::acquire(&path, &l, generation),
            Err(StoreError::Storage {
                sqlite_code: Some(5)
            })
        ));
        assert!(start.elapsed() < std::time::Duration::from_millis(200));
    }
    db.execute_batch("ROLLBACK").unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert_eq!(count(&db, "managed_sessions"), 1);
    assert_eq!(count(&db, "scopes"), 1);
}

#[test]
fn corrupt_or_missing_bindings_refuse_without_repair_even_for_a_new_generation() {
    for mutation in [
        "DELETE FROM persistence_identity",
        "DELETE FROM managed_sessions",
        "DELETE FROM managed_source_owners; DELETE FROM stage_progress; DELETE FROM scopes; DELETE FROM managed_sessions",
        "UPDATE managed_sessions SET lineage_id='conflicting-lineage'",
        "DELETE FROM memory_owners",
        "DELETE FROM memory_windows",
        "DELETE FROM managed_source_owners",
        "UPDATE scopes SET managed_locator=NULL",
        "UPDATE memory_owners SET identity='{}'",
        "UPDATE memory_owners SET identity='not json'",
        "PRAGMA ignore_check_constraints=ON; UPDATE memory_owners SET persistence_singleton=2",
        "PRAGMA ignore_check_constraints=ON; UPDATE memory_owners SET active_window=0",
        "PRAGMA ignore_check_constraints=ON; UPDATE memory_owners SET active_window=1.5",
        "UPDATE memory_owners SET active_window=2",
        "INSERT INTO memory_windows SELECT locator,2 FROM memory_owners",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("memory.sqlite");
        let store = acquire(&path, None);
        let scope = store.scope().clone();
        let db = Connection::open(&path).unwrap();
        db.pragma_update(None, "foreign_keys", false).unwrap(); // Corruption fixture only.
        db.execute_batch(mutation).unwrap();
        let before = std::fs::read(&path).unwrap();
        assert!(store.read_memory_owner_binding().is_err(), "{mutation}");
        assert!(
            MemoryStore::open_managed_read_only(&path, scope).is_err(),
            "{mutation}"
        );
        assert!(
            MemoryStore::acquire(&path, &locator(), None).is_err(),
            "{mutation}"
        );
        // Missing association only corrupts the existing source, not a new one.
        if !mutation.contains("managed_source_owners") && !mutation.contains("managed_locator=NULL")
        {
            assert!(
                MemoryStore::acquire(&path, &locator(), Some("new".into())).is_err(),
                "{mutation}"
            );
        }
        assert_eq!(std::fs::read(&path).unwrap(), before, "{mutation}");
    }
}

#[test]
fn owner_fields_and_actual_source_associations_are_verified_not_derived() {
    for field in [
        "host_namespace",
        "persistence_domain",
        "agent_id",
        "native_store_id",
        "session_key",
        "session_id",
        "lineage_id",
        "plugin_scope_epoch",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("memory.sqlite");
        let store = acquire(&path, None);
        let db = Connection::open(&path).unwrap();
        let mut value =
            serde_json::to_value(store.read_memory_owner_binding().unwrap().owner).unwrap();
        value[field] = "different".into();
        db.execute(
            "UPDATE memory_owners SET identity=?1",
            [serde_json::to_string(&value).unwrap()],
        )
        .unwrap();
        let before = std::fs::read(&path).unwrap();
        assert!(store.read_memory_owner_binding().is_err(), "{field}");
        assert!(
            MemoryStore::acquire(&path, &locator(), None).is_err(),
            "{field}"
        );
        assert!(
            MemoryStore::reset_locator(&path, &locator()).is_err(),
            "{field}"
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
    for table in ["scopes", "managed_source_owners"] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("memory.sqlite");
        let store = acquire(&path, None);
        let mut other = locator();
        other.session_id = "other".into();
        let other = MemoryStore::acquire(&path, &other, None).unwrap();
        let db = Connection::open(&path).unwrap();
        db.pragma_update(None, "foreign_keys", false).unwrap(); // Corruption fixture only.
        let key = serde_json::to_string(store.scope()).unwrap();
        let other_locator = serde_json::to_string(&NativeSessionLocator {
            session_id: "other".into(),
            ..locator()
        })
        .unwrap();
        let column = if table == "scopes" {
            "managed_locator"
        } else {
            "locator"
        };
        let id = if table == "scopes" {
            "identity"
        } else {
            "scope"
        };
        db.execute(
            &format!("UPDATE {table} SET {column}=?1 WHERE {id}=?2"),
            params![other_locator, key],
        )
        .unwrap();
        let before = std::fs::read(&path).unwrap();
        assert!(store.read_memory_owner_binding().is_err());
        assert!(MemoryStore::acquire(&path, &locator(), None).is_err());
        assert!(other.read_memory_owner_binding().is_ok());
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
}

#[test]
fn schema_foreign_keys_enforce_exact_owner_source_and_window_relationships() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("memory.sqlite");
    let store = acquire(&path, None);
    let mut other = locator();
    other.session_id = "other".into();
    MemoryStore::acquire(&path, &other, None).unwrap();
    let db = Connection::open(&path).unwrap();
    db.pragma_update(None, "foreign_keys", true).unwrap();
    let other_key = serde_json::to_string(&other).unwrap();
    let source_key = serde_json::to_string(store.scope()).unwrap();
    for (table, column, key) in [
        ("scopes", "managed_locator", "identity"),
        ("managed_source_owners", "locator", "scope"),
    ] {
        assert!(db
            .execute(
                &format!("UPDATE {table} SET {column}=?1 WHERE {key}=?2"),
                params![other_key, source_key]
            )
            .is_err());
    }
    assert!(db.execute("DELETE FROM memory_windows", []).is_err());
    assert!(db
        .execute("UPDATE memory_owners SET active_window=2", [])
        .is_err());
    assert!(db.execute("DELETE FROM persistence_identity", []).is_err());
    assert_eq!(
        store.read_memory_owner_binding().unwrap().active_window,
        MemoryWindowId::INITIAL
    );
}

#[test]
fn unowned_unmanaged_and_forged_scopes_cannot_fabricate_a_binding() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("memory.sqlite");
    let store = acquire(&path, None);
    let binding = store.read_memory_owner_binding().unwrap();
    let unmanaged = MemoryStore::open(&path, store.scope().clone()).unwrap();
    assert!(unmanaged.read_memory_owner_binding().is_err());
    for field in ["native_generation", "lineage_id", "persistence_domain"] {
        let mut value = serde_json::to_value(store.scope()).unwrap();
        value[field] = "forged".into();
        let scope = serde_json::from_value(value).unwrap();
        assert!(MemoryStore::open_managed_read_only(&path, scope).is_err());
    }
    let path = dir.path().join("unmanaged.sqlite");
    let unmanaged = MemoryStore::open(&path, store.scope().clone()).unwrap();
    assert!(unmanaged.read_memory_owner_binding().is_err());
    let db = Connection::open(path).unwrap();
    assert_eq!(count(&db, "memory_owners"), 0);
    assert_eq!(count(&db, "managed_sessions"), 0);
    assert_eq!(binding.active_window.get(), 1);
}

#[test]
fn resets_advance_owner_windows_even_without_new_captures_and_preserve_archives() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("memory.sqlite");
    let mut store = acquire(&path, None);
    let initial = store.read_memory_owner_binding().unwrap();
    for n in 2..=4 {
        if n == 3 {
            capture(&mut store, "seed");
        }
        assert_eq!(
            MemoryStore::reset_locator(&path, &locator()),
            Ok(LocatorReset::Reset)
        );
        let current = store.read_memory_owner_binding().unwrap();
        assert_eq!(current.owner, initial.owner);
        assert_eq!(current.active_window.get(), n);
        assert_eq!(store.read_checkpoint().unwrap().start, u64::from(n >= 3));
        assert_eq!(
            acquire(&path, Some("later"))
                .read_memory_owner_binding()
                .unwrap(),
            current
        );
    }
    let db = Connection::open(&path).unwrap();
    let windows = db
        .prepare("SELECT id FROM memory_windows ORDER BY id")
        .unwrap()
        .query_map([], |r| r.get::<_, i64>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(windows, vec![1, 2, 3, 4]);
    assert!(db
        .execute("UPDATE memory_windows SET id=5 WHERE id=1", [])
        .is_err());
}

#[test]
fn failed_resets_rollback_owner_pointer_windows_and_source_checkpoints_together() {
    for trigger in [
        "CREATE TRIGGER fail BEFORE INSERT ON memory_windows WHEN NEW.id>1 BEGIN SELECT RAISE(ABORT,'test'); END;",
        "CREATE TRIGGER fail BEFORE UPDATE ON memory_owners BEGIN SELECT RAISE(ABORT,'test'); END;",
        "CREATE TRIGGER fail BEFORE UPDATE ON scopes BEGIN SELECT RAISE(ABORT,'test'); END;",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("memory.sqlite");
        let mut store = acquire(&path, None);
        capture(&mut store, "seed");
        let binding = store.read_memory_owner_binding().unwrap();
        let checkpoint = store.read_checkpoint().unwrap();
        let db = Connection::open(&path).unwrap();
        db.execute_batch(trigger).unwrap();
        let before = std::fs::read(&path).unwrap();
        assert!(MemoryStore::reset_locator(&path, &locator()).is_err());
        assert_eq!(store.read_checkpoint().unwrap(), checkpoint);
        assert_eq!(store.read_memory_owner_binding().unwrap(), binding);
        assert_eq!(count(&db, "memory_windows"), 1);
        assert_eq!(count(&db, "stage_progress"), 2);
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
    // Missing archived state and an exhausted/corrupt pointer must refuse, not
    // reconstruct the window or change a source checkpoint.
    for mutation in [
        "DELETE FROM memory_windows WHERE id=1",
        "PRAGMA ignore_check_constraints=ON; DELETE FROM memory_windows WHERE id=1; INSERT INTO memory_windows SELECT locator,0 FROM memory_owners",
        "PRAGMA ignore_check_constraints=ON; DELETE FROM memory_windows WHERE id=1; INSERT INTO memory_windows SELECT locator,1.5 FROM memory_owners",
        "UPDATE memory_owners SET active_window=9223372036854775807",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("memory.sqlite");
        let store = acquire(&path, None);
        MemoryStore::reset_locator(&path, &locator()).unwrap();
        let db = Connection::open(&path).unwrap();
        db.pragma_update(None, "foreign_keys", false).unwrap(); // Corruption fixture only.
        db.execute_batch(mutation).unwrap();
        let before = std::fs::read(&path).unwrap();
        assert!(MemoryStore::reset_locator(&path, &locator()).is_err());
        assert_eq!(store.read_checkpoint().unwrap().start, 0);
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
}

#[test]
fn exact_retirement_deletes_binding_state_and_tombstones_never_resurrect() {
    for handle_retire in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("memory.sqlite");
        let mut a = acquire(&path, None);
        let b = acquire(&path, Some("b"));
        let reader = MemoryStore::open_managed_read_only(&path, a.scope().clone()).unwrap();
        let mut other = locator();
        other.session_id = "replacement".into();
        let other = MemoryStore::acquire(&path, &other, None).unwrap();
        let other_binding = other.read_memory_owner_binding().unwrap();
        MemoryStore::reset_locator(&path, &locator()).unwrap();
        if handle_retire {
            a.retire().unwrap();
        } else {
            assert_eq!(
                MemoryStore::retire_locator(&path, &locator()),
                Ok(LocatorRetirement::Retired)
            );
        }
        for store in [&a, &b, &reader] {
            assert_eq!(
                store.read_memory_owner_binding(),
                Err(StoreError::RetiredScope)
            );
        }
        assert_eq!(
            MemoryStore::reset_locator(&path, &locator()),
            Ok(LocatorReset::Reset)
        );
        assert!(matches!(
            MemoryStore::acquire(&path, &locator(), Some("new".into())),
            Err(StoreError::RetiredScope)
        ));
        assert_eq!(other.read_memory_owner_binding().unwrap(), other_binding);
        let db = Connection::open(&path).unwrap();
        for table in [
            "memory_owners",
            "memory_windows",
            "managed_source_owners",
            "scopes",
        ] {
            assert_eq!(count(&db, table), 1, "{table}");
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tombstone.sqlite");
    MemoryStore::retire_locator(&path, &locator()).unwrap();
    MemoryStore::reset_locator(&path, &locator()).unwrap();
    assert!(matches!(
        MemoryStore::acquire(&path, &locator(), None),
        Err(StoreError::RetiredScope)
    ));
    let db = Connection::open(&path).unwrap();
    for table in [
        "memory_owners",
        "memory_windows",
        "managed_source_owners",
        "scopes",
    ] {
        assert_eq!(count(&db, table), 0);
    }
}

#[test]
fn retirement_failure_rolls_back_binding_deletion_and_tombstone() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("memory.sqlite");
    let mut store = acquire(&path, None);
    let binding = store.read_memory_owner_binding().unwrap();
    let db = Connection::open(&path).unwrap();
    db.execute_batch("CREATE TRIGGER fail BEFORE UPDATE ON managed_sessions BEGIN SELECT RAISE(ABORT,'test'); END;").unwrap();
    let before = std::fs::read(&path).unwrap();
    assert!(store.retire().is_err());
    assert_eq!(store.read_memory_owner_binding().unwrap(), binding);
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[test]
fn owner_and_window_metadata_are_strict_and_lossless() {
    let dir = tempfile::tempdir().unwrap();
    let store = acquire(&dir.path().join("memory.sqlite"), None);
    let owner = store.read_memory_owner_binding().unwrap().owner;
    owner.validate().unwrap();
    let mut value = serde_json::to_value(&owner).unwrap();
    value["native_generation"] = "forbidden".into();
    assert!(serde_json::from_value::<MemoryOwnerIdentity>(value).is_err());
    let mut value = serde_json::to_value(&owner).unwrap();
    value.as_object_mut().unwrap().remove("session_id");
    assert!(serde_json::from_value::<MemoryOwnerIdentity>(value).is_err());
    for field in [
        "host_namespace",
        "persistence_domain",
        "agent_id",
        "native_store_id",
        "session_key",
        "session_id",
        "lineage_id",
        "plugin_scope_epoch",
    ] {
        for invalid in [" ".to_string(), "a".repeat(MAX_ID_BYTES + 1)] {
            let mut value = serde_json::to_value(&owner).unwrap();
            value[field] = invalid.into();
            assert!(serde_json::from_value::<MemoryOwnerIdentity>(value)
                .unwrap()
                .validate()
                .is_err());
        }
    }
    let mut value = serde_json::to_value(&owner).unwrap();
    for field in value.as_object_mut().unwrap().values_mut() {
        *field = "\0".repeat(MAX_ID_BYTES).into();
    }
    assert_eq!(
        serde_json::from_value::<MemoryOwnerIdentity>(value)
            .unwrap()
            .validate(),
        Err(StoreError::Validation(ValidationError::RequestTooLarge))
    );
    for invalid in ["0", "-1", "1.5", "9223372036854775808", "null", "\"1\""] {
        assert!(serde_json::from_str::<MemoryWindowId>(invalid).is_err());
    }
    let maximum = MemoryWindowId::try_from(i64::MAX as u64).unwrap();
    assert_eq!(
        serde_json::to_string(&maximum).unwrap(),
        "9223372036854775807"
    );
    assert_eq!(
        serde_json::from_str::<MemoryWindowId>("9223372036854775807").unwrap(),
        maximum
    );
}

#[test]
fn every_prior_schema_is_refused_without_mutating_synthetic_rows_or_bytes() {
    for version in 1..SCHEMA_VERSION {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old.sqlite");
        let db = Connection::open(&path).unwrap();
        db.execute_batch("PRAGMA application_id=1330467668; CREATE TABLE preserved(value TEXT); INSERT INTO preserved VALUES ('synthetic old data');").unwrap();
        db.pragma_update(None, "user_version", version).unwrap();
        let before = std::fs::read(&path).unwrap();
        assert!(
            matches!(MemoryStore::acquire(&path, &locator(), None), Err(StoreError::UnsupportedSchema { version: v }) if v==version)
        );
        assert_eq!(
            MemoryStore::reset_locator(&path, &locator()),
            Err(StoreError::UnsupportedSchema { version })
        );
        assert_eq!(
            MemoryStore::retire_locator(&path, &locator()),
            Err(StoreError::UnsupportedSchema { version })
        );
        assert_eq!(
            db.query_row("SELECT value FROM preserved", [], |r| r.get::<_, String>(0))
                .unwrap(),
            "synthetic old data"
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
}
