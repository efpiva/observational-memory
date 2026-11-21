use om_core::{admission::*, records::ScopeIdentity, store::*};
use rusqlite::Connection;
use std::{fs, path::Path};

fn scope() -> ScopeIdentity {
    ScopeIdentity {
        host_namespace: "host".into(),
        persistence_domain: "domain".into(),
        agent_id: "agent".into(),
        native_store_id: "store".into(),
        session_key: "key".into(),
        session_id: "session".into(),
        lineage_id: "lineage".into(),
        native_generation: None,
        plugin_scope_epoch: "epoch".into(),
    }
}
fn target() -> AdmissionTarget {
    let s = scope();
    let anchor = AdmissionAnchor {
        agent_id: s.agent_id,
        native_store_id: s.native_store_id,
        session_key: s.session_key,
        session_id: s.session_id,
        native_generation: None,
        entry_id: "entry".into(),
        sequence: Some(u64::MAX),
        effective_parent_id: None,
        message_position: Some(0),
        idempotency_key: None,
    };
    AdmissionTarget {
        advancement_id: "turn".into(),
        owner: AdmissionOwner {
            engine_id: "engine".into(),
            plugin_id: None,
        },
        admission: UserAdmission {
            anchor: anchor.clone(),
            logical_turn_id: "logical".into(),
            role: AdmissionRole::User,
        },
        terminal: anchor,
        delivered_messages_digest: DeliveredMessageDigest {
            scheme: DeliveredMessageDigestScheme::DeliveredMessagesJsonV1Sha256,
            value: "a".repeat(64),
        },
    }
}
fn snapshot(dir: &Path) -> Vec<(String, Vec<u8>)> {
    let mut files: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            (
                e.file_name().to_str().unwrap().to_owned(),
                fs::read(e.path()).unwrap(),
            )
        })
        .collect();
    files.sort();
    files
}
#[test]
fn exact_read_matches_writer_and_missing_scope_target_are_distinct_nonmutating() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("memory.sqlite");
    let mut writer = MemoryStore::open(&path, scope()).unwrap();
    writer.record_admission(0, &target()).unwrap();
    let expected = writer.get_admission("turn").unwrap();
    drop(writer);
    let before = snapshot(dir.path());
    assert_eq!(
        read_existing_admission(&path, &scope(), "turn"),
        Ok(expected)
    );
    assert_eq!(
        read_existing_admission(&path, &scope(), "missing"),
        Ok(AdmissionLookup {
            revision: 1,
            target: None
        })
    );
    // Each dimension remains exact, including the absent generation.
    for i in 0..9 {
        let mut s = scope();
        let field = match i {
            0 => &mut s.host_namespace,
            1 => &mut s.persistence_domain,
            2 => &mut s.agent_id,
            3 => &mut s.native_store_id,
            4 => &mut s.session_key,
            5 => &mut s.session_id,
            6 => &mut s.lineage_id,
            7 => &mut s.plugin_scope_epoch,
            _ => {
                s.native_generation = Some("new".into());
                assert_eq!(
                    read_existing_admission(&path, &s, "turn"),
                    Err(StoreError::ScopeNotFound)
                );
                continue;
            }
        };
        field.push_str("-other");
        assert_eq!(
            read_existing_admission(&path, &s, "turn"),
            Err(StoreError::ScopeNotFound)
        );
    }
    assert_eq!(snapshot(dir.path()), before);
    let db = Connection::open(&path).unwrap();
    for (table, count) in [
        ("scopes", 1),
        ("admission_targets", 1),
        ("records", 0),
        ("sources", 0),
        ("edges", 0),
    ] {
        assert_eq!(
            db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            count
        );
    }
}
#[test]
fn missing_invalid_paths_and_empty_unrelated_files_never_initialize() {
    let dir = tempfile::tempdir().unwrap();
    let missing = dir.path().join("missing.sqlite");
    assert!(matches!(
        read_existing_admission(&missing, &scope(), "turn"),
        Err(StoreError::Storage { .. })
    ));
    assert!(fs::read_dir(dir.path()).unwrap().next().is_none());
    for path in [
        Path::new(""),
        Path::new(":memory:"),
        Path::new("relative"),
        Path::new("file:/tmp/example"),
        Path::new("/tmp/nul\0path"),
    ] {
        assert_eq!(
            read_existing_admission(path, &scope(), "turn"),
            Err(StoreError::Validation(ValidationError::InvalidPath))
        );
    }
    for bytes in [b"".as_slice(), b"not sqlite"] {
        fs::write(&missing, bytes).unwrap();
        let before = snapshot(dir.path());
        assert!(read_existing_admission(&missing, &scope(), "turn").is_err());
        assert_eq!(snapshot(dir.path()), before);
    }
    fs::remove_file(&missing).unwrap();
    let db = Connection::open(&missing).unwrap();
    db.execute_batch("PRAGMA user_version=8; CREATE TABLE foreign_data(value TEXT)")
        .unwrap();
    drop(db);
    let before = snapshot(dir.path());
    assert_eq!(
        read_existing_admission(&missing, &scope(), "turn"),
        Err(StoreError::UnrelatedDatabase)
    );
    assert_eq!(snapshot(dir.path()), before);
}
#[test]
fn unsupported_and_corrupt_evidence_refuses_without_changes() {
    for mutation in [
        "PRAGMA user_version=1",
        "PRAGMA user_version=2",
        "PRAGMA user_version=3",
        "PRAGMA user_version=4",
        "PRAGMA user_version=5",
        "PRAGMA user_version=6",
        "PRAGMA user_version=7",
        "PRAGMA user_version=8",
        "PRAGMA user_version=10",
        "UPDATE admission_targets SET payload='{}'",
        "UPDATE admission_targets SET payload=printf('%040000d',1)",
        "UPDATE admission_targets SET recorded_revision=10",
        "UPDATE scopes SET revision='invalid'",
        "DROP TABLE admission_targets",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("memory.sqlite");
        let mut writer = MemoryStore::open(&path, scope()).unwrap();
        writer.record_admission(0, &target()).unwrap();
        drop(writer);
        let db = Connection::open(&path).unwrap();
        db.execute_batch(mutation).unwrap();
        drop(db);
        let before = snapshot(dir.path());
        assert!(
            read_existing_admission(&path, &scope(), "turn").is_err(),
            "{mutation}"
        );
        assert_eq!(snapshot(dir.path()), before);
    }
}
#[test]
fn busy_reader_refuses_under_exclusive_lock_then_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("memory.sqlite");
    drop(MemoryStore::open(&path, scope()).unwrap());
    let db = Connection::open(&path).unwrap();
    db.execute_batch("BEGIN EXCLUSIVE").unwrap();
    assert!(matches!(
        read_existing_admission(&path, &scope(), "turn"),
        Err(StoreError::Storage { .. })
    ));
    db.execute_batch("ROLLBACK").unwrap();
    assert_eq!(
        read_existing_admission(&path, &scope(), "turn")
            .unwrap()
            .target,
        None
    );
}
