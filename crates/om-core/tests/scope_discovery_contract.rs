use om_core::{admission::*, store::*};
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
fn discover(path: &Path) -> Result<ScopeDiscovery, StoreError> {
    MemoryStore::discover_scopes(path, &locator(), MAX_DISCOVERY_SCOPES, MAX_DISCOVERY_BYTES)
}
fn capture(s: &mut MemoryStore, id: &str) {
    let body = "[{\"role\":\"user\",\"content\":\"protected body\"}]";
    let scope = s.scope();
    let anchor = AdmissionAnchor {
        agent_id: scope.agent_id.clone(),
        native_store_id: scope.native_store_id.clone(),
        session_key: scope.session_key.clone(),
        session_id: scope.session_id.clone(),
        native_generation: scope.native_generation.clone(),
        entry_id: "entry".into(),
        sequence: None,
        effective_parent_id: None,
        message_position: None,
        idempotency_key: None,
    };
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
#[test]
fn discovers_all_generations_with_real_stage_and_reset_checkpoints_without_reading_bodies_or_writing(
) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("memory.sqlite");
    let mut a = MemoryStore::acquire(&path, &locator(), Some("a".into())).unwrap();
    let b = MemoryStore::acquire(&path, &locator(), None).unwrap();
    capture(&mut a, "first");
    MemoryStore::reset_locator(&path, &locator()).unwrap();
    capture(&mut a, "second");
    let input = a
        .prepare_observer(1, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .unwrap();
    a.commit_observer("saved-empty-output", &input, &[])
        .unwrap();
    let mut unrelated = locator();
    unrelated.session_id = "other".into();
    MemoryStore::acquire(&path, &unrelated, Some("excluded".into())).unwrap();
    let db = Connection::open(&path).unwrap();
    // Deliberately invalid bodies: a metadata discovery must not decode them.
    db.execute(
        "UPDATE admission_targets SET payload='not json',messages_json='not json'",
        [],
    )
    .unwrap();
    let before = std::fs::read(&path).unwrap();
    let inventory = discover(&path).unwrap();
    let ScopeDiscovery::Found { scopes } = &inventory else {
        panic!("missing inventory")
    };
    assert_eq!(scopes.len(), 2);
    assert_eq!(scopes[0].scope, *a.scope());
    assert_eq!(
        scopes[0].checkpoint,
        ProcessingCheckpoint {
            start: 1,
            current: 2
        }
    );
    assert_eq!(scopes[1].scope, *b.scope());
    assert_eq!(
        scopes[1].checkpoint,
        ProcessingCheckpoint {
            start: 0,
            current: 0
        }
    );
    assert!(!format!("{inventory:?}").contains("host"));
    let bytes = serde_json::to_string(&inventory).unwrap().len();
    assert_eq!(
        MemoryStore::discover_scopes(&path, &locator(), 2, bytes).unwrap(),
        inventory
    );
    for (count, bytes) in [(1, MAX_DISCOVERY_BYTES), (2, bytes - 1), (64, 1)] {
        assert_eq!(
            MemoryStore::discover_scopes(&path, &locator(), count, bytes),
            Err(StoreError::Validation(ValidationError::RequestTooLarge))
        );
    }
    assert_eq!(std::fs::read(&path).unwrap(), before);
    // A reserved writer cannot force a write transaction or leak its uncommitted data.
    db.execute_batch(
        "BEGIN IMMEDIATE; UPDATE scopes SET processed_through=1,revision=revision+1 WHERE processing_start=0;",
    )
    .unwrap();
    assert_eq!(discover(&path).unwrap(), inventory);
    db.execute_batch("ROLLBACK").unwrap();
    assert_eq!(std::fs::read(&path).unwrap(), before);
    db.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let start = std::time::Instant::now();
    assert!(matches!(discover(&path), Err(StoreError::Storage { .. })));
    assert!(start.elapsed() < std::time::Duration::from_millis(200));
    db.execute_batch("ROLLBACK").unwrap();
    MemoryStore::retire_locator(&path, &locator()).unwrap();
    assert_eq!(discover(&path), Err(StoreError::RetiredScope));
}
#[test]
fn absent_and_foreign_storage_are_distinct_and_never_created_or_migrated() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("missing/absent.sqlite");
    assert_eq!(discover(&path), Ok(ScopeDiscovery::NotFound));
    assert!(!path.parent().unwrap().exists());
    let empty = dir.path().join("empty.sqlite");
    std::fs::write(&empty, []).unwrap();
    assert!(discover(&empty).is_err());
    assert_eq!(std::fs::read(&empty).unwrap(), Vec::<u8>::new());
    let path = dir.path().join("memory.sqlite");
    MemoryStore::acquire(&path, &locator(), None).unwrap();
    for field in [0, 1, 2, 3, 4] {
        let mut l = locator();
        match field {
            0 => l.host_namespace.push('x'),
            1 => l.agent_id.push('x'),
            2 => l.native_store_id.push('x'),
            3 => l.session_key.push('x'),
            _ => l.session_id.push('x'),
        }
        let before = std::fs::read(&path).unwrap();
        let result = MemoryStore::discover_scopes(&path, &l, 64, MAX_DISCOVERY_BYTES);
        if field < 2 {
            assert_eq!(result, Err(StoreError::UnrelatedDatabase));
        } else {
            assert_eq!(result, Ok(ScopeDiscovery::NotFound));
        }
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
    let db = Connection::open(&path).unwrap();
    for version in 1..SCHEMA_VERSION {
        db.pragma_update(None, "user_version", version).unwrap();
        let before = std::fs::read(&path).unwrap();
        assert_eq!(
            discover(&path),
            Err(StoreError::UnsupportedSchema { version })
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
    db.pragma_update(None, "application_id", 42).unwrap();
    let before = std::fs::read(&path).unwrap();
    assert_eq!(discover(&path), Err(StoreError::UnrelatedDatabase));
    assert_eq!(std::fs::read(&path).unwrap(), before);
}
#[test]
fn malformed_scope_metadata_is_a_whole_inventory_refusal() {
    for mode in [
        "no scopes",
        "missing stage",
        "checkpoint",
        "identity",
        "noncanonical",
        "locator",
        "domain",
        "epoch",
        "oversized",
    ] {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("memory.sqlite");
        let s = MemoryStore::acquire(&path, &locator(), None).unwrap();
        let db = Connection::open(&path).unwrap();
        // Deliberately create corrupt persisted evidence, bypassing normal FK guards.
        db.pragma_update(None, "foreign_keys", false).unwrap();
        match mode {
            "no scopes" => {
                db.execute("DELETE FROM scopes", []).unwrap();
            }
            "missing stage" => {
                db.execute("DELETE FROM stage_progress WHERE stage='reflector'", [])
                    .unwrap();
            }
            "checkpoint" => {
                db.execute("UPDATE scopes SET processed_through=1", [])
                    .unwrap();
            }
            "identity" => {
                db.execute("UPDATE scopes SET identity='{}'", []).unwrap();
            }
            "noncanonical" => {
                db.execute("UPDATE scopes SET identity=' '||identity", [])
                    .unwrap();
            }
            "oversized" => {
                db.execute(
                    "UPDATE scopes SET identity=?",
                    ["x".repeat(MAX_SCOPE_BYTES + 1)],
                )
                .unwrap();
            }
            field => {
                let mut scope = s.scope().clone();
                match field {
                    "locator" => scope.session_id.push('x'),
                    "domain" => scope.persistence_domain.push('x'),
                    _ => scope.plugin_scope_epoch.push('x'),
                }
                db.execute(
                    "UPDATE scopes SET identity=?1",
                    params![serde_json::to_string(&scope).unwrap()],
                )
                .unwrap();
            }
        }
        let before = std::fs::read(&path).unwrap();
        assert!(discover(&path).is_err(), "{mode}");
        assert_eq!(std::fs::read(&path).unwrap(), before, "{mode}");
    }
}
#[test]
fn managed_read_only_handle_cannot_write_and_keeps_scope_schema_retirement_checks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("memory.sqlite");
    let mut writer = MemoryStore::acquire(&path, &locator(), None).unwrap();
    capture(&mut writer, "A");
    let scope = writer.scope().clone();
    drop(writer);
    let before = std::fs::read(&path).unwrap();
    let mut reader = MemoryStore::open_managed_read_only(&path, scope.clone()).unwrap();
    assert_eq!(reader.read_checkpoint().unwrap().current, 0);
    assert!(matches!(reader.retire(), Err(StoreError::Storage { .. })));
    assert_eq!(std::fs::read(&path).unwrap(), before);
    let mut foreign = scope.clone();
    foreign.session_id.push('x');
    assert!(matches!(
        MemoryStore::open_managed_read_only(&path, foreign),
        Err(StoreError::ScopeNotFound)
    ));
    let missing = dir.path().join("absent.sqlite");
    assert!(MemoryStore::open_managed_read_only(&missing, scope.clone()).is_err());
    assert!(!missing.exists());
    MemoryStore::retire_locator(&path, &locator()).unwrap();
    assert_eq!(reader.read_checkpoint(), Err(StoreError::RetiredScope));
    drop(reader);
    let db = Connection::open(&path).unwrap();
    db.pragma_update(None, "user_version", 7).unwrap();
    drop(db);
    let before = std::fs::read(&path).unwrap();
    assert!(matches!(
        MemoryStore::open_managed_read_only(&path, scope),
        Err(StoreError::UnsupportedSchema { version: 7 })
    ));
    assert_eq!(std::fs::read(&path).unwrap(), before);
}
#[test]
fn invalid_inputs_refuse_before_opening_storage() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("missing.sqlite");
    for (count, bytes) in [(0, 1), (65, 1), (1, 0), (1, MAX_DISCOVERY_BYTES + 1)] {
        assert!(MemoryStore::discover_scopes(&path, &locator(), count, bytes).is_err());
    }
    let mut l = locator();
    l.session_id.clear();
    assert!(MemoryStore::discover_scopes(&path, &l, 1, 1).is_err());
    assert!(discover(Path::new(":memory:")).is_err());
    assert!(!path.exists());
}
