use om_core::{admission::*, store::*};
use rusqlite::Connection;
use sha2::{Digest, Sha256};

fn locator() -> NativeSessionLocator {
    NativeSessionLocator {
        host_namespace: "host".into(),
        agent_id: "agent".into(),
        native_store_id: "native".into(),
        session_key: "key".into(),
        session_id: "session".into(),
    }
}
fn target(s: &MemoryStore, id: &str) -> AdmissionTarget {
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
    let mut hash = Sha256::new();
    hash.update(b"om-delivered-messages-json-v1\0");
    hash.update(b"[{}]");
    AdmissionTarget {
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
            value: format!("{:x}", hash.finalize()),
        },
    }
}

// Acquire is invoked only after the actual SQLite obstruction is established.
// This controlled evidence does not explain the historical order341 refusal.
#[test]
fn acquire_and_discovery_under_controlled_obstructions() {
    for (mode, generation) in [
        ("none", None),
        ("reserved", None),
        ("shared", None),
        ("reserved", Some("new")),
        ("shared", Some("new")),
    ] {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("memory.sqlite");
        let mut seed_store = MemoryStore::acquire(&path, &locator(), None).unwrap();
        let seed_target = target(&seed_store, "seed");
        seed_store
            .capture_turn(&seed_target, CAPTURE_FORMAT, "[{}]")
            .unwrap();
        MemoryStore::reset_locator(&path, &locator()).unwrap();
        let scope = seed_store.scope().clone();
        let checkpoint = seed_store.read_checkpoint().unwrap();
        let seed = seed_store.get_capture("seed").unwrap().target.unwrap();
        drop(seed_store);
        let obstruction = Connection::open(&path).unwrap();
        obstruction.busy_timeout(std::time::Duration::ZERO).unwrap();
        for (pragma, expected) in [("journal_mode", "delete"), ("locking_mode", "normal")] {
            assert_eq!(
                obstruction
                    .pragma_query_value::<String, _>(None, pragma, |r| r.get(0))
                    .unwrap(),
                expected
            );
        }
        assert_eq!(
            obstruction
                .pragma_query_value::<i64, _>(None, "busy_timeout", |r| r.get(0))
                .unwrap(),
            0
        );
        match mode {
            "reserved" => obstruction.execute_batch("BEGIN IMMEDIATE").unwrap(),
            "shared" => {
                obstruction.execute_batch("BEGIN").unwrap();
                assert_eq!(
                    obstruction
                        .query_row("SELECT count(*) FROM admission_targets", [], |r| r
                            .get::<_, i64>(0))
                        .unwrap(),
                    1
                );
            }
            _ => (),
        }
        let mut phase = Some(AcquireSqlPhase::AcquireCommit);
        let started = std::time::Instant::now();
        let result = MemoryStore::acquire_diagnosed(
            &path,
            &locator(),
            generation.map(str::to_owned),
            &mut phase,
        );
        assert!(
            started.elapsed() < std::time::Duration::from_millis(200),
            "zero-wait acquire"
        );
        // Exact existing scopes must not require either writer transaction.
        let failed = generation.is_some();
        if failed {
            assert!(matches!(
                result,
                Err(StoreError::Storage {
                    sqlite_code: Some(5)
                })
            ));
            assert_eq!(
                phase,
                Some(if mode == "reserved" {
                    AcquireSqlPhase::SchemaBegin
                } else {
                    AcquireSqlPhase::SchemaCommit
                })
            );
        } else {
            assert!(
                result.is_ok(),
                "existing acquire mode={mode} error={:?} phase={phase:?}",
                result.as_ref().err()
            );
            assert_eq!(result.unwrap().scope(), &scope);
            assert_eq!(phase, None);
        }
        let discovered = MemoryStore::discover_scopes(
            &path,
            &locator(),
            MAX_DISCOVERY_SCOPES,
            MAX_DISCOVERY_BYTES,
        )
        .unwrap();
        assert_eq!(
            discovered,
            ScopeDiscovery::Found {
                scopes: vec![DiscoveredScope {
                    scope: scope.clone(),
                    checkpoint: checkpoint.clone()
                }]
            }
        );
        eprintln!("case mode={mode} generation={generation:?} acquire={} code={:?} phase={phase:?} discovery=exact-existing-nine-field-scope journal=delete locking=normal wait<200ms", if failed { "storage_failure" } else { "success" }, if failed { Some(5) } else { None });
        if mode != "none" {
            obstruction.execute_batch("ROLLBACK").unwrap();
        }
        drop(obstruction);
        // Discovery before explicit reacquisition proves failed creation did not persist.
        assert_eq!(
            MemoryStore::discover_scopes(
                &path,
                &locator(),
                MAX_DISCOVERY_SCOPES,
                MAX_DISCOVERY_BYTES
            )
            .unwrap(),
            discovered
        );
        let mut restored =
            MemoryStore::acquire_diagnosed(&path, &locator(), None, &mut phase).unwrap();
        assert_eq!(phase, None);
        assert_eq!(restored.scope(), &scope);
        assert_eq!(restored.revision().unwrap(), 1);
        assert_eq!(restored.read_checkpoint().unwrap(), checkpoint);
        assert_eq!(restored.get_capture("seed").unwrap().target.unwrap(), seed);
        assert_eq!(
            restored
                .capture_turn(&seed_target, CAPTURE_FORMAT, "[{}]")
                .unwrap(),
            AdmissionOutcome::Duplicate {
                recorded_revision: 1
            }
        );
        let next = target(&restored, "next");
        assert_eq!(
            restored
                .capture_turn(&next, CAPTURE_FORMAT, "[{}]")
                .unwrap(),
            AdmissionOutcome::Recorded {
                recorded_revision: 2
            }
        );
        assert_eq!(
            restored
                .capture_turn(&next, CAPTURE_FORMAT, "[{}]")
                .unwrap(),
            AdmissionOutcome::Duplicate {
                recorded_revision: 2
            }
        );
        if let Some(generation) = generation {
            phase = Some(AcquireSqlPhase::SchemaBegin);
            let new = MemoryStore::acquire_diagnosed(
                &path,
                &locator(),
                Some(generation.into()),
                &mut phase,
            )
            .unwrap();
            assert_eq!(phase, None);
            assert_eq!(new.revision().unwrap(), 0);
            assert_eq!(new.scope().lineage_id, scope.lineage_id);
            assert_eq!(new.scope().plugin_scope_epoch, scope.plugin_scope_epoch);
        }
    }
}
fn existing_acquire_is_read_only_until_later_capture(mode: &str) {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("memory.sqlite");
    let mut store = MemoryStore::acquire(&path, &locator(), None).unwrap();
    let seed = target(&store, "seed");
    store.capture_turn(&seed, CAPTURE_FORMAT, "[{}]").unwrap();
    let scope = store.scope().clone();
    let checkpoint = store.read_checkpoint().unwrap();
    drop(store);
    let bytes = std::fs::read(&path).unwrap();
    let obstruction = Connection::open(&path).unwrap();
    obstruction
        .execute_batch(if mode == "reserved" {
            "BEGIN IMMEDIATE"
        } else {
            "BEGIN"
        })
        .unwrap();
    assert_eq!(
        obstruction
            .query_row("SELECT count(*) FROM admission_targets", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    let mut phase = Some(AcquireSqlPhase::Setup);
    let result = MemoryStore::acquire_diagnosed(&path, &locator(), None, &mut phase);
    assert!(
        result.is_ok(),
        "existing acquire mode={mode} error={:?} phase={phase:?}",
        result.as_ref().err()
    );
    let mut found = result.unwrap();
    assert_eq!(found.scope(), &scope);
    assert_eq!(phase, None);
    assert_eq!(
        std::fs::read(&path).unwrap(),
        bytes,
        "found path leaves entire database unchanged"
    );
    let next = target(&found, "next");
    let mut capture_phase = None;
    let started = std::time::Instant::now();
    assert_eq!(
        found.capture_turn_diagnosed(&next, CAPTURE_FORMAT, "[{}]", &mut capture_phase),
        Err(StoreError::Storage {
            sqlite_code: Some(5)
        })
    );
    assert!(started.elapsed() < std::time::Duration::from_millis(200));
    assert_eq!(
        capture_phase,
        Some(if mode == "reserved" {
            CaptureSqlPhase::BeginImmediate
        } else {
            CaptureSqlPhase::CommitCapture
        })
    );
    assert_eq!(found.get_capture("next").unwrap().target, None);
    assert_eq!(found.revision().unwrap(), 1);
    assert_eq!(found.read_checkpoint().unwrap(), checkpoint);
    obstruction.execute_batch("ROLLBACK").unwrap();
    drop(obstruction);
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    assert_eq!(
        found.capture_turn(&next, CAPTURE_FORMAT, "[{}]").unwrap(),
        AdmissionOutcome::Recorded {
            recorded_revision: 2
        }
    );
    assert_eq!(
        found.capture_turn(&next, CAPTURE_FORMAT, "[{}]").unwrap(),
        AdmissionOutcome::Duplicate {
            recorded_revision: 2
        }
    );
    MemoryStore::retire_locator(&path, &locator()).unwrap();
    assert_eq!(
        found.capture_turn(&next, CAPTURE_FORMAT, "[{}]"),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(found.read_checkpoint(), Err(StoreError::RetiredScope));
}
#[test]
fn existing_acquire_under_reserved_writer_is_read_first() {
    existing_acquire_is_read_only_until_later_capture("reserved");
}
#[test]
fn existing_acquire_under_shared_reader_is_read_first() {
    existing_acquire_is_read_only_until_later_capture("shared");
}

#[test]
fn read_first_refuses_corrupt_or_foreign_metadata_without_creation() {
    for corruption in [
        "DELETE FROM persistence_identity",
        "UPDATE persistence_identity SET host_namespace='foreign'",
        "UPDATE persistence_identity SET agent_id='foreign'",
        "UPDATE persistence_identity SET persistence_domain=''",
        "UPDATE managed_sessions SET lineage_id=''",
        "UPDATE managed_sessions SET epoch=''",
        "UPDATE managed_sessions SET retired=1",
        "UPDATE scopes SET managed_locator=NULL",
        "INSERT INTO managed_sessions(locator,lineage_id,epoch,retired) VALUES ('wrong','lineage','epoch',0); UPDATE scopes SET managed_locator='wrong'",
    ] {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("memory.sqlite");
        drop(MemoryStore::acquire(&path, &locator(), None).unwrap());
        let c = Connection::open(&path).unwrap();
        // Bypass schema-16 association FKs only to inject corrupt metadata.
        c.pragma_update(None, "foreign_keys", false).unwrap();
        c.execute_batch(corruption).unwrap();
        drop(c);
        let bytes = std::fs::read(&path).unwrap();
        let mut phase = Some(AcquireSqlPhase::Setup);
        let result = MemoryStore::acquire_diagnosed(&path, &locator(), None, &mut phase);
        assert!(
            result.is_err(),
            "corrupt metadata must refuse: {corruption}"
        );
        assert_eq!(
            phase, None,
            "non-storage corruption clears phase: {corruption}"
        );
        assert_eq!(
            std::fs::read(&path).unwrap(),
            bytes,
            "no mutation/creation: {corruption}"
        );
    }
}

#[test]
fn missing_locator_creation_requires_write_and_preserves_old_identity() {
    for mode in ["reserved", "shared"] {
        let d = tempfile::tempdir().unwrap();
        let path = d.path().join("memory.sqlite");
        let seed = MemoryStore::acquire(&path, &locator(), None).unwrap();
        let scope = seed.scope().clone();
        drop(seed);
        let c = Connection::open(&path).unwrap();
        c.execute_batch(if mode == "reserved" {
            "BEGIN IMMEDIATE"
        } else {
            "BEGIN"
        })
        .unwrap();
        assert_eq!(
            c.query_row("SELECT count(*) FROM managed_sessions", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            1
        );
        let mut missing = locator();
        missing.session_id = "new-session".into();
        let bytes = std::fs::read(&path).unwrap();
        let mut phase = None;
        let result = MemoryStore::acquire_diagnosed(&path, &missing, None, &mut phase);
        assert!(matches!(
            result,
            Err(StoreError::Storage {
                sqlite_code: Some(5)
            })
        ));
        eprintln!("missing locator mode={mode} code=5 phase={phase:?}");
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        c.execute_batch("ROLLBACK").unwrap();
        assert_eq!(
            c.query_row("SELECT count(*) FROM managed_sessions", [], |r| r
                .get::<_, i64>(0))
                .unwrap(),
            1
        );
        assert_eq!(
            c.query_row("SELECT count(*) FROM scopes", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            1
        );
        drop(c);
        let created = MemoryStore::acquire_diagnosed(&path, &missing, None, &mut phase).unwrap();
        assert_eq!(phase, None);
        assert_eq!(created.revision().unwrap(), 0);
        assert_eq!(created.scope().persistence_domain, scope.persistence_domain);
        assert_eq!(
            MemoryStore::acquire(&path, &missing, None).unwrap().scope(),
            created.scope()
        );
        assert_eq!(
            MemoryStore::acquire(&path, &locator(), None)
                .unwrap()
                .scope(),
            &scope
        );
    }
}

#[test]
fn acquire_clears_phase_for_invalid_tombstoned_and_nonstorage_schema_outcomes() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("memory.sqlite");
    let mut phase = Some(AcquireSqlPhase::AcquireCommit);
    let mut invalid = locator();
    invalid.session_id.clear();
    assert!(matches!(
        MemoryStore::acquire_diagnosed(&path, &invalid, None, &mut phase),
        Err(StoreError::Validation(_))
    ));
    assert_eq!(phase, None);
    phase = Some(AcquireSqlPhase::SchemaRead);
    assert!(matches!(
        MemoryStore::acquire_diagnosed(&path, &locator(), Some("".into()), &mut phase),
        Err(StoreError::Validation(_))
    ));
    assert_eq!(phase, None);
    MemoryStore::retire_locator(&path, &locator()).unwrap();
    phase = Some(AcquireSqlPhase::AcquireCommit);
    assert!(matches!(
        MemoryStore::acquire_diagnosed(&path, &locator(), None, &mut phase),
        Err(StoreError::RetiredScope)
    ));
    assert_eq!(phase, None);
    let c = Connection::open(&path).unwrap();
    c.pragma_update(None, "user_version", 999).unwrap();
    phase = Some(AcquireSqlPhase::AcquireCommit);
    assert!(matches!(
        MemoryStore::acquire_diagnosed(&path, &locator(), None, &mut phase),
        Err(StoreError::UnsupportedSchema { version: 999 })
    ));
    assert_eq!(phase, None);
}
