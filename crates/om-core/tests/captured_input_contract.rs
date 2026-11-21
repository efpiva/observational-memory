use om_core::{admission::*, records::*, store::*};
use rusqlite::{params, Connection};
use sha2::{Digest, Sha256};
use tempfile::TempDir;
fn locator() -> NativeSessionLocator {
    NativeSessionLocator {
        host_namespace: "host".into(),
        agent_id: "agent".into(),
        native_store_id: "native".into(),
        session_key: "key".into(),
        session_id: "session".into(),
    }
}
fn acquire(dir: &TempDir, generation: Option<&str>) -> MemoryStore {
    MemoryStore::acquire(
        &dir.path().join("memory.sqlite"),
        &locator(),
        generation.map(str::to_owned),
    )
    .unwrap()
}
fn target(s: &MemoryStore, id: &str, body: &str) -> AdmissionTarget {
    let scope = s.scope();
    let a = AdmissionAnchor {
        agent_id: scope.agent_id.clone(),
        native_store_id: scope.native_store_id.clone(),
        session_key: scope.session_key.clone(),
        session_id: scope.session_id.clone(),
        native_generation: scope.native_generation.clone(),
        entry_id: "user".into(),
        sequence: Some(u64::MAX),
        effective_parent_id: None,
        message_position: None,
        idempotency_key: None,
    };
    let mut hash = Sha256::new();
    hash.update(b"om-delivered-messages-json-v1\0");
    hash.update(body.as_bytes());
    AdmissionTarget {
        advancement_id: id.into(),
        owner: AdmissionOwner {
            engine_id: "engine".into(),
            plugin_id: None,
        },
        admission: UserAdmission {
            anchor: a.clone(),
            logical_turn_id: "logical".into(),
            role: AdmissionRole::User,
        },
        terminal: a,
        delivered_messages_digest: DeliveredMessageDigest {
            scheme: DeliveredMessageDigestScheme::DeliveredMessagesJsonV1Sha256,
            value: format!("{:x}", hash.finalize()),
        },
    }
}
fn db(d: &TempDir) -> Connection {
    Connection::open(d.path().join("memory.sqlite")).unwrap()
}
fn capture(s: &mut MemoryStore, id: &str) -> AdmissionTarget {
    let t = target(
        s,
        id,
        "[ {\"role\":\"user\",\"opaque\": [1,true,null,\"é\"]} ]",
    );
    s.capture_turn(
        &t,
        CAPTURE_FORMAT,
        "[ {\"role\":\"user\",\"opaque\": [1,true,null,\"é\"]} ]",
    )
    .unwrap();
    t
}
// These controlled obstructions exercise diagnostics, not the cause of any
// historical native capture refusal or a native reader's connection lifetime.
fn diagnosed_capture_obstruction(reader: bool, expected_phase: CaptureSqlPhase) {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("memory.sqlite");
    let mut seed_store = acquire(&d, None);
    capture(&mut seed_store, "seed");
    let seed = seed_store.get_capture("seed").unwrap().target.unwrap();
    MemoryStore::reset_locator(&path, &locator()).unwrap();
    let checkpoint = seed_store.read_checkpoint().unwrap();
    assert_eq!(
        checkpoint,
        ProcessingCheckpoint {
            start: 1,
            current: 1
        }
    );
    let scope = seed_store.scope().clone();
    drop(seed_store);
    // Open the actual managed handle before introducing either obstruction.
    let mut s = MemoryStore::open_managed(&path, scope).unwrap();
    let obstruction = db(&d);
    let journal: String = obstruction
        .query_row("PRAGMA journal_mode", [], |r| r.get(0))
        .unwrap();
    let locking: String = obstruction
        .query_row("PRAGMA locking_mode", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        journal, "delete",
        "requires the existing rollback-journal profile"
    );
    assert_eq!(locking, "normal");
    if reader {
        obstruction.execute_batch("BEGIN").unwrap();
        let count: i64 = obstruction
            .query_row("SELECT count(*) FROM admission_targets", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count, 1, "SELECT establishes a shared read transaction");
    } else {
        obstruction.execute_batch("BEGIN IMMEDIATE").unwrap();
    }
    let t = target(&s, "target", "[{}]");
    let mut phase = Some(CaptureSqlPhase::ReadExisting);
    let started = std::time::Instant::now();
    assert_eq!(
        s.capture_turn_diagnosed(&t, CAPTURE_FORMAT, "[{}]", &mut phase),
        Err(StoreError::Storage {
            sqlite_code: Some(5)
        })
    );
    assert!(started.elapsed() < std::time::Duration::from_millis(200));
    assert_eq!(phase, Some(expected_phase));
    eprintln!("capture diagnostic: journal={journal}, locking={locking}, phase={phase:?}, sqlite_code=5, bound<200ms");
    assert_eq!(s.revision().unwrap(), 1);
    assert_eq!(s.get_capture("seed").unwrap().target.unwrap(), seed);
    assert!(s.get_capture("target").unwrap().target.is_none());
    assert_eq!(s.read_checkpoint().unwrap(), checkpoint);
    obstruction.execute_batch("ROLLBACK").unwrap();
    drop(obstruction);
    assert_eq!(
        s.capture_turn_diagnosed(&t, CAPTURE_FORMAT, "[{}]", &mut phase),
        Ok(AdmissionOutcome::Recorded {
            recorded_revision: 2
        })
    );
    assert_eq!(phase, None, "success clears the previous failure's phase");
    phase = Some(expected_phase);
    assert_eq!(
        s.capture_turn_diagnosed(&t, CAPTURE_FORMAT, "[{}]", &mut phase),
        Ok(AdmissionOutcome::Duplicate {
            recorded_revision: 2
        })
    );
    assert_eq!(phase, None, "duplicate clears the previous failure's phase");
    assert_eq!(s.revision().unwrap(), 2);
    assert_eq!(s.get_capture("target").unwrap().target.unwrap().target, t);
    assert_eq!(s.get_capture("seed").unwrap().target.unwrap(), seed);
    assert_eq!(s.read_checkpoint().unwrap(), checkpoint);
}
#[test]
fn diagnosed_capture_reserved_writer_reports_begin_immediate() {
    diagnosed_capture_obstruction(false, CaptureSqlPhase::BeginImmediate);
}
#[test]
fn diagnosed_capture_shared_reader_reports_commit_capture() {
    diagnosed_capture_obstruction(true, CaptureSqlPhase::CommitCapture);
}
#[test]
fn diagnosed_capture_non_storage_failures_clear_previous_phase() {
    let d = tempfile::tempdir().unwrap();
    let mut s = acquire(&d, None);
    let t = capture(&mut s, "seed");
    let mut phase = Some(CaptureSqlPhase::CommitCapture);
    assert_eq!(
        s.capture_turn_diagnosed(&t, "invalid", "[{}]", &mut phase),
        Err(StoreError::Validation(ValidationError::InvalidAdmission))
    );
    assert_eq!(phase, None);
    let changed = target(&s, "seed", "[{}]");
    phase = Some(CaptureSqlPhase::CommitCapture);
    assert_eq!(
        s.capture_turn_diagnosed(&changed, CAPTURE_FORMAT, "[{}]", &mut phase),
        Err(StoreError::Validation(ValidationError::AdmissionConflict))
    );
    assert_eq!(phase, None);
    db(&d)
        .execute_batch("UPDATE scopes SET revision=9223372036854775807")
        .unwrap();
    let new = target(&s, "new", "[{}]");
    phase = Some(CaptureSqlPhase::CommitCapture);
    assert_eq!(
        s.capture_turn_diagnosed(&new, CAPTURE_FORMAT, "[{}]", &mut phase),
        Err(StoreError::RevisionExhausted)
    );
    assert_eq!(phase, None);
    s.retire().unwrap();
    phase = Some(CaptureSqlPhase::CommitCapture);
    assert_eq!(
        s.capture_turn_diagnosed(&new, CAPTURE_FORMAT, "[{}]", &mut phase),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(phase, None);
}
#[test]
fn reset_retains_archive_and_identities_with_independent_generation_checkpoints() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("memory.sqlite");
    assert_eq!(
        MemoryStore::reset_locator(&path, &locator()),
        Ok(LocatorReset::NotFound)
    );
    assert!(!path.exists());
    let mut a = acquire(&d, Some("a"));
    let mut b = acquire(&d, Some("b"));
    let empty = acquire(&d, None);
    let scope = a.scope().clone();
    let t = capture(&mut a, "A");
    capture(&mut b, "B");
    capture(&mut b, "B2");
    // A non-capture admission must not become the processing boundary.
    let mut metadata = t.clone();
    metadata.advancement_id = "metadata".into();
    a.record_admission(1, &metadata).unwrap();
    assert_eq!(
        a.read_checkpoint().unwrap(),
        ProcessingCheckpoint {
            start: 0,
            current: 0
        }
    );
    let revision = a.revision().unwrap();
    let mut absent = locator();
    absent.session_id = "absent".into();
    let before = std::fs::read(&path).unwrap();
    assert_eq!(
        MemoryStore::reset_locator(&path, &absent),
        Ok(LocatorReset::NotFound)
    );
    let mut foreign = locator();
    foreign.agent_id = "foreign".into();
    assert_eq!(
        MemoryStore::reset_locator(&path, &foreign),
        Err(StoreError::UnrelatedDatabase)
    );
    assert_eq!(before, std::fs::read(&path).unwrap());
    assert_eq!(
        MemoryStore::reset_locator(&path, &locator()),
        Ok(LocatorReset::Reset)
    );
    assert_eq!(a.scope(), &scope);
    assert_eq!(a.revision().unwrap(), revision);
    assert_eq!(
        a.read_checkpoint().unwrap(),
        ProcessingCheckpoint {
            start: 1,
            current: 1
        }
    );
    assert_eq!(
        b.read_checkpoint().unwrap(),
        ProcessingCheckpoint {
            start: 2,
            current: 2
        }
    );
    assert_eq!(
        empty.read_checkpoint().unwrap(),
        ProcessingCheckpoint {
            start: 0,
            current: 0
        }
    );
    let saved = a.get_capture("A").unwrap().target.unwrap();
    assert_eq!(
        a.capture_turn(&t, CAPTURE_FORMAT, &saved.messages_json),
        Ok(AdmissionOutcome::Duplicate {
            recorded_revision: 1
        })
    );
    capture(&mut a, "later");
    assert_eq!(
        a.read_checkpoint().unwrap(),
        ProcessingCheckpoint {
            start: 1,
            current: 1
        }
    );
    drop(a);
    let reopened = MemoryStore::open_managed(&path, scope).unwrap();
    assert_eq!(
        reopened.read_checkpoint().unwrap(),
        ProcessingCheckpoint {
            start: 1,
            current: 1
        }
    );
    let c = db(&d);
    c.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let started = std::time::Instant::now();
    assert!(matches!(
        MemoryStore::reset_locator(&path, &locator()),
        Err(StoreError::Storage { .. })
    ));
    assert!(started.elapsed() < std::time::Duration::from_millis(200));
    c.execute_batch("ROLLBACK").unwrap();
    MemoryStore::retire_locator(&path, &locator()).unwrap();
    assert_eq!(
        MemoryStore::reset_locator(&path, &locator()),
        Ok(LocatorReset::Reset)
    );
    assert!(matches!(
        MemoryStore::acquire(&path, &locator(), None),
        Err(StoreError::RetiredScope)
    ));
}
#[test]
fn acquisition_reopen_partitions_generation_and_preserves_owned_identities() {
    let d = tempfile::tempdir().unwrap();
    let mut a = acquire(&d, Some("g1"));
    let scope = a.scope().clone();
    capture(&mut a, "same");
    drop(a);
    let mut a = acquire(&d, Some("g1"));
    assert_eq!(a.scope(), &scope);
    assert!(a.get_capture("same").unwrap().target.is_some());
    let mut b = acquire(&d, None);
    let mut expected = scope.clone();
    expected.native_generation = None;
    assert_eq!(b.scope(), &expected);
    assert!(b.get_capture("same").unwrap().target.is_none());
    capture(&mut b, "same");
    for i in 0..9 {
        let mut s = scope.clone();
        match i {
            0 => s.host_namespace.push('x'),
            1 => s.persistence_domain.push('x'),
            2 => s.agent_id.push('x'),
            3 => s.native_store_id.push('x'),
            4 => s.session_key.push('x'),
            5 => s.session_id.push('x'),
            6 => s.lineage_id.push('x'),
            7 => s.native_generation = Some("other".into()),
            8 => s.plugin_scope_epoch.push('x'),
            _ => unreachable!(),
        }
        assert!(MemoryStore::open_managed(&d.path().join("memory.sqlite"), s).is_err());
    }
    let before = std::fs::read(d.path().join("memory.sqlite")).unwrap();
    for field in [0, 1] {
        let mut l = locator();
        if field == 0 {
            l.host_namespace.push('x')
        } else {
            l.agent_id.push('x')
        };
        assert!(matches!(
            MemoryStore::acquire(&d.path().join("memory.sqlite"), &l, None),
            Err(StoreError::UnrelatedDatabase)
        ));
    }
    assert_eq!(
        before,
        std::fs::read(d.path().join("memory.sqlite")).unwrap()
    );
}
#[test]
fn exact_bytes_duplicate_and_metadata_collisions_are_atomic() {
    let d = tempfile::tempdir().unwrap();
    let mut s = acquire(&d, Some("g"));
    let body = "[ {\"a\":1, \"a\":2,\"quoted\":\"\\u0061\"} ]";
    let t = target(&s, "turn", body);
    assert_eq!(
        s.capture_turn(&t, CAPTURE_FORMAT, body),
        Ok(AdmissionOutcome::Recorded {
            recorded_revision: 1
        })
    );
    let scope = s.scope().clone();
    drop(s);
    let mut s = MemoryStore::open_managed(&d.path().join("memory.sqlite"), scope).unwrap();
    assert_eq!(
        s.get_capture("turn").unwrap().target.unwrap().messages_json,
        body
    );
    let before = std::fs::read(d.path().join("memory.sqlite")).unwrap();
    assert_eq!(
        s.capture_turn(&t, CAPTURE_FORMAT, body),
        Ok(AdmissionOutcome::Duplicate {
            recorded_revision: 1
        })
    );
    let changed = target(&s, "turn", "[{\"a\":2}]");
    assert_eq!(
        s.capture_turn(&changed, CAPTURE_FORMAT, "[{\"a\":2}]"),
        Err(StoreError::Validation(ValidationError::AdmissionConflict))
    );
    assert_eq!(
        s.record_admission(1, &t),
        Err(StoreError::Validation(ValidationError::AdmissionConflict))
    );
    assert_eq!(
        std::fs::read(d.path().join("memory.sqlite")).unwrap(),
        before
    );
    let mut meta = t.clone();
    meta.advancement_id = "metadata".into();
    s.record_admission(1, &meta).unwrap();
    assert_eq!(
        s.capture_turn(&meta, CAPTURE_FORMAT, body),
        Err(StoreError::Validation(ValidationError::AdmissionConflict))
    );
    assert_eq!(
        s.page_captures(0, None, 64, MAX_CAPTURE_PAGE_BYTES)
            .unwrap()
            .targets
            .len(),
        1
    );
    assert_eq!(s.revision().unwrap(), 2);
}
#[test]
fn finite_pages_continue_after_last_target_and_do_not_lose_later_arrivals() {
    let d = tempfile::tempdir().unwrap();
    let mut s = acquire(&d, None);
    capture(&mut s, "A");
    capture(&mut s, "A2");
    let p = s.page_captures(0, None, 1, MAX_CAPTURE_PAGE_BYTES).unwrap();
    assert_eq!(
        (p.upper_revision, p.after_revision, p.has_more),
        (2, 1, true)
    );
    capture(&mut s, "B");
    let p = s
        .page_captures(
            p.after_revision,
            Some(p.upper_revision),
            64,
            MAX_CAPTURE_PAGE_BYTES,
        )
        .unwrap();
    assert_eq!(
        p.targets
            .iter()
            .map(|t| t.target.advancement_id.as_str())
            .collect::<Vec<_>>(),
        ["A2"]
    );
    assert!(!p.has_more);
    assert_eq!(p.after_revision, 2);
    let p = s
        .page_captures(p.after_revision, None, 64, MAX_CAPTURE_PAGE_BYTES)
        .unwrap();
    assert_eq!(p.targets[0].target.advancement_id, "B");
    assert_eq!(
        s.page_captures(0, None, 64, 1),
        Err(StoreError::Validation(ValidationError::RequestTooLarge))
    );
    let empty = s.page_captures(3, Some(3), 64, 1).unwrap();
    assert_eq!(empty.after_revision, 3);
    assert!(!empty.has_more);
}
#[test]
fn retirement_deletes_all_generations_graph_and_blocks_old_and_unmanaged_handles() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("memory.sqlite");
    let mut a = acquire(&d, Some("a"));
    let scope = a.scope().clone();
    let t = capture(&mut a, "captured-secret");
    let mut b = acquire(&d, Some("b"));
    capture(&mut b, "second-secret");
    let mut historical = MemoryStore::open(&path, scope.clone()).unwrap();
    let rec = MemoryRecord {
        id: "record".into(),
        text: "protected record secret".into(),
        metadata: RecordMetadata {
            source_time: EvidenceTime::Unknown,
            event_time: EvidenceTime::Unknown,
            importance: Importance::Medium,
            proposed_classification: Classification::NotConfigured,
            admitted_classification: Classification::NotConfigured,
            policy_revision: None,
            explanation: None,
        },
        derivation: Derivation::Observation {
            sources: vec![SourceReference {
                entry_id: "source".into(),
                content_digest: "digest".into(),
                parent_entry_id: None,
                sequence: None,
                timestamp: EvidenceTime::Unknown,
            }],
        },
    };
    a.append(1, &[rec]).unwrap();
    assert_eq!(
        MemoryStore::retire_locator(&path, &locator()),
        Ok(LocatorRetirement::Retired)
    );
    assert_eq!(
        MemoryStore::retire_locator(&path, &locator()),
        Ok(LocatorRetirement::AlreadyRetired)
    );
    let (lineage, epoch): (String, String) = db(&d)
        .query_row("SELECT lineage_id,epoch FROM managed_sessions", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert_eq!(lineage, scope.lineage_id);
    assert_eq!(epoch, scope.plugin_scope_epoch);
    assert_eq!(a.retire(), Err(StoreError::RetiredScope));
    for table in ["scopes", "records", "sources", "edges", "admission_targets"] {
        let n: i64 = db(&d)
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
            .unwrap();
        assert_eq!(n, 0, "{table}");
    }
    assert_eq!(
        a.get_capture("captured-secret"),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(
        b.page_captures(0, None, 1, 1024),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(
        historical.record_admission(0, &t),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(historical.append(0, &[]), Err(StoreError::RetiredScope));
    assert_eq!(historical.get("record"), Err(StoreError::RetiredScope));
    assert!(matches!(
        MemoryStore::open(&path, scope),
        Err(StoreError::RetiredScope)
    ));
    assert!(matches!(
        MemoryStore::acquire(&path, &locator(), None),
        Err(StoreError::RetiredScope)
    ));
    let mut l = locator();
    l.session_id = "new-incarnation".into();
    assert!(MemoryStore::acquire(&path, &l, None).is_ok());
    let file = std::fs::read(&path).unwrap();
    assert!(!file
        .windows(b"protected record secret".len())
        .any(|w| w == b"protected record secret"));
}
#[test]
fn failed_retirement_and_capture_rollback_and_old_handles_cannot_reinsert() {
    let d = tempfile::tempdir().unwrap();
    let mut a = acquire(&d, None);
    let mut stale = acquire(&d, None);
    capture(&mut a, "A");
    db(&d).execute_batch("CREATE TRIGGER refuse_retire BEFORE UPDATE ON managed_sessions BEGIN SELECT RAISE(ABORT,'protected'); END;").unwrap();
    assert!(matches!(a.retire(), Err(StoreError::Storage { .. })));
    assert!(a.get_capture("A").unwrap().target.is_some());
    db(&d).execute_batch("DROP TRIGGER refuse_retire; CREATE TRIGGER refuse_revision BEFORE UPDATE ON scopes BEGIN SELECT RAISE(ABORT,'protected'); END;").unwrap();
    let b = target(&a, "B", "[{}]");
    assert!(matches!(
        a.capture_turn(&b, CAPTURE_FORMAT, "[{}]"),
        Err(StoreError::Storage { .. })
    ));
    assert!(a.get_capture("B").unwrap().target.is_none());
    db(&d)
        .execute_batch("DROP TRIGGER refuse_revision;")
        .unwrap();
    a.retire().unwrap();
    assert_eq!(
        stale.capture_turn(&b, CAPTURE_FORMAT, "[{}]"),
        Err(StoreError::RetiredScope)
    );
}
#[test]
fn invalid_capture_corruption_and_bounds_never_return_partial_success() {
    let d = tempfile::tempdir().unwrap();
    let mut s = acquire(&d, None);
    for body in ["{}", "[]", "[1]", "[null]", "[{}", "[true]"] {
        let t = target(&s, "bad", body);
        assert!(s.capture_turn(&t, CAPTURE_FORMAT, body).is_err());
    }
    let t = target(&s, "bad", "[{}]");
    assert!(s.capture_turn(&t, CAPTURE_FORMAT, "[ { } ]").is_err());
    assert!(s.capture_turn(&t, "other", "[{}]").is_err());
    let too_many = format!("[{}]", vec!["{}"; 4097].join(","));
    assert!(s
        .capture_turn(&target(&s, "many", &too_many), CAPTURE_FORMAT, &too_many)
        .is_err());
    let too_large = format!("[{{\"text\":\"{}\"}}]", "x".repeat(MAX_CAPTURE_BYTES));
    assert!(s
        .capture_turn(&target(&s, "large", &too_large), CAPTURE_FORMAT, &too_large)
        .is_err());
    // <4 MiB raw, but second-level escaping cannot fit a complete 8 MiB item.
    let encoded_large = format!(
        "[{{\"text\":\"{}\"}}]",
        "\\\"".repeat((MAX_CAPTURE_BYTES - 32) / 2)
    );
    assert!(s
        .capture_turn(
            &target(&s, "encoded-large", &encoded_large),
            CAPTURE_FORMAT,
            &encoded_large
        )
        .is_err());
    capture(&mut s, "valid");
    capture(&mut s, "corrupt");
    db(&d)
        .execute(
            "UPDATE admission_targets SET messages_json='[{}]' WHERE advancement_id=?1",
            ["corrupt"],
        )
        .unwrap();
    assert_eq!(s.get_capture("corrupt"), Err(StoreError::InvalidStoredData));
    assert_eq!(
        s.page_captures(0, None, 1, MAX_CAPTURE_PAGE_BYTES),
        Err(StoreError::InvalidStoredData)
    );
}
#[test]
fn old_schemas_and_foreign_databases_refuse_without_mutation() {
    for version in 1..SCHEMA_VERSION {
        let d = tempfile::tempdir().unwrap();
        let s = acquire(&d, None);
        drop(s);
        let c = db(&d);
        c.pragma_update(None, "user_version", version).unwrap();
        drop(c);
        let path = d.path().join("memory.sqlite");
        let bytes = std::fs::read(&path).unwrap();
        assert!(
            matches!(MemoryStore::acquire(&path,&locator(),None),Err(StoreError::UnsupportedSchema {version:v}) if v==version)
        );
        assert!(
            matches!(MemoryStore::retire_locator(&path, &locator()), Err(StoreError::UnsupportedSchema { version: v }) if v == version)
        );
        assert!(
            matches!(MemoryStore::reset_locator(&path, &locator()), Err(StoreError::UnsupportedSchema { version: v }) if v == version)
        );
        assert_eq!(bytes, std::fs::read(path).unwrap());
    }
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("memory.sqlite");
    let c = db(&d);
    c.pragma_update(None, "user_version", SCHEMA_VERSION)
        .unwrap();
    c.execute_batch("CREATE TABLE foreign_data(value TEXT)")
        .unwrap();
    drop(c);
    let bytes = std::fs::read(&path).unwrap();
    assert!(matches!(
        MemoryStore::acquire(&path, &locator(), None),
        Err(StoreError::UnrelatedDatabase)
    ));
    assert!(matches!(
        MemoryStore::retire_locator(&path, &locator()),
        Err(StoreError::UnrelatedDatabase)
    ));
    assert_eq!(bytes, std::fs::read(path).unwrap());
}
#[test]
fn locator_retirement_before_acquire_creates_only_a_persistent_tombstone() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("memory.sqlite");
    assert!(!path.exists());
    assert_eq!(
        MemoryStore::retire_locator(&path, &locator()),
        Ok(LocatorRetirement::Retired)
    );
    let c = db(&d);
    let row: (Option<String>, Option<String>, i64) = c
        .query_row(
            "SELECT lineage_id,epoch,retired FROM managed_sessions",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(row, (None, None, 1));
    assert_eq!(
        c.query_row("SELECT count(*) FROM persistence_identity", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        c.query_row("SELECT count(*) FROM scopes", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
    // Mixed nulls and active null identities are never legal schema states.
    for sql in [
        "UPDATE managed_sessions SET retired=0",
        "UPDATE managed_sessions SET lineage_id='x'",
        "UPDATE managed_sessions SET epoch='x'",
        "UPDATE managed_sessions SET retired=2",
    ] {
        assert!(c.execute_batch(sql).is_err());
    }
    drop(c);
    assert_eq!(
        MemoryStore::retire_locator(&path, &locator()),
        Ok(LocatorRetirement::AlreadyRetired)
    );
    for generation in [None, Some("next".into())] {
        assert!(matches!(
            MemoryStore::acquire(&path, &locator(), generation),
            Err(StoreError::RetiredScope)
        ));
    }
    // Low-level entry points also recognize the tombstone before decoding IDs.
    let other = tempfile::tempdir().unwrap();
    let scope = acquire(&other, None).scope().clone();
    assert!(matches!(
        MemoryStore::open(&path, scope),
        Err(StoreError::RetiredScope)
    ));
    let c = db(&d);
    assert_eq!(c.query_row("SELECT count(*) FROM managed_sessions WHERE lineage_id IS NOT NULL OR epoch IS NOT NULL", [], |r| r.get::<_, i64>(0)).unwrap(), 0);
    assert_eq!(
        c.query_row("SELECT count(*) FROM scopes", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
}
#[test]
fn locator_retirement_is_exact_and_foreign_owner_refusals_do_not_mutate() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("memory.sqlite");
    let mut victim = acquire(&d, None);
    capture(&mut victim, "same");
    let mut survivors = Vec::new();
    for field in 0..3 {
        let mut l = locator();
        match field {
            0 => l.native_store_id.push('x'),
            1 => l.session_key.push('x'),
            _ => l.session_id.push('x'),
        }
        let mut s = MemoryStore::acquire(&path, &l, Some("other-owner-generation".into())).unwrap();
        capture(&mut s, "same");
        survivors.push(s);
    }
    let before = std::fs::read(&path).unwrap();
    for field in 0..2 {
        let mut l = locator();
        if field == 0 {
            l.host_namespace.push('x');
        } else {
            l.agent_id.push('x');
        }
        assert_eq!(
            MemoryStore::retire_locator(&path, &l),
            Err(StoreError::UnrelatedDatabase)
        );
    }
    assert_eq!(before, std::fs::read(&path).unwrap());
    assert_eq!(
        MemoryStore::retire_locator(&path, &locator()),
        Ok(LocatorRetirement::Retired)
    );
    for mut survivor in survivors {
        assert!(survivor.get_capture("same").unwrap().target.is_some());
    }
    assert_eq!(victim.get_capture("same"), Err(StoreError::RetiredScope));
}
#[test]
fn locator_retirement_failure_rolls_back_content_and_tombstone_together() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("memory.sqlite");
    let mut a = acquire(&d, None);
    let mut b = acquire(&d, Some("second"));
    capture(&mut a, "A");
    capture(&mut b, "B");
    db(&d).execute_batch("CREATE TRIGGER refuse_retire BEFORE UPDATE ON managed_sessions BEGIN SELECT RAISE(ABORT,'protected'); END;").unwrap();
    assert!(matches!(
        MemoryStore::retire_locator(&path, &locator()),
        Err(StoreError::Storage { .. })
    ));
    assert!(a.get_capture("A").unwrap().target.is_some());
    assert!(b.get_capture("B").unwrap().target.is_some());
    assert!(MemoryStore::acquire(&path, &locator(), None).is_ok());
    db(&d).execute_batch("DROP TRIGGER refuse_retire; CREATE TRIGGER refuse_insert BEFORE INSERT ON managed_sessions BEGIN SELECT RAISE(ABORT,'protected'); END;").unwrap();
    let mut absent = locator();
    absent.session_id = "absent".into();
    assert!(matches!(
        MemoryStore::retire_locator(&path, &absent),
        Err(StoreError::Storage { .. })
    ));
    assert_eq!(
        db(&d)
            .query_row("SELECT count(*) FROM managed_sessions", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    db(&d).execute_batch("DROP TRIGGER refuse_insert").unwrap();
    assert!(MemoryStore::acquire(&path, &absent, None).is_ok());
}
#[test]
fn large_revision_and_body_bounds_preserve_exact_reopen() {
    let d = tempfile::tempdir().unwrap();
    let mut s = acquire(&d, None);
    db(&d)
        .execute(
            "UPDATE scopes SET revision=?1",
            params![9007199254740992i64],
        )
        .unwrap();
    let body = format!("[{{\"text\":\"{}\"}}]", "é".repeat(1024 * 1024));
    let t = target(&s, "large", &body);
    s.capture_turn(&t, CAPTURE_FORMAT, &body).unwrap();
    let p = s
        .page_captures(0, None, 64, MAX_CAPTURE_PAGE_BYTES)
        .unwrap();
    assert_eq!(p.targets[0].recorded_revision, 9007199254740993);
    assert_eq!(p.targets[0].messages_json, body);
}
