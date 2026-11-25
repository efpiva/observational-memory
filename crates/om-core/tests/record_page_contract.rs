use om_core::{admission::*, record_page::*, records::*, store::*};
use rusqlite::{params, Connection};
use tempfile::TempDir;

// Real temporary SQLite, matching the existing store/admission fixtures.
fn scope() -> ScopeIdentity {
    ScopeIdentity {
        host_namespace: "test-host".into(),
        persistence_domain: "local".into(),
        agent_id: "agent".into(),
        native_store_id: "native-store".into(),
        session_key: "session-key".into(),
        session_id: "session-id".into(),
        lineage_id: "lineage".into(),
        native_generation: None,
        plugin_scope_epoch: "epoch".into(),
    }
}
fn observation(id: &str) -> MemoryRecord {
    MemoryRecord {
        id: id.into(),
        text: "protected memory café".into(),
        metadata: RecordMetadata {
            source_time: EvidenceTime::Unknown,
            event_time: EvidenceTime::UnixMillis(42),
            importance: Importance::High,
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
    }
}
fn target(id: &str) -> AdmissionTarget {
    let s = scope();
    let anchor = AdmissionAnchor {
        agent_id: s.agent_id,
        native_store_id: s.native_store_id,
        session_key: s.session_key,
        session_id: s.session_id,
        native_generation: s.native_generation,
        entry_id: "entry".into(),
        sequence: None,
        effective_parent_id: None,
        message_position: None,
        idempotency_key: None,
    };
    AdmissionTarget {
        advancement_id: id.into(),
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
fn fixture() -> (TempDir, MemoryStore) {
    let dir = tempfile::tempdir().unwrap();
    let store = MemoryStore::open(&dir.path().join("memory.sqlite"), scope()).unwrap();
    (dir, store)
}
fn db(dir: &TempDir) -> Connection {
    Connection::open(dir.path().join("memory.sqlite")).unwrap()
}
fn bytes(dir: &TempDir) -> Vec<u8> {
    std::fs::read(dir.path().join("memory.sqlite")).unwrap()
}
fn ids(page: &RecordPage) -> Vec<&str> {
    page.records.iter().map(|r| r.record.id.as_str()).collect()
}
fn coordinates(page: &RecordPage) -> Vec<(u64, usize)> {
    page.records
        .iter()
        .map(|r| (r.created_revision, r.append_ordinal))
        .collect()
}
fn too_large() -> StoreError {
    StoreError::Validation(ValidationError::RequestTooLarge)
}

#[test]
fn creation_order_survives_reopen_not_id_time_order_or_admission_revision_gaps() {
    let (dir, mut store) = fixture();
    let mut first = observation("z-first");
    first.metadata.event_time = EvidenceTime::UnixMillis(i64::MAX);
    let mut second = observation("a-second");
    second.metadata.event_time = EvidenceTime::UnixMillis(i64::MIN);
    store.append(0, &[first.clone(), second.clone()]).unwrap();
    store.record_admission(1, &target("interleaved")).unwrap();
    let reflection = MemoryRecord {
        derivation: Derivation::Reflection {
            observation_ids: vec!["z-first".into()],
        },
        ..observation("m-reflection")
    };
    store.append(2, std::slice::from_ref(&reflection)).unwrap();
    drop(store);
    let mut store = MemoryStore::open(&dir.path().join("memory.sqlite"), scope()).unwrap();
    let before = bytes(&dir);
    let page = store.list_records(None, 64).unwrap();
    assert_eq!(page.upper_revision, 3);
    assert_eq!(coordinates(&page), [(1, 0), (1, 1), (3, 0)]);
    assert_eq!(
        page.records.iter().map(|r| &r.record).collect::<Vec<_>>(),
        [&first, &second, &reflection]
    );
    assert!(!page.has_more);
    assert!(page.next_cursor.is_none());
    assert_eq!(store.get("z-first").unwrap(), Some(first));
    assert_eq!(
        store.provenance("m-reflection").unwrap(),
        Some(reflection.derivation)
    );
    assert_eq!(store.revision().unwrap(), 3);
    assert_eq!(bytes(&dir), before);
}

#[test]
fn split_batches_use_last_returned_anchor_and_fixed_cut_despite_later_writes() {
    let (dir, mut store) = fixture();
    store
        .append(0, &[observation("z"), observation("a"), observation("m")])
        .unwrap();
    let first = store.list_records(None, 1).unwrap();
    assert_eq!(ids(&first), ["z"]);
    assert!(first.has_more);
    let cursor = first.next_cursor.unwrap().clone();
    let mut writer = MemoryStore::open(&dir.path().join("memory.sqlite"), scope()).unwrap();
    writer
        .record_admission(1, &target("later-admission"))
        .unwrap();
    writer.append(2, &[observation("later")]).unwrap();
    let before = bytes(&dir);
    let second = store.list_records(Some(&cursor), 1).unwrap();
    assert_eq!(ids(&second), ["a"]);
    assert_eq!(coordinates(&second), [(1, 1)]); // Nonzero first ordinal is valid.
    assert_eq!(second.upper_revision, 1);
    assert!(second.has_more);
    let last = store.list_records(second.next_cursor.as_ref(), 64).unwrap();
    assert_eq!(ids(&last), ["m"]);
    assert_eq!(last.upper_revision, 1);
    assert!(!last.has_more);
    assert!(last.next_cursor.is_none());
    let reused = store.list_records(Some(&cursor), 2).unwrap();
    assert_eq!(ids(&reused), ["a", "m"]);
    assert!(!reused.has_more); // Exactly limit remaining does not invent a cursor.
    let fresh = store.list_records(None, 64).unwrap();
    assert_eq!(fresh.upper_revision, 3);
    assert_eq!(coordinates(&fresh), [(1, 0), (1, 1), (1, 2), (3, 0)]);
    assert_eq!(store.revision().unwrap(), 3);
    assert_eq!(bytes(&dir), before);
}

#[test]
fn empty_and_admission_only_scopes_are_finite_nonmutating_pages() {
    let (dir, mut store) = fixture();
    for revision in 0..=1 {
        let before = bytes(&dir);
        let page = store.list_records(None, 1).unwrap();
        assert_eq!(page.upper_revision, revision);
        assert!(page.records.is_empty());
        assert!(!page.has_more);
        assert!(page.next_cursor.is_none());
        assert_eq!(bytes(&dir), before);
        if revision == 0 {
            store
                .record_admission(0, &target("only-admission"))
                .unwrap();
        }
    }
}

#[test]
fn cursor_belongs_to_exact_open_handle_not_file_scope_or_reopened_identity() {
    let (dir, mut store) = fixture();
    store
        .append(0, &[observation("first"), observation("second")])
        .unwrap();
    let page = store.list_records(None, 1).unwrap();
    let cursor = page.next_cursor.unwrap();
    let mut same = MemoryStore::open(&dir.path().join("memory.sqlite"), scope()).unwrap();
    let mut other_scope = scope();
    other_scope.host_namespace.push_str("-other");
    let mut other_scope =
        MemoryStore::open(&dir.path().join("memory.sqlite"), other_scope).unwrap();
    let (_other_dir, mut other_file) = fixture();
    for other in [&mut same, &mut other_scope, &mut other_file] {
        assert_eq!(
            other.list_records(Some(&cursor), 1).unwrap_err(),
            StoreError::InvalidCursor
        );
    }
    // Move the owning store without changing its allocation identity.
    let mut moved = store;
    assert_eq!(
        ids(&moved.list_records(Some(&cursor), 1).unwrap()),
        ["second"]
    );
    drop(moved);
    let mut reopened = MemoryStore::open(&dir.path().join("memory.sqlite"), scope()).unwrap();
    assert_eq!(
        reopened.list_records(Some(&cursor), 1).unwrap_err(),
        StoreError::InvalidCursor
    );
    assert_eq!(
        ids(&reopened.list_records(None, 64).unwrap()),
        ["first", "second"]
    );
}

#[test]
fn foreign_cursor_is_refused_before_any_database_read() {
    let (_dir, mut store) = fixture();
    store
        .append(0, &[observation("first"), observation("second")])
        .unwrap();
    let cursor = store.list_records(None, 1).unwrap().next_cursor.unwrap();
    let (other_dir, mut other) = fixture();
    db(&other_dir).execute_batch("DROP TABLE scopes").unwrap();
    assert_eq!(
        other.list_records(Some(&cursor), 1).unwrap_err(),
        StoreError::InvalidCursor
    );
    assert!(matches!(
        other.list_records(None, 1),
        Err(StoreError::Storage { .. })
    ));
}

#[test]
fn changed_or_missing_anchor_and_regressed_cut_refuse_without_restart() {
    for mutation in [
        "DELETE FROM records WHERE id='first'",
        "UPDATE records SET id='changed' WHERE id='first'",
        "UPDATE records SET append_ordinal=10 WHERE id='first'",
        "UPDATE records SET created_revision=2 WHERE id='first'",
        "UPDATE scopes SET revision=0",
    ] {
        let (dir, mut store) = fixture();
        store
            .append(0, &[observation("first"), observation("second")])
            .unwrap();
        let cursor = store.list_records(None, 1).unwrap().next_cursor.unwrap();
        // Deliberate external corruption of this temporary fixture only.
        db(&dir)
            .execute_batch(&format!("PRAGMA foreign_keys=OFF; {mutation}"))
            .unwrap();
        let before = bytes(&dir);
        assert_eq!(
            store.list_records(Some(&cursor), 1).unwrap_err(),
            StoreError::InvalidCursor,
            "{mutation}"
        );
        assert_eq!(bytes(&dir), before);
    }
}

#[test]
fn indexed_boundary_checks_refuse_invalid_coordinates_and_scope_revision() {
    for mutation in [
        "UPDATE records SET created_revision=0 WHERE id='last'",
        "UPDATE records SET created_revision=-1 WHERE id='last'",
        "UPDATE records SET created_revision=1.5 WHERE id='last'",
        "UPDATE records SET created_revision='bad' WHERE id='last'",
        "UPDATE records SET created_revision=x'31' WHERE id='last'",
        "UPDATE records SET created_revision=4 WHERE id='last'",
        "UPDATE records SET append_ordinal=-1 WHERE id='last'",
        "UPDATE records SET append_ordinal=64 WHERE id='last'",
        "UPDATE records SET append_ordinal=0.5 WHERE id='last'",
        "UPDATE records SET append_ordinal='bad' WHERE id='last'",
        "UPDATE scopes SET revision=-1",
        "UPDATE scopes SET revision=1.5",
        "UPDATE scopes SET revision='bad'",
    ] {
        let (dir, mut store) = fixture();
        store
            .append(0, &[observation("first"), observation("second")])
            .unwrap();
        let cursor = store.list_records(None, 1).unwrap().next_cursor.unwrap();
        store.record_admission(1, &target("gap")).unwrap();
        store.append(2, &[observation("last")]).unwrap();
        db(&dir)
            .execute_batch(&format!("PRAGMA ignore_check_constraints=ON; {mutation}"))
            .unwrap();
        let before = bytes(&dir);
        assert_eq!(
            store.list_records(None, 1).unwrap_err(),
            StoreError::InvalidStoredData,
            "{mutation}"
        );
        assert_eq!(
            store.list_records(Some(&cursor), 1).unwrap_err(),
            StoreError::InvalidStoredData,
            "{mutation}"
        );
        assert_eq!(bytes(&dir), before);
    }
}

#[test]
fn selected_and_extra_rows_are_byte_guarded_and_structurally_validated_or_whole_page_fails() {
    for selected in [true, false] {
        let bad_id = if selected { "first" } else { "second" };
        let mutations = [
            "payload='{}'".to_owned(),
            "payload=x'7b7d'".into(),
            "payload=CAST(x'80' AS TEXT)".into(),
            format!("payload=printf('%0{}d',1)", MAX_APPEND_ENCODED_BYTES + 1),
            "id=' '".into(),
            "id=x'626164'".into(),
            "id=CAST(x'80' AS TEXT)".into(),
            format!("id=printf('%0{}d',1)", MAX_ID_BYTES + 1),
            "kind=1".into(),
            "kind=2".into(),
            "kind=0.5".into(),
            "kind='bad'".into(),
            "kind=zeroblob(524289)".into(),
            "payload=json_set(payload,'$.id','different')".into(),
            "payload=json_set(payload,'$.text',' ')".into(),
            "payload=json_set(payload,'$.derivation.Observation.sources[0].content_digest','')"
                .into(),
        ];
        for mutation in mutations {
            let (dir, mut store) = fixture();
            store
                .append(0, &[observation("first"), observation("second")])
                .unwrap();
            db(&dir).execute_batch(&format!("PRAGMA foreign_keys=OFF; PRAGMA ignore_check_constraints=ON; UPDATE records SET {mutation} WHERE id='{bad_id}'")).unwrap();
            let before = bytes(&dir);
            let error = store.list_records(None, 1).unwrap_err();
            assert_eq!(
                error,
                StoreError::InvalidStoredData,
                "{selected}: {mutation}"
            );
            assert!(!error.to_string().contains("protected"));
            assert_eq!(store.revision().unwrap(), 1);
            assert_eq!(bytes(&dir), before);
        }
    }
}

#[test]
fn only_limit_plus_one_rows_are_loaded_and_extra_probe_is_not_returned_or_skipped() {
    let (dir, mut store) = fixture();
    store
        .append(
            0,
            &[
                observation("first"),
                observation("second"),
                observation("third"),
            ],
        )
        .unwrap();
    db(&dir)
        .execute("UPDATE records SET payload='{}' WHERE id='third'", [])
        .unwrap();
    let before = bytes(&dir);
    let first = store.list_records(None, 1).unwrap();
    assert_eq!(ids(&first), ["first"]);
    assert!(first.has_more);
    assert_eq!(
        store
            .list_records(first.next_cursor.as_ref(), 1)
            .unwrap_err(),
        StoreError::InvalidStoredData
    );
    assert_eq!(bytes(&dir), before);
}

#[test]
fn page_count_ceiling_and_exact_lookahead_are_bounded() {
    let (_dir, mut store) = fixture();
    for limit in [0, 65, usize::MAX] {
        assert_eq!(
            store.list_records(None, limit).unwrap_err(),
            StoreError::Validation(ValidationError::InvalidPageLimit)
        );
    }
    let records: Vec<_> = (0..64).map(|i| observation(&format!("r{i:02}"))).collect();
    store.append(0, &records).unwrap();
    store.append(1, &[observation("r64")]).unwrap();
    let page = store.list_records(None, 64).unwrap();
    assert_eq!(page.records.len(), 64);
    assert!(page.has_more);
    assert_eq!(coordinates(&page)[63], (1, 63));
    let last = store.list_records(page.next_cursor.as_ref(), 64).unwrap();
    assert_eq!(ids(&last), ["r64"]);
    assert!(!last.has_more);
    assert!(last.next_cursor.is_none());
}

#[test]
fn aggregate_budget_charges_lookahead_and_refuses_instead_of_truncating() {
    let (dir, mut store) = fixture();
    for revision in 0..5 {
        let mut record = observation(&format!("r{revision}"));
        record.metadata.explanation = Some("x".repeat(450_000));
        store.append(revision, &[record]).unwrap();
    }
    let before = bytes(&dir);
    let three = store.list_records(None, 3).unwrap();
    assert_eq!(three.records.len(), 3);
    assert!(three.has_more); // Four rows' work is below 2 MiB.
    assert_eq!(store.list_records(None, 4).unwrap_err(), too_large()); // Fifth is the probe.
    assert_eq!(store.list_records(None, 5).unwrap_err(), too_large());
    assert_eq!(store.list_records(None, 1).unwrap().records.len(), 1);
    assert_eq!(store.revision().unwrap(), 5);
    assert_eq!(bytes(&dir), before);
}

#[test]
fn metadata_and_vector_work_are_charged_beyond_payload_bytes() {
    let (dir, mut store) = fixture();
    // Four complete rows fit just below 2 MiB of payloads. Vector and record
    // bookkeeping, which must also be charged, take the operation over the cap.
    for revision in 0..4 {
        let mut record = observation(&format!("r{revision}"));
        let base = serde_json::to_string(&record).unwrap().len();
        record.metadata.explanation = Some(String::new());
        let with_empty = serde_json::to_string(&record).unwrap().len();
        assert!(with_empty < base);
        record.metadata.explanation = Some("x".repeat(MAX_APPEND_ENCODED_BYTES - 64 - with_empty));
        assert_eq!(
            serde_json::to_string(&record).unwrap().len(),
            MAX_APPEND_ENCODED_BYTES - 64
        );
        store.append(revision, &[record]).unwrap();
    }
    let before = bytes(&dir);
    assert_eq!(store.list_records(None, 3).unwrap_err(), too_large());
    assert_eq!(store.list_records(None, 2).unwrap().records.len(), 2);
    assert_eq!(bytes(&dir), before);
}

#[test]
fn append_coordinates_rollback_with_stale_late_source_failure_and_revision_failure() {
    let (dir, mut store) = fixture();
    store.append(0, &[observation("existing")]).unwrap();
    assert!(matches!(
        store.append(0, &[observation("stale")]),
        Err(StoreError::StaleRevision { .. })
    ));
    let mut late = observation("late");
    if let Derivation::Observation { sources } = &mut late.derivation {
        sources[0].content_digest = "changed".into();
    }
    assert_eq!(
        store.append(1, &[observation("new"), late]),
        Err(StoreError::Validation(ValidationError::SourceConflict))
    );
    db(&dir).execute_batch("CREATE TRIGGER refuse_revision BEFORE UPDATE ON scopes BEGIN SELECT RAISE(ABORT,'protected failure'); END").unwrap();
    assert!(matches!(
        store.append(1, &[observation("triggered")]),
        Err(StoreError::Storage { .. })
    ));
    db(&dir)
        .execute_batch("DROP TRIGGER refuse_revision")
        .unwrap();
    assert_eq!(store.append(1, &[]), Ok(1));
    assert_eq!(store.append(1, &[observation("after")]), Ok(2));
    let page = store.list_records(None, 64).unwrap();
    assert_eq!(ids(&page), ["existing", "after"]);
    assert_eq!(coordinates(&page), [(1, 0), (2, 0)]);
    let db = db(&dir);
    assert_eq!(
        db.query_row("SELECT count(*) FROM edges", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert!(db
        .execute(
            "UPDATE records SET created_revision=1,append_ordinal=0 WHERE id='after'",
            []
        )
        .is_err());
    for mutation in [
        "append_ordinal=-1",
        "append_ordinal=64",
        "append_ordinal=0.5",
        "created_revision=0",
        "created_revision=1.5",
    ] {
        assert!(db
            .execute(
                &format!("UPDATE records SET {mutation} WHERE id='after'"),
                []
            )
            .is_err());
    }
}

#[test]
fn schema_three_without_coordinates_is_refused_byte_for_byte_before_mutation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("memory.sqlite");
    let db = Connection::open(&path).unwrap();
    db.execute_batch("PRAGMA application_id=1330467668; PRAGMA user_version=3;
        CREATE TABLE scopes(identity TEXT PRIMARY KEY NOT NULL,revision INTEGER NOT NULL) WITHOUT ROWID;
        CREATE TABLE records(scope TEXT NOT NULL,id TEXT NOT NULL,kind INTEGER NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(scope,id)) WITHOUT ROWID;").unwrap();
    db.execute(
        "INSERT INTO scopes VALUES (?1,1)",
        [serde_json::to_string(&scope()).unwrap()],
    )
    .unwrap();
    db.execute(
        "INSERT INTO records VALUES (?1,'preserved',0,?2)",
        params![
            serde_json::to_string(&scope()).unwrap(),
            serde_json::to_string(&observation("preserved")).unwrap()
        ],
    )
    .unwrap();
    drop(db);
    let before = bytes(&dir);
    assert_eq!(SCHEMA_VERSION, 23);
    assert!(matches!(
        MemoryStore::open(&path, scope()),
        Err(StoreError::UnsupportedSchema { version: 3 })
    ));
    assert_eq!(bytes(&dir), before);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[test]
fn new_protected_debug_never_contains_ids_payload_or_cursor_anchor() {
    let (_dir, mut store) = fixture();
    store
        .append(
            0,
            &[
                observation("protected-id-one"),
                observation("protected-id-two"),
            ],
        )
        .unwrap();
    let page = store.list_records(None, 1).unwrap();
    for debug in [
        format!("{page:?}"),
        format!("{:?}", page.records[0]),
        format!("{:?}", page.next_cursor.as_ref().unwrap()),
    ] {
        for secret in ["protected-id", "protected memory", "source", "digest"] {
            assert!(!debug.contains(secret));
        }
    }
}
