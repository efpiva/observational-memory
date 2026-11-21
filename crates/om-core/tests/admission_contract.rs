use om_core::{admission::*, records::*, store::*};
use rusqlite::{params, Connection};
use tempfile::TempDir;

fn scope() -> ScopeIdentity {
    ScopeIdentity {
        host_namespace: "test-host".into(),
        persistence_domain: "local".into(),
        agent_id: "agent".into(),
        native_store_id: "native-store".into(),
        session_key: "session-key".into(),
        session_id: "session-id".into(),
        lineage_id: "lineage".into(),
        native_generation: Some("generation".into()),
        plugin_scope_epoch: "epoch".into(),
    }
}
fn target_for(identity: &ScopeIdentity, id: &str) -> AdmissionTarget {
    let admission = AdmissionAnchor {
        agent_id: identity.agent_id.clone(),
        native_store_id: identity.native_store_id.clone(),
        session_key: identity.session_key.clone(),
        session_id: identity.session_id.clone(),
        native_generation: identity.native_generation.clone(),
        entry_id: "user-entry".into(),
        sequence: Some(12),
        effective_parent_id: Some("prior-entry".into()),
        message_position: Some(2),
        idempotency_key: Some("user-idempotency".into()),
    };
    AdmissionTarget {
        advancement_id: id.into(),
        owner: AdmissionOwner {
            engine_id: "engine".into(),
            plugin_id: Some("plugin".into()),
        },
        admission: UserAdmission {
            anchor: admission.clone(),
            // Deliberately different from advancement ID: equality is host-specific.
            logical_turn_id: "logical-turn".into(),
            role: AdmissionRole::User,
        },
        terminal: AdmissionAnchor {
            entry_id: "terminal-entry".into(),
            sequence: Some(u64::MAX),
            effective_parent_id: Some("intermediate-entry".into()),
            message_position: Some(u64::MAX),
            idempotency_key: Some("terminal-idempotency".into()),
            ..admission
        },
        // Synthetic claim only, not a native message hashing fixture.
        delivered_messages_digest: DeliveredMessageDigest {
            scheme: DeliveredMessageDigestScheme::DeliveredMessagesJsonV1Sha256,
            value: "0123456789abcdef".repeat(4),
        },
    }
}
fn target(id: &str) -> AdmissionTarget {
    target_for(&scope(), id)
}
fn observation(id: &str) -> MemoryRecord {
    MemoryRecord {
        id: id.into(),
        text: "ordinary record remains unchanged".into(),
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
                content_digest: "ordinary-source-digest".into(),
                parent_entry_id: None,
                sequence: None,
                timestamp: EvidenceTime::Unknown,
            }],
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
fn count(db: &Connection, table: &str) -> i64 {
    db.query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
        row.get(0)
    })
    .unwrap()
}
fn invalid(error: ValidationError) -> StoreError {
    StoreError::Validation(error)
}

#[test]
fn reopen_preserves_complete_descriptor_revision_and_ordinary_evidence() {
    let (dir, mut store) = fixture();
    let record = observation("ordinary");
    store.append(0, std::slice::from_ref(&record)).unwrap();
    assert_eq!(
        store.record_admission(1, &target("turn")),
        Ok(AdmissionOutcome::Recorded {
            recorded_revision: 2
        })
    );
    assert_eq!(store.get("turn").unwrap(), None);
    drop(store);
    let mut store = MemoryStore::open(&dir.path().join("memory.sqlite"), scope()).unwrap();
    assert_eq!(
        store.get_admission("turn").unwrap(),
        AdmissionLookup {
            revision: 2,
            target: Some(RecordedAdmissionTarget {
                target: target("turn"),
                recorded_revision: 2
            }),
        }
    );
    assert_eq!(store.get("ordinary").unwrap(), Some(record.clone()));
    assert_eq!(
        store.provenance("ordinary").unwrap(),
        Some(record.derivation)
    );
    let db = db(&dir);
    assert_eq!(
        [
            count(&db, "records"),
            count(&db, "sources"),
            count(&db, "edges"),
            count(&db, "admission_targets")
        ],
        [1, 1, 1, 1]
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| r
            .get::<_, i64>(
            0
        ))
        .unwrap(),
        0
    );
    // Debug output does not disclose protected owner/anchor/digest data.
    let debug = format!("{:?}", store.get_admission("turn").unwrap());
    for secret in [
        "engine",
        "plugin",
        "user-entry",
        "terminal-entry",
        "logical-turn",
        "0123456789abcdef",
    ] {
        assert!(!debug.contains(secret));
    }
}

#[test]
fn identical_duplicates_ignore_stale_revision_but_all_valid_metadata_changes_conflict() {
    let (dir, mut store) = fixture();
    let original = target("turn");
    store.record_admission(0, &original).unwrap();
    store.append(1, &[observation("ordinary")]).unwrap();
    let before = std::fs::read(dir.path().join("memory.sqlite")).unwrap();
    for expected in [0, 1, 2, 99] {
        assert_eq!(
            store.record_admission(expected, &original),
            Ok(AdmissionOutcome::Duplicate {
                recorded_revision: 1
            })
        );
    }
    let mut variants = Vec::new();
    for field in 0..15 {
        let mut changed = original.clone();
        match field {
            0 => changed.owner.engine_id.push('2'),
            1 => changed.owner.plugin_id = None,
            2 => changed.owner.plugin_id = Some("other".into()),
            3 => changed.admission.logical_turn_id.push('2'),
            4 => changed.admission.anchor.entry_id.push('2'),
            5 => changed.admission.anchor.sequence = None,
            6 => changed.admission.anchor.effective_parent_id = None,
            7 => changed.admission.anchor.message_position = None,
            8 => changed.admission.anchor.idempotency_key = None,
            9 => changed.terminal.entry_id.push('2'),
            10 => changed.terminal.sequence = None,
            11 => changed.terminal.effective_parent_id = None,
            12 => changed.terminal.message_position = None,
            13 => changed.terminal.idempotency_key = None,
            14 => changed.delivered_messages_digest.value = "a".repeat(64),
            _ => unreachable!(),
        }
        variants.push(changed);
    }
    for changed in variants {
        assert_eq!(
            store.record_admission(0, &changed),
            Err(invalid(ValidationError::AdmissionConflict))
        );
    }
    assert_eq!(store.revision().unwrap(), 2);
    assert_eq!(
        store.get_admission("turn").unwrap().target.unwrap().target,
        original
    );
    assert_eq!(
        std::fs::read(dir.path().join("memory.sqlite")).unwrap(),
        before
    );
}

#[test]
fn invalid_identifiers_foreign_anchors_order_and_digest_refuse_without_mutation() {
    let (dir, mut store) = fixture();
    let mut cases = Vec::new();
    for bad in [
        "".to_owned(),
        " \n\t ".into(),
        "é".repeat(MAX_ID_BYTES / 2 + 1),
    ] {
        for field in 0..9 {
            let mut item = target("turn");
            match field {
                0 => item.advancement_id = bad.clone(),
                1 => item.owner.engine_id = bad.clone(),
                2 => item.owner.plugin_id = Some(bad.clone()),
                3 => item.admission.logical_turn_id = bad.clone(),
                4 => item.admission.anchor.entry_id = bad.clone(),
                5 => item.terminal.entry_id = bad.clone(),
                6 => item.terminal.native_generation = Some(bad.clone()),
                7 => item.terminal.effective_parent_id = Some(bad.clone()),
                8 => item.admission.anchor.idempotency_key = Some(bad.clone()),
                _ => unreachable!(),
            }
            cases.push(item);
        }
    }
    for terminal in [false, true] {
        for field in 0..5 {
            let mut item = target("turn");
            let anchor = if terminal {
                &mut item.terminal
            } else {
                &mut item.admission.anchor
            };
            match field {
                0 => anchor.agent_id.push('2'),
                1 => anchor.native_store_id.push('2'),
                2 => anchor.session_key.push('2'),
                3 => anchor.session_id.push('2'),
                4 => anchor.native_generation = None,
                _ => unreachable!(),
            }
            cases.push(item);
        }
    }
    let mut sequence = target("turn");
    sequence.terminal.sequence = Some(11);
    cases.push(sequence);
    let mut position = target("turn");
    position.terminal.message_position = Some(1);
    cases.push(position);
    for digest in [
        "A".repeat(64),
        "g".repeat(64),
        "a".repeat(63),
        "a".repeat(65),
        format!("{}é", "a".repeat(62)),
    ] {
        let mut item = target("turn");
        item.delivered_messages_digest.value = digest;
        cases.push(item);
    }
    for item in cases {
        assert_eq!(
            store.record_admission(0, &item),
            Err(invalid(ValidationError::InvalidAdmission))
        );
    }
    assert_eq!(store.revision().unwrap(), 0);
    assert_eq!(count(&db(&dir), "admission_targets"), 0);
    // Malformed duplicate input is still invalid, not a duplicate/conflict.
    store.record_admission(0, &target("turn")).unwrap();
    let mut invalid_duplicate = target("turn");
    invalid_duplicate.owner.engine_id.clear();
    assert_eq!(
        store.record_admission(0, &invalid_duplicate),
        Err(invalid(ValidationError::InvalidAdmission))
    );
    assert_eq!(store.revision().unwrap(), 1);
}

#[test]
fn wire_is_strict_typed_and_encoded_descriptor_bound_is_enforced() {
    let value = serde_json::to_value(target("turn")).unwrap();
    for path in [
        "",
        "/owner",
        "/admission",
        "/admission/anchor",
        "/terminal",
        "/delivered_messages_digest",
    ] {
        let mut changed = value.clone();
        changed
            .pointer_mut(path)
            .unwrap()
            .as_object_mut()
            .unwrap()
            .insert("unknown".into(), true.into());
        assert!(serde_json::from_value::<AdmissionTarget>(changed).is_err());
    }
    for (path, bad) in [
        ("/admission/role", "assistant"),
        ("/delivered_messages_digest/scheme", "sha256"),
    ] {
        let mut changed = value.clone();
        *changed.pointer_mut(path).unwrap() = bad.into();
        assert!(serde_json::from_value::<AdmissionTarget>(changed).is_err());
    }
    let encoded = serde_json::to_string(&target("turn")).unwrap();
    assert!(encoded.contains("\"scheme\":\"delivered-messages-json-v1-sha256\""));
    assert!(encoded.contains("\"role\":\"user\""));
    let (_dir, mut store) = fixture();
    let mut large = target("turn");
    // Each decoded ID fits, but JSON escaping makes the descriptor exceed 32 KiB.
    let escaped = format!("x{}", "\u{1}".repeat(MAX_ID_BYTES - 1));
    large.owner.engine_id = escaped.clone();
    large.owner.plugin_id = Some(escaped.clone());
    large.admission.logical_turn_id = escaped.clone();
    large.admission.anchor.entry_id = escaped.clone();
    large.admission.anchor.effective_parent_id = Some(escaped.clone());
    large.terminal.entry_id = escaped;
    assert!(serde_json::to_vec(&large).unwrap().len() > MAX_ADMISSION_ENCODED_BYTES);
    assert_eq!(
        store.record_admission(0, &large),
        Err(invalid(ValidationError::RequestTooLarge))
    );
    assert_eq!(store.revision().unwrap(), 0);
}

#[test]
fn unknown_optional_metadata_is_not_synthesized_and_equal_boundaries_are_valid() {
    let dir = tempfile::tempdir().unwrap();
    let mut identity = scope();
    identity.native_generation = None;
    let mut store = MemoryStore::open(&dir.path().join("memory.sqlite"), identity.clone()).unwrap();
    let mut item = target_for(&identity, "turn");
    item.owner.plugin_id = None;
    item.admission.anchor.sequence = None;
    item.admission.anchor.message_position = None;
    item.admission.anchor.effective_parent_id = None;
    item.admission.anchor.idempotency_key = None;
    item.terminal = item.admission.anchor.clone();
    store.record_admission(0, &item).unwrap();
    assert_eq!(
        store.get_admission("turn").unwrap().target.unwrap().target,
        item
    );
    let mut equal = target_for(&identity, "equal");
    equal.terminal = equal.admission.anchor.clone();
    assert!(store.record_admission(1, &equal).is_ok());
    // Upper-bound UTF-8 bytes and whitespace-preserving opaque IDs are valid.
    let mut bounded = target_for(&identity, &"é".repeat(MAX_ID_BYTES / 2));
    bounded.owner.engine_id = " engine ".into();
    assert!(store.record_admission(2, &bounded).is_ok());
}

#[test]
fn stale_new_writes_and_revision_overflow_refuse_without_effect() {
    let (dir, mut first) = fixture();
    let mut second = MemoryStore::open(&dir.path().join("memory.sqlite"), scope()).unwrap();
    first.record_admission(0, &target("first")).unwrap();
    assert_eq!(
        second.record_admission(0, &target("new")),
        Err(StoreError::StaleRevision {
            expected: 0,
            actual: 1
        })
    );
    assert_eq!(second.get_admission("new").unwrap().target, None);
    assert_eq!(
        second.record_admission(0, &target("first")),
        Ok(AdmissionOutcome::Duplicate {
            recorded_revision: 1
        })
    );
    db(&dir)
        .execute("UPDATE scopes SET revision=?1", [i64::MAX])
        .unwrap();
    assert_eq!(
        first.record_admission(i64::MAX as u64, &target("overflow")),
        Err(StoreError::RevisionExhausted)
    );
    assert_eq!(first.get_admission("overflow").unwrap().target, None);
    assert_eq!(count(&db(&dir), "admission_targets"), 1);
}

#[test]
fn revision_update_failure_rolls_back_insert_with_only_a_sqlite_trigger() {
    let (dir, mut store) = fixture();
    let db = db(&dir);
    db.execute_batch("CREATE TRIGGER refuse_revision BEFORE UPDATE OF revision ON scopes BEGIN SELECT RAISE(ABORT, 'protected raw trigger detail'); END;").unwrap();
    let error = store.record_admission(0, &target("turn")).unwrap_err();
    assert!(matches!(error, StoreError::Storage { .. }));
    assert!(!error.to_string().contains("protected raw"));
    assert_eq!(count(&db, "admission_targets"), 0);
    assert_eq!(store.revision().unwrap(), 0);
    assert_eq!(store.get_admission("turn").unwrap().target, None);
    db.execute_batch("DROP TRIGGER refuse_revision; CREATE TRIGGER ignore_revision BEFORE UPDATE OF revision ON scopes BEGIN SELECT RAISE(IGNORE); END;").unwrap();
    assert_eq!(
        store.record_admission(0, &target("turn")),
        Err(StoreError::InvalidStoredData)
    );
    assert_eq!(count(&db, "admission_targets"), 0);
    assert_eq!(store.revision().unwrap(), 0);
}

#[test]
fn all_nine_scope_dimensions_isolate_reused_advancement_ids() {
    let (dir, mut original) = fixture();
    original.record_admission(0, &target("same")).unwrap();
    for field in 0..9 {
        let mut identity = scope();
        match field {
            0 => identity.host_namespace.push('2'),
            1 => identity.persistence_domain.push('2'),
            2 => identity.agent_id.push('2'),
            3 => identity.native_store_id.push('2'),
            4 => identity.session_key.push('2'),
            5 => identity.session_id.push('2'),
            6 => identity.lineage_id.push('2'),
            7 => identity.native_generation = None,
            8 => identity.plugin_scope_epoch.push('2'),
            _ => unreachable!(),
        }
        let mut other =
            MemoryStore::open(&dir.path().join("memory.sqlite"), identity.clone()).unwrap();
        assert_eq!(
            other.get_admission("same").unwrap(),
            AdmissionLookup {
                revision: 0,
                target: None
            }
        );
        assert!(other.list_admissions(0, 1).unwrap().targets.is_empty());
        let mut item = target_for(&identity, "same");
        item.owner.engine_id = "other-owner".into();
        assert_eq!(
            other.record_admission(0, &item),
            Ok(AdmissionOutcome::Recorded {
                recorded_revision: 1
            })
        );
        assert_eq!(
            other.get_admission("same").unwrap().target.unwrap().target,
            item
        );
        assert_eq!(
            original
                .get_admission("same")
                .unwrap()
                .target
                .unwrap()
                .target,
            target("same")
        );
    }
    assert_eq!(count(&db(&dir), "admission_targets"), 10);
}

#[test]
fn finite_revision_pages_preserve_gaps_validate_limits_and_do_not_mutate() {
    let (dir, mut store) = fixture();
    assert_eq!(
        store.get_admission("missing").unwrap(),
        AdmissionLookup {
            revision: 0,
            target: None
        }
    );
    assert_eq!(
        store.list_admissions(0, 1).unwrap(),
        AdmissionPage {
            revision: 0,
            targets: vec![],
            has_more: false
        }
    );
    store.append(0, &[observation("one")]).unwrap();
    store.record_admission(1, &target("not-lexical-z")).unwrap();
    store.append(2, &[observation("two")]).unwrap();
    store.record_admission(3, &target("not-lexical-a")).unwrap();
    store.record_admission(4, &target("third")).unwrap();
    let before = std::fs::read(dir.path().join("memory.sqlite")).unwrap();
    let page = store.list_admissions(0, 2).unwrap();
    assert_eq!(page.revision, 5);
    assert_eq!(
        page.targets
            .iter()
            .map(|t| (t.target.advancement_id.as_str(), t.recorded_revision))
            .collect::<Vec<_>>(),
        [("not-lexical-z", 2), ("not-lexical-a", 4)]
    );
    assert!(page.has_more);
    let last = store
        .list_admissions(page.targets.last().unwrap().recorded_revision, 2)
        .unwrap();
    assert_eq!(
        last.targets,
        [RecordedAdmissionTarget {
            target: target("third"),
            recorded_revision: 5
        }]
    );
    assert!(!last.has_more);
    assert!(store.list_admissions(5, 1).unwrap().targets.is_empty());
    assert!(store
        .list_admissions(i64::MAX as u64, 1)
        .unwrap()
        .targets
        .is_empty());
    for limit in [0, MAX_ADMISSION_PAGE_ITEMS + 1, usize::MAX] {
        assert_eq!(
            store.list_admissions(0, limit),
            Err(invalid(ValidationError::InvalidPageLimit))
        );
    }
    assert_eq!(
        store.list_admissions(u64::MAX, 1),
        Err(invalid(ValidationError::InvalidRevision))
    );
    assert_eq!(
        store.record_admission(u64::MAX, &target("bad-revision")),
        Err(invalid(ValidationError::InvalidRevision))
    );
    for id in ["".to_owned(), " ".into(), "x".repeat(MAX_ID_BYTES + 1)] {
        assert_eq!(
            store.get_admission(&id),
            Err(invalid(ValidationError::InvalidId))
        );
    }
    assert_eq!(
        std::fs::read(dir.path().join("memory.sqlite")).unwrap(),
        before
    );
    // Exercise the fixed maximum and one extra row, not just small pages.
    for revision in 5..=MAX_ADMISSION_PAGE_ITEMS as u64 + 5 {
        store
            .record_admission(revision, &target(&format!("target-{revision}")))
            .unwrap();
    }
    let page = store.list_admissions(5, MAX_ADMISSION_PAGE_ITEMS).unwrap();
    assert_eq!(page.targets.len(), MAX_ADMISSION_PAGE_ITEMS);
    assert!(page.has_more);
    let page = store
        .list_admissions(
            page.targets.last().unwrap().recorded_revision,
            MAX_ADMISSION_PAGE_ITEMS,
        )
        .unwrap();
    assert_eq!(page.targets.len(), 1);
    assert!(!page.has_more);
}

#[test]
fn corrupt_or_oversized_rows_refuse_lookup_duplicate_and_whole_page_including_probe() {
    for corruption in 0..12 {
        let (dir, mut store) = fixture();
        store.record_admission(0, &target("first")).unwrap();
        store.record_admission(1, &target("corrupt")).unwrap();
        let db = db(&dir);
        db.pragma_update(None, "ignore_check_constraints", true)
            .unwrap();
        let mut item = serde_json::to_value(target("corrupt")).unwrap();
        match corruption {
            0 => {
                db.execute("UPDATE admission_targets SET payload='not json' WHERE advancement_id='corrupt'", []).unwrap();
            }
            1 => {
                db.execute(
                    "UPDATE admission_targets SET payload=?1 WHERE advancement_id='corrupt'",
                    ["x".repeat(MAX_ADMISSION_ENCODED_BYTES + 1)],
                )
                .unwrap();
            }
            2 => {
                db.execute("UPDATE admission_targets SET payload=CAST(payload AS BLOB) WHERE advancement_id='corrupt'", []).unwrap();
            }
            3..=7 => {
                match corruption {
                    3 => item["advancement_id"] = "wrong-row-identity".into(),
                    4 => item["terminal"]["session_id"] = "wrong-scope".into(),
                    5 => item["owner"]["unknown"] = true.into(),
                    6 => item["delivered_messages_digest"]["scheme"] = "unsupported".into(),
                    7 => item["terminal"]["sequence"] = 0.into(),
                    _ => unreachable!(),
                }
                db.execute(
                    "UPDATE admission_targets SET payload=?1 WHERE advancement_id='corrupt'",
                    [serde_json::to_string(&item).unwrap()],
                )
                .unwrap();
            }
            8 => {
                db.execute("UPDATE admission_targets SET recorded_revision=3 WHERE advancement_id='corrupt'", []).unwrap();
            }
            9 => {
                db.execute("UPDATE admission_targets SET recorded_revision=1.5 WHERE advancement_id='corrupt'", []).unwrap();
            }
            10 => {
                db.execute(
                    "UPDATE admission_targets SET advancement_id=?1 WHERE advancement_id='corrupt'",
                    ["x".repeat(MAX_ID_BYTES + 1)],
                )
                .unwrap();
            }
            11 => {
                db.execute("UPDATE admission_targets SET recorded_revision=0 WHERE advancement_id='corrupt'", []).unwrap();
            }
            _ => unreachable!(),
        }
        let before = std::fs::read(dir.path().join("memory.sqlite")).unwrap();
        if corruption != 10 {
            assert_eq!(
                store.get_admission("corrupt"),
                Err(StoreError::InvalidStoredData),
                "case {corruption}"
            );
            assert_eq!(
                store.record_admission(0, &target("corrupt")),
                Err(StoreError::InvalidStoredData),
                "case {corruption}"
            );
        }
        assert_eq!(
            store.list_admissions(0, 1),
            Err(StoreError::InvalidStoredData),
            "probe case {corruption}"
        );
        assert_eq!(
            store.list_admissions(0, 64),
            Err(StoreError::InvalidStoredData),
            "selected case {corruption}"
        );
        assert_eq!(
            std::fs::read(dir.path().join("memory.sqlite")).unwrap(),
            before
        );
        assert_eq!(store.revision().unwrap(), 2);
        assert_eq!(count(&db, "admission_targets"), 2);
    }
}

#[test]
fn invalid_stored_scope_revision_fails_before_reads_or_writes() {
    for value in ["-1", "1.5", "'protected-revision'"] {
        let (dir, mut store) = fixture();
        store.record_admission(0, &target("turn")).unwrap();
        let db = db(&dir);
        db.pragma_update(None, "ignore_check_constraints", true)
            .unwrap();
        db.execute(&format!("UPDATE scopes SET revision={value}"), [])
            .unwrap();
        let before = std::fs::read(dir.path().join("memory.sqlite")).unwrap();
        assert_eq!(
            store.get_admission("turn"),
            Err(StoreError::InvalidStoredData)
        );
        assert_eq!(
            store.list_admissions(0, 1),
            Err(StoreError::InvalidStoredData)
        );
        assert_eq!(
            store.record_admission(0, &target("turn")),
            Err(StoreError::InvalidStoredData)
        );
        assert_eq!(
            store.record_admission(0, &target("new")),
            Err(StoreError::InvalidStoredData)
        );
        assert_eq!(
            std::fs::read(dir.path().join("memory.sqlite")).unwrap(),
            before
        );
    }
}

#[test]
fn schema_one_and_two_refusal_preserves_database_bytes_and_metadata() {
    for version in [1, 2] {
        let (dir, mut store) = fixture();
        store.append(0, &[observation("preserved")]).unwrap();
        drop(store);
        let db = db(&dir);
        // Synthetic old-schema fixture only, no live database or data migration.
        db.execute_batch("DROP TABLE admission_targets").unwrap();
        db.pragma_update(None, "user_version", version).unwrap();
        let identity_revision: (String, i64) = db
            .query_row("SELECT identity, revision FROM scopes", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        let application: i64 = db
            .pragma_query_value(None, "application_id", |r| r.get(0))
            .unwrap();
        drop(db);
        let before = std::fs::read(dir.path().join("memory.sqlite")).unwrap();
        assert!(
            matches!(MemoryStore::open(&dir.path().join("memory.sqlite"), scope()), Err(StoreError::UnsupportedSchema { version: actual }) if actual == version)
        );
        assert_eq!(
            std::fs::read(dir.path().join("memory.sqlite")).unwrap(),
            before
        );
        let db = Connection::open(dir.path().join("memory.sqlite")).unwrap();
        assert_eq!(
            db.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
                .unwrap(),
            version
        );
        assert_eq!(
            db.pragma_query_value(None, "application_id", |r| r.get::<_, i64>(0))
                .unwrap(),
            application
        );
        assert_eq!(
            db.query_row("SELECT identity, revision FROM scopes", [], |r| Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?
            )))
            .unwrap(),
            identity_revision
        );
        assert_eq!(count(&db, "records"), 1);
        assert_eq!(
            db.query_row(
                "SELECT count(*) FROM sqlite_schema WHERE name='admission_targets'",
                params![],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
    }
}
