use om_core::{records::*, store::*};
use rusqlite::Connection;
use std::path::Path;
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
        native_generation: None,
        plugin_scope_epoch: "epoch".into(),
    }
}
fn metadata() -> RecordMetadata {
    RecordMetadata {
        source_time: EvidenceTime::Unknown,
        event_time: EvidenceTime::UnixMillis(-123),
        importance: Importance::High,
        proposed_classification: Classification::Uncertain {
            catalog_id: Some("catalog".into()),
            label_ids: vec!["candidate".into()],
            basis: Some(ClassificationBasis::Inferred),
            explanation: "protected uncertainty".into(),
        },
        admitted_classification: Classification::Classified {
            catalog_id: "catalog".into(),
            label_ids: vec!["label-b".into(), "label-a".into()],
            basis: ClassificationBasis::Mixed,
            explanation: Some("protected admission explanation".into()),
        },
        policy_revision: Some("policy-v1".into()),
        explanation: Some("protected record explanation\nUnicode: café".into()),
    }
}
fn source() -> SourceReference {
    SourceReference {
        entry_id: "source".into(),
        content_digest: "sha256:example".into(),
        parent_entry_id: Some("prior-entry".into()),
        sequence: Some(u64::MAX),
        timestamp: EvidenceTime::UnixMillis(123456),
    }
}
fn observation(id: &str) -> MemoryRecord {
    MemoryRecord {
        id: id.into(),
        text: " memory text\nwith Unicode: café ".into(),
        metadata: metadata(),
        derivation: Derivation::Observation {
            sources: vec![source()],
        },
    }
}
fn derived(id: &str, derivation: Derivation) -> MemoryRecord {
    MemoryRecord {
        derivation,
        ..observation(id)
    }
}
fn fixture() -> (TempDir, MemoryStore) {
    let dir = tempfile::tempdir().unwrap();
    let store = MemoryStore::open(&dir.path().join("memory.sqlite"), scope()).unwrap();
    (dir, store)
}
fn row_counts(path: &Path) -> Vec<i64> {
    let connection = Connection::open(path).unwrap();
    ["scopes", "records", "sources", "edges"]
        .iter()
        .map(|table| {
            connection
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
                .unwrap()
        })
        .collect()
}
fn assert_unchanged(
    store: &mut MemoryStore,
    revision: u64,
    records: &[MemoryRecord],
    error: StoreError,
) {
    assert_eq!(store.append(revision, records), Err(error));
    assert_eq!(store.revision().unwrap(), revision);
    for record in records {
        assert_eq!(store.get(&record.id).unwrap(), None);
    }
}

#[test]
fn reopen_preserves_all_families_metadata_and_ordered_immediate_provenance() {
    let (dir, mut store) = fixture();
    let mut o1 = observation("o1");
    o1.metadata.importance = Importance::Critical;
    let mut o2 = observation("o2");
    o2.metadata.source_time = EvidenceTime::UnixMillis(i64::MAX);
    o2.metadata.event_time = EvidenceTime::Unknown;
    o2.metadata.importance = Importance::Low;
    o2.metadata.proposed_classification = Classification::NotConfigured;
    o2.metadata.admitted_classification = Classification::NotConfigured;
    o2.metadata.policy_revision = None;
    o2.metadata.explanation = None;
    o2.derivation = Derivation::Observation {
        sources: vec![SourceReference {
            entry_id: "unknown-source".into(),
            content_digest: "digest-2".into(),
            parent_entry_id: None,
            sequence: None,
            timestamp: EvidenceTime::Unknown,
        }],
    };
    assert_eq!(store.append(0, &[o1.clone(), o2.clone()]), Ok(1));
    let mut consolidated = derived(
        "co",
        Derivation::ConsolidatedObservation {
            observation_ids: vec!["o2".into(), "o1".into()],
        },
    );
    consolidated.metadata.importance = Importance::Medium;
    let r1 = derived(
        "r1",
        Derivation::Reflection {
            observation_ids: vec!["o1".into()],
        },
    );
    let r2 = derived(
        "r2",
        Derivation::Reflection {
            observation_ids: vec!["o2".into()],
        },
    );
    assert_eq!(
        store.append(1, &[consolidated.clone(), r1.clone(), r2.clone()]),
        Ok(2)
    );
    let cr = derived(
        "cr",
        Derivation::ConsolidatedReflection {
            reflection_ids: vec!["r2".into(), "r1".into()],
        },
    );
    assert_eq!(store.append(2, std::slice::from_ref(&cr)), Ok(3));
    drop(store);
    let store = MemoryStore::open(&dir.path().join("memory.sqlite"), scope()).unwrap();
    for record in [o1, o2, consolidated, r1, r2, cr] {
        assert_eq!(store.get(&record.id).unwrap(), Some(record.clone()));
        assert_eq!(
            store.provenance(&record.id).unwrap(),
            Some(record.derivation)
        );
    }
    assert_eq!(store.revision().unwrap(), 3);
    assert_eq!(
        row_counts(&dir.path().join("memory.sqlite")),
        vec![1, 6, 2, 8]
    );
    let connection = Connection::open(dir.path().join("memory.sqlite")).unwrap();
    let violations: i64 = connection
        .query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(violations, 0);
}

#[test]
fn exact_scope_dimensions_isolate_reused_record_and_source_ids() {
    let (dir, mut original) = fixture();
    original.append(0, &[observation("shared")]).unwrap();
    let mut scopes = Vec::new();
    for field in 0..9 {
        let mut other = scope();
        match field {
            0 => other.persistence_domain.push('2'),
            1 => other.agent_id.push('2'),
            2 => other.native_store_id.push('2'),
            3 => other.session_key.push('2'),
            4 => other.session_id.push('2'),
            5 => other.lineage_id.push('2'),
            6 => other.native_generation = Some("generation".into()),
            7 => other.plugin_scope_epoch.push('2'),
            8 => other.host_namespace.push('2'),
            _ => unreachable!(),
        }
        scopes.push(other);
    }
    // These identities collide under naive delimiter concatenation.
    let mut a = scope();
    a.agent_id = "a|b".into();
    a.native_store_id = "c".into();
    let mut b = a.clone();
    b.agent_id = "a".into();
    b.native_store_id = "b|c".into();
    scopes.extend([a, b]);
    for identity in scopes {
        let mut other =
            MemoryStore::open(&dir.path().join("memory.sqlite"), identity.clone()).unwrap();
        assert_eq!(other.revision().unwrap(), 0);
        assert_eq!(other.get("shared").unwrap(), None);
        assert_eq!(other.provenance("shared").unwrap(), None);
        let mut record = observation("shared");
        record.text = format!("other scope {}", identity.agent_id);
        if let Derivation::Observation { sources } = &mut record.derivation {
            sources[0].content_digest = "different-digest".into();
        }
        assert_eq!(other.append(0, &[record.clone()]), Ok(1));
        drop(other);
        let other = MemoryStore::open(&dir.path().join("memory.sqlite"), identity).unwrap();
        assert_eq!(other.get("shared").unwrap(), Some(record));
        assert_eq!(other.revision().unwrap(), 1);
        assert_eq!(original.revision().unwrap(), 1);
    }
    assert_eq!(original.get("shared").unwrap(), Some(observation("shared")));
}

#[test]
fn memory_parents_must_be_distinct_correct_kind_and_previously_committed() {
    let (_dir, mut store) = fixture();
    store
        .append(0, &[observation("o1"), observation("o2")])
        .unwrap();
    store
        .append(
            1,
            &[derived(
                "r1",
                Derivation::Reflection {
                    observation_ids: vec!["o1".into()],
                },
            )],
        )
        .unwrap();
    let cases = [
        (
            Derivation::Observation { sources: vec![] },
            ValidationError::InvalidParentCount,
        ),
        (
            Derivation::Reflection {
                observation_ids: vec![],
            },
            ValidationError::InvalidParentCount,
        ),
        (
            Derivation::ConsolidatedObservation {
                observation_ids: vec!["o1".into()],
            },
            ValidationError::InvalidParentCount,
        ),
        (
            Derivation::ConsolidatedReflection {
                reflection_ids: vec!["r1".into()],
            },
            ValidationError::InvalidParentCount,
        ),
        (
            Derivation::ConsolidatedObservation {
                observation_ids: vec!["o1".into(), "o1".into()],
            },
            ValidationError::DuplicateParent,
        ),
        (
            Derivation::Observation {
                sources: vec![source(), source()],
            },
            ValidationError::DuplicateParent,
        ),
        (
            Derivation::Reflection {
                observation_ids: vec!["missing".into()],
            },
            ValidationError::MissingParent,
        ),
        (
            Derivation::Reflection {
                observation_ids: vec!["r1".into()],
            },
            ValidationError::WrongParentKind,
        ),
        (
            Derivation::ConsolidatedObservation {
                observation_ids: vec!["o1".into(), "r1".into()],
            },
            ValidationError::WrongParentKind,
        ),
        (
            Derivation::ConsolidatedReflection {
                reflection_ids: vec!["o1".into(), "o2".into()],
            },
            ValidationError::WrongParentKind,
        ),
        (
            Derivation::Reflection {
                observation_ids: vec!["new".into()],
            },
            ValidationError::UncommittedParent,
        ),
    ];
    for (derivation, error) in cases {
        assert_unchanged(
            &mut store,
            2,
            &[derived("new", derivation)],
            StoreError::Validation(error),
        );
    }
    // Both earlier-in-batch and forward references are refused.
    for forward in [false, true] {
        let child = derived(
            "child",
            Derivation::Reflection {
                observation_ids: vec!["new".into()],
            },
        );
        let records = if forward {
            vec![child, observation("new")]
        } else {
            vec![observation("new"), child]
        };
        assert_unchanged(
            &mut store,
            2,
            &records,
            StoreError::Validation(ValidationError::UncommittedParent),
        );
    }
}

#[test]
fn a_parent_existing_only_in_another_scope_is_missing() {
    let (dir, mut owner) = fixture();
    owner.append(0, &[observation("only-there")]).unwrap();
    let mut identity = scope();
    identity.session_id = "elsewhere".into();
    let mut other = MemoryStore::open(&dir.path().join("memory.sqlite"), identity).unwrap();
    assert_unchanged(
        &mut other,
        0,
        &[derived(
            "child",
            Derivation::Reflection {
                observation_ids: vec!["only-there".into()],
            },
        )],
        StoreError::Validation(ValidationError::MissingParent),
    );
}

#[test]
fn duplicate_record_ids_and_late_invalid_items_roll_back_all_rows() {
    let (dir, mut store) = fixture();
    store.append(0, &[observation("existing")]).unwrap();
    let counts = row_counts(&dir.path().join("memory.sqlite"));
    // Identical and changed duplicates both refuse, leaving the original immutable.
    for text in [observation("existing").text, "changed secret text".into()] {
        let mut duplicate = observation("existing");
        duplicate.text = text;
        let error = store
            .append(1, &[observation("new"), duplicate])
            .unwrap_err();
        assert_eq!(
            error,
            StoreError::Validation(ValidationError::DuplicateRecord)
        );
        assert!(!error.to_string().contains("secret"));
        assert_eq!(store.get("new").unwrap(), None);
    }
    assert_unchanged(
        &mut store,
        1,
        &[observation("duplicate"), observation("duplicate")],
        StoreError::Validation(ValidationError::DuplicateRecord),
    );
    let mut bad = observation("bad");
    bad.text = " \n\t ".into();
    assert_unchanged(
        &mut store,
        1,
        &[observation("first"), bad],
        StoreError::Validation(ValidationError::InvalidRecord),
    );
    assert_eq!(row_counts(&dir.path().join("memory.sqlite")), counts);
    assert_eq!(
        store.get("existing").unwrap(),
        Some(observation("existing"))
    );
}

#[test]
fn any_source_binding_change_rolls_back_even_after_earlier_inserts() {
    let (dir, mut store) = fixture();
    store.append(0, &[observation("existing")]).unwrap();
    let counts = row_counts(&dir.path().join("memory.sqlite"));
    for field in 0..4 {
        let mut fresh = observation("first");
        if let Derivation::Observation { sources } = &mut fresh.derivation {
            sources[0].entry_id = "fresh-source".into();
        }
        let mut bad = observation("bad");
        if let Derivation::Observation { sources } = &mut bad.derivation {
            match field {
                0 => sources[0].content_digest = "changed".into(),
                1 => sources[0].parent_entry_id = None,
                2 => sources[0].sequence = None,
                3 => sources[0].timestamp = EvidenceTime::Unknown,
                _ => unreachable!(),
            }
        }
        assert_unchanged(
            &mut store,
            1,
            &[fresh, bad],
            StoreError::Validation(ValidationError::SourceConflict),
        );
        assert_eq!(row_counts(&dir.path().join("memory.sqlite")), counts);
    }
    // A conflicting new source repeated across records in the same append also rolls back.
    let mut first = observation("first");
    let mut second = observation("second");
    for record in [&mut first, &mut second] {
        if let Derivation::Observation { sources } = &mut record.derivation {
            sources[0].entry_id = "fresh-source".into();
        }
    }
    if let Derivation::Observation { sources } = &mut second.derivation {
        sources[0].content_digest = "changed".into();
    }
    assert_unchanged(
        &mut store,
        1,
        &[first, second],
        StoreError::Validation(ValidationError::SourceConflict),
    );
    assert_eq!(row_counts(&dir.path().join("memory.sqlite")), counts);
}

#[test]
fn stale_competing_handle_refuses_without_effect_or_automatic_retry() {
    let (dir, mut first) = fixture();
    let mut second = MemoryStore::open(&dir.path().join("memory.sqlite"), scope()).unwrap();
    assert_eq!(second.revision().unwrap(), 0);
    first.append(0, &[observation("winner")]).unwrap();
    let counts = row_counts(&dir.path().join("memory.sqlite"));
    assert_eq!(
        second.append(0, &[observation("stale")]),
        Err(StoreError::StaleRevision {
            expected: 0,
            actual: 1
        })
    );
    assert_eq!(
        second.append(0, &[]),
        Err(StoreError::StaleRevision {
            expected: 0,
            actual: 1
        })
    );
    let fresh = MemoryStore::open(&dir.path().join("memory.sqlite"), scope()).unwrap();
    assert_eq!(fresh.revision().unwrap(), 1);
    assert_eq!(fresh.get("stale").unwrap(), None);
    assert_eq!(fresh.get("winner").unwrap(), Some(observation("winner")));
    assert_eq!(row_counts(&dir.path().join("memory.sqlite")), counts);
}

#[test]
fn namespace_is_required_bounded_and_validated_before_database_creation() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("must-not-exist.sqlite");
    for namespace in [String::new(), " \n\t ".into(), "x".repeat(MAX_ID_BYTES + 1)] {
        let mut identity = scope();
        identity.host_namespace = namespace;
        assert!(matches!(
            MemoryStore::open(&path, identity),
            Err(StoreError::Validation(ValidationError::InvalidScope))
        ));
        assert!(!path.exists());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
    let mut encoded = serde_json::to_value(scope()).unwrap();
    encoded.as_object_mut().unwrap().remove("host_namespace");
    let error = serde_json::from_value::<ScopeIdentity>(encoded).unwrap_err();
    assert!(error.to_string().contains("missing field `host_namespace`"));
}

#[test]
fn schema_one_is_refused_without_changing_bytes_identity_or_metadata() {
    let (dir, mut store) = fixture();
    store.append(0, &[observation("preserved")]).unwrap();
    drop(store);
    let path = dir.path().join("memory.sqlite");
    let mut identity = serde_json::to_value(scope()).unwrap();
    identity.as_object_mut().unwrap().remove("host_namespace");
    let legacy_key = serde_json::to_string(&identity).unwrap();
    // Synthetic schema-1 fixture: the table layout is unchanged, but its scope
    // identity has no host namespace. No legacy implementation or data import.
    let mut db = Connection::open(&path).unwrap();
    db.pragma_update(None, "foreign_keys", false).unwrap();
    let tx = db.transaction().unwrap();
    for (table, column) in [
        ("scopes", "identity"),
        ("records", "scope"),
        ("sources", "scope"),
    ] {
        tx.execute(&format!("UPDATE {table} SET {column}=?1"), [&legacy_key])
            .unwrap();
    }
    tx.execute("UPDATE edges SET scope=?1,source_scope=?1", [&legacy_key])
        .unwrap();
    tx.pragma_update(None, "user_version", 1).unwrap();
    tx.commit().unwrap();
    let metadata = |db: &Connection| {
        let version: i64 = db
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .unwrap();
        let application: i64 = db
            .pragma_query_value(None, "application_id", |r| r.get(0))
            .unwrap();
        let identity_revision: (String, i64) = db
            .query_row("SELECT identity, revision FROM scopes", [], |r| {
                Ok((r.get(0)?, r.get(1)?))
            })
            .unwrap();
        (version, application, identity_revision)
    };
    let before_metadata = metadata(&db);
    assert_eq!(before_metadata.0, 1);
    assert_eq!(before_metadata.2, (legacy_key, 1));
    drop(db);
    let before_counts = row_counts(&path);
    let before_bytes = std::fs::read(&path).unwrap();
    assert_eq!(SCHEMA_VERSION, 23);
    assert!(matches!(
        MemoryStore::open(&path, scope()),
        Err(StoreError::UnsupportedSchema { version: 1 })
    ));
    assert_eq!(std::fs::read(&path).unwrap(), before_bytes);
    let db = Connection::open(&path).unwrap();
    assert_eq!(metadata(&db), before_metadata);
    assert_eq!(row_counts(&path), before_counts);
}

#[test]
fn unsupported_schema_and_unrelated_database_are_not_rewritten() {
    let (dir, store) = fixture();
    drop(store);
    let path = dir.path().join("memory.sqlite");
    let connection = Connection::open(&path).unwrap();
    connection.pragma_update(None, "user_version", 99).unwrap();
    drop(connection);
    let before = std::fs::read(&path).unwrap();
    assert!(matches!(
        MemoryStore::open(&path, scope()),
        Err(StoreError::UnsupportedSchema { version: 99 })
    ));
    assert_eq!(std::fs::read(&path).unwrap(), before);
    let path = dir.path().join("unrelated.sqlite");
    let connection = Connection::open(&path).unwrap();
    connection
        .execute_batch(
            "CREATE TABLE original(value TEXT); INSERT INTO original VALUES ('preserve me');",
        )
        .unwrap();
    drop(connection);
    let before = std::fs::read(&path).unwrap();
    assert!(MemoryStore::open(&path, scope()).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), before);
}

#[test]
fn structural_validation_and_request_bounds_refuse_without_progress() {
    let (dir, mut store) = fixture();
    let counts = row_counts(&dir.path().join("memory.sqlite"));
    let records: Vec<_> = (0..=MAX_APPEND_RECORDS)
        .map(|i| observation(&format!("o{i}")))
        .collect();
    assert_unchanged(
        &mut store,
        0,
        &records,
        StoreError::Validation(ValidationError::RequestTooLarge),
    );
    let mut large = observation("large");
    large.text = "é".repeat(MAX_APPEND_TEXT_BYTES / 2 + 1);
    assert_unchanged(
        &mut store,
        0,
        &[large],
        StoreError::Validation(ValidationError::RequestTooLarge),
    );
    let mut large_metadata = observation("large-metadata");
    large_metadata.metadata.explanation = Some("x".repeat(MAX_APPEND_ENCODED_BYTES));
    assert_unchanged(
        &mut store,
        0,
        &[large_metadata],
        StoreError::Validation(ValidationError::RequestTooLarge),
    );
    assert_eq!(
        store.get_many(&vec!["absent"; MAX_READ_IDS + 1]),
        Err(StoreError::Validation(ValidationError::RequestTooLarge))
    );
    for invalid in ["".to_string(), " ".into(), "x".repeat(MAX_ID_BYTES + 1)] {
        assert_eq!(
            store.get(&invalid),
            Err(StoreError::Validation(ValidationError::InvalidId))
        );
        let mut bad = observation("bad");
        bad.id = invalid;
        assert_eq!(
            store.append(0, &[bad]),
            Err(StoreError::Validation(ValidationError::InvalidRecord))
        );
    }
    let mut bad = observation("bad");
    bad.metadata.admitted_classification = Classification::Classified {
        catalog_id: "catalog".into(),
        label_ids: vec![],
        basis: ClassificationBasis::Inherited,
        explanation: None,
    };
    assert_unchanged(
        &mut store,
        0,
        &[bad],
        StoreError::Validation(ValidationError::InvalidClassification),
    );
    let mut bad = observation("bad");
    bad.derivation = Derivation::Observation {
        sources: vec![SourceReference {
            content_digest: "".into(),
            ..source()
        }],
    };
    assert_unchanged(
        &mut store,
        0,
        &[bad],
        StoreError::Validation(ValidationError::InvalidSource),
    );
    let mut bad_scope = scope();
    bad_scope.native_generation = Some("".into());
    assert!(matches!(
        MemoryStore::open(&dir.path().join("memory.sqlite"), bad_scope),
        Err(StoreError::Validation(ValidationError::InvalidScope))
    ));
    assert!(matches!(
        MemoryStore::open(Path::new(":memory:"), scope()),
        Err(StoreError::Validation(ValidationError::InvalidPath))
    ));
    assert_eq!(store.revision().unwrap(), 0);
    assert_eq!(row_counts(&dir.path().join("memory.sqlite")), counts);
}

#[test]
fn reads_and_empty_appends_do_not_advance_revision_or_membership() {
    let (dir, mut store) = fixture();
    assert_eq!(store.append(0, &[]), Ok(0));
    assert_eq!(store.append(0, &[observation("o")]), Ok(1));
    let counts = row_counts(&dir.path().join("memory.sqlite"));
    assert_eq!(store.get("missing").unwrap(), None);
    assert_eq!(store.provenance("missing").unwrap(), None);
    assert_eq!(
        store.get_many(&["missing", "o", "o"]).unwrap(),
        vec![None, Some(observation("o")), Some(observation("o"))]
    );
    assert_eq!(store.get_many(&[]).unwrap(), vec![]);
    assert_eq!(store.append(1, &[]), Ok(1));
    assert_eq!(store.revision().unwrap(), 1);
    assert_eq!(row_counts(&dir.path().join("memory.sqlite")), counts);
}
