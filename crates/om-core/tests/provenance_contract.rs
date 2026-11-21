use om_core::{graph::*, records::*, store::MemoryStore};
use rusqlite::{params, Connection};
use std::path::Path;
use tempfile::TempDir;

fn scope() -> ScopeIdentity {
    ScopeIdentity {
        host_namespace: "test-host".into(),
        persistence_domain: "local".into(),
        agent_id: "agent".into(),
        native_store_id: "native".into(),
        session_key: "key".into(),
        session_id: "session".into(),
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
            importance: Importance::Critical,
            proposed_classification: Classification::Uncertain {
                catalog_id: None,
                label_ids: vec![],
                basis: None,
                explanation: "protected uncertainty".into(),
            },
            admitted_classification: Classification::Classified {
                catalog_id: "catalog".into(),
                label_ids: vec!["label".into()],
                basis: ClassificationBasis::Inherited,
                explanation: Some("protected rationale".into()),
            },
            policy_revision: Some("policy".into()),
            explanation: None,
        },
        derivation: Derivation::Observation {
            sources: vec![SourceReference {
                // Same ID as a memory root: these must remain separate namespaces.
                entry_id: "root".into(),
                content_digest: "digest".into(),
                parent_entry_id: Some("native-not-present".into()),
                sequence: Some(u64::MAX),
                timestamp: EvidenceTime::Unknown,
            }],
        },
    }
}
fn derived(id: &str, derivation: Derivation) -> MemoryRecord {
    MemoryRecord {
        derivation,
        ..observation(id)
    }
}
fn reflection(id: &str, parent: &str) -> MemoryRecord {
    derived(
        id,
        Derivation::Reflection {
            observation_ids: vec![parent.into()],
        },
    )
}
fn consolidated_reflection(id: &str, parents: &[&str]) -> MemoryRecord {
    derived(
        id,
        Derivation::ConsolidatedReflection {
            reflection_ids: parents.iter().map(|id| (*id).into()).collect(),
        },
    )
}
fn fixture() -> (TempDir, MemoryStore) {
    let dir = tempfile::tempdir().unwrap();
    let mut store = MemoryStore::open(&dir.path().join("memory.sqlite"), scope()).unwrap();
    store
        .append(0, &[observation("o1"), observation("o2")])
        .unwrap();
    store
        .append(
            1,
            &[derived(
                "co",
                Derivation::ConsolidatedObservation {
                    observation_ids: vec!["o2".into(), "o1".into()],
                },
            )],
        )
        .unwrap();
    store
        .append(2, &[reflection("r1", "co"), reflection("r2", "o1")])
        .unwrap();
    store
        .append(3, &[consolidated_reflection("root", &["r1", "r2"])])
        .unwrap();
    (dir, store)
}
fn database(dir: &TempDir) -> std::path::PathBuf {
    dir.path().join("memory.sqlite")
}
fn replace_record(path: &Path, record: &MemoryRecord) {
    let db = Connection::open(path).unwrap();
    // Deliberately corrupt a temporary fixture, not a product mutation API.
    db.pragma_update(None, "foreign_keys", false).unwrap();
    let identity = serde_json::to_string(&scope()).unwrap();
    db.execute(
        "UPDATE records SET payload=?1 WHERE scope=?2 AND id=?3",
        params![serde_json::to_string(record).unwrap(), identity, record.id],
    )
    .unwrap();
    db.execute(
        "DELETE FROM edges WHERE scope=?1 AND child=?2",
        params![identity, record.id],
    )
    .unwrap();
    let parents = match &record.derivation {
        Derivation::Reflection { observation_ids }
        | Derivation::ConsolidatedObservation { observation_ids } => observation_ids,
        Derivation::ConsolidatedReflection { reflection_ids } => reflection_ids,
        _ => panic!("fixture expects memory parents"),
    };
    for (ordinal, parent) in parents.iter().enumerate() {
        db.execute(
            "INSERT INTO edges(scope,child,ordinal,parent_id) VALUES (?1,?2,?3,?4)",
            params![identity, record.id, ordinal as i64, parent],
        )
        .unwrap();
    }
}

#[test]
fn complete_shared_ancestry_preserves_every_edge_in_deterministic_order_after_reopen() {
    let (dir, store) = fixture();
    drop(store);
    let mut store = MemoryStore::open(&database(&dir), scope()).unwrap();
    let before = std::fs::read(database(&dir)).unwrap();
    let bundle = store.ancestry("root", AncestryLimits::default()).unwrap();
    assert_eq!(bundle.revision, 4);
    assert_eq!(
        bundle
            .records
            .iter()
            .map(|r| r.id.as_str())
            .collect::<Vec<_>>(),
        ["root", "r1", "co", "o2", "o1", "r2"]
    );
    for record in &bundle.records {
        assert_eq!(store.get(&record.id).unwrap().as_ref(), Some(record));
    }
    let memory = |child: &str, ordinal, parent: &str| ImmediateEdge {
        child_id: child.into(),
        ordinal,
        target: EdgeTarget::Memory(parent.into()),
    };
    let source = |child: &str| ImmediateEdge {
        child_id: child.into(),
        ordinal: 0,
        target: EdgeTarget::Source("root".into()),
    };
    assert_eq!(
        bundle.edges,
        [
            memory("root", 0, "r1"),
            memory("root", 1, "r2"),
            memory("r1", 0, "co"),
            memory("co", 0, "o2"),
            memory("co", 1, "o1"),
            source("o2"),
            source("o1"),
            memory("r2", 0, "o1")
        ]
    );
    assert_eq!(bundle.sources.len(), 1);
    let Derivation::Observation { sources } = observation("o1").derivation else {
        unreachable!()
    };
    assert_eq!(bundle.sources, sources);
    // The source's native parent is absent and its ID matches the memory root.
    // Neither fact causes expansion beyond the terminal reference.
    assert_eq!(
        store.ancestry("root", AncestryLimits::default()).unwrap(),
        bundle
    );
    assert_eq!(store.revision().unwrap(), 4);
    assert_eq!(std::fs::read(database(&dir)).unwrap(), before);
    let debug = format!("{bundle:?} {:?}", bundle.edges);
    for protected in [
        "protected memory",
        "protected uncertainty",
        "protected rationale",
        "catalog",
        "r1",
    ] {
        assert!(!debug.contains(protected));
    }
}

#[test]
fn sources_are_terminal_ordered_and_deduplicated_separately_from_memory() {
    let (dir, mut store) = fixture();
    let mut record = observation("multi");
    let Derivation::Observation { sources } = &mut record.derivation else {
        unreachable!()
    };
    let mut second = sources[0].clone();
    second.entry_id = "other-source".into();
    second.parent_entry_id = Some("root".into());
    sources.push(second.clone());
    store.append(4, &[record.clone()]).unwrap();
    let bundle = store.ancestry("multi", AncestryLimits::default()).unwrap();
    assert_eq!(bundle.records, [record]);
    assert_eq!(
        bundle
            .sources
            .iter()
            .map(|s| s.entry_id.as_str())
            .collect::<Vec<_>>(),
        ["root", "other-source"]
    );
    assert_eq!(bundle.sources[1], second);
    assert_eq!(bundle.edges.len(), 2);
    assert_eq!(store.revision().unwrap(), 5);
    assert!(database(&dir).is_file());
}

#[test]
fn missing_root_ancestor_and_sources_are_distinct_and_never_search_other_scopes() {
    let (dir, mut store) = fixture();
    assert_eq!(
        store.ancestry("absent", AncestryLimits::default()),
        Err(AncestryError::NotFound)
    );
    let mut other_scope = scope();
    other_scope.host_namespace = "other-host".into();
    let mut other = MemoryStore::open(&database(&dir), other_scope).unwrap();
    assert_eq!(
        other.ancestry("root", AncestryLimits::default()),
        Err(AncestryError::NotFound)
    );
    let mut other_root = observation("root");
    other_root.text = "isolated".into();
    other.append(0, &[other_root.clone()]).unwrap();
    assert_eq!(
        other
            .ancestry("root", AncestryLimits::default())
            .unwrap()
            .records,
        [other_root]
    );
    // An ancestor existing only in the other scope must not rescue this read.
    other.append(1, &[observation("absent")]).unwrap();
    replace_record(&database(&dir), &reflection("r2", "absent"));
    assert_eq!(
        store.ancestry("root", AncestryLimits::default()),
        Err(AncestryError::MissingAncestor)
    );
    let (dir, mut store) = fixture();
    let corruptor = Connection::open(database(&dir)).unwrap();
    corruptor
        .pragma_update(None, "foreign_keys", false)
        .unwrap();
    corruptor.execute("DELETE FROM sources", []).unwrap();
    drop(corruptor);
    assert_eq!(
        store.ancestry("root", AncestryLimits::default()),
        Err(AncestryError::MissingAncestor)
    );
}

#[test]
fn payload_identity_kind_structure_and_normalized_rows_must_agree() {
    for corruption in 0..10 {
        let (dir, mut store) = fixture();
        let db = Connection::open(database(&dir)).unwrap();
        match corruption {
            0 => {
                let mut record = observation("o1");
                record.id = "forged-id".into();
                db.execute(
                    "UPDATE records SET payload=?1 WHERE id='o1'",
                    [serde_json::to_string(&record).unwrap()],
                )
                .unwrap();
            }
            1 => {
                db.execute("UPDATE records SET kind=1 WHERE id='o1'", [])
                    .unwrap();
            }
            2 => {
                let mut record = observation("o1");
                record.text = " \n ".into();
                db.execute(
                    "UPDATE records SET payload=?1 WHERE id='o1'",
                    [serde_json::to_string(&record).unwrap()],
                )
                .unwrap();
            }
            3 => {
                db.execute("UPDATE records SET payload='not json' WHERE id='o1'", [])
                    .unwrap();
            }
            4 => {
                db.execute("UPDATE edges SET parent_id='o2' WHERE child='r2'", [])
                    .unwrap();
            }
            5 => {
                db.execute("DELETE FROM edges WHERE child='r2'", [])
                    .unwrap();
            }
            6 => {
                db.execute("UPDATE edges SET ordinal=5 WHERE child='r2'", [])
                    .unwrap();
            }
            7 => {
                db.execute("INSERT INTO edges(scope,child,ordinal,parent_id) SELECT scope,'r2',1,'o2' FROM records WHERE id='r2'", []).unwrap();
            }
            8 => {
                db.execute("UPDATE sources SET binding='not json'", [])
                    .unwrap();
            }
            9 => {
                let Derivation::Observation { mut sources } = observation("o1").derivation else {
                    unreachable!()
                };
                sources[0].content_digest = "different".into();
                db.execute(
                    "UPDATE sources SET binding=?1",
                    [serde_json::to_string(&sources[0]).unwrap()],
                )
                .unwrap();
            }
            _ => unreachable!(),
        }
        drop(db);
        let before = std::fs::read(database(&dir)).unwrap();
        let error = store
            .ancestry("root", AncestryLimits::default())
            .unwrap_err();
        assert_eq!(error, AncestryError::CorruptGraph, "fixture {corruption}");
        assert!(!format!("{error:?} {error}").contains("protected"));
        assert_eq!(store.revision().unwrap(), 4);
        assert_eq!(std::fs::read(database(&dir)).unwrap(), before);
    }
}

#[test]
fn wrong_kind_edges_fail_for_new_and_already_completed_shared_nodes() {
    for parent in ["r2", "r1"] {
        let (dir, mut store) = fixture();
        // r1 is already complete when r2 is traversed, while a self edge is active.
        replace_record(&database(&dir), &reflection("r2", parent));
        assert_eq!(
            store.ancestry("root", AncestryLimits::default()),
            Err(AncestryError::CorruptGraph)
        );
    }
    let (dir, mut store) = fixture();
    replace_record(&database(&dir), &reflection("r1", "r2"));
    assert_eq!(
        store.ancestry("root", AncestryLimits::default()),
        Err(AncestryError::CorruptGraph)
    );
}

#[test]
fn structurally_valid_normalized_cycles_are_not_confused_with_shared_ancestry() {
    let (dir, mut store) = fixture();
    replace_record(
        &database(&dir),
        &consolidated_reflection("r1", &["root", "r2"]),
    );
    assert_eq!(
        store.ancestry("root", AncestryLimits::default()),
        Err(AncestryError::CorruptGraph)
    );
    let (dir, mut store) = fixture();
    replace_record(
        &database(&dir),
        &consolidated_reflection("root", &["root", "r2"]),
    );
    assert_eq!(
        store.ancestry("root", AncestryLimits::default()),
        Err(AncestryError::CorruptGraph)
    );
}

#[test]
fn depth_limit_counts_longer_paths_through_previously_visited_shared_ancestors() {
    let (_dir, mut store) = fixture();
    // r1/co is fully visited through root first, then reached through mid.
    store
        .append(4, &[consolidated_reflection("mid", &["r1", "r2"])])
        .unwrap();
    store
        .append(5, &[consolidated_reflection("long-root", &["r1", "mid"])])
        .unwrap();
    let limits = AncestryLimits {
        depth: 4,
        ..AncestryLimits::default()
    };
    assert_eq!(
        store.ancestry("long-root", limits),
        Err(AncestryError::CannotFit(Limit::Depth))
    );
    let bundle = store
        .ancestry("long-root", AncestryLimits { depth: 5, ..limits })
        .unwrap();
    assert_eq!(bundle.records.len(), 7);
    assert_eq!(
        store.ancestry("o1", AncestryLimits { depth: 0, ..limits }),
        Err(AncestryError::CannotFit(Limit::Depth))
    );
    assert!(store
        .ancestry("o1", AncestryLimits { depth: 1, ..limits })
        .is_ok());
}

#[test]
fn independent_limits_refuse_the_whole_bundle_without_changes() {
    let (dir, mut store) = fixture();
    let expected = store.ancestry("root", AncestryLimits::default()).unwrap();
    let encoded = serde_json::to_vec(&expected).unwrap().len();
    let defaults = AncestryLimits::default();
    let cases = [
        (
            AncestryLimits {
                records: 5,
                ..defaults
            },
            Limit::Records,
        ),
        (
            AncestryLimits {
                edges: 7,
                ..defaults
            },
            Limit::Edges,
        ),
        (
            AncestryLimits {
                source_references: 1,
                ..defaults
            },
            Limit::SourceReferences,
        ),
        (
            AncestryLimits {
                depth: 3,
                ..defaults
            },
            Limit::Depth,
        ),
        (
            AncestryLimits {
                pending: 3,
                ..defaults
            },
            Limit::Pending,
        ),
        (
            AncestryLimits {
                decoded_bytes: 100,
                ..defaults
            },
            Limit::DecodedBytes,
        ),
        (
            AncestryLimits {
                encoded_bytes: encoded - 1,
                ..defaults
            },
            Limit::EncodedBytes,
        ),
    ];
    let before = std::fs::read(database(&dir)).unwrap();
    for (limits, limit) in cases {
        assert_eq!(
            store.ancestry("root", limits),
            Err(AncestryError::CannotFit(limit))
        );
        assert_eq!(store.revision().unwrap(), 4);
        assert_eq!(std::fs::read(database(&dir)).unwrap(), before);
    }
    assert_eq!(
        store
            .ancestry(
                "root",
                AncestryLimits {
                    records: 6,
                    edges: 8,
                    source_references: 2,
                    depth: 4,
                    pending: 4,
                    encoded_bytes: encoded,
                    ..defaults
                }
            )
            .unwrap(),
        expected
    );
}

#[test]
fn ceilings_cannot_be_raised_and_oversized_payloads_are_checked_before_decoding() {
    let (dir, mut store) = fixture();
    let defaults = AncestryLimits::default();
    for limits in [
        AncestryLimits {
            records: usize::MAX,
            ..defaults
        },
        AncestryLimits {
            edges: usize::MAX,
            ..defaults
        },
        AncestryLimits {
            source_references: usize::MAX,
            ..defaults
        },
        AncestryLimits {
            depth: usize::MAX,
            ..defaults
        },
        AncestryLimits {
            pending: usize::MAX,
            ..defaults
        },
        AncestryLimits {
            decoded_bytes: usize::MAX,
            ..defaults
        },
        AncestryLimits {
            encoded_bytes: usize::MAX,
            ..defaults
        },
    ] {
        assert_eq!(
            store.ancestry("root", limits),
            Err(AncestryError::CannotFit(Limit::RequestCeiling))
        );
    }
    Connection::open(database(&dir))
        .unwrap()
        .execute(
            "UPDATE records SET payload=?1 WHERE id='o1'",
            ["not-json".repeat(MAX_ANCESTRY_DECODED_BYTES / 8 + 1)],
        )
        .unwrap();
    // If decoding ran before the length guard, this would be CorruptGraph.
    assert_eq!(
        store.ancestry("o1", defaults),
        Err(AncestryError::CannotFit(Limit::DecodedBytes))
    );
}

#[test]
fn malformed_scope_revision_is_corrupt_evidence_not_a_storage_failure() {
    let (dir, mut store) = fixture();
    Connection::open(database(&dir))
        .unwrap()
        .execute(
            "UPDATE scopes SET revision='protected corrupt revision'",
            [],
        )
        .unwrap();
    let before = std::fs::read(database(&dir)).unwrap();
    assert_eq!(
        store.ancestry("root", AncestryLimits::default()),
        Err(AncestryError::CorruptGraph)
    );
    assert_eq!(std::fs::read(database(&dir)).unwrap(), before);
}

#[test]
fn storage_failures_are_sanitized_and_never_return_a_partial_bundle() {
    let (dir, mut store) = fixture();
    Connection::open(database(&dir))
        .unwrap()
        .execute("DROP TABLE edges", [])
        .unwrap();
    let error = store
        .ancestry("root", AncestryLimits::default())
        .unwrap_err();
    assert!(matches!(error, AncestryError::Storage { .. }));
    assert!(!format!("{error:?} {error}").contains("edges"));
    assert_eq!(store.revision().unwrap(), 4);
}
