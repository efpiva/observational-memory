use super::*;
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
fn fixture() -> (TempDir, MemoryStore) {
    let d = tempfile::tempdir().unwrap();
    let s = MemoryStore::acquire(&d.path().join("memory.sqlite"), &locator(), None).unwrap();
    (d, s)
}
fn capture(s: &mut MemoryStore, id: &str) -> TerminalSourceReference {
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
    let body = "[{\"role\":\"user\",\"content\":\"synthetic\",\"timestamp\":-123}]";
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
            value: format!(
                "{:x}",
                Sha256::new()
                    .chain_update(b"om-delivered-messages-json-v1\0")
                    .chain_update(body.as_bytes())
                    .finalize()
            ),
        },
    };
    s.capture_turn(&target, CAPTURE_FORMAT, body).unwrap();
    let input = s
        .prepare_observer(0, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .unwrap();
    let binding = &input.messages[0].binding;
    TerminalSourceReference {
        scope: s.scope().clone(),
        source: binding.source.clone(),
        origin: TerminalSourceOrigin::Accepted {
            delivery: binding.origin.clone(),
        },
    }
}
fn historical(s: &mut MemoryStore) -> TerminalSourceReference {
    let raw = "{\"role\":\"user\",\"text\":\"synthetic history\"}";
    let entries = [HistoricalInputEntry {
        raw_json: raw.into(),
        native: HistoricalNativeMetadata {
            entry_id: "historical-user".into(),
            parent_entry_id: None,
            timestamp: EvidenceTime::UnixMillis(-456),
        },
    }];
    let d = HistoricalImportDescriptor {
        scope: s.scope().clone(),
        import_id: "history".into(),
        source_format: "test-json-v1".into(),
        snapshot_digest: format!(
            "{:x}",
            Sha256::new()
                .chain_update(raw.as_bytes())
                .chain_update(b"\n")
                .finalize()
        ),
        expected_event_count: 1,
        expected_encoded_bytes: raw.len() as u64 + 1,
    };
    s.begin_historical_import(&d).unwrap();
    s.append_historical_entries(&d, 0, &entries).unwrap();
    s.seal_historical_import(&d).unwrap();
    let h = s
        .read_historical_source_headers(&d, 0, 1, MAX_HISTORICAL_PAGE_BYTES)
        .unwrap()
        .headers
        .remove(0);
    TerminalSourceReference {
        scope: s.scope().clone(),
        source: h.source,
        origin: TerminalSourceOrigin::HistoricalEvent {
            import_id: d.import_id,
            snapshot_digest: d.snapshot_digest,
            ordinal: 0,
        },
    }
}
fn record(id: &str, refs: &[TerminalSourceReference]) -> MemoryRecord {
    MemoryRecord {
        id: id.into(),
        text: "protected result".into(),
        metadata: RecordMetadata {
            source_time: EvidenceTime::Unknown,
            event_time: EvidenceTime::UnixMillis(-789),
            importance: Importance::High,
            proposed_classification: Classification::NotConfigured,
            admitted_classification: Classification::NotConfigured,
            policy_revision: None,
            explanation: None,
        },
        derivation: Derivation::Observation {
            sources: refs.iter().map(|r| r.source.clone()).collect(),
        },
    }
}
fn reflection(id: &str, parents: &[&str]) -> MemoryRecord {
    MemoryRecord {
        derivation: Derivation::Reflection {
            observation_ids: parents.iter().map(|s| s.to_string()).collect(),
        },
        ..record(id, &[])
    }
}
fn write(
    s: &mut MemoryStore,
    owner: &MemoryOwnerIdentity,
    window: MemoryWindowId,
    rev: u64,
    records: &[MemoryRecord],
    lineage: &[Vec<TerminalSourceReference>],
) -> Result<u64> {
    let tx = s
        .connection
        .transaction_with_behavior(TransactionBehavior::Immediate)?;
    let next = insert_owner_records(
        &tx,
        &s.scope,
        &s.scope_key,
        owner,
        window,
        rev,
        records,
        lineage,
    )?;
    tx.commit()?;
    Ok(next)
}
fn append(
    s: &mut MemoryStore,
    rev: u64,
    records: &[MemoryRecord],
    lineage: &[Vec<TerminalSourceReference>],
) -> Result<u64> {
    let b = s.read_memory_owner_binding()?;
    write(s, &b.owner, b.active_window, rev, records, lineage)
}
fn header(s: &MemoryStore, id: &str) -> OwnerRecordHeader {
    let b = s.read_memory_owner_binding().unwrap();
    s.read_owner_record_header(&b.owner, id, None, MAX_OWNER_HEADER_BYTES)
        .unwrap()
        .header
        .unwrap()
}
fn counts(s: &MemoryStore) -> Vec<i64> {
    [
        "records",
        "edges",
        "sources",
        "source_bindings",
        "terminal_bindings",
    ]
    .iter()
    .map(|t| {
        s.connection
            .query_row(&format!("SELECT count(*) FROM {t}"), [], |r| r.get(0))
            .unwrap()
    })
    .collect()
}
fn assert_rollback(
    s: &mut MemoryStore,
    rev: u64,
    records: &[MemoryRecord],
    lineage: &[Vec<TerminalSourceReference>],
) {
    let before = counts(s);
    let checkpoint = s.read_checkpoint().unwrap();
    assert!(append(s, rev, records, lineage).is_err());
    assert_eq!(counts(s), before);
    assert_eq!(s.read_checkpoint().unwrap(), checkpoint);
    let owner = s.read_memory_owner_binding().unwrap().owner;
    assert_eq!(
        s.list_owner_record_headers(&owner, None, 64)
            .unwrap()
            .upper_revision,
        rev
    );
}

#[test]
fn mixed_origins_reopen_as_one_graph_with_exact_ordered_independent_lineage() {
    let (d, mut history) = fixture();
    let path = d.path().join("memory.sqlite");
    let h = historical(&mut history);
    let mut live = MemoryStore::acquire(&path, &locator(), Some("live-1".into())).unwrap();
    let a = capture(&mut live, "first");
    let mut live2 = MemoryStore::acquire(&path, &locator(), Some("live-2".into())).unwrap();
    let b = capture(&mut live2, "second");
    let owner = history.read_memory_owner_binding().unwrap().owner;
    let checkpoints = [&history, &live, &live2].map(|s| {
        (
            s.revision().unwrap(),
            s.read_checkpoint().unwrap(),
            s.read_stage_progress(0, Stage::Observer).unwrap(),
            s.read_stage_progress(0, Stage::Reflector).unwrap(),
        )
    });
    assert_eq!(counts(&history), vec![0, 0, 0, 0, 0]); // No prior legacy observation.
    let o1 = record("o1", &[a.clone(), h.clone()]);
    let o2 = record("o2", std::slice::from_ref(&b));
    assert_eq!(
        append(
            &mut live,
            0,
            &[o1.clone(), o2.clone()],
            &[vec![a.clone(), h.clone()], vec![b.clone()]]
        ),
        Ok(1)
    );
    let r = reflection("r", &["o2", "o1"]);
    assert_eq!(
        append(&mut live2, 1, std::slice::from_ref(&r), &[vec![]]),
        Ok(2)
    );
    for (s, checkpoint) in [&history, &live, &live2].into_iter().zip(checkpoints) {
        assert_eq!(
            (
                s.revision().unwrap(),
                s.read_checkpoint().unwrap(),
                s.read_stage_progress(0, Stage::Observer).unwrap(),
                s.read_stage_progress(0, Stage::Reflector).unwrap()
            ),
            checkpoint
        );
        assert!(s.get("o1").unwrap().is_none());
        assert!(s
            .read_record_header("o1", None, MAX_RECORD_HEADER_BYTES)
            .unwrap()
            .header
            .is_none());
        assert!(
            s.list_owner_record_headers(&owner, None, 64)
                .unwrap()
                .headers
                .len()
                == 3
        );
    }
    let mut legacy = MemoryStore::open(&path, history.scope().clone()).unwrap();
    assert!(legacy.list_records(None, 64).unwrap().records.is_empty());
    assert!(legacy
        .read_owner_record_header(&owner, "o1", None, MAX_OWNER_HEADER_BYTES)
        .is_err());
    // Same ID is legal in a disjoint legacy namespace, and remains source-local.
    legacy
        .append(0, &[record("o1", std::slice::from_ref(&h))])
        .unwrap();
    assert_eq!(legacy.get("o1").unwrap().unwrap().text, "protected result");
    drop(live2);
    let reopened = MemoryStore::acquire(&path, &locator(), Some("live-2".into())).unwrap();
    let page = reopened
        .list_owner_record_headers(&owner, None, 64)
        .unwrap();
    let read_only = MemoryStore::open_managed_read_only(&path, reopened.scope().clone()).unwrap();
    assert_eq!(
        read_only
            .list_owner_record_headers(&owner, None, 64)
            .unwrap()
            .headers,
        page.headers
    );
    assert_eq!(
        page.headers
            .iter()
            .map(|h| (h.id.as_str(), h.created_revision, h.append_ordinal))
            .collect::<Vec<_>>(),
        vec![("o1", 1, 0), ("o2", 1, 1), ("r", 2, 0)]
    );
    for (h, expected) in page.headers.iter().zip([o1, o2, r]) {
        assert!(h.created_at_ms > 0);
        assert_eq!(
            reopened
                .read_owner_record_bound(h, 2, MAX_OWNER_BODY_BYTES)
                .unwrap()
                .unwrap()
                .record,
            expected
        );
    }
    let rh = &page.headers[2];
    assert!(
        matches!(&rh.lineage[0],OwnerRecordEdge::Memory { id, record_kind: RecordKind::Observation, created_revision: 1, append_ordinal: 1 } if id == "o2")
    );
    // Explicit, policy-separated traversal: never recursive body expansion.
    for edge in &rh.lineage {
        let OwnerRecordEdge::Memory { id, .. } = edge else {
            panic!()
        };
        let observation = header(&reopened, id);
        for edge in &observation.lineage {
            let OwnerRecordEdge::Terminal { reference } = edge else {
                panic!()
            };
            let source =
                MemoryStore::open_managed_read_only(&path, reference.scope.clone()).unwrap();
            let terminal = source
                .read_terminal_source_header(&owner, reference, MAX_TERMINAL_HEADER_BYTES)
                .unwrap()
                .unwrap();
            let body = source
                .read_terminal_source_bound(&owner, &terminal, MAX_BOUND_TERMINAL_BYTES)
                .unwrap()
                .unwrap();
            assert!(body.body.contains("synthetic"));
        }
    }
    assert_eq!(
        reopened
            .connection
            .query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| r
                .get::<_, i64>(
                0
            ))
            .unwrap(),
        0
    );
}

#[test]
fn bad_sources_and_parents_rollback_normalized_first_bindings_and_whole_batch() {
    let (_d, mut s) = fixture();
    let a = capture(&mut s, "first");
    let good = record("good", std::slice::from_ref(&a));
    // Same bare metadata cannot be rebound to a different typed origin. This
    // deliberately corrupt binding predates the first common observation.
    let mut conflicting = a.clone();
    conflicting.origin = TerminalSourceOrigin::HistoricalEvent {
        import_id: "conflict".into(),
        snapshot_digest: "a".repeat(64),
        ordinal: 0,
    };
    insert_source_reference(&s.connection, &s.scope_key, &a.source).unwrap();
    s.connection
        .execute(
            "INSERT INTO terminal_bindings(scope,id,reference) VALUES (?1,?2,?3)",
            params![
                s.scope_key,
                a.source.entry_id,
                encode(&conflicting).unwrap()
            ],
        )
        .unwrap();
    assert_rollback(&mut s, 0, std::slice::from_ref(&good), &[vec![a.clone()]]);
    s.connection.execute("DELETE FROM sources", []).unwrap();
    let mut bad = a.clone();
    bad.source.content_digest = "f".repeat(64);
    assert_rollback(
        &mut s,
        0,
        &[good.clone(), record("bad", std::slice::from_ref(&bad))],
        &[vec![a.clone()], vec![bad]],
    );
    let mut bad = a.clone();
    if let TerminalSourceOrigin::Accepted {
        delivery: AcceptedOrigin::AcceptedDelivery { message_index, .. },
    } = &mut bad.origin
    {
        *message_index = 1;
    }
    assert_rollback(&mut s, 0, std::slice::from_ref(&good), &[vec![bad]]);
    for bad in [
        reflection("bad", &["good"]),
        reflection("bad", &["missing"]),
    ] {
        assert_rollback(&mut s, 0, &[good.clone(), bad], &[vec![a.clone()], vec![]]);
    }
    let mut bad = a.clone();
    bad.scope.native_generation = Some("not-acquired".into());
    assert_rollback(
        &mut s,
        0,
        &[record("bad", std::slice::from_ref(&bad))],
        &[vec![bad]],
    );
    assert_eq!(append(&mut s, 0, &[good], &[vec![a.clone()]]), Ok(1));
    assert_eq!(
        append(&mut s, 1, &[reflection("r", &["good"])], &[vec![]]),
        Ok(2)
    );
    assert_rollback(&mut s, 2, &[reflection("wrong-kind", &["r"])], &[vec![]]);
    assert_rollback(
        &mut s,
        2,
        &[
            record("dup", std::slice::from_ref(&a)),
            record("dup", std::slice::from_ref(&a)),
        ],
        &[vec![a.clone()], vec![a.clone()]],
    );
    // Conflicting normalized origin is compared, not overwritten, and all prior
    // insertions in this attempted batch roll back.
    s.connection
        .execute("UPDATE source_bindings SET origin='{}'", [])
        .unwrap();
    assert_rollback(
        &mut s,
        2,
        &[record("conflict", std::slice::from_ref(&a))],
        &[vec![a]],
    );
}

#[test]
fn owner_window_reset_retire_and_zero_wait_remain_exact() {
    let (d, mut s) = fixture();
    let path = d.path().join("memory.sqlite");
    let a = capture(&mut s, "first");
    let binding = s.read_memory_owner_binding().unwrap();
    append(
        &mut s,
        0,
        &[record("old", std::slice::from_ref(&a))],
        &[vec![a.clone()]],
    )
    .unwrap();
    let old = header(&s, "old");
    let mut other_locator = locator();
    other_locator.session_id = "neighbor".into();
    let mut other = MemoryStore::acquire(&path, &other_locator, None).unwrap();
    let other_source = capture(&mut other, "neighbor");
    append(
        &mut other,
        0,
        &[record("neighbor", std::slice::from_ref(&other_source))],
        &[vec![other_source.clone()]],
    )
    .unwrap();
    let other_owner = other.read_memory_owner_binding().unwrap().owner;
    let before = counts(&s);
    assert!(write(&mut s, &other_owner, MemoryWindowId::INITIAL, 1, &[], &[]).is_err());
    assert!(s
        .read_owner_record_header(&other_owner, "old", None, MAX_OWNER_HEADER_BYTES)
        .is_err());
    assert!(other
        .read_owner_record_bound(&old, 1, MAX_OWNER_BODY_BYTES)
        .is_err());
    assert_rollback(
        &mut s,
        1,
        &[record(
            "foreign-source",
            std::slice::from_ref(&other_source),
        )],
        &[vec![other_source]],
    );
    assert_eq!(counts(&s), before);
    MemoryStore::reset_locator(&path, &locator()).unwrap();
    let reset = s.read_memory_owner_binding().unwrap();
    assert_eq!(reset.active_window.get(), 2);
    assert!(write(
        &mut s,
        &binding.owner,
        binding.active_window,
        1,
        &[reflection("late", &["old"])],
        &[vec![]]
    )
    .is_err());
    assert!(write(
        &mut s,
        &binding.owner,
        MemoryWindowId::try_from(9).unwrap(),
        1,
        &[],
        &[]
    )
    .is_err());
    assert_eq!(
        s.read_owner_record_bound(&old, 1, MAX_OWNER_BODY_BYTES)
            .unwrap()
            .unwrap()
            .header,
        old
    );
    assert_eq!(
        append(&mut s, 1, &[reflection("new", &["old"])], &[vec![]]),
        Ok(2)
    );
    assert_eq!(header(&s, "new").birth_window, reset.active_window);
    let other_header = header(&other, "neighbor");
    let db = Connection::open(&path).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(s
        .read_owner_record_header(&binding.owner, "old", None, MAX_OWNER_HEADER_BYTES)
        .unwrap()
        .header
        .is_some());
    let start = std::time::Instant::now();
    assert!(matches!(
        append(&mut s, 2, &[], &[]),
        Err(StoreError::Storage {
            sqlite_code: Some(5)
        })
    ));
    assert!(start.elapsed() < std::time::Duration::from_millis(200));
    db.execute_batch("ROLLBACK").unwrap();
    s.retire().unwrap();
    assert!(s
        .read_owner_record_header(&binding.owner, "old", None, MAX_OWNER_HEADER_BYTES)
        .is_err());
    assert!(s
        .read_owner_record_bound(&old, 2, MAX_OWNER_BODY_BYTES)
        .is_err());
    assert_eq!(
        other
            .read_owner_record_bound(&other_header, 1, MAX_OWNER_BODY_BYTES)
            .unwrap()
            .unwrap()
            .header,
        other_header
    );
    assert_eq!(counts(&other), vec![1, 1, 1, 1, 1]);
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
fn fixed_metadata_cut_header_tampering_and_handle_binding() {
    let (d, mut s) = fixture();
    let a = capture(&mut s, "first");
    append(
        &mut s,
        0,
        &[
            record("a", std::slice::from_ref(&a)),
            record("b", std::slice::from_ref(&a)),
        ],
        &[vec![a.clone()], vec![a.clone()]],
    )
    .unwrap();
    let owner = s.read_memory_owner_binding().unwrap().owner;
    let first = s.list_owner_record_headers(&owner, None, 1).unwrap();
    let cursor = first.next_cursor.unwrap();
    append(&mut s, 1, &[reflection("later", &["a"])], &[vec![]]).unwrap();
    let second = s
        .list_owner_record_headers(&owner, Some(&cursor), 1)
        .unwrap();
    assert_eq!(second.upper_revision, 1);
    assert_eq!(second.headers[0].id, "b");
    assert!(second.next_cursor.is_none());
    let reopened = MemoryStore::acquire(&d.path().join("memory.sqlite"), &locator(), None).unwrap();
    assert!(matches!(
        reopened.list_owner_record_headers(&owner, Some(&cursor), 1),
        Err(StoreError::InvalidCursor)
    ));
    let later = header(&s, "later");
    assert!(s
        .read_owner_record_bound(&later, 1, MAX_OWNER_BODY_BYTES)
        .unwrap()
        .is_none());
    let original = header(&s, "a");
    for change in 0..4 {
        let mut bad = original.clone();
        match change {
            0 => bad.birth_window = MemoryWindowId::try_from(2).unwrap(),
            1 => bad.created_at_ms += 1,
            2 => {
                let OwnerRecordEdge::Terminal { reference } = &mut bad.lineage[0] else {
                    panic!()
                };
                reference.scope.native_generation = Some("other".into());
            }
            _ => {
                let OwnerRecordEdge::Terminal { reference } = &mut bad.lineage[0] else {
                    panic!()
                };
                reference.origin = TerminalSourceOrigin::HistoricalEvent {
                    import_id: "x".into(),
                    snapshot_digest: "a".repeat(64),
                    ordinal: 0,
                };
            }
        }
        assert_eq!(
            s.read_owner_record_bound(&bad, 2, MAX_OWNER_BODY_BYTES),
            Err(StoreError::ReadBindingMismatch)
        );
    }
    // Change only typed scope, leaving the bare source reference unchanged and
    // supplying valid owner/source metadata in the other acquired generation.
    let other = MemoryStore::acquire(
        &d.path().join("memory.sqlite"),
        &locator(),
        Some("other".into()),
    )
    .unwrap();
    let mut replacement = a.clone();
    replacement.scope = other.scope().clone();
    insert_source_reference(
        &s.connection,
        &scope_key(&replacement.scope).unwrap(),
        &replacement.source,
    )
    .unwrap();
    s.connection
        .execute(
            "INSERT INTO terminal_bindings(scope,id,reference) VALUES (?1,?2,?3)",
            params![
                scope_key(&replacement.scope).unwrap(),
                replacement.source.entry_id,
                encode(&replacement).unwrap()
            ],
        )
        .unwrap();
    s.connection
        .execute(
            "UPDATE edges SET source_scope=?1,terminal_reference=?2 WHERE child='a'",
            params![
                scope_key(&replacement.scope).unwrap(),
                encode(&replacement).unwrap()
            ],
        )
        .unwrap();
    assert!(s
        .read_owner_record_header(&owner, "a", None, MAX_OWNER_HEADER_BYTES)
        .is_err());
    assert!(s
        .read_owner_record_bound(&original, 2, MAX_OWNER_BODY_BYTES)
        .is_err());
}

fn deny_bodies(c: &Connection, records: bool) {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    c.authorizer(Some(move |ctx: AuthContext<'_>| match ctx.action {
        AuthAction::Read {
            table_name,
            column_name,
        } if (records && table_name == "records" && column_name == "payload")
            || (table_name == "admission_targets" && column_name == "messages_json")
            || (table_name == "historical_entries" && column_name == "raw_json") =>
        {
            Authorization::Deny
        }
        _ => Authorization::Allow,
    }));
}
#[test]
fn metadata_and_bound_reflection_never_fetch_terminal_or_parent_bodies() {
    let (_d, mut s) = fixture();
    let h = historical(&mut s);
    let a = capture(&mut s, "first");
    append(
        &mut s,
        0,
        &[record("o", &[h.clone(), a.clone()])],
        &[vec![h, a]],
    )
    .unwrap();
    append(&mut s, 1, &[reflection("r", &["o"])], &[vec![]]).unwrap();
    let owner = s.read_memory_owner_binding().unwrap().owner;
    let original = header(&s, "o");
    let r = header(&s, "r");
    deny_bodies(&s.connection, true);
    assert_eq!(header(&s, "o"), original);
    assert_eq!(
        s.list_owner_record_headers(&owner, None, 64)
            .unwrap()
            .headers
            .len(),
        2
    );
    assert!(s
        .read_owner_record_bound(&original, 2, MAX_OWNER_BODY_BYTES)
        .is_err()); // Hook actually denies it.
    let mut bad = original.clone();
    bad.admitted_classification = Classification::Uncertain {
        catalog_id: None,
        label_ids: vec![],
        basis: None,
        explanation: "tampered".into(),
    };
    // Recompute the caller's digest: rematching stored metadata still precedes body.
    bad.integrity_digest = digest(&bad).unwrap();
    assert_eq!(
        s.read_owner_record_bound(&bad, 2, MAX_OWNER_BODY_BYTES),
        Err(StoreError::ReadBindingMismatch)
    );
    // Body reads of the selected reflection are allowed, but a malformed parent
    // is never fetched/decoded. Terminal body columns remain SQL-denied.
    deny_bodies(&s.connection, false);
    s.connection.execute_batch("DROP TRIGGER owner_record_immutable; UPDATE records SET payload='malformed' WHERE id='o';").unwrap();
    assert_eq!(
        s.read_owner_record_bound(&r, 2, MAX_OWNER_BODY_BYTES)
            .unwrap()
            .unwrap()
            .record
            .id,
        "r"
    );
}

#[test]
fn aggregate_typed_bound_empty_batches_and_database_namespace_constraints() {
    let (_d, mut s) = fixture();
    let a = capture(&mut s, "first");
    let owner = s.read_memory_owner_binding().unwrap().owner;
    let before = counts(&s);
    let checkpoint = s.read_checkpoint().unwrap();
    assert_eq!(append(&mut s, 0, &[], &[]), Ok(0));
    assert_eq!(counts(&s), before);
    assert_eq!(s.read_checkpoint().unwrap(), checkpoint);
    let mut huge = a.clone();
    huge.scope.session_key = "x".repeat(16 * 1024);
    let typed = vec![vec![huge; 64]];
    assert!(encoded_size(&typed[0][0], MAX_OWNER_LINEAGE_BYTES).is_ok());
    assert!(matches!(
        append(&mut s, 0, &[record("too-large", &typed[0])], &typed),
        Err(StoreError::Validation(ValidationError::RequestTooLarge))
    ));
    assert_eq!(counts(&s), before);
    append(
        &mut s,
        0,
        &[record("o", std::slice::from_ref(&a))],
        &[vec![a]],
    )
    .unwrap();
    let h = header(&s, "o");
    let encoded = encoded_size(
        &OwnerRecordLookup {
            upper_revision: 1,
            header: Some(h.clone()),
        },
        MAX_OWNER_HEADER_BYTES,
    )
    .unwrap();
    assert!(s
        .read_owner_record_header(&owner, "o", None, encoded)
        .is_ok());
    assert!(s
        .read_owner_record_header(&owner, "o", None, encoded - 1)
        .is_err());
    let body = s
        .read_owner_record_bound(&h, 1, MAX_OWNER_BODY_BYTES)
        .unwrap()
        .unwrap();
    let encoded = encoded_size(&body, MAX_OWNER_BODY_BYTES).unwrap();
    assert_eq!(
        s.read_owner_record_bound(&h, 1, encoded).unwrap().unwrap(),
        body
    );
    assert!(s.read_owner_record_bound(&h, 1, encoded - 1).is_err());
    assert!(s.connection.execute("INSERT INTO record_namespaces(identity,kind,source_scope) VALUES ('owner:forged',0,?1)",[&s.scope_key]).is_err());
    assert!(s
        .connection
        .execute(
            "INSERT INTO record_namespaces(identity,kind,owner_locator) VALUES ('forged',1,?1)",
            [NativeSessionLocator::from_scope(&s.scope).key().unwrap()]
        )
        .is_err());
    assert!(s
        .connection
        .execute("UPDATE records SET created_revision=2 WHERE id='o'", [])
        .is_err());
}
