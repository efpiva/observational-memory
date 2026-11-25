#[path = "fixtures/terminal.rs"]
mod terminal;
use om_core::{admission::*, records::*, store::*};

#[test]
fn task_1b_accepted_terminal_exact_owner_scope_container_archive_and_retirement() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("memory.sqlite");
    let mut s = MemoryStore::acquire(&path, &locator(), None).unwrap();
    let selected = r#"{ "role":"assistant", "content":"selected\u0061", "extra": null }"#;
    capture_messages(
        &mut s,
        &format!(r#"[{{"role":"user","content":"protected capture"}}, {selected}]"#),
    );
    let input = s
        .prepare_observer(0, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .unwrap();
    let binding = input.messages[1].binding.clone();
    s.commit_observer(
        "seed",
        &input,
        &[MemoryRecord {
            derivation: Derivation::Observation {
                sources: vec![binding.source.clone()],
            },
            ..observation("terminal-observation")
        }],
    )
    .unwrap();
    let r = TerminalSourceReference {
        scope: s.scope().clone(),
        source: binding.source,
        origin: TerminalSourceOrigin::Accepted {
            delivery: binding.origin,
        },
    };
    let old_header = s
        .read_source_header(&r.source.entry_id, None, MAX_SOURCE_HEADER_BYTES)
        .unwrap();
    assert_eq!(
        s.read_source_bound(
            old_header.header.as_ref().unwrap(),
            old_header.upper_revision,
            MAX_BOUND_SOURCE_BYTES
        )
        .unwrap()
        .unwrap()
        .raw_json,
        selected
    );
    let owner = s.read_memory_owner_binding().unwrap().owner;
    let before = bytes(&d);
    let h = terminal::exact(&s, &r, selected);
    terminal::isolation(&s, &h);
    for i in 0..4 {
        let mut bad = h.clone();
        if let TerminalSourceOrigin::Accepted {
            delivery:
                AcceptedOrigin::AcceptedDelivery {
                    advancement_id,
                    captured_revision,
                    message_index,
                    message_digest,
                },
        } = &mut bad.reference.origin
        {
            match i {
                0 => advancement_id.push('x'),
                1 => *captured_revision += 1,
                2 => *message_index += 1,
                _ => *message_digest = "0".repeat(64),
            }
        }
        terminal::refuses(&s, &owner, &bad);
    }
    let mut bad = h.clone();
    if let TerminalSourceContainer::Accepted { header } = &mut bad.container {
        header.target.owner.engine_id.push('x');
    }
    assert_eq!(
        s.read_terminal_source_bound(&owner, &bad, MAX_BOUND_TERMINAL_BYTES),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(bytes(&d), before);
    // Both calls must reverify the actual stored owner and SOURCE association,
    // not derive an owner from the locator or trust the earlier header.
    let identity: String = db(&d)
        .query_row("SELECT identity FROM memory_owners", [], |r| r.get(0))
        .unwrap();
    let mut forged = owner.clone();
    forged.session_id.push_str("-forged");
    db(&d)
        .execute(
            "UPDATE memory_owners SET identity=?1",
            [serde_json::to_string(&forged).unwrap()],
        )
        .unwrap();
    for expected in [&owner, &forged] {
        terminal::refuses(&s, expected, &h);
    }
    db(&d)
        .execute("UPDATE memory_owners SET identity=?1", [identity])
        .unwrap();
    let mut connection = db(&d);
    assert!(connection
        .query_row("PRAGMA foreign_keys", [], |r| r.get::<_, bool>(0))
        .unwrap());
    let association: (String, String) = connection
        .query_row("SELECT scope,locator FROM managed_source_owners", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    let retained_evidence = |connection: &Connection| {
        connection
            .query_row(
                "SELECT a.payload,a.capture_format,a.messages_json,s.binding
                 FROM admission_targets a JOIN sources s ON s.scope=a.scope
                 WHERE a.scope=?1 AND s.id=?2",
                params![association.0, r.source.entry_id],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                    ))
                },
            )
            .unwrap()
    };
    let evidence = retained_evidence(&connection);
    assert!(evidence.2.contains(selected));
    // The ordering index now references this association. Temporarily remove
    // only its dependent rows, not the actual capture or source binding.
    let tx = connection.transaction().unwrap();
    tx.execute(
        "CREATE TEMP TABLE saved_delivery_order AS
         SELECT * FROM delivery_order WHERE scope=?1 AND owner_locator=?2",
        params![association.0, association.1],
    )
    .unwrap();
    let ordering_rows: usize = tx
        .query_row("SELECT count(*) FROM saved_delivery_order", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert!(ordering_rows > 0);
    assert_eq!(
        tx.execute(
            "DELETE FROM delivery_order WHERE scope=?1 AND owner_locator=?2",
            params![association.0, association.1],
        )
        .unwrap(),
        ordering_rows
    );
    assert_eq!(
        tx.execute(
            "DELETE FROM managed_source_owners WHERE scope=?1 AND locator=?2",
            params![association.0, association.1],
        )
        .unwrap(),
        1
    );
    tx.commit().unwrap();
    assert_eq!(
        connection
            .query_row(
                "SELECT count(*) FROM managed_source_owners WHERE scope=?1 AND locator=?2",
                params![association.0, association.1],
                |r| r.get::<_, usize>(0),
            )
            .unwrap(),
        0
    );
    assert_eq!(retained_evidence(&connection), evidence);
    terminal::refuses(&s, &owner, &h);
    let tx = connection.transaction().unwrap();
    tx.execute(
        "INSERT INTO managed_source_owners(scope,locator) VALUES (?1,?2)",
        params![association.0, association.1],
    )
    .unwrap();
    assert_eq!(
        tx.execute(
            "INSERT INTO delivery_order SELECT * FROM saved_delivery_order",
            [],
        )
        .unwrap(),
        ordering_rows
    );
    tx.execute("DROP TABLE saved_delivery_order", []).unwrap();
    tx.commit().unwrap();
    assert!(connection
        .query_row("PRAGMA foreign_keys", [], |r| r.get::<_, bool>(0))
        .unwrap());
    assert!(!connection
        .prepare("PRAGMA foreign_key_check")
        .unwrap()
        .exists([])
        .unwrap());
    assert_eq!(terminal::exact(&s, &r, selected), h);
    drop(connection);
    let other = MemoryStore::acquire(&path, &locator(), Some("other-generation".into())).unwrap();
    assert_eq!(other.read_memory_owner_binding().unwrap().owner, owner);
    terminal::refuses(&other, &owner, &h); // Same owner is not a SOURCE handle.
    let unowned = MemoryStore::open(&path, s.scope().clone()).unwrap();
    terminal::refuses(&unowned, &owner, &h);
    MemoryStore::reset_locator(&path, &locator()).unwrap();
    let ro = MemoryStore::open_managed_read_only(&path, s.scope().clone()).unwrap();
    let before = bytes(&d);
    assert_eq!(terminal::exact(&ro, &r, selected), h);
    assert_eq!(bytes(&d), before);
    // Metadata does not read capture or record bodies. Corruption in the OTHER
    // message must still fail the independently verified containing capture.
    corrupt(&d, "UPDATE records SET payload='invalid'; UPDATE admission_targets SET messages_json=replace(messages_json,'protected','CORRUPTED')");
    let before = bytes(&d);
    assert_eq!(
        ro.read_terminal_source_header(&owner, &r, MAX_TERMINAL_HEADER_BYTES)
            .unwrap(),
        Some(h.clone())
    );
    assert_eq!(
        ro.read_terminal_source_bound(&owner, &h, MAX_BOUND_TERMINAL_BYTES),
        Err(StoreError::InvalidStoredData)
    );
    let mut stale = h.clone();
    if let TerminalSourceContainer::Accepted { header } = &mut stale.container {
        header.target.owner.engine_id.push('x');
    }
    assert_eq!(
        ro.read_terminal_source_bound(&owner, &stale, MAX_BOUND_TERMINAL_BYTES),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(bytes(&d), before);
    s.retire().unwrap();
    assert_eq!(
        ro.read_terminal_source_header(&owner, &r, MAX_TERMINAL_HEADER_BYTES),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(
        ro.read_terminal_source_bound(&owner, &h, MAX_BOUND_TERMINAL_BYTES),
        Err(StoreError::RetiredScope)
    );
}

use rusqlite::{params, Connection};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

fn scope() -> ScopeIdentity {
    ScopeIdentity {
        host_namespace: "host".into(),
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
            importance: Importance::High,
            proposed_classification: Classification::NotConfigured,
            admitted_classification: Classification::Classified {
                catalog_id: "protected-catalog".into(),
                label_ids: vec!["protected-label".into()],
                basis: ClassificationBasis::Inherited,
                explanation: Some("protected explanation".into()),
            },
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
fn fixture() -> (TempDir, MemoryStore) {
    let d = tempfile::tempdir().unwrap();
    let s = MemoryStore::open(&d.path().join("memory.sqlite"), scope()).unwrap();
    (d, s)
}
fn db(d: &TempDir) -> Connection {
    Connection::open(d.path().join("memory.sqlite")).unwrap()
}
fn bytes(d: &TempDir) -> Vec<u8> {
    std::fs::read(d.path().join("memory.sqlite")).unwrap()
}
fn header(s: &MemoryStore, id: &str) -> RecordHeader {
    s.read_record_header(id, None, MAX_RECORD_HEADER_BYTES)
        .unwrap()
        .header
        .unwrap()
}
fn bound(s: &MemoryStore, h: &RecordHeader, cut: u64) -> Result<Option<BoundRecord>, StoreError> {
    s.read_record_bound(h, cut, MAX_BOUND_RECORD_BYTES)
}
fn too_large() -> StoreError {
    StoreError::Validation(ValidationError::RequestTooLarge)
}
fn corrupt(d: &TempDir, sql: &str) {
    db(d)
        .execute_batch(&format!(
            "PRAGMA foreign_keys=OFF; PRAGMA ignore_check_constraints=ON; {sql}"
        ))
        .unwrap();
}
fn replace_payload(d: &TempDir, record: &MemoryRecord) {
    let payload = serde_json::to_string(record).unwrap();
    db(d)
        .execute(
            "UPDATE records SET payload=?1,payload_digest=?2 WHERE id=?3",
            params![payload, record_payload_digest(&payload), record.id],
        )
        .unwrap();
}

#[test]
fn all_derivations_headers_digest_and_reopen_are_exact_nonmutating() {
    let (d, mut s) = fixture();
    let a = observation("a");
    let b = observation("b");
    s.append(0, &[a.clone(), b.clone()]).unwrap();
    let c = MemoryRecord {
        derivation: Derivation::ConsolidatedObservation {
            observation_ids: vec!["a".into(), "b".into()],
        },
        ..observation("c")
    };
    let r = MemoryRecord {
        derivation: Derivation::Reflection {
            observation_ids: vec!["a".into()],
        },
        ..observation("r")
    };
    let r2 = MemoryRecord {
        derivation: Derivation::Reflection {
            observation_ids: vec!["b".into()],
        },
        ..observation("r2")
    };
    s.append(1, &[c.clone(), r.clone(), r2.clone()]).unwrap();
    let cr = MemoryRecord {
        derivation: Derivation::ConsolidatedReflection {
            reflection_ids: vec!["r".into(), "r2".into()],
        },
        ..observation("cr")
    };
    s.append(2, &[cr.clone()]).unwrap();
    drop(s);
    let s = MemoryStore::open(&d.path().join("memory.sqlite"), scope()).unwrap();
    let before = bytes(&d);
    for (record, rev, ordinal) in [
        (a, 1, 0),
        (b, 1, 1),
        (c, 2, 0),
        (r, 2, 1),
        (r2, 2, 2),
        (cr, 3, 0),
    ] {
        let h = header(&s, &record.id);
        assert_eq!(h.scope, scope());
        assert_eq!(h.id, record.id);
        assert_eq!(h.kind, record.kind());
        assert_eq!((h.created_revision, h.append_ordinal), (rev, ordinal));
        assert_eq!(
            h.admitted_classification,
            record.metadata.admitted_classification
        );
        let payload = serde_json::to_string(&record).unwrap();
        let mut hash = Sha256::new();
        hash.update(b"om-record-payload-v1\0");
        hash.update(payload.as_bytes());
        assert_eq!(
            h.payload_digest,
            format!("om-record-payload-v1-sha256:{:x}", hash.finalize())
        );
        assert_eq!(
            bound(&s, &h, 3).unwrap(),
            Some(BoundRecord { header: h, record })
        );
    }
    assert_eq!(bytes(&d), before);
}

#[test]
fn header_never_parses_or_fetches_invalid_or_oversized_payload() {
    for payload in [
        "'{}'".to_owned(),
        "x'80'".into(),
        "CAST(x'80' AS TEXT)".into(),
        format!("printf('%0{}d',1)", MAX_APPEND_ENCODED_BYTES + 1),
    ] {
        let (d, mut s) = fixture();
        s.append(0, &[observation("a")]).unwrap();
        let h = header(&s, "a");
        corrupt(&d, &format!("UPDATE records SET payload={payload}"));
        let before = bytes(&d);
        assert_eq!(header(&s, "a"), h);
        assert!(bound(&s, &h, 1).is_err());
        assert_eq!(bytes(&d), before);
    }
}

#[test]
fn finite_cuts_missing_and_unrelated_newer_appends_preserve_binding() {
    let (_d, mut s) = fixture();
    let missing = s
        .read_record_header("absent", None, MAX_RECORD_HEADER_BYTES)
        .unwrap();
    assert_eq!(
        missing,
        RecordHeaderLookup {
            upper_revision: 0,
            header: None
        }
    );
    s.append(0, &[observation("a")]).unwrap();
    let h = header(&s, "a");
    s.append(1, &[observation("later")]).unwrap();
    assert_eq!(
        s.read_record_header("a", Some(1), MAX_RECORD_HEADER_BYTES)
            .unwrap()
            .header,
        Some(h.clone())
    );
    assert!(s
        .read_record_header("later", Some(1), MAX_RECORD_HEADER_BYTES)
        .unwrap()
        .header
        .is_none());
    assert!(s
        .read_record_header("a", Some(0), MAX_RECORD_HEADER_BYTES)
        .unwrap()
        .header
        .is_none());
    assert!(bound(&s, &header(&s, "later"), 1).unwrap().is_none());
    assert_eq!(bound(&s, &h, 1).unwrap().unwrap().record, observation("a"));
    let mut missing = h.clone();
    missing.id = "absent".into();
    assert_eq!(bound(&s, &missing, 1).unwrap(), None);
    for cut in [3, u64::MAX] {
        assert_eq!(
            s.read_record_header("a", Some(cut), MAX_RECORD_HEADER_BYTES)
                .unwrap_err(),
            StoreError::Validation(ValidationError::InvalidRevision)
        );
        assert_eq!(
            bound(&s, &h, cut).unwrap_err(),
            StoreError::Validation(ValidationError::InvalidRevision)
        );
    }
}

#[test]
fn every_foreign_scope_dimension_and_malformed_request_refuses_before_sql() {
    let (d, mut s) = fixture();
    s.append(0, &[observation("a")]).unwrap();
    let h = header(&s, "a");
    corrupt(&d, "DROP TABLE scopes");
    for i in 0..9 {
        let mut other = h.clone();
        match i {
            0 => other.scope.host_namespace.push('x'),
            1 => other.scope.persistence_domain.push('x'),
            2 => other.scope.agent_id.push('x'),
            3 => other.scope.native_store_id.push('x'),
            4 => other.scope.session_key.push('x'),
            5 => other.scope.session_id.push('x'),
            6 => other.scope.lineage_id.push('x'),
            7 => other.scope.native_generation = Some("x".into()),
            _ => other.scope.plugin_scope_epoch.push('x'),
        }
        assert_eq!(
            bound(&s, &other, 1).unwrap_err(),
            StoreError::Validation(ValidationError::InvalidScope)
        );
    }
    for id in ["".to_owned(), " ".into(), "x".repeat(MAX_ID_BYTES + 1)] {
        assert_eq!(
            s.read_record_header(&id, None, MAX_RECORD_HEADER_BYTES)
                .unwrap_err(),
            StoreError::Validation(ValidationError::InvalidId)
        );
    }
    for max in [0, MAX_RECORD_HEADER_BYTES + 1, usize::MAX] {
        assert_eq!(
            s.read_record_header("a", None, max).unwrap_err(),
            too_large()
        );
    }
    for max in [0, MAX_BOUND_RECORD_BYTES + 1, usize::MAX] {
        assert_eq!(s.read_record_bound(&h, 1, max).unwrap_err(), too_large());
    }
    for i in 0..5 {
        let mut bad = h.clone();
        match i {
            0 => bad.id.clear(),
            1 => bad.created_revision = 0,
            2 => bad.append_ordinal = 64,
            3 => bad.payload_digest = "bad".into(),
            _ => {
                bad.admitted_classification = Classification::Classified {
                    catalog_id: "".into(),
                    label_ids: vec![],
                    basis: ClassificationBasis::Inherited,
                    explanation: None,
                }
            }
        };
        assert!(matches!(bound(&s, &bad, 1), Err(StoreError::Validation(_))));
    }
}

#[test]
fn unequal_valid_binding_refuses_before_even_a_broken_body_is_examined() {
    let (d, mut s) = fixture();
    s.append(0, &[observation("a")]).unwrap();
    s.append(1, &[observation("b")]).unwrap();
    let h = header(&s, "a");
    corrupt(&d, "UPDATE records SET payload='{}' WHERE id='a'");
    for i in 0..5 {
        let mut changed = h.clone();
        match i {
            0 => changed.kind = RecordKind::Reflection,
            1 => changed.created_revision = 2,
            2 => changed.append_ordinal = 1,
            3 => changed.admitted_classification = Classification::NotConfigured,
            _ => changed.payload_digest = format!("om-record-payload-v1-sha256:{}", "a".repeat(64)),
        };
        assert_eq!(
            bound(&s, &changed, 2).unwrap_err(),
            StoreError::ReadBindingMismatch
        );
    }
    corrupt(&d, "UPDATE records SET append_ordinal=1 WHERE id='a'");
    assert_eq!(
        bound(&s, &h, 2).unwrap_err(),
        StoreError::ReadBindingMismatch
    );
}

#[test]
fn malformed_stored_header_refuses_without_body_or_protected_errors() {
    for mutation in [
        "kind=2".into(),
        "kind=0.5".into(),
        "kind=zeroblob(1000000)".into(),
        "created_revision=0".into(),
        "created_revision=99".into(),
        "created_revision=0.5".into(),
        "append_ordinal=-1".into(),
        "append_ordinal=64".into(),
        "append_ordinal=x'30'".into(),
        "admitted_classification='{}'".into(),
        "admitted_classification=x'80'".into(),
        "admitted_classification=CAST(x'80' AS TEXT)".into(),
        "admitted_classification=json_set(admitted_classification,'$.Classified.ignored',1)".into(),
        "admitted_classification=json_set(admitted_classification,'$.Classified.catalog_id','')"
            .into(),
        "payload_digest='bad'".into(),
        "payload_digest=upper(payload_digest)".into(),
        "payload_digest=zeroblob(1000000)".into(),
        format!(
            "admitted_classification=printf('%0{}d',1)",
            MAX_APPEND_ENCODED_BYTES + 1
        ),
    ] {
        let (d, mut s) = fixture();
        s.append(0, &[observation("a")]).unwrap();
        let h = header(&s, "a");
        corrupt(&d, &format!("UPDATE records SET {mutation}"));
        let before = bytes(&d);
        let error = s
            .read_record_header("a", None, MAX_RECORD_HEADER_BYTES)
            .unwrap_err();
        assert!(
            matches!(
                error,
                StoreError::InvalidStoredData
                    | StoreError::Validation(ValidationError::RequestTooLarge)
            ),
            "{mutation}: {error:?}"
        );
        assert!(bound(&s, &h, 1).is_err());
        assert!(!format!("{error:?}").contains("protected"));
        assert_eq!(bytes(&d), before);
    }
}

#[test]
fn digest_identity_kind_classification_and_canonical_payload_are_verified() {
    for i in 0..8 {
        let (d, mut s) = fixture();
        let record = observation("a");
        s.append(0, &[record.clone()]).unwrap();
        let old = header(&s, "a");
        let mut changed = record;
        match i {
            0 => {
                corrupt(
                    &d,
                    "UPDATE records SET payload=replace(payload,'café','other')",
                );
            }
            1 => {
                changed.id = "foreign".into();
                let payload = serde_json::to_string(&changed).unwrap();
                db(&d)
                    .execute(
                        "UPDATE records SET payload=?1,payload_digest=?2",
                        params![payload, record_payload_digest(&payload)],
                    )
                    .unwrap();
            }
            2 => {
                changed.derivation = Derivation::Reflection {
                    observation_ids: vec!["a".into()],
                };
                replace_payload(&d, &changed);
            }
            3 => {
                changed.metadata.admitted_classification = Classification::NotConfigured;
                replace_payload(&d, &changed);
            }
            4 => {
                changed.text = " ".into();
                replace_payload(&d, &changed);
            }
            5 => {
                changed.text = "x".repeat(MAX_APPEND_TEXT_BYTES + 1);
                replace_payload(&d, &changed);
            }
            6 | 7 => {
                let payload = serde_json::to_string(&changed).unwrap();
                let payload = if i == 6 {
                    format!(" {payload}")
                } else {
                    payload.replace(
                        "\"explanation\":\"protected explanation\"",
                        "\"explanation\":\"protected explanation\",\"ignored\":true",
                    )
                };
                db(&d)
                    .execute(
                        "UPDATE records SET payload=?1,payload_digest=?2",
                        params![payload, record_payload_digest(&payload)],
                    )
                    .unwrap();
            }
            _ => unreachable!(),
        }
        // If a valid digest changed, the old binding must first refuse. A newly
        // acquired header still cannot bless malformed/noncanonical evidence.
        let fresh = header(&s, "a");
        if fresh != old {
            assert_eq!(
                bound(&s, &old, 1).unwrap_err(),
                StoreError::ReadBindingMismatch
            );
        }
        assert_eq!(
            bound(&s, &fresh, 1).unwrap_err(),
            StoreError::InvalidStoredData,
            "case {i}"
        );
    }
}

#[test]
fn child_does_not_load_parent_payload_or_ancestors() {
    let (d, mut s) = fixture();
    s.append(0, &[observation("a")]).unwrap();
    let r = MemoryRecord {
        derivation: Derivation::Reflection {
            observation_ids: vec!["a".into()],
        },
        ..observation("r")
    };
    s.append(1, &[r.clone()]).unwrap();
    let a = header(&s, "a");
    let h = header(&s, "r");
    corrupt(&d,"UPDATE records SET payload=hex(zeroblob(600000)) WHERE id='a'; DELETE FROM edges WHERE child='a'; UPDATE sources SET binding='{}'");
    assert_eq!(bound(&s, &h, 2).unwrap().unwrap().record, r);
    assert!(bound(&s, &a, 2).is_err());
}

#[test]
fn normalized_edges_sources_and_parent_coordinates_must_match() {
    for mutation in [
        "DELETE FROM edges WHERE child='a'",
        "UPDATE edges SET ordinal=1 WHERE child='a'",
        "UPDATE edges SET source_id='missing' WHERE child='a'",
        "UPDATE edges SET source_id=NULL,parent_id='a' WHERE child='a'",
        "INSERT INTO edges(scope,child,ordinal,source_id,parent_id,source_scope) VALUES ((SELECT scope FROM records WHERE id='a'),'a',1,'extra',NULL,(SELECT scope FROM records WHERE id='a'))",
        "DELETE FROM sources",
        "UPDATE sources SET binding='{}'",
        "UPDATE sources SET binding=json_set(binding,'$.content_digest','changed')",
        "UPDATE sources SET binding=x'80'",
        "UPDATE sources SET binding=hex(zeroblob(600000))",
    ] {
        let (d, mut s) = fixture();
        s.append(0, &[observation("a")]).unwrap();
        let h = header(&s, "a");
        corrupt(&d, mutation);
        assert!(bound(&s, &h, 1).is_err(), "{mutation}");
    }
    for mutation in [
        "DELETE FROM records WHERE id='a'",
        "UPDATE records SET kind=1 WHERE id='a'",
        "UPDATE records SET created_revision=2,append_ordinal=1 WHERE id='a'",
        "UPDATE records SET created_revision=0 WHERE id='a'",
        "UPDATE records SET append_ordinal=64 WHERE id='a'",
        "UPDATE records SET scope='foreign' WHERE id='a'",
        "UPDATE edges SET parent_id='missing' WHERE child='r'",
        "UPDATE edges SET parent_id=NULL,source_id='source' WHERE child='r'",
    ] {
        let (d, mut s) = fixture();
        s.append(0, &[observation("a")]).unwrap();
        let r = MemoryRecord {
            derivation: Derivation::Reflection {
                observation_ids: vec!["a".into()],
            },
            ..observation("r")
        };
        s.append(1, &[r]).unwrap();
        let h = header(&s, "r");
        corrupt(&d, mutation);
        assert_eq!(
            bound(&s, &h, 2).unwrap_err(),
            StoreError::InvalidStoredData,
            "{mutation}"
        );
    }
}

#[test]
fn exact_output_limits_and_debug_are_whole_result_only() {
    let (_d, mut s) = fixture();
    s.append(0, &[observation("protected-id")]).unwrap();
    let lookup = s
        .read_record_header("protected-id", None, MAX_RECORD_HEADER_BYTES)
        .unwrap();
    let bytes = serde_json::to_vec(&lookup).unwrap().len();
    assert_eq!(
        s.read_record_header("protected-id", None, bytes).unwrap(),
        lookup
    );
    assert_eq!(
        s.read_record_header("protected-id", None, bytes - 1)
            .unwrap_err(),
        too_large()
    );
    let h = lookup.header.as_ref().unwrap();
    let mut missing = h.clone();
    missing.id = "missing".into();
    assert_eq!(s.read_record_bound(&missing, 1, 4).unwrap(), None);
    assert_eq!(
        s.read_record_bound(&missing, 1, 3).unwrap_err(),
        too_large()
    );
    let record = bound(&s, h, 1).unwrap().unwrap();
    let bytes = serde_json::to_vec(&record).unwrap().len();
    assert_eq!(
        s.read_record_bound(h, 1, bytes).unwrap(),
        Some(record.clone())
    );
    assert_eq!(
        s.read_record_bound(h, 1, bytes - 1).unwrap_err(),
        too_large()
    );
    for value in [
        format!("{h:?}"),
        format!("{lookup:?}"),
        format!("{record:?}"),
    ] {
        for secret in [
            "protected-id",
            "protected-label",
            "protected-catalog",
            "café",
            "source",
        ] {
            assert!(!value.contains(secret));
        }
    }
}

#[test]
fn cumulative_classification_vector_work_is_bounded_even_below_payload_limit() {
    let (d, mut s) = fixture();
    let mut record = observation("a");
    // Many short, unique labels amplify decoded vector work beyond encoded
    // bytes. Append accepts the existing payload ceiling, exact reads refuse
    // their independent cumulative work ceiling without modifying the archive.
    let classification = Classification::Classified {
        catalog_id: "c".into(),
        label_ids: (0..30000).map(|i| format!("{i:x}")).collect(),
        basis: ClassificationBasis::Inherited,
        explanation: None,
    };
    record.metadata.proposed_classification = classification.clone();
    record.metadata.admitted_classification = classification;
    assert!(serde_json::to_vec(&record).unwrap().len() < MAX_APPEND_ENCODED_BYTES);
    s.append(0, &[record]).unwrap();
    let h = header(&s, "a");
    let before = bytes(&d);
    assert_eq!(bound(&s, &h, 1).unwrap_err(), too_large());
    assert_eq!(bytes(&d), before);
}

fn locator() -> NativeSessionLocator {
    NativeSessionLocator {
        host_namespace: "host".into(),
        agent_id: "agent".into(),
        native_store_id: "native".into(),
        session_key: "key".into(),
        session_id: "session".into(),
    }
}
fn capture(s: &mut MemoryStore) {
    capture_messages(s, "[{\"role\":\"user\",\"content\":\"protected capture\"}]");
}
fn capture_messages(s: &mut MemoryStore, messages: &str) {
    let scope = s.scope();
    let anchor = AdmissionAnchor {
        agent_id: scope.agent_id.clone(),
        native_store_id: scope.native_store_id.clone(),
        session_key: scope.session_key.clone(),
        session_id: scope.session_id.clone(),
        native_generation: scope.native_generation.clone(),
        entry_id: "native-user".into(),
        sequence: None,
        effective_parent_id: None,
        message_position: None,
        idempotency_key: None,
    };
    let mut hash = Sha256::new();
    hash.update(b"om-delivered-messages-json-v1\0");
    hash.update(messages.as_bytes());
    let target = AdmissionTarget {
        advancement_id: "accepted".into(),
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
    };
    s.capture_turn(&target, CAPTURE_FORMAT, messages).unwrap();
}
#[test]
fn actual_stage_publication_reset_archive_retirement_and_no_capture_hydration() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("memory.sqlite");
    let mut s = MemoryStore::acquire(&path, &locator(), None).unwrap();
    capture(&mut s);
    let input = s
        .prepare_observer(0, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .unwrap();
    let o = MemoryRecord {
        derivation: Derivation::Observation {
            sources: vec![input.messages[0].binding.source.clone()],
        },
        ..observation("stage-o")
    };
    s.commit_observer("observer-batch", &input, &[o.clone()])
        .unwrap();
    let input = s
        .prepare_reflector(0, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .unwrap();
    let r = MemoryRecord {
        derivation: Derivation::Reflection {
            observation_ids: vec!["stage-o".into()],
        },
        ..observation("stage-r")
    };
    s.commit_reflector("reflector-batch", &input, &[r.clone()])
        .unwrap();
    let oh = header(&s, "stage-o");
    let rh = header(&s, "stage-r");
    assert_eq!(
        oh.payload_digest,
        record_payload_digest(&serde_json::to_string(&o).unwrap())
    );
    assert_eq!(
        rh.payload_digest,
        record_payload_digest(&serde_json::to_string(&r).unwrap())
    );
    assert_eq!((oh.created_revision, rh.created_revision), (2, 3));
    assert_eq!(
        oh.admitted_classification,
        o.metadata.admitted_classification
    );
    assert_eq!(
        MemoryStore::reset_locator(&path, &locator()).unwrap(),
        LocatorReset::Reset
    );
    assert_eq!(s.read_checkpoint().unwrap().start, 1);
    let ro = MemoryStore::open_managed_read_only(&path, s.scope().clone()).unwrap();
    // Broken captures/origins cannot influence these metadata-reference reads.
    corrupt(&d,"UPDATE admission_targets SET messages_json='invalid capture'; UPDATE source_bindings SET origin='{}'");
    let before = bytes(&d);
    for (h, record) in [(&oh, o), (&rh, r)] {
        assert_eq!(header(&ro, &h.id), *h);
        assert_eq!(bound(&ro, h, 3).unwrap().unwrap().record, record);
    }
    assert_eq!(bytes(&d), before);
    s.retire().unwrap();
    assert_eq!(
        ro.read_record_header("stage-o", Some(3), MAX_RECORD_HEADER_BYTES)
            .unwrap_err(),
        StoreError::RetiredScope
    );
    assert_eq!(bound(&ro, &oh, 3).unwrap_err(), StoreError::RetiredScope);
}

#[test]
fn actual_schema_eight_without_header_columns_is_refused_byte_for_byte() {
    let d = tempfile::tempdir().unwrap();
    let path = d.path().join("memory.sqlite");
    let c = Connection::open(&path).unwrap();
    c.execute_batch("PRAGMA application_id=1330467668; PRAGMA user_version=8;
        CREATE TABLE scopes(identity TEXT PRIMARY KEY NOT NULL,revision INTEGER NOT NULL,processing_start INTEGER NOT NULL DEFAULT 0,processed_through INTEGER NOT NULL DEFAULT 0) WITHOUT ROWID;
        CREATE TABLE records(scope TEXT NOT NULL,id TEXT NOT NULL,kind INTEGER NOT NULL,payload TEXT NOT NULL,created_revision INTEGER NOT NULL,append_ordinal INTEGER NOT NULL,PRIMARY KEY(scope,id)) WITHOUT ROWID;").unwrap();
    let key = serde_json::to_string(&scope()).unwrap();
    c.execute(
        "INSERT INTO scopes(identity,revision) VALUES (?1,1)",
        [&key],
    )
    .unwrap();
    c.execute(
        "INSERT INTO records VALUES (?1,'preserved',0,?2,1,0)",
        params![
            key,
            serde_json::to_string(&observation("preserved")).unwrap()
        ],
    )
    .unwrap();
    drop(c);
    let before = bytes(&d);
    assert!(matches!(
        MemoryStore::open(&path, scope()),
        Err(StoreError::UnsupportedSchema { version: 8 })
    ));
    assert_eq!(bytes(&d), before);
    assert_eq!(std::fs::read_dir(d.path()).unwrap().count(), 1);
}

#[test]
fn all_older_schemas_are_refused_without_mutation_or_migration() {
    assert_eq!(SCHEMA_VERSION, 23);
    for version in 1..SCHEMA_VERSION {
        let (d, s) = fixture();
        drop(s);
        db(&d).pragma_update(None, "user_version", version).unwrap();
        let before = bytes(&d);
        assert!(
            matches!(MemoryStore::open(&d.path().join("memory.sqlite"),scope()),Err(StoreError::UnsupportedSchema { version:v }) if v==version)
        );
        assert_eq!(bytes(&d), before);
        assert_eq!(std::fs::read_dir(d.path()).unwrap().count(), 1);
    }
}
