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
fn fixture() -> (TempDir, MemoryStore) {
    let d = tempfile::tempdir().unwrap();
    let s = MemoryStore::acquire(&d.path().join("memory.sqlite"), &locator(), None).unwrap();
    (d, s)
}
fn db(d: &TempDir) -> Connection {
    Connection::open(d.path().join("memory.sqlite")).unwrap()
}
fn target(s: &MemoryStore, id: &str, body: &str) -> AdmissionTarget {
    let scope = s.scope();
    let anchor = AdmissionAnchor {
        agent_id: scope.agent_id.clone(),
        native_store_id: scope.native_store_id.clone(),
        session_key: scope.session_key.clone(),
        session_id: scope.session_id.clone(),
        native_generation: scope.native_generation.clone(),
        entry_id: "native-user-anchor".into(),
        sequence: Some(999),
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
            anchor: anchor.clone(),
            logical_turn_id: "logical".into(),
            role: AdmissionRole::User,
        },
        terminal: anchor,
        delivered_messages_digest: DeliveredMessageDigest {
            scheme: DeliveredMessageDigestScheme::DeliveredMessagesJsonV1Sha256,
            value: format!("{:x}", hash.finalize()),
        },
    }
}
fn capture(s: &mut MemoryStore, id: &str) {
    capture_body(
        s,
        id,
        "[{\"role\":\"user\",\"content\":\"hello\"},{\"role\":\"assistant\",\"content\":\"\"}]",
    );
}
fn capture_body(s: &mut MemoryStore, id: &str, body: &str) {
    let t = target(s, id, body);
    s.capture_turn(&t, CAPTURE_FORMAT, body).unwrap();
}
fn observer(s: &MemoryStore, window: u64) -> ObserverInput {
    s.prepare_observer(window, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .unwrap()
}
fn reflector(s: &MemoryStore, window: u64, limit: usize) -> ReflectorInput {
    s.prepare_reflector(window, limit, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .unwrap()
}
fn metadata() -> RecordMetadata {
    RecordMetadata {
        source_time: EvidenceTime::Unknown,
        event_time: EvidenceTime::Unknown,
        importance: Importance::Medium,
        proposed_classification: Classification::NotConfigured,
        admitted_classification: Classification::NotConfigured,
        policy_revision: None,
        explanation: None,
    }
}
fn observation(id: &str, p: &ObserverInput, indices: &[usize]) -> MemoryRecord {
    MemoryRecord {
        id: id.into(),
        text: "ordinary observation".into(),
        metadata: metadata(),
        derivation: Derivation::Observation {
            sources: indices
                .iter()
                .map(|i| p.messages[*i].binding.source.clone())
                .collect(),
        },
    }
}
fn reflection(id: &str, parents: &[&str]) -> MemoryRecord {
    MemoryRecord {
        id: id.into(),
        text: "reflection".into(),
        metadata: metadata(),
        derivation: Derivation::Reflection {
            observation_ids: parents.iter().map(|id| (*id).into()).collect(),
        },
    }
}
fn counts(d: &TempDir) -> Vec<i64> {
    [
        "records",
        "sources",
        "edges",
        "source_bindings",
        "record_positions",
    ]
    .iter()
    .map(|table| {
        db(d)
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
            .unwrap()
    })
    .collect()
}

#[test]
fn projection_state_is_one_current_metadata_view_without_payload_hydration() {
    let (d, mut s) = fixture();
    let fresh = s.read_projection_state().unwrap();
    assert_eq!(fresh.scope, *s.scope());
    assert_eq!(
        fresh.checkpoint,
        ProcessingCheckpoint {
            start: 0,
            current: 0
        }
    );
    assert_eq!(fresh.snapshot.cut, 0);
    assert!(fresh.snapshot.active.is_empty());
    assert_eq!(fresh.observer.revision, 0);
    assert_eq!(fresh.reflector.revision, 0);
    capture(&mut s, "A");
    let captured = s.read_projection_state().unwrap();
    assert_eq!(captured.snapshot.cut, 1);
    assert_eq!(captured.observer, fresh.observer);
    assert_eq!(captured.checkpoint, fresh.checkpoint);
    let input = observer(&s, 0);
    s.commit_observer("A", &input, &[observation("one", &input, &[0])])
        .unwrap();
    s.commit_reflector("clean-empty", &reflector(&s, 0, 64), &[])
        .unwrap();
    let committed = s.read_projection_state().unwrap();
    assert_eq!(committed.snapshot.cut, 3);
    assert_eq!(committed.checkpoint.current, 1);
    assert_eq!(
        committed.observer,
        s.read_stage_progress(0, Stage::Observer).unwrap()
    );
    assert_eq!(
        committed.reflector,
        s.read_stage_progress(0, Stage::Reflector).unwrap()
    );
    assert!(committed
        .reflector
        .last_result
        .as_ref()
        .unwrap()
        .record_ids
        .is_empty());
    assert_eq!(
        committed.snapshot,
        s.read_active_memory_snapshot(0).unwrap()
    );
    capture(&mut s, "B");
    let later = s.read_projection_state().unwrap();
    assert_eq!(later.snapshot.cut, 4);
    assert_eq!(later.observer, committed.observer);
    assert_eq!(later.reflector, committed.reflector);
    assert_eq!(later.snapshot.active, committed.snapshot.active);
    // These are protected bodies, not metadata needed by this operation.
    db(&d).execute_batch("UPDATE records SET payload='not json'; UPDATE admission_targets SET messages_json='not json',payload='not json'; UPDATE sources SET binding='not json'").unwrap();
    let bytes = std::fs::read(d.path().join("memory.sqlite")).unwrap();
    assert_eq!(s.read_projection_state().unwrap(), later);
    assert_eq!(
        std::fs::read(d.path().join("memory.sqlite")).unwrap(),
        bytes
    );
    assert!(s.read_window_memory(0, 64, 65536, 2097152).is_err());
    MemoryStore::reset_locator(&d.path().join("memory.sqlite"), &locator()).unwrap();
    let reset = s.read_projection_state().unwrap();
    assert_eq!(
        reset.checkpoint,
        ProcessingCheckpoint {
            start: 4,
            current: 4
        }
    );
    assert!(reset.snapshot.active.is_empty());
    assert_eq!(reset.snapshot.cut, 4);
    assert_eq!(reset.observer.revision, 0);
    assert_eq!(reset.reflector.revision, 0);
    assert_eq!(
        s.read_stage_progress(0, Stage::Observer).unwrap(),
        committed.observer
    );
    assert_eq!(
        s.read_stage_progress(0, Stage::Reflector).unwrap(),
        committed.reflector
    );
    assert_eq!(
        s.read_active_memory_snapshot(0).unwrap().active,
        committed.snapshot.active
    );
    let ro =
        MemoryStore::open_managed_read_only(&d.path().join("memory.sqlite"), s.scope().clone())
            .unwrap();
    assert_eq!(ro.read_projection_state().unwrap(), reset);
    s.retire().unwrap();
    assert_eq!(ro.read_projection_state(), Err(StoreError::RetiredScope));
}

#[test]
fn projection_state_refuses_incomplete_or_corrupt_metadata_and_unmanaged_scope() {
    for mutation in [
        "DELETE FROM stage_progress WHERE stage='observer'",
        "DELETE FROM stage_progress WHERE stage='reflector'",
        "UPDATE scopes SET processed_through=0",
        "UPDATE stage_progress SET cursor='{}' WHERE stage='reflector'",
        "UPDATE stage_progress SET last_result='{}' WHERE stage='observer'",
        "UPDATE records SET admitted_classification='{}'",
        "UPDATE record_positions SET bounds='{}'",
    ] {
        let (d, mut s) = fixture();
        capture(&mut s, "A");
        let input = observer(&s, 0);
        s.commit_observer("A", &input, &[observation("one", &input, &[0])])
            .unwrap();
        db(&d).execute_batch(mutation).unwrap();
        assert!(s.read_projection_state().is_err(), "{mutation}");
    }
    let (d, s) = fixture();
    let unmanaged = MemoryStore::open(&d.path().join("plain.sqlite"), s.scope().clone()).unwrap();
    assert!(unmanaged.read_projection_state().is_err());
    for key in ["session", "lineage", "generation"] {
        let mut scope = s.scope().clone();
        match key {
            "session" => scope.session_id = "foreign".into(),
            "lineage" => scope.lineage_id = "foreign".into(),
            _ => scope.native_generation = Some("foreign".into()),
        }
        assert!(
            MemoryStore::open_managed_read_only(&d.path().join("memory.sqlite"), scope).is_err()
        );
    }
}

#[test]
fn window_memory_is_complete_creation_ordered_and_keeps_old_windows_after_reset() {
    let (d, mut s) = fixture();
    let empty = s.read_window_memory(0, 64, 65536, 2097152).unwrap();
    assert_eq!(empty.processing_start, 0);
    assert_eq!(empty.revision, 0);
    assert!(empty.records.is_empty());
    assert!(s.read_window_memory(1, 64, 65536, 2097152).is_err());
    capture(&mut s, "A");
    let a = observer(&s, 0);
    s.append(1, &[observation("legacy", &a, &[0])]).unwrap();
    let mut z = observation("z", &a, &[1, 0]);
    z.text = "unchanged \\\"text\\\" and metadata".into();
    z.metadata.event_time = EvidenceTime::UnixMillis(i64::MIN);
    z.metadata.explanation = Some("retain explanation".into());
    let a_record = observation("a", &a, &[1]);
    s.commit_observer("A", &a, &[z.clone(), a_record.clone()])
        .unwrap();
    let reflected = reflection("reflection", &["z"]);
    s.commit_reflector("R", &reflector(&s, 0, 64), &[reflected.clone()])
        .unwrap();
    let read = s.read_window_memory(0, 64, 65536, 2097152).unwrap();
    assert_eq!(
        read.records
            .iter()
            .map(|r| r.record.clone())
            .collect::<Vec<_>>(),
        vec![z.clone(), a_record, reflected]
    );
    assert_eq!(
        read.records[0].coordinate,
        CreationCoordinate {
            revision: 3,
            ordinal: 0
        }
    );
    assert_eq!(
        read.records[1].coordinate,
        CreationCoordinate {
            revision: 3,
            ordinal: 1
        }
    );
    assert_eq!(
        read.records[2].coordinate,
        CreationCoordinate {
            revision: 4,
            ordinal: 0
        }
    );
    assert_eq!(
        read.records[0].bounds,
        s.get_record_position("z").unwrap().unwrap().1
    );
    let domain = b"om-window-memory-content-v1";
    let payload = serde_json::to_vec(&z).unwrap();
    let mut digest = Sha256::new();
    for value in [domain.as_slice(), payload.as_slice()] {
        digest.update((value.len() as u64).to_be_bytes());
        digest.update(value);
    }
    assert_eq!(
        read.records[0].content_digest,
        format!("{:x}", digest.finalize())
    );
    MemoryStore::reset_locator(&d.path().join("memory.sqlite"), &locator()).unwrap();
    assert_eq!(s.read_checkpoint().unwrap().start, 1);
    assert!(s
        .read_window_memory(1, 64, 65536, 2097152)
        .unwrap()
        .records
        .is_empty());
    capture(&mut s, "B");
    let b = observer(&s, 1);
    s.commit_observer("B", &b, &[observation("new", &b, &[0])])
        .unwrap();
    assert_eq!(
        read.records.len(),
        3,
        "later arrivals do not alter the returned snapshot"
    );
    assert_eq!(
        s.read_window_memory(0, 64, 65536, 2097152).unwrap().records,
        read.records
    );
    assert_eq!(
        s.read_window_memory(1, 64, 65536, 2097152).unwrap().records[0]
            .record
            .id,
        "new"
    );
    let ro =
        MemoryStore::open_managed_read_only(&d.path().join("memory.sqlite"), s.scope().clone())
            .unwrap();
    assert_eq!(
        ro.read_window_memory(0, 64, 65536, 2097152)
            .unwrap()
            .records,
        read.records
    );
    s.retire().unwrap();
    assert_eq!(
        ro.read_window_memory(0, 64, 65536, 2097152),
        Err(StoreError::RetiredScope)
    );
}

#[test]
fn window_memory_count_text_and_complete_encoding_overflow_refuse_without_progress() {
    let (_d, mut s) = fixture();
    capture(&mut s, "A");
    let a = observer(&s, 0);
    s.commit_observer(
        "A",
        &a,
        &[observation("one", &a, &[0]), observation("two", &a, &[1])],
    )
    .unwrap();
    let before = s.read_checkpoint().unwrap();
    let result = s.read_window_memory(0, 2, 65536, 2097152).unwrap();
    let bytes = serde_json::to_vec(&result).unwrap().len();
    let text = result.records.iter().map(|r| r.record.text.len()).sum();
    assert_eq!(s.read_window_memory(0, 2, text, bytes).unwrap(), result);
    for limits in [
        (1, 65536, 2097152),
        (2, text - 1, 2097152),
        (2, 65536, bytes - 1),
    ] {
        assert_eq!(
            s.read_window_memory(0, limits.0, limits.1, limits.2),
            Err(StoreError::Validation(ValidationError::RequestTooLarge))
        );
    }
    for limits in [
        (0, 65536, 2097152),
        (65, 65536, 2097152),
        (64, 0, 2097152),
        (64, 65537, 2097152),
        (64, 65536, 0),
        (64, 65536, 2097153),
    ] {
        assert!(s
            .read_window_memory(0, limits.0, limits.1, limits.2)
            .is_err());
    }
    assert_eq!(s.read_checkpoint().unwrap(), before);
    capture(&mut s, "B");
    let b = observer(&s, 0);
    let records = (0..63)
        .map(|i| observation(&format!("extra-{i}"), &b, &[0]))
        .collect::<Vec<_>>();
    s.commit_observer("B", &b, &records).unwrap();
    assert_eq!(
        s.read_window_memory(0, 64, 65536, 2097152),
        Err(StoreError::Validation(ValidationError::RequestTooLarge))
    );
    // Aggregate text across different stage commits is also a whole-window bound.
    let (_d, mut s) = fixture();
    for i in 0..2 {
        capture(&mut s, &format!("C{i}"));
        let a = observer(&s, 0);
        let mut r = observation(&format!("large-{i}"), &a, &[0]);
        r.text = "x".repeat(40000);
        s.commit_observer(&format!("C{i}"), &a, &[r]).unwrap();
    }
    assert_eq!(
        s.read_window_memory(0, 64, 65536, 2097152),
        Err(StoreError::Validation(ValidationError::RequestTooLarge))
    );
}

#[test]
fn window_memory_refuses_corrupt_records_coordinates_positions_and_windows() {
    for mutation in [
        "DELETE FROM stage_progress WHERE stage='reflector'",
        "UPDATE records SET payload='{}'",
        "UPDATE records SET payload=hex(zeroblob(524289))",
        "UPDATE records SET payload=replace(payload,'one','foreign')",
        "UPDATE records SET kind=1",
        "UPDATE records SET created_revision=99",
        "PRAGMA ignore_check_constraints=ON; UPDATE records SET append_ordinal=-1",
        "UPDATE record_positions SET bounds='{}'",
        "UPDATE record_positions SET bounds=json_set(bounds,'$.start.segment',0)",
    ] {
        let (d, mut s) = fixture();
        capture(&mut s, "A");
        let a = observer(&s, 0);
        s.commit_observer("A", &a, &[observation("one", &a, &[0])])
            .unwrap();
        db(&d).execute_batch(mutation).unwrap();
        assert!(
            s.read_window_memory(0, 64, 65536, 2097152).is_err(),
            "{mutation}"
        );
    }
}

#[test]
fn exact_raw_messages_metadata_and_separate_typed_non_native_origin() {
    let (d, mut s) = fixture();
    let raw = r#"[ {"role":"user", "timestamp":123,"x":1,"x":2,"opaque":"\u0061"}, {"role":"assistant","content":"","timestamp":1.5}, {"timestamp":"no"}, {"timestamp":-4}, {"timestamp":9223372036854775808} ]"#;
    capture_body(&mut s, "A", raw);
    let p = observer(&s, 0);
    let exact: Vec<&serde_json::value::RawValue> = serde_json::from_str(raw).unwrap();
    assert_eq!(p.messages.len(), 5);
    for (i, (message, raw)) in p.messages.iter().zip(exact).enumerate() {
        assert_eq!(message.raw_json, raw.get());
        assert_eq!(message.binding.source.parent_entry_id, None);
        assert_eq!(message.binding.source.sequence, None);
        assert_eq!(
            message.position,
            SourcePosition {
                segment: 1,
                item: 1,
                message: i as u64,
                fragment: 0
            }
        );
        assert!(message.binding.source.entry_id.starts_with("accepted:"));
        assert_ne!(
            message.binding.source.entry_id,
            p.target.admission.anchor.entry_id
        );
        assert_eq!(
            message.binding.origin,
            AcceptedOrigin::AcceptedDelivery {
                advancement_id: "A".into(),
                captured_revision: 1,
                message_index: i as u64,
                message_digest: message.binding.source.content_digest.clone()
            }
        );
    }
    assert_eq!(
        p.messages[0].binding.source.timestamp,
        EvidenceTime::UnixMillis(123)
    );
    assert_eq!(
        p.messages[1].binding.source.timestamp,
        EvidenceTime::Unknown
    );
    assert_eq!(
        p.messages[2].binding.source.timestamp,
        EvidenceTime::Unknown
    );
    assert_eq!(
        p.messages[3].binding.source.timestamp,
        EvidenceTime::UnixMillis(-4)
    );
    assert_eq!(
        p.messages[4].binding.source.timestamp,
        EvidenceTime::Unknown
    );
    let record = observation("o", &p, &[3, 0]);
    s.commit_observer("oa", &p, &[record]).unwrap();
    assert_eq!(
        s.get_source_binding(&p.messages[0].binding.source.entry_id)
            .unwrap(),
        Some(p.messages[0].binding.clone())
    );
    assert_eq!(s.get_source_binding("native-user-anchor").unwrap(), None);
    assert_eq!(
        s.get_record_position("o").unwrap(),
        Some((
            0,
            SourceBounds {
                start: p.messages[0].position,
                end: p.messages[3].position
            }
        ))
    );
    let saved = reflector(&s, 0, 64);
    assert_eq!(saved.observations.len(), 1);
    s.commit_reflector("r", &saved, &[reflection("r", &["o"])])
        .unwrap();
    assert_eq!(
        s.get_record_position("r").unwrap(),
        s.get_record_position("o").unwrap()
    );
    assert!(s.get_record_position("r").unwrap().unwrap().1.end.item < s.revision().unwrap());
    assert_eq!(
        db(&d)
            .query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| r
                .get::<_, i64>(
                0
            ))
            .unwrap(),
        0
    );
    // Normalizing opaque bytes changes the source identity, even with reused native anchors.
    let normalized = "[{\"role\":\"user\",\"timestamp\":123,\"x\":2,\"opaque\":\"a\"}]";
    capture_body(&mut s, "B", normalized);
    assert_ne!(
        observer(&s, 0).messages[0].binding.source.entry_id,
        p.messages[0].binding.source.entry_id
    );
}
#[test]
fn a_prepared_b_captured_a_saved_and_real_next_capture_after_revision_gaps() {
    let (_d, mut s) = fixture();
    capture(&mut s, "A");
    let a = observer(&s, 0);
    let mut metadata = target(&s, "metadata", "[{}]");
    metadata.terminal.entry_id = "metadata-only".into();
    s.record_admission(1, &metadata).unwrap();
    capture(&mut s, "B");
    let result = s
        .commit_observer("A", &a, &[observation("oa", &a, &[0])])
        .unwrap();
    assert_eq!(result.scope_revision, 4);
    assert_eq!(
        s.read_checkpoint().unwrap(),
        ProcessingCheckpoint {
            start: 0,
            current: 1
        }
    );
    let b = observer(&s, 0);
    assert_eq!(b.captured_revision, 3);
    assert_eq!(b.after_revision, 1);
    let r = reflector(&s, 0, 64);
    s.commit_observer("B", &b, &[]).unwrap();
    s.commit_reflector("R", &r, &[]).unwrap();
    assert!(s
        .prepare_observer(0, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .is_none());
    assert_eq!(s.read_checkpoint().unwrap().current, 3);
}
#[test]
fn clean_empty_examinations_survive_reopen_and_no_input_is_not_a_pass() {
    let (d, mut s) = fixture();
    assert!(s
        .prepare_observer(0, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .is_none());
    assert!(s
        .prepare_reflector(0, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .is_none());
    assert_eq!(
        s.read_stage_progress(0, Stage::Observer).unwrap().revision,
        0
    );
    capture(&mut s, "A");
    let a = observer(&s, 0);
    s.commit_observer("empty", &a, &[]).unwrap();
    capture(&mut s, "B");
    let b = observer(&s, 0);
    s.commit_observer("nonempty", &b, &[observation("o", &b, &[0])])
        .unwrap();
    let r = reflector(&s, 0, 64);
    s.commit_reflector("empty-r", &r, &[]).unwrap();
    let scope = s.scope().clone();
    drop(s);
    let s = MemoryStore::open_managed(&d.path().join("memory.sqlite"), scope).unwrap();
    assert_eq!(
        s.read_stage_progress(0, Stage::Observer).unwrap().revision,
        2
    );
    assert_eq!(
        s.read_stage_progress(0, Stage::Reflector).unwrap().revision,
        1
    );
    assert!(s
        .prepare_observer(0, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .is_none());
    assert!(s
        .prepare_reflector(0, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .is_none());
}
#[test]
fn failed_reflector_never_undoes_observer_and_invalid_outputs_roll_back_every_table() {
    let (d, mut s) = fixture();
    capture(&mut s, "A");
    let a = observer(&s, 0);
    let mut invalid = observation("bad", &a, &[0]);
    invalid.metadata.admitted_classification = Classification::Classified {
        catalog_id: "".into(),
        label_ids: vec!["x".into()],
        basis: ClassificationBasis::Inherited,
        explanation: None,
    };
    let before = counts(&d);
    assert!(s
        .commit_observer("bad", &a, &[observation("would-insert", &a, &[0]), invalid])
        .is_err());
    assert_eq!(counts(&d), before);
    assert_eq!(s.revision().unwrap(), 1);
    assert_eq!(s.read_checkpoint().unwrap().current, 0);
    s.commit_observer("A", &a, &[observation("o", &a, &[0])])
        .unwrap();
    let progress = s.read_stage_progress(0, Stage::Observer).unwrap();
    let r = reflector(&s, 0, 64);
    let before = counts(&d);
    assert!(s
        .commit_reflector(
            "bad",
            &r,
            &[
                reflection("would-insert-r", &["o"]),
                reflection("bad-r", &["missing"])
            ]
        )
        .is_err());
    assert_eq!(counts(&d), before);
    assert_eq!(s.read_stage_progress(0, Stage::Observer).unwrap(), progress);
    assert_eq!(
        s.read_stage_progress(0, Stage::Reflector).unwrap().revision,
        0
    );
    // Failure after inserts and progress update must roll back the entire effect.
    db(&d).execute_batch("CREATE TRIGGER reject_progress BEFORE UPDATE ON scopes BEGIN SELECT RAISE(ABORT,'no'); END").unwrap();
    assert!(s
        .commit_reflector("db-failure", &r, &[reflection("r", &["o"])])
        .is_err());
    assert_eq!(counts(&d), before);
    assert_eq!(
        s.read_stage_progress(0, Stage::Reflector).unwrap().revision,
        0
    );
    db(&d)
        .execute_batch("DROP TRIGGER reject_progress")
        .unwrap();
    s.commit_reflector("ok", &r, &[reflection("r", &["o"])])
        .unwrap();
}
#[test]
fn manifests_cannot_omit_alter_reorder_rebind_or_select_future_targets() {
    let (d, mut s) = fixture();
    capture(&mut s, "A");
    let a = observer(&s, 0);
    let mut mutants = Vec::new();
    let mut p = a.clone();
    p.messages.pop();
    mutants.push(p);
    let mut p = a.clone();
    p.messages.reverse();
    mutants.push(p);
    let mut p = a.clone();
    p.messages[0].raw_json = "{}".into();
    mutants.push(p);
    let mut p = a.clone();
    p.messages[0].binding.source.content_digest = "fake".into();
    mutants.push(p);
    let mut p = a.clone();
    p.messages[0].binding.origin = AcceptedOrigin::AcceptedDelivery {
        advancement_id: "other".into(),
        captured_revision: 1,
        message_index: 0,
        message_digest: "fake".into(),
    };
    mutants.push(p);
    let mut p = a.clone();
    p.captured_revision = 2;
    mutants.push(p);
    let mut p = a.clone();
    p.scope.session_id = "wrong".into();
    mutants.push(p);
    let before = counts(&d);
    for p in mutants {
        assert!(s.commit_observer("bad", &p, &[]).is_err());
        assert_eq!(counts(&d), before);
    }
    let mut output = observation("o", &a, &[0]);
    if let Derivation::Observation { sources } = &mut output.derivation {
        sources[0].parent_entry_id = Some("fabricated-native-parent".into());
    }
    assert!(s.commit_observer("bad-source", &a, &[output]).is_err());
    s.commit_observer(
        "ok",
        &a,
        &[observation("o", &a, &[0]), observation("o2", &a, &[1])],
    )
    .unwrap();
    let r = reflector(&s, 0, 64);
    for i in 0..4 {
        let mut p = r.clone();
        match i {
            0 => {
                p.observations.pop();
            }
            1 => p.observations.reverse(),
            2 => p.observations[0].content_digest = "fake".into(),
            _ => p.observations[0].record.text = "changed".into(),
        }
        assert!(s.commit_reflector("bad-r", &p, &[]).is_err());
    }
    let legacy = observation("legacy", &a, &[0]);
    s.append(s.revision().unwrap(), &[legacy]).unwrap();
    assert!(s
        .commit_reflector("bad-parent", &r, &[reflection("r", &["legacy"])])
        .is_err());
    assert_eq!(s.get_record_position("legacy").unwrap(), None);
    s.commit_reflector("good", &r, &[reflection("r", &["o2"])])
        .unwrap();
}
#[test]
fn last_batch_reconciliation_is_exact_and_older_work_is_stale_not_replayed() {
    let (d, mut s) = fixture();
    capture(&mut s, "A");
    let a = observer(&s, 0);
    let o = observation("o", &a, &[0]);
    let result = s.commit_observer("A", &a, &[o.clone()]).unwrap();
    let before = counts(&d);
    let rev = s.revision().unwrap();
    assert_eq!(s.commit_observer("A", &a, &[o.clone()]).unwrap(), result);
    assert_eq!(s.revision().unwrap(), rev);
    assert_eq!(counts(&d), before);
    let mut changed = o;
    changed.text = "different".into();
    assert!(matches!(
        s.commit_observer("A", &a, &[changed]),
        Err(StoreError::Validation(ValidationError::AdmissionConflict))
    ));
    assert!(matches!(
        s.commit_observer("old-different-id", &a, &[]),
        Err(StoreError::StaleRevision {
            expected: 0,
            actual: 1
        })
    ));
    let r = reflector(&s, 0, 64);
    let record = reflection("r", &["o"]);
    let saved = s.commit_reflector("R", &r, &[record.clone()]).unwrap();
    assert_eq!(s.commit_reflector("R", &r, &[record]).unwrap(), saved);
    assert!(s.commit_reflector("R", &r, &[]).is_err());
    capture(&mut s, "B");
    let b = observer(&s, 0);
    s.commit_observer("B", &b, &[]).unwrap();
    assert!(matches!(
        s.commit_observer("A", &a, &[]),
        Err(StoreError::StaleRevision { .. })
    ));
}
#[test]
fn finite_reflector_pages_freeze_cut_skip_legacy_and_follow_actual_creation_coordinates() {
    let (_d, mut s) = fixture();
    capture(&mut s, "A");
    let a = observer(&s, 0);
    s.append(1, &[observation("legacy", &a, &[0])]).unwrap();
    s.commit_observer(
        "A",
        &a,
        &[observation("a0", &a, &[0]), observation("a1", &a, &[1])],
    )
    .unwrap();
    let all = reflector(&s, 0, 64);
    let mut one = all.clone();
    one.observations.truncate(1);
    let bytes = serde_json::to_string(&one).unwrap().len() + 16;
    let byte_page = s.prepare_reflector(0, 64, bytes).unwrap().unwrap();
    assert_eq!(byte_page.observations.len(), 1);
    assert_eq!(byte_page.observations[0].record.id, "a0");
    let first = reflector(&s, 0, 1);
    assert_eq!(first.observations[0].record.id, "a0");
    let cut = first.upper_revision;
    capture(&mut s, "B");
    let b = observer(&s, 0);
    s.commit_observer("B", &b, &[observation("b", &b, &[0])])
        .unwrap();
    s.commit_reflector("first", &first, &[]).unwrap();
    let second = reflector(&s, 0, 1);
    assert_eq!(second.observations[0].record.id, "a1");
    assert!(second.observations[0].coordinate.revision <= cut);
    s.commit_reflector("second", &second, &[]).unwrap();
    let third = reflector(&s, 0, 64);
    assert_eq!(third.observations.len(), 1);
    assert_eq!(third.observations[0].record.id, "b");
    // Byte-bounded pages stop at the last actual supplied observation.
    let one_size = serde_json::to_string(&third).unwrap().len();
    assert!(one_size < MAX_REFLECTOR_INPUT_BYTES);
    assert!(s.prepare_reflector(0, 64, 1).is_err());
}
#[test]
fn reset_retains_archive_and_late_old_window_results_do_not_corrupt_active_pair() {
    let (d, mut s) = fixture();
    capture(&mut s, "A");
    let a = observer(&s, 0);
    MemoryStore::reset_locator(&d.path().join("memory.sqlite"), &locator()).unwrap();
    assert_eq!(
        s.read_checkpoint().unwrap(),
        ProcessingCheckpoint {
            start: 1,
            current: 1
        }
    );
    capture(&mut s, "B");
    let b = observer(&s, 1);
    s.commit_observer("B", &b, &[observation("new-o", &b, &[0])])
        .unwrap();
    s.commit_observer("late-A", &a, &[observation("old-o", &a, &[0])])
        .unwrap();
    assert!(s
        .prepare_observer(0, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .is_none());
    assert_eq!(
        s.read_checkpoint().unwrap(),
        ProcessingCheckpoint {
            start: 1,
            current: 2
        }
    );
    let old_r = reflector(&s, 0, 64);
    assert_eq!(old_r.observations[0].record.id, "old-o");
    s.commit_reflector("late-r", &old_r, &[reflection("old-r", &["old-o"])])
        .unwrap();
    assert_eq!(
        s.read_checkpoint().unwrap(),
        ProcessingCheckpoint {
            start: 1,
            current: 2
        }
    );
    assert_eq!(reflector(&s, 1, 64).observations[0].record.id, "new-o");
    assert_eq!(s.get_record_position("old-r").unwrap().unwrap().0, 0);
    assert!(s.get_capture("A").unwrap().target.is_some());
    s.retire().unwrap();
    for table in [
        "records",
        "sources",
        "edges",
        "source_bindings",
        "record_positions",
        "stage_progress",
        "admission_targets",
        "scopes",
    ] {
        assert_eq!(
            db(&d)
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            0,
            "{table}"
        );
    }
    assert_eq!(
        s.read_stage_progress(0, Stage::Observer),
        Err(StoreError::RetiredScope)
    );
}
#[test]
fn missing_corrupt_and_unsupported_progress_refuses_and_never_reinitializes_on_reopen() {
    for mutation in ["DELETE FROM stage_progress WHERE stage='observer'", "UPDATE stage_progress SET cursor='{}' WHERE stage='observer'", "UPDATE stage_progress SET cursor='{\"stage\":\"observer\",\"captured_revision\":1}' WHERE stage='observer'"] {
        let (d,s)=fixture(); let scope=s.scope().clone();db(&d).execute_batch(mutation).unwrap();
        assert!(s.prepare_observer(0,MAX_STAGE_INPUT_BYTES).is_err()); drop(s);
        let s=MemoryStore::acquire(&d.path().join("memory.sqlite"),&locator(),None).unwrap();
        assert_eq!(s.scope(),&scope);assert!(s.prepare_observer(0,MAX_STAGE_INPUT_BYTES).is_err());
        assert!(MemoryStore::reset_locator(&d.path().join("memory.sqlite"),&locator()).is_err());
    }
    for version in 1..SCHEMA_VERSION {
        let (d, s) = fixture();
        drop(s);
        db(&d).pragma_update(None, "user_version", version).unwrap();
        let path = d.path().join("memory.sqlite");
        let before = std::fs::read(&path).unwrap();
        assert!(
            matches!(MemoryStore::acquire(&path,&locator(),None),Err(StoreError::UnsupportedSchema {version:v}) if v==version)
        );
        assert_eq!(std::fs::read(path).unwrap(), before);
    }
    let (d, mut s) = fixture();
    capture(&mut s, "A");
    db(&d)
        .execute("UPDATE admission_targets SET messages_json='[{}]'", [])
        .unwrap();
    assert_eq!(
        s.prepare_observer(0, MAX_STAGE_INPUT_BYTES),
        Err(StoreError::InvalidStoredData)
    );
}
#[test]
fn bounded_complete_turns_fail_closed_and_busy_paths_fail_without_waiting() {
    let (d, mut s) = fixture();
    capture(&mut s, "A");
    assert!(s.prepare_observer(0, 1).is_err());
    assert!(s.prepare_observer(0, 0).is_err());
    assert!(s.prepare_observer(0, MAX_STAGE_INPUT_BYTES + 1).is_err());
    for limit in [0, MAX_REFLECTOR_RECORDS + 1] {
        assert!(s
            .prepare_reflector(0, limit, MAX_REFLECTOR_INPUT_BYTES)
            .is_err());
    }
    let a = observer(&s, 0);
    let mut records = Vec::new();
    for i in 0..65 {
        records.push(observation(&format!("o{i}"), &a, &[0]));
    }
    assert!(s.commit_observer("too-many", &a, &records).is_err());
    let mut huge = observation("huge", &a, &[0]);
    huge.text = "x".repeat(MAX_APPEND_TEXT_BYTES + 1);
    assert!(s.commit_observer("too-large", &a, &[huge]).is_err());
    assert_eq!(
        s.read_stage_progress(0, Stage::Observer).unwrap().revision,
        0
    );
    let c = db(&d);
    c.execute_batch("BEGIN EXCLUSIVE").unwrap();
    let now = std::time::Instant::now();
    assert!(s.prepare_observer(0, MAX_STAGE_INPUT_BYTES).is_err());
    assert!(s.commit_observer("busy", &a, &[]).is_err());
    assert!(MemoryStore::open_managed(&d.path().join("memory.sqlite"), s.scope().clone()).is_err());
    assert!(read_existing_admission(&d.path().join("memory.sqlite"), s.scope(), "A").is_err());
    assert!(now.elapsed() < std::time::Duration::from_millis(200));
    c.execute_batch("ROLLBACK").unwrap();
    // A valid batch's escaped IDs may exceed 128 KiB in the saved result.
    let records = (0..64)
        .map(|i| observation(&format!("id{i}{}", "\0".repeat(900)), &a, &[0]))
        .collect::<Vec<_>>();
    s.commit_observer("not-busy", &a, &records).unwrap();
    assert_eq!(
        s.read_stage_progress(0, Stage::Observer)
            .unwrap()
            .last_result
            .unwrap()
            .record_ids
            .len(),
        64
    );
}
#[test]
fn complete_turn_expansion_refuses_without_skipping_and_reflector_cut_is_immutable() {
    let (_d, mut s) = fixture();
    capture(&mut s, "A");
    let a = observer(&s, 0);
    s.commit_observer("A", &a, &[observation("o", &a, &[0])])
        .unwrap();
    let r = reflector(&s, 0, 64);
    capture(&mut s, "B");
    let b = observer(&s, 0);
    s.commit_observer("B", &b, &[observation("later", &b, &[1])])
        .unwrap();
    s.commit_reflector("old-cut", &r, &[]).unwrap();
    let later = reflector(&s, 0, 64);
    assert_eq!(later.observations.len(), 1);
    assert_eq!(later.observations[0].record.id, "later");
    let before = s.read_stage_progress(0, Stage::Observer).unwrap();
    // Capture fits its bound, but repeating the typed advancement ID over a
    // complete 4096-message manifest cannot fit the presentation bound.
    let body = format!("[{}]", vec!["{}"; MAX_CAPTURE_MESSAGES].join(","));
    capture_body(&mut s, &"\\\"".repeat(500), &body);
    capture(&mut s, "after-unsupported");
    assert_eq!(
        s.prepare_observer(0, MAX_STAGE_INPUT_BYTES),
        Err(StoreError::Validation(ValidationError::RequestTooLarge))
    );
    assert_eq!(s.read_stage_progress(0, Stage::Observer).unwrap(), before);
    assert!(s.get_capture("after-unsupported").unwrap().target.is_some());
}
#[test]
fn source_binding_and_position_corruption_are_not_origin_or_zero_fallbacks() {
    let (d, mut s) = fixture();
    capture(&mut s, "A");
    let a = observer(&s, 0);
    s.commit_observer("A", &a, &[observation("o", &a, &[0])])
        .unwrap();
    db(&d)
        .execute("UPDATE source_bindings SET origin='{}'", [])
        .unwrap();
    assert!(s
        .get_source_binding(&a.messages[0].binding.source.entry_id)
        .is_err());
    assert!(s
        .prepare_reflector(0, 64, MAX_REFLECTOR_INPUT_BYTES)
        .is_err());
    db(&d).execute("UPDATE record_positions SET bounds=?1",params!["{\"start\":{\"segment\":0,\"item\":0,\"message\":0,\"fragment\":0},\"end\":{\"segment\":0,\"item\":0,\"message\":0,\"fragment\":0}}"]).unwrap();
    assert!(s.get_record_position("o").is_err());
    assert!(s
        .prepare_reflector(0, 64, MAX_REFLECTOR_INPUT_BYTES)
        .is_err());
}
