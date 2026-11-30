use om_core::{
    admission::*, index::*, membership::*, memory_render::*, projection::*, records::*, store::*,
};
use rusqlite::Connection;
use sha2::{Digest, Sha256};
use tempfile::TempDir;

// Same real managed-capture/stage fixtures as stage_progress_contract and
// maintenance_contract. No native-reader mock or host authorization assertion.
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
    let s = MemoryStore::acquire(
        &d.path().join("memory.sqlite"),
        &locator(),
        Some("generation".into()),
    )
    .unwrap();
    (d, s)
}
fn db(d: &TempDir) -> Connection {
    Connection::open(d.path().join("memory.sqlite")).unwrap()
}
fn capture(s: &mut MemoryStore, id: &str) {
    let body = "[{\"role\":\"user\",\"content\":\"hello\"},{\"role\":\"assistant\",\"content\":\"answer\"}]";
    let scope = s.scope();
    let first = AdmissionAnchor {
        agent_id: scope.agent_id.clone(),
        native_store_id: scope.native_store_id.clone(),
        session_key: scope.session_key.clone(),
        session_id: scope.session_id.clone(),
        native_generation: scope.native_generation.clone(),
        entry_id: format!("{id}-user"),
        sequence: Some(999),
        effective_parent_id: None,
        message_position: None,
        idempotency_key: None,
    };
    let mut last = first.clone();
    last.entry_id = format!("{id}-terminal");
    last.effective_parent_id = Some(first.entry_id.clone());
    let mut hash = Sha256::new();
    hash.update(b"om-delivered-messages-json-v1\0");
    hash.update(body.as_bytes());
    s.capture_turn(
        &AdmissionTarget {
            advancement_id: id.into(),
            owner: AdmissionOwner {
                engine_id: "engine".into(),
                plugin_id: Some("configured-plugin".into()),
            },
            admission: UserAdmission {
                anchor: first,
                logical_turn_id: id.into(),
                role: AdmissionRole::User,
            },
            terminal: last,
            delivered_messages_digest: DeliveredMessageDigest {
                scheme: DeliveredMessageDigestScheme::DeliveredMessagesJsonV1Sha256,
                value: format!("{:x}", hash.finalize()),
            },
        },
        CAPTURE_FORMAT,
        body,
    )
    .unwrap();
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
fn observe(s: &mut MemoryStore, tag: &str, ids: &[&str]) {
    capture(s, tag);
    let window = s.read_checkpoint().unwrap().start;
    let input = s
        .prepare_observer(window, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .unwrap();
    let records = ids
        .iter()
        .enumerate()
        .map(|(i, id)| MemoryRecord {
            id: (*id).into(),
            text: format!("protected body {id}"),
            metadata: metadata(),
            derivation: Derivation::Observation {
                sources: vec![input.messages[i % 2].binding.source.clone()],
            },
        })
        .collect::<Vec<_>>();
    s.commit_observer(tag, &input, &records).unwrap();
}
fn reflect(s: &mut MemoryStore) {
    let window = s.read_checkpoint().unwrap().start;
    let input = s
        .prepare_reflector(window, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .unwrap();
    s.commit_reflector("clean-empty", &input, &[]).unwrap();
}
fn request(s: &mut MemoryStore, id: &str, predecessor: Option<ProjectionHead>) -> SaveProjection {
    let state = s.read_projection_state().unwrap();
    let bodies = state
        .snapshot
        .active
        .iter()
        .map(|p| BoundRecord {
            header: p.header.clone(),
            record: s.get(&p.header.id).unwrap().unwrap(),
        })
        .collect();
    let mut ordinal = 0;
    let turns = s
        .list_admissions(state.checkpoint.start, 64)
        .unwrap()
        .targets
        .into_iter()
        .filter(|t| t.recorded_revision <= state.checkpoint.current)
        .map(|t| {
            let entries = [&t.target.admission.anchor, &t.target.terminal]
                .into_iter()
                .map(|anchor| {
                    ordinal += 1;
                    ProjectionSourceEntry {
                        entry_id: anchor.entry_id.clone(),
                        effective_parent_id: anchor.effective_parent_id.clone(),
                        visible_ordinal: ordinal,
                        complete_message_sha256: "a".repeat(64),
                    }
                })
                .collect();
            ProjectionCapturedTurn {
                advancement_id: t.target.advancement_id,
                recorded_revision: t.recorded_revision,
                delivered_messages_digest: t.target.delivered_messages_digest,
                entries,
            }
        })
        .collect::<Vec<_>>();
    let source = ProjectionSourceBinding {
        reader_profile: "fixture-reader-v1".into(),
        reader_start: ReaderStartMode::Transcript,
        selected_terminal_cursor: "opaque-selected-terminal-cursor".into(),
        selected_terminal_entry_id: turns
            .last()
            .unwrap()
            .entries
            .last()
            .unwrap()
            .entry_id
            .clone(),
        selected_prefix_message_count: ordinal as usize,
        expected_owner: AdmissionOwner {
            engine_id: "engine".into(),
            plugin_id: Some("configured-plugin".into()),
        },
        selected_turn_count: turns.len(),
        turns,
    };
    SaveProjection {
        selection_id: id.into(),
        expected_predecessor: predecessor,
        state,
        bodies,
        source,
        policy_binding: "policy-binding-v1".into(),
    }
}
fn manifest_count(d: &TempDir) -> i64 {
    db(d)
        .query_row("SELECT count(*) FROM projection_manifests", [], |r| {
            r.get(0)
        })
        .unwrap()
}
fn selected_head(s: &MemoryStore) -> ProjectionHead {
    s.read_selected_projection().unwrap().selected.unwrap().head
}

#[test]
fn saved_s1_survives_reopen_new_capture_vector_and_later_p2_without_side_effects() {
    let (d, mut s) = fixture();
    observe(&mut s, "A", &["one", "two"]);
    reflect(&mut s);
    let req = request(&mut s, "S1", None);
    let rendering = render_current_memory(&CapturedMemoryInput {
        snapshot: req.state.snapshot.clone(),
        bodies: req.bodies.clone(),
    })
    .unwrap();
    capture(&mut s, "B"); // unrelated new source work is compatible with the saved cut
    let header = req.state.snapshot.active[0].header.clone();
    let digest = |domain: &str, bytes: &[u8]| {
        let mut h = Sha256::new();
        h.update(domain.as_bytes());
        h.update([0]);
        h.update(bytes);
        format!("{domain}-sha256:{:x}", h.finalize())
    };
    s.put_vectors(
        &VectorSpace {
            format_version: 1,
            protocol: VECTOR_PROTOCOL.into(),
            provider: "synthetic".into(),
            model: "model".into(),
            profile_version: "operator-v1".into(),
            dimensions: 2,
            endpoint_digest: digest(
                "om-embedding-endpoint-v1",
                b"https://example.invalid/v1/embeddings",
            ),
            text_recipe: VECTOR_TEXT_RECIPE.into(),
        },
        &[VectorInput {
            header,
            input_digest: digest("om-embedding-input-v1", b"synthetic"),
            values: vec![1.0, 0.0],
        }],
    )
    .unwrap();
    let before = s.read_projection_state().unwrap();
    let revision = s.revision().unwrap();
    let receipt = s.save_projection(&req).unwrap();
    assert!(!receipt.duplicate && receipt.still_selected);
    assert_eq!(s.revision().unwrap(), revision);
    assert_eq!(s.read_projection_state().unwrap(), before);
    let saved = s.read_selected_projection().unwrap().selected.unwrap();
    assert_eq!(saved.manifest.state, req.state);
    assert_eq!(saved.manifest.rendering.text_sha256, rendering.text_sha256);
    assert_eq!(
        saved.manifest.rendering.emitted_bytes,
        rendering.emitted_bytes
    );
    assert_eq!(
        saved.manifest.rendering.selected_ids,
        rendering.selected_ids
    );
    let raw: String = db(&d)
        .query_row("SELECT manifest FROM projection_manifests", [], |r| {
            r.get(0)
        })
        .unwrap();
    for forbidden in [
        "protected body",
        "messages_json",
        "raw_json",
        "# Session observational memory",
    ] {
        assert!(!raw.contains(forbidden));
    }
    let scope = s.scope().clone();
    drop(s);
    let mut s = MemoryStore::open_managed(&d.path().join("memory.sqlite"), scope.clone()).unwrap();
    assert_eq!(
        s.read_selected_projection().unwrap().selected,
        Some(saved.clone())
    );
    let p2 = s
        .prepare_observer(0, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .unwrap();
    s.commit_observer(
        "B",
        &p2,
        &[MemoryRecord {
            id: "later".into(),
            text: "later body".into(),
            metadata: metadata(),
            derivation: Derivation::Observation {
                sources: vec![p2.messages[0].binding.source.clone()],
            },
        }],
    )
    .unwrap();
    assert_ne!(
        s.read_projection_state().unwrap().snapshot,
        req.state.snapshot
    );
    assert_eq!(
        s.read_selected_projection().unwrap().selected,
        Some(saved.clone())
    );
    assert!(s
        .save_projection(&SaveProjection {
            selection_id: "stale".into(),
            expected_predecessor: Some(receipt.head.clone()),
            ..req.clone()
        })
        .is_err());
    let duplicate = s.save_projection(&req).unwrap();
    assert!(duplicate.duplicate && duplicate.still_selected);
    // Metadata reconstruction does not acquire record, source, vector or capture bodies.
    db(&d).execute_batch("UPDATE records SET payload='not json'; UPDATE sources SET binding='not json'; UPDATE admission_targets SET messages_json='not json'; UPDATE vectors SET vector_bytes=x'ff'").unwrap();
    let ro = MemoryStore::open_managed_read_only(&d.path().join("memory.sqlite"), scope).unwrap();
    assert_eq!(ro.read_selected_projection().unwrap().selected, Some(saved));
    let blocker = db(&d);
    blocker.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(ro.read_selected_projection().is_ok());
    assert!(s.save_projection(&req).is_err());
}

#[test]
fn independent_cas_idempotency_old_redelivery_and_two_competing_handles() {
    let (d, mut s) = fixture();
    observe(&mut s, "A", &["one"]);
    let first = request(&mut s, "S1", None);
    let expected_request_digest = projection_request_digest(&first).unwrap();
    assert!(s
        .read_saved_projection("S1", &expected_request_digest)
        .unwrap()
        .is_none());
    let a = s.save_projection(&first).unwrap();
    assert_eq!(
        s.read_saved_projection("S1", &expected_request_digest)
            .unwrap()
            .unwrap()
            .head,
        a.head
    );
    let mut second = request(&mut s, "S2", Some(a.head.clone()));
    let mut competitor =
        MemoryStore::open_managed(&d.path().join("memory.sqlite"), s.scope().clone()).unwrap();
    let other = SaveProjection {
        selection_id: "competing".into(),
        ..second.clone()
    };
    let b = s.save_projection(&second).unwrap();
    assert!(competitor.save_projection(&other).is_err());
    assert_eq!(manifest_count(&d), 2);
    assert_eq!(selected_head(&s), b.head);
    let old = s.save_projection(&first).unwrap();
    assert!(old.duplicate && !old.still_selected);
    assert_eq!(selected_head(&s), b.head);
    second.policy_binding = "changed".into();
    assert!(s.save_projection(&second).is_err());
    assert!(s
        .save_projection(&SaveProjection {
            selection_id: "wrong-predecessor".into(),
            ..first.clone()
        })
        .is_err());
    assert_eq!(manifest_count(&d), 2);
    assert!(s
        .read_saved_projection("S1", &projection_request_digest(&first).unwrap())
        .unwrap()
        .is_some());
    assert!(s.read_saved_projection("S1", &"0".repeat(64)).is_err());
}

#[test]
fn clean_empty_progress_and_selected_whole_prefix_keep_exact_cursors() {
    let (_d, mut s) = fixture();
    observe(&mut s, "A", &[]);
    observe(&mut s, "B", &[]);
    let mut req = request(&mut s, "empty", None);
    req.source.selected_turn_count = 1;
    req.source.selected_prefix_message_count = 2;
    req.source.selected_terminal_entry_id = "A-terminal".into();
    assert!(req.state.snapshot.active.is_empty());
    assert_eq!(req.state.observer.revision, 2);
    assert_eq!(
        req.state.reflector.cursor,
        StageCursor::Reflector { after: None }
    );
    s.save_projection(&req).unwrap();
    let saved = s.read_selected_projection().unwrap().selected.unwrap();
    assert_eq!(saved.manifest.state, req.state);
    assert_eq!(saved.manifest.source, req.source);
    assert!(saved.manifest.rendering.selected_ids.is_empty());

    let (_d, mut s) = fixture();
    observe(&mut s, "A", &["one"]);
    reflect(&mut s);
    let mut p = proposal(&mut s, "remove-all", &["one"]);
    p.changes = vec![remove("one", &[])];
    s.publish_maintenance(&p).unwrap();
    let req = request(&mut s, "empty-after-examination", None);
    assert!(req.state.snapshot.active.is_empty());
    assert!(matches!(
        req.state.reflector.cursor,
        StageCursor::Reflector { after: Some(_) }
    ));
    s.save_projection(&req).unwrap();
    assert_eq!(
        s.read_selected_projection()
            .unwrap()
            .selected
            .unwrap()
            .manifest
            .state,
        req.state
    );
}

#[test]
fn reset_keeps_archive_but_new_window_has_no_selection_and_retirement_deletes_exact_locator() {
    let (d, mut s) = fixture();
    observe(&mut s, "A", &["one"]);
    let req = request(&mut s, "S1", None);
    s.save_projection(&req).unwrap();
    let path = d.path().join("memory.sqlite");
    let mut second_locator = locator();
    second_locator.session_id = "other-session".into();
    let mut other =
        MemoryStore::acquire(&path, &second_locator, Some("generation".into())).unwrap();
    observe(&mut other, "A", &[]);
    let other_req = request(&mut other, "S1", None);
    other.save_projection(&other_req).unwrap();
    MemoryStore::reset_locator(&path, &locator()).unwrap();
    assert!(s.read_selected_projection().unwrap().selected.is_none());
    let duplicate = s.save_projection(&req).unwrap();
    assert!(duplicate.duplicate && !duplicate.still_selected);
    assert!(s
        .read_saved_projection("S1", &projection_request_digest(&req).unwrap())
        .unwrap()
        .is_some());
    assert_eq!(manifest_count(&d), 2);
    assert!(s
        .save_projection(&SaveProjection {
            selection_id: "wrong-window".into(),
            ..req
        })
        .is_err());
    // A different captured-generation scope under this locator is deleted too.
    let mut sibling = MemoryStore::acquire(&path, &locator(), Some("generation-2".into())).unwrap();
    observe(&mut sibling, "sibling", &[]);
    let sibling_req = request(&mut sibling, "S1", None);
    sibling.save_projection(&sibling_req).unwrap();
    assert_eq!(manifest_count(&d), 3);
    observe(&mut s, "after-reset", &[]);
    let mut new = request(&mut s, "new-window", None);
    new.source.reader_start = ReaderStartMode::ResetWindow;
    assert_eq!(s.save_projection(&new).unwrap().head.revision, 1);
    s.retire().unwrap();
    assert_eq!(s.read_selected_projection(), Err(StoreError::RetiredScope));
    assert_eq!(
        sibling.read_selected_projection(),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(manifest_count(&d), 1);
    assert_eq!(
        db(&d)
            .query_row("SELECT count(*) FROM projection_heads", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert!(other.read_selected_projection().unwrap().selected.is_some());
}

#[test]
fn refuses_incomplete_bodies_descriptor_order_prefix_bounds_and_oversized_assertions_atomically() {
    let (d, mut s) = fixture();
    observe(&mut s, "A", &["one"]);
    observe(&mut s, "B", &["two"]);
    let req = request(&mut s, "bad", None);
    let mutations: Vec<Box<dyn Fn(&mut SaveProjection)>> = vec![
        Box::new(|r| r.state.scope.session_id = "wrong".into()),
        Box::new(|r| r.state.scope.native_generation = None),
        Box::new(|r| r.state.snapshot.cut = i64::MAX as u64),
        Box::new(|r| r.state.observer.revision += 1),
        Box::new(|r| r.state.reflector.processing_start += 1),
        Box::new(|r| r.state.snapshot.active.clear()),
        Box::new(|r| r.bodies.clear()),
        Box::new(|r| r.bodies[0].record.text = "tampered".into()),
        Box::new(|r| r.source.turns.swap(0, 1)),
        Box::new(|r| {
            r.source.turns.remove(0);
        }),
        Box::new(|r| r.source.turns[0].recorded_revision += 1),
        Box::new(|r| r.source.turns[0].delivered_messages_digest.value = "b".repeat(64)),
        Box::new(|r| r.source.turns[0].entries[0].entry_id = "wrong".into()),
        Box::new(|r| r.source.turns[1].entries[1].effective_parent_id = None),
        Box::new(|r| r.source.expected_owner.plugin_id = None),
        Box::new(|r| r.source.expected_owner.engine_id = "other-engine".into()),
        Box::new(|r| r.source.selected_turn_count = 0),
        Box::new(|r| r.source.selected_turn_count = 3),
        Box::new(|r| r.source.selected_prefix_message_count -= 1),
        Box::new(|r| r.source.selected_terminal_entry_id = "wrong".into()),
        Box::new(|r| r.source.turns[0].entries[1].visible_ordinal = 1),
        Box::new(|r| r.source.turns[0].entries[0].visible_ordinal = 0),
        Box::new(|r| r.source.turns[1].entries[1].visible_ordinal = 9_007_199_254_740_992),
        Box::new(|r| r.source.turns[0].entries[0].complete_message_sha256 = "not-a-digest".into()),
        Box::new(|r| r.source.selected_terminal_cursor = "x".repeat(MAX_SELECTED_CURSOR_BYTES + 1)),
        Box::new(|r| r.source.turns = vec![r.source.turns[0].clone(); MAX_PROJECTION_TURNS + 1]),
        Box::new(|r| {
            r.source.turns[0].entries =
                vec![r.source.turns[0].entries[0].clone(); MAX_PROJECTION_ENTRIES + 1]
        }),
        Box::new(|r| r.bodies[0].record.text = "x".repeat(MAX_PROJECTION_BYTES + 1)),
        Box::new(|r| r.policy_binding = String::new()),
    ];
    for (i, mutate) in mutations.into_iter().enumerate() {
        let mut bad = req.clone();
        mutate(&mut bad);
        assert!(s.save_projection(&bad).is_err(), "mutation {i}");
        assert_eq!(manifest_count(&d), 0, "mutation {i}");
    }
    let before = s.read_projection_state().unwrap();
    s.save_projection(&req).unwrap();
    assert_eq!(s.read_projection_state().unwrap(), before);
    let mut value = serde_json::to_value(&req).unwrap();
    value["unexpected"] = true.into();
    assert!(serde_json::from_value::<SaveProjection>(value).is_err());
}

#[test]
fn total_encoded_source_binding_limit_is_independent_of_entry_count_and_field_limits() {
    let (d, mut s) = fixture();
    observe(&mut s, "A", &[]);
    let mut req = request(&mut s, "oversized-source", None);
    let first = req.source.turns[0].entries[0].clone();
    let mut last = req.source.turns[0].entries[1].clone();
    let mut entries = vec![first];
    for i in 1..127 {
        entries.push(ProjectionSourceEntry {
            entry_id: format!("{}-{i}", "\u{1}".repeat(1000)),
            effective_parent_id: Some("\u{1}".repeat(1024)),
            visible_ordinal: (i + 1) as u64,
            complete_message_sha256: "a".repeat(64),
        });
    }
    last.visible_ordinal = 128;
    entries.push(last);
    req.source.turns[0].entries = entries;
    req.source.selected_prefix_message_count = 128;
    assert!(serde_json::to_vec(&req.source).unwrap().len() > MAX_PROJECTION_SOURCE_BYTES);
    assert!(s.save_projection(&req).is_err());
    assert_eq!(manifest_count(&d), 0);
}

#[test]
fn descriptor_only_admission_and_unknown_generation_refuse() {
    let (d, mut s) = fixture();
    observe(&mut s, "A", &[]);
    let req = request(&mut s, "S1", None);
    db(&d)
        .execute_batch("UPDATE admission_targets SET capture_format=NULL,messages_json=NULL")
        .unwrap();
    assert!(s.save_projection(&req).is_err());
    assert_eq!(manifest_count(&d), 0);
    let d = tempfile::tempdir().unwrap();
    let mut unknown =
        MemoryStore::acquire(&d.path().join("memory.sqlite"), &locator(), None).unwrap();
    observe(&mut unknown, "A", &[]);
    let req = request(&mut unknown, "unknown", None);
    assert!(unknown.save_projection(&req).is_err());
}

#[test]
fn bounded_malformed_stored_manifests_and_dangling_heads_refuse() {
    for sql in [
        "UPDATE projection_manifests SET manifest='{}'",
        "UPDATE projection_manifests SET manifest=zeroblob(8388609)",
        "UPDATE projection_manifests SET digest=printf('%064d',0)",
        "UPDATE projection_manifests SET processing_start=1",
        "UPDATE projection_heads SET selection_id='missing'",
        "UPDATE projection_heads SET digest=printf('%064d',0)",
        "UPDATE projection_heads SET selection_id=zeroblob(8388609)",
        "DELETE FROM admission_targets",
        "DELETE FROM record_positions",
    ] {
        let (d, mut s) = fixture();
        observe(&mut s, "A", &["one"]);
        let req = request(&mut s, "S1", None);
        s.save_projection(&req).unwrap();
        let corruptor = db(&d);
        corruptor
            .pragma_update(None, "foreign_keys", false)
            .unwrap();
        corruptor.execute_batch(sql).unwrap();
        assert!(s.read_selected_projection().is_err(), "{sql}");
    }
}

fn proposal(s: &mut MemoryStore, tag: &str, ids: &[&str]) -> MaintenanceProposal {
    let window = s.read_checkpoint().unwrap().start;
    let snapshot = s.read_active_memory_snapshot(window).unwrap();
    let headers = ids
        .iter()
        .map(|id| {
            s.read_record_header(id, None, MAX_RECORD_HEADER_BYTES)
                .unwrap()
                .header
                .unwrap()
        })
        .collect::<Vec<_>>();
    let fully_read = s.read_memberships(window, snapshot.cut, &headers).unwrap();
    let attempt = s
        .begin_maintenance(
            &snapshot,
            RecordKind::Observation,
            tag,
            &MaintenanceIdentity {
                pressure: 100,
                target: 50,
                renderer: "r1".into(),
                estimator: "e1".into(),
                policy: "p1".into(),
                operator_retry: Some(tag.into()),
            },
        )
        .unwrap();
    MaintenanceProposal {
        attempt,
        snapshot,
        batch_id: tag.into(),
        fully_read,
        additions: vec![],
        changes: vec![],
    }
}
fn remove(id: &str, replacements: &[&str]) -> MembershipChange {
    MembershipChange {
        record_id: id.into(),
        action: MembershipAction::Remove {
            reason: if replacements.is_empty() {
                RemovalReason::LowValue
            } else {
                RemovalReason::Superseded
            },
            rationale: "retained representatives or low value".into(),
            replacements: replacements.iter().map(|s| (*s).into()).collect(),
        },
    }
}
#[test]
fn source_order_consolidation_restoration_and_complete_representative_chains() {
    let (d, mut s) = fixture();
    observe(&mut s, "A", &["one", "two", "three"]);
    reflect(&mut s);
    let mut p = proposal(&mut s, "consolidate", &["one", "two"]);
    p.additions.push(MemoryRecord {
        id: "c".into(),
        text: "consolidated".into(),
        metadata: metadata(),
        derivation: Derivation::ConsolidatedObservation {
            observation_ids: vec!["one".into(), "two".into()],
        },
    });
    p.changes = vec![remove("one", &["c"]), remove("two", &["c"])];
    s.publish_maintenance(&p).unwrap();
    let req = request(&mut s, "consolidated", None);
    let consolidated = s.save_projection(&req).unwrap();
    assert_eq!(
        s.read_selected_projection()
            .unwrap()
            .selected
            .unwrap()
            .manifest
            .rendering
            .selected_ids,
        vec!["three", "c"]
    );
    let mut p = proposal(&mut s, "replace", &["c", "three"]);
    p.changes = vec![remove("c", &["three"])];
    s.publish_maintenance(&p).unwrap();
    let req = request(&mut s, "chain", Some(consolidated.head));
    let a = s.save_projection(&req).unwrap();
    assert_eq!(
        s.read_selected_projection()
            .unwrap()
            .selected
            .unwrap()
            .manifest
            .rendering
            .selected_ids,
        vec!["three"]
    );
    let mut p = proposal(&mut s, "restore", &["one"]);
    p.changes = vec![MembershipChange {
        record_id: "one".into(),
        action: MembershipAction::Restore {
            rationale: "reconsider removal".into(),
        },
    }];
    s.publish_maintenance(&p).unwrap();
    let req = request(&mut s, "restored", Some(a.head));
    let render = render_current_memory(&CapturedMemoryInput {
        snapshot: req.state.snapshot.clone(),
        bodies: req.bodies.clone(),
    })
    .unwrap();
    s.save_projection(&req).unwrap();
    let saved = s.read_selected_projection().unwrap().selected.unwrap();
    assert_eq!(saved.manifest.rendering.selected_ids, vec!["one", "three"]);
    assert_eq!(saved.manifest.rendering.text_sha256, render.text_sha256);
    // Corrupt retained support while preserving the active snapshot and matching
    // immutable batch/event descriptors. The complete relation must still refuse.
    let c = db(&d);
    let payload: String = c
        .query_row(
            "SELECT result FROM maintenance_batches WHERE batch_id='replace'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let mut batch: MaintenanceBatch = serde_json::from_str(&payload).unwrap();
    batch.changes = vec![remove("c", &["missing-support"])];
    c.execute(
        "UPDATE maintenance_batches SET result=?1 WHERE batch_id='replace'",
        [serde_json::to_string(&batch).unwrap()],
    )
    .unwrap();
    c.execute(
        "UPDATE membership_events SET action=?1 WHERE batch_id='replace'",
        [serde_json::to_string(&batch.changes[0].action).unwrap()],
    )
    .unwrap();
    assert!(s.read_selected_projection().is_err());
    let req = request(&mut s, "broken-chain", Some(saved.head));
    assert!(s.save_projection(&req).is_err());
}

#[test]
fn saved_cut_cannot_borrow_a_representative_created_after_it() {
    let (d, mut s) = fixture();
    observe(&mut s, "A", &["one", "two"]);
    reflect(&mut s);
    let mut p = proposal(&mut s, "replace", &["one", "two"]);
    p.changes = vec![remove("one", &["two"])];
    s.publish_maintenance(&p).unwrap();
    let req = request(&mut s, "S1", None);
    s.save_projection(&req).unwrap();
    observe(&mut s, "B", &["future"]);
    let c = db(&d);
    let payload: String = c
        .query_row(
            "SELECT result FROM maintenance_batches WHERE batch_id='replace'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    let mut batch: MaintenanceBatch = serde_json::from_str(&payload).unwrap();
    batch.changes = vec![remove("one", &["future"])];
    c.execute(
        "UPDATE maintenance_batches SET result=?1 WHERE batch_id='replace'",
        [serde_json::to_string(&batch).unwrap()],
    )
    .unwrap();
    c.execute(
        "UPDATE membership_events SET action=?1 WHERE batch_id='replace'",
        [serde_json::to_string(&batch.changes[0].action).unwrap()],
    )
    .unwrap();
    assert!(s.read_selected_projection().is_err());
}

#[test]
fn even_rehashed_invalid_stored_metadata_refuses_without_body_hydration() {
    for variant in 0..4 {
        let (d, mut s) = fixture();
        observe(&mut s, "A", &["one", "two"]);
        let req = request(&mut s, "S1", None);
        s.save_projection(&req).unwrap();
        let mut saved = s.read_selected_projection().unwrap().selected.unwrap();
        match variant {
            0 => saved.manifest.rendering.selected_ids.reverse(),
            1 => {
                saved
                    .manifest
                    .state
                    .observer
                    .last_result
                    .as_mut()
                    .unwrap()
                    .scope_revision = saved.manifest.state.snapshot.cut + 1
            }
            2 => {
                saved.manifest.source.turns[0].entries[0].entry_id = "not-the-stored-anchor".into()
            }
            _ => saved.manifest.state.scope.native_generation = None,
        }
        let payload = serde_json::to_string(&saved.manifest).unwrap();
        let domain = b"om-projection-manifest-v1";
        let mut h = Sha256::new();
        h.update((domain.len() as u64).to_be_bytes());
        h.update(domain);
        h.update((payload.len() as u64).to_be_bytes());
        h.update(payload.as_bytes());
        let digest = format!("{:x}", h.finalize());
        let c = db(&d);
        c.pragma_update(None, "foreign_keys", false).unwrap();
        c.execute(
            "UPDATE projection_manifests SET manifest=?1,digest=?2",
            rusqlite::params![payload, digest],
        )
        .unwrap();
        c.execute("UPDATE projection_heads SET digest=?1", [digest])
            .unwrap();
        assert!(s.read_selected_projection().is_err(), "variant {variant}");
    }
}

#[test]
fn inspection_snapshot_preserves_selected_s1_and_never_hydrates_bodies_or_mutates_progress() {
    let (d, mut s) = fixture();
    let empty = s.read_inspection().unwrap();
    assert_eq!(empty.revision, 0);
    assert_eq!(empty.observer.last_record_count, None);
    assert_eq!(empty.reflector.last_record_count, None);
    assert!(empty.observation_maintenance.is_none());
    observe(&mut s, "A", &["one", "two"]);
    reflect(&mut s);
    let req = request(&mut s, "S1", None);
    let receipt = s.save_projection(&req).unwrap();
    observe(&mut s, "B", &["later"]); // P2 must not be presented as selected.
    let snapshot = s.read_active_memory_snapshot(0).unwrap();
    let attempt = s
        .begin_maintenance(
            &snapshot,
            RecordKind::Observation,
            "inspection-attempt",
            &MaintenanceIdentity {
                pressure: 100,
                target: 50,
                renderer: "r1".into(),
                estimator: "e1".into(),
                policy: "p1".into(),
                operator_retry: None,
            },
        )
        .unwrap();
    let started = s.read_inspection().unwrap();
    assert_eq!(started.active_observations, 3);
    assert_eq!(started.active_reflections, 0);
    assert_eq!(started.observer.last_record_count, Some(1));
    assert_eq!(started.reflector.last_record_count, Some(0));
    assert_eq!(started.selected.as_ref().unwrap().head, receipt.head);
    assert_eq!(
        started.selected.as_ref().unwrap().checkpoint,
        req.state.checkpoint
    );
    assert_ne!(started.checkpoint, req.state.checkpoint);
    assert!(
        started.observation_maintenance.as_ref().unwrap().outcome == MaintenanceOutcome::Started
    );
    s.fail_maintenance(&attempt).unwrap();
    let before = s.read_inspection().unwrap();
    assert!(before.observation_maintenance.as_ref().unwrap().outcome == MaintenanceOutcome::Failed);
    let checkpoint = s.read_checkpoint().unwrap();
    let revision = s.revision().unwrap();
    db(&d).execute_batch("UPDATE records SET payload='not json'; UPDATE sources SET binding='not json'; UPDATE admission_targets SET messages_json='not json'").unwrap();
    let bytes = std::fs::read(d.path().join("memory.sqlite")).unwrap();
    let ro =
        MemoryStore::open_managed_read_only(&d.path().join("memory.sqlite"), s.scope().clone())
            .unwrap();
    let inspected = ro.read_inspection().unwrap();
    assert!(inspected == before);
    let json = serde_json::to_string(&inspected).unwrap();
    for forbidden in [
        "protected body",
        "messages_json",
        "raw_json",
        "payload",
        "rationale",
    ] {
        assert!(!json.contains(forbidden));
    }
    assert_eq!(ro.revision().unwrap(), revision);
    assert_eq!(ro.read_checkpoint().unwrap(), checkpoint);
    assert_eq!(
        std::fs::read(d.path().join("memory.sqlite")).unwrap(),
        bytes
    );
    MemoryStore::reset_locator(&d.path().join("memory.sqlite"), &locator()).unwrap();
    let reset = ro.read_inspection().unwrap();
    assert_eq!(reset.active_observations, 0);
    assert_eq!(reset.observer.last_record_count, None);
    assert_eq!(reset.captured_revision, before.captured_revision);
    assert!(reset.selected.is_none());
    MemoryStore::retire_locator(&d.path().join("memory.sqlite"), &locator()).unwrap();
    assert!(matches!(
        ro.read_inspection(),
        Err(StoreError::RetiredScope)
    ));
}

#[test]
fn inspection_maintenance_reports_actual_no_progress_and_completed_membership() {
    let (_d, mut s) = fixture();
    observe(&mut s, "A", &["one"]);
    reflect(&mut s);
    let p = proposal(&mut s, "no-progress", &[]);
    s.publish_maintenance(&p).unwrap();
    let no_progress = s.read_inspection().unwrap();
    assert!(
        no_progress
            .observation_maintenance
            .as_ref()
            .unwrap()
            .outcome
            == MaintenanceOutcome::NoProgress
    );
    assert_eq!(no_progress.active_observations, 1);
    let mut p = proposal(&mut s, "completed", &["one"]);
    p.changes = vec![remove("one", &[])];
    s.publish_maintenance(&p).unwrap();
    let completed = s.read_inspection().unwrap();
    assert!(
        completed.observation_maintenance.as_ref().unwrap().outcome
            == MaintenanceOutcome::Completed
    );
    assert_eq!(completed.active_observations, 0);
    assert_eq!(completed.observation_maintenance.unwrap().id, "completed");
}

#[test]
fn inspection_clean_empty_and_pending_capture_are_not_failed_or_caught_up_by_inference() {
    let (_d, mut s) = fixture();
    observe(&mut s, "empty", &[]);
    capture(&mut s, "pending");
    let snapshot = s.read_inspection().unwrap();
    assert_eq!(snapshot.observer.last_record_count, Some(0));
    assert_eq!(snapshot.reflector.last_record_count, None);
    assert!(snapshot.captured_revision > snapshot.checkpoint.current);
    assert_eq!(snapshot.active_observations, 0);
}

#[test]
fn all_older_schemas_refuse_without_mutation() {
    assert_eq!(SCHEMA_VERSION, 23);
    for version in 1..SCHEMA_VERSION {
        let (d, s) = fixture();
        let path = d.path().join("memory.sqlite");
        let scope = s.scope().clone();
        drop(s);
        db(&d).pragma_update(None, "user_version", version).unwrap();
        let before = std::fs::read(&path).unwrap();
        assert!(
            matches!(MemoryStore::acquire(&path,&locator(),Some("generation".into())),Err(StoreError::UnsupportedSchema {version:v}) if v==version)
        );
        assert!(
            matches!(MemoryStore::open_managed_read_only(&path,scope),Err(StoreError::UnsupportedSchema {version:v}) if v==version)
        );
        assert!(
            matches!(MemoryStore::reset_locator(&path,&locator()),Err(StoreError::UnsupportedSchema {version:v}) if v==version)
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
}
