use om_core::{admission::*, index::*, membership::*, records::*, store::*};
use rusqlite::Connection;
use sha2::{Digest, Sha256};
use tempfile::TempDir;

// Same managed/captured-stage fixtures as stage_progress_contract, no host mock.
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
fn capture(s: &mut MemoryStore, id: &str) {
    let body = "[{\"role\":\"user\",\"content\":\"hello\"}]";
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
    let t = AdmissionTarget {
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
    };
    s.capture_turn(&t, CAPTURE_FORMAT, body).unwrap();
}
fn vector_digest(domain: &str, bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(domain.as_bytes());
    h.update([0]);
    h.update(bytes);
    format!("{domain}-sha256:{:x}", h.finalize())
}
fn vector_space() -> VectorSpace {
    VectorSpace {
        format_version: 1,
        protocol: VECTOR_PROTOCOL.into(),
        provider: "synthetic".into(),
        model: "model".into(),
        profile_version: "operator-v1".into(),
        dimensions: 2,
        endpoint_digest: vector_digest(
            "om-embedding-endpoint-v1",
            b"https://example.invalid/v1/embeddings",
        ),
        text_recipe: VECTOR_TEXT_RECIPE.into(),
    }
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
fn originals(s: &mut MemoryStore, window: u64, tag: &str, ids: &[&str]) {
    capture(s, tag);
    let input = s
        .prepare_observer(window, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .unwrap();
    let rs = ids
        .iter()
        .map(|id| MemoryRecord {
            id: (*id).into(),
            text: "observation".into(),
            metadata: metadata(),
            derivation: Derivation::Observation {
                sources: vec![input.messages[0].binding.source.clone()],
            },
        })
        .collect::<Vec<_>>();
    s.commit_observer(tag, &input, &rs).unwrap();
}
fn reflect(s: &mut MemoryStore, window: u64, ids: &[&str]) {
    let input = s
        .prepare_reflector(window, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .unwrap();
    let rs = ids
        .iter()
        .map(|id| MemoryRecord {
            id: (*id).into(),
            text: "reflection".into(),
            metadata: metadata(),
            derivation: Derivation::Reflection {
                observation_ids: vec![input.observations[0].record.id.clone()],
            },
        })
        .collect::<Vec<_>>();
    s.commit_reflector(
        &format!("reflect-{}", input.expected_stage_revision),
        &input,
        &rs,
    )
    .unwrap();
}
fn identity(token: &str) -> MaintenanceIdentity {
    MaintenanceIdentity {
        pressure: 100,
        target: 50,
        renderer: "r1".into(),
        estimator: "e1".into(),
        policy: "p1".into(),
        operator_retry: Some(token.into()),
    }
}
fn proposal(
    s: &mut MemoryStore,
    window: u64,
    kind: RecordKind,
    tag: &str,
    ids: &[&str],
) -> MaintenanceProposal {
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
        .begin_maintenance(&snapshot, kind, tag, &identity(tag))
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
fn consolidation(id: &str, kind: RecordKind, parents: &[&str]) -> MemoryRecord {
    let ids = parents.iter().map(|s| (*s).into()).collect();
    MemoryRecord {
        id: id.into(),
        text: "consolidated".into(),
        metadata: metadata(),
        derivation: match kind {
            RecordKind::Observation => Derivation::ConsolidatedObservation {
                observation_ids: ids,
            },
            RecordKind::Reflection => Derivation::ConsolidatedReflection {
                reflection_ids: ids,
            },
        },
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
fn restore(id: &str) -> MembershipChange {
    MembershipChange {
        record_id: id.into(),
        action: MembershipAction::Restore {
            rationale: "explicitly reconsider prior removal/reset context".into(),
        },
    }
}
fn ids(s: &MemoryStore, window: u64) -> Vec<String> {
    s.read_active_memory_snapshot(window)
        .unwrap()
        .active
        .iter()
        .map(|r| r.header.id.clone())
        .collect()
}

#[test]
fn both_kinds_atomic_lifecycle_exact_readback_and_no_recursive_reflection() {
    for (kind, parents) in [
        (RecordKind::Observation, ["o1", "o2"]),
        (RecordKind::Reflection, ["r1", "r2"]),
    ] {
        let (_d, mut s) = fixture();
        originals(&mut s, 0, "capture", &["o1", "o2"]);
        reflect(&mut s, 0, &["r1", "r2"]);
        let h = s
            .read_record_header(parents[0], None, MAX_RECORD_HEADER_BYTES)
            .unwrap()
            .header
            .unwrap();
        let vector = VectorInput {
            header: h.clone(),
            input_digest: vector_digest("om-embedding-input-v1", b"synthetic"),
            values: vec![1.0, 0.0],
        };
        s.put_vectors(&vector_space(), &[vector]).unwrap();
        let checkpoints = (
            s.read_checkpoint().unwrap(),
            s.read_stage_progress(0, Stage::Observer).unwrap(),
            s.read_stage_progress(0, Stage::Reflector).unwrap(),
        );
        let mut p = proposal(&mut s, 0, kind, "first", &parents);
        p.additions.push(consolidation("c", kind, &parents));
        // Consolidation alone leaves both parents active.
        let expected_digest = maintenance_proposal_digest(&p).unwrap();
        assert!(s
            .read_maintenance_batch(0, "first", &expected_digest)
            .unwrap()
            .is_none());
        let b = s.publish_maintenance(&p).unwrap();
        assert_eq!(b.digest, expected_digest);
        assert_eq!(
            s.provenance("c").unwrap(),
            Some(p.additions[0].derivation.clone())
        );
        assert!(s
            .read_record_headers(None, None, 64, MAX_INDEX_OUTPUT_BYTES)
            .unwrap()
            .headers
            .iter()
            .any(|h| h.id == "c"));
        assert_eq!(
            s.begin_maintenance(
                &s.read_active_memory_snapshot(0).unwrap(),
                kind,
                "self-output",
                &identity("first")
            ),
            Err(StoreError::Validation(
                ValidationError::UnchangedMaintenanceTrigger
            ))
        );
        assert!(ids(&s, 0).contains(&parents[0].to_owned()));
        assert_eq!(s.publish_maintenance(&p).unwrap(), b);
        assert_eq!(
            s.read_maintenance_batch(0, "first", &b.digest).unwrap(),
            Some(b.clone())
        );
        let revision = s.revision().unwrap();
        let mut changed = p.clone();
        changed.additions[0].text = "changed".into();
        assert!(s.publish_maintenance(&changed).is_err());
        assert_eq!(s.revision().unwrap(), revision);
        let mut p = proposal(&mut s, 0, kind, "remove", &[parents[0], parents[1], "c"]);
        p.changes = vec![remove(parents[0], &["c"]), remove(parents[1], &["c"])];
        s.publish_maintenance(&p).unwrap();
        assert!(!ids(&s, 0).contains(&parents[0].to_owned()));
        assert!(s
            .read_vector_metadata(&vector_space(), &[h], None, MAX_INDEX_OUTPUT_BYTES)
            .unwrap()
            .entries[0]
            .metadata
            .is_some());
        let h = s
            .read_record_header(parents[0], None, MAX_RECORD_HEADER_BYTES)
            .unwrap();
        assert!(s
            .read_record_bound(&h.header.unwrap(), h.upper_revision, MAX_BOUND_RECORD_BYTES)
            .unwrap()
            .is_some());
        assert!(s
            .read_window_memory(0, 64, 65536, 2097152)
            .unwrap()
            .records
            .iter()
            .all(|r| r.record.id != parents[0]));
        assert!(s
            .prepare_reflector(0, 64, MAX_REFLECTOR_INPUT_BYTES)
            .unwrap()
            .is_none());
        let mut p = proposal(&mut s, 0, kind, "restore", &[parents[0]]);
        p.changes.push(restore(parents[0]));
        s.publish_maintenance(&p).unwrap();
        assert!(ids(&s, 0).contains(&parents[0].to_owned()));
        assert_eq!(s.read_checkpoint().unwrap(), checkpoints.0);
        assert_eq!(
            s.read_stage_progress(0, Stage::Observer).unwrap(),
            checkpoints.1
        );
        assert_eq!(
            s.read_stage_progress(0, Stage::Reflector).unwrap(),
            checkpoints.2
        );
    }
}

#[test]
fn examination_clean_empty_inheritance_and_missing_evidence() {
    let (d, mut s) = fixture();
    originals(&mut s, 0, "A", &["a", "b", "c"]);
    let mut removal = proposal(
        &mut s,
        0,
        RecordKind::Observation,
        "unexamined-remove",
        &["a"],
    );
    removal.changes.push(remove("a", &[]));
    assert_eq!(
        s.publish_maintenance(&removal),
        Err(StoreError::Validation(
            ValidationError::UnexaminedObservation
        ))
    );
    let mut p = proposal(
        &mut s,
        0,
        RecordKind::Observation,
        "unexamined",
        &["a", "b"],
    );
    p.additions
        .push(consolidation("ab", RecordKind::Observation, &["a", "b"]));
    assert_eq!(
        s.publish_maintenance(&p),
        Err(StoreError::Validation(
            ValidationError::UnexaminedObservation
        ))
    );
    reflect(&mut s, 0, &[]); // Durable clean-empty qualifies, without a reflection record.
    let reflector = s.read_stage_progress(0, Stage::Reflector).unwrap();
    // Current durable examination may qualify an already-begun exact attempt.
    // There is no global revision CAS or requirement to begin again.
    s.publish_maintenance(&p).unwrap();
    let mut p = proposal(
        &mut s,
        0,
        RecordKind::Observation,
        "inherited",
        &["ab", "c"],
    );
    p.additions
        .push(consolidation("abc", RecordKind::Observation, &["ab", "c"]));
    s.publish_maintenance(&p).unwrap();
    assert_eq!(
        s.read_stage_progress(0, Stage::Reflector).unwrap(),
        reflector
    );
    let saved: String = db(&d)
        .query_row(
            "SELECT evidence FROM maintenance_examination WHERE record_id='ab'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    db(&d).execute("UPDATE maintenance_examination SET evidence=json_set(evidence,'$.parents[0].record.header.payload_digest','invalid') WHERE record_id='ab'",[]).unwrap();
    let mut p = proposal(
        &mut s,
        0,
        RecordKind::Observation,
        "missing-evidence",
        &["abc"],
    );
    p.changes.push(remove("abc", &[]));
    let before = s.revision().unwrap();
    assert!(s.publish_maintenance(&p).is_err());
    assert_eq!(s.revision().unwrap(), before);
    db(&d)
        .execute(
            "UPDATE maintenance_examination SET evidence=?1 WHERE record_id='ab'",
            [saved],
        )
        .unwrap();
    db(&d)
        .execute(
            "DELETE FROM maintenance_examination WHERE record_id='ab'",
            [],
        )
        .unwrap();
    assert!(s.publish_maintenance(&p).is_err());
    assert_eq!(s.revision().unwrap(), before);
}

#[test]
fn reset_archives_without_fencing_and_explicit_restore_keeps_bounds() {
    let (d, mut s) = fixture();
    originals(&mut s, 0, "A", &["a", "b"]);
    reflect(&mut s, 0, &[]);
    let mut old = proposal(
        &mut s,
        0,
        RecordKind::Observation,
        "old-attempt",
        &["a", "b"],
    );
    old.additions.push(consolidation(
        "old-result",
        RecordKind::Observation,
        &["a", "b"],
    ));
    let original = s.get_record_position("a").unwrap().unwrap();
    MemoryStore::reset_locator(&d.path().join("memory.sqlite"), &locator()).unwrap();
    let window = s.read_checkpoint().unwrap().start;
    assert!(ids(&s, window).is_empty());
    s.publish_maintenance(&old).unwrap();
    assert!(ids(&s, window).is_empty());
    assert!(ids(&s, 0).contains(&"old-result".into()));
    let mut p = proposal(
        &mut s,
        window,
        RecordKind::Observation,
        "archived-consolidation",
        &["a", "b"],
    );
    assert!(p
        .fully_read
        .iter()
        .all(|m| m.state == MembershipState::ArchivedByReset && m.event.is_none()));
    p.additions.push(consolidation(
        "later-result",
        RecordKind::Observation,
        &["a", "b"],
    ));
    s.publish_maintenance(&p).unwrap();
    let pos = s.get_record_position("later-result").unwrap().unwrap();
    assert_eq!(pos.0, window);
    assert_eq!(pos.1, original.1);
    assert!(pos.1.start.item <= window);
    assert!(s
        .prepare_reflector(window, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .is_none());
    let mut p = proposal(
        &mut s,
        window,
        RecordKind::Observation,
        "restore-archive",
        &["a"],
    );
    p.changes.push(restore("a"));
    s.publish_maintenance(&p).unwrap();
    assert_eq!(s.get_record_position("a").unwrap().unwrap(), original);
    assert!(s
        .read_window_memory(window, 64, 65536, 2097152)
        .unwrap()
        .records
        .iter()
        .any(|r| r.record.id == "a"));
    originals(&mut s, window, "B", &["new"]);
    let h = s
        .read_record_header("new", None, MAX_RECORD_HEADER_BYTES)
        .unwrap()
        .header
        .unwrap();
    assert_eq!(
        s.read_memberships(0, s.revision().unwrap(), &[h]).unwrap()[0].state,
        MembershipState::NotYetInWindow
    );
    // Restoring/consolidating a later-born record into the earlier window refuses.
    let mut p = proposal(&mut s, 0, RecordKind::Observation, "future", &["new"]);
    p.changes.push(restore("new"));
    assert!(s.publish_maintenance(&p).is_err());
}

#[test]
fn archived_unexamined_parents_still_need_their_birth_window_frontier() {
    let (d, mut s) = fixture();
    originals(&mut s, 0, "A", &["a", "b"]);
    MemoryStore::reset_locator(&d.path().join("memory.sqlite"), &locator()).unwrap();
    let window = s.read_checkpoint().unwrap().start;
    let mut p = proposal(
        &mut s,
        window,
        RecordKind::Observation,
        "archived-unexamined",
        &["a", "b"],
    );
    p.additions
        .push(consolidation("c", RecordKind::Observation, &["a", "b"]));
    assert_eq!(
        s.publish_maintenance(&p),
        Err(StoreError::Validation(
            ValidationError::UnexaminedObservation
        ))
    );
    // A restore is not examination. Later-window progress cannot substitute.
    let mut r = proposal(&mut s, window, RecordKind::Observation, "restore", &["a"]);
    r.changes.push(restore("a"));
    s.publish_maintenance(&r).unwrap();
    let mut r = proposal(&mut s, window, RecordKind::Observation, "remove", &["a"]);
    r.changes.push(remove("a", &[]));
    assert!(s.publish_maintenance(&r).is_err());
    reflect(&mut s, 0, &[]);
    // Recreate from the now-current memory snapshot. Own-window examination rearmed it.
    let mut p = proposal(
        &mut s,
        window,
        RecordKind::Observation,
        "examined-old-window",
        &["a", "b"],
    );
    p.additions
        .push(consolidation("c", RecordKind::Observation, &["a", "b"]));
    s.publish_maintenance(&p).unwrap();
}

#[test]
fn replacement_chains_cycles_and_collective_representative_loss_are_atomic() {
    let (_d, mut s) = fixture();
    originals(&mut s, 0, "A", &["a", "b", "c"]);
    reflect(&mut s, 0, &[]);
    for (tag, second) in [
        ("collective-loss", remove("b", &[])),
        ("collective-cycle", remove("b", &["a"])),
    ] {
        let mut p = proposal(&mut s, 0, RecordKind::Observation, tag, &["a", "b"]);
        p.changes = vec![remove("a", &["b"]), second];
        let revision = s.revision().unwrap();
        assert!(s.publish_maintenance(&p).is_err());
        assert_eq!(s.revision().unwrap(), revision);
        assert_eq!(ids(&s, 0), vec!["a", "b", "c"]);
    }
    let mut p = proposal(&mut s, 0, RecordKind::Observation, "first", &["a", "b"]);
    p.changes.push(remove("a", &["b"]));
    s.publish_maintenance(&p).unwrap();
    let mut p = proposal(&mut s, 0, RecordKind::Observation, "chain", &["b", "c"]);
    p.changes.push(remove("b", &["c"]));
    s.publish_maintenance(&p).unwrap();
    let mut p = proposal(&mut s, 0, RecordKind::Observation, "loss", &["c"]);
    p.changes.push(remove("c", &[]));
    let before = s.revision().unwrap();
    assert!(s.publish_maintenance(&p).is_err());
    assert_eq!(s.revision().unwrap(), before);
    assert_eq!(ids(&s, 0), vec!["c"]);
    let mut p = proposal(&mut s, 0, RecordKind::Observation, "cycle", &["a", "c"]);
    p.changes.push(remove("c", &["a"]));
    assert!(s.publish_maintenance(&p).is_err());
    let mut p = proposal(&mut s, 0, RecordKind::Observation, "restore-a", &["a"]);
    p.changes.push(restore("a"));
    s.publish_maintenance(&p).unwrap();
    let mut p = proposal(&mut s, 0, RecordKind::Observation, "redirect", &["a", "c"]);
    p.changes.push(remove("c", &["a"]));
    s.publish_maintenance(&p).unwrap();
    assert_eq!(ids(&s, 0), vec!["a"]);
    let mut p = proposal(
        &mut s,
        0,
        RecordKind::Observation,
        "collective",
        &["a", "b", "c"],
    );
    p.changes = vec![remove("a", &["b"]), restore("b"), remove("c", &[])];
    // c is already removed, and an action cannot silently re-remove it.
    assert!(s.publish_maintenance(&p).is_err());
}

#[test]
fn unrelated_captures_allow_publication_but_active_changes_stale_whole_view() {
    let (_d, mut s) = fixture();
    originals(&mut s, 0, "A", &["a", "b"]);
    reflect(&mut s, 0, &[]);
    let mut p = proposal(&mut s, 0, RecordKind::Observation, "valid", &["a", "b"]);
    p.additions
        .push(consolidation("ab", RecordKind::Observation, &["a", "b"]));
    let version = p.snapshot.view_version;
    let h = p.fully_read[0].record.header.clone();
    s.put_vectors(
        &vector_space(),
        &[VectorInput {
            header: h,
            input_digest: vector_digest("om-embedding-input-v1", b"synthetic"),
            values: vec![1.0, 0.0],
        }],
    )
    .unwrap();
    capture(&mut s, "B");
    assert_eq!(
        s.read_active_memory_snapshot(0).unwrap().view_version,
        version
    );
    s.publish_maintenance(&p).unwrap();
    let mut p = proposal(&mut s, 0, RecordKind::Observation, "stale", &["a", "b"]);
    p.additions
        .push(consolidation("stale", RecordKind::Observation, &["a", "b"]));
    let input = s
        .prepare_observer(0, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .unwrap();
    let r = MemoryRecord {
        id: "new".into(),
        text: "new".into(),
        metadata: metadata(),
        derivation: Derivation::Observation {
            sources: vec![input.messages[0].binding.source.clone()],
        },
    };
    s.commit_observer("new", &input, &[r]).unwrap();
    let before = s.revision().unwrap();
    assert!(matches!(
        s.publish_maintenance(&p),
        Err(StoreError::StaleRevision { .. })
    ));
    assert_eq!(s.revision().unwrap(), before);
    // A caller cannot omit active metadata, even if its version/cut are real.
    let mut snapshot = s.read_active_memory_snapshot(0).unwrap();
    snapshot.active.pop();
    assert!(s
        .begin_maintenance(
            &snapshot,
            RecordKind::Reflection,
            "forged",
            &identity("forged")
        )
        .is_err());
}

#[test]
fn independent_attempts_fixed_failures_no_progress_rearming_and_late_completion() {
    let (_d, mut s) = fixture();
    originals(&mut s, 0, "A", &["a", "b"]);
    let snapshot = s.read_active_memory_snapshot(0).unwrap();
    let config = identity("same");
    let a = s
        .begin_maintenance(&snapshot, RecordKind::Observation, "a", &config)
        .unwrap();
    let b = s
        .begin_maintenance(&snapshot, RecordKind::Reflection, "b", &config)
        .unwrap();
    s.fail_maintenance(&a).unwrap();
    assert_eq!(
        s.read_maintenance_progress(0, RecordKind::Reflection)
            .unwrap()
            .unwrap()
            .attempt,
        b
    );
    let empty = MaintenanceProposal {
        attempt: b.clone(),
        snapshot: snapshot.clone(),
        batch_id: "empty".into(),
        fully_read: vec![],
        additions: vec![],
        changes: vec![],
    };
    let batch = s.publish_maintenance(&empty).unwrap();
    assert_eq!(batch.outcome, MaintenanceOutcome::NoProgress);
    assert_eq!(batch.before_version, batch.after_version);
    assert_eq!(
        s.begin_maintenance(
            &s.read_active_memory_snapshot(0).unwrap(),
            RecordKind::Reflection,
            "unchanged",
            &config
        ),
        Err(StoreError::Validation(
            ValidationError::UnchangedMaintenanceTrigger
        ))
    );
    // A later ordinary wake can redo an unpublished trigger with a fresh ID.
    let c = s
        .begin_maintenance(
            &s.read_active_memory_snapshot(0).unwrap(),
            RecordKind::Reflection,
            "c",
            &identity("c"),
        )
        .unwrap();
    let redone = s
        .begin_maintenance(
            &s.read_active_memory_snapshot(0).unwrap(),
            RecordKind::Reflection,
            "crashed",
            &identity("c"),
        )
        .unwrap();
    assert_eq!(redone.trigger_digest, c.trigger_digest);
    assert!(redone.revision > c.revision);
    let d = s
        .begin_maintenance(
            &s.read_active_memory_snapshot(0).unwrap(),
            RecordKind::Reflection,
            "d",
            &identity("d"),
        )
        .unwrap();
    assert!(s.fail_maintenance(&c).is_err());
    s.fail_maintenance(&d).unwrap();
    let version = s.read_active_memory_snapshot(0).unwrap().view_version;
    reflect(&mut s, 0, &[]);
    assert_eq!(
        s.read_active_memory_snapshot(0).unwrap().view_version,
        version
    );
    // Clean-empty original extraction progress rearms without changing memory.
    s.begin_maintenance(
        &s.read_active_memory_snapshot(0).unwrap(),
        RecordKind::Reflection,
        "rearmed",
        &config,
    )
    .unwrap();
    capture(&mut s, "empty-observer");
    let input = s
        .prepare_observer(0, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .unwrap();
    s.commit_observer("empty-observer", &input, &[]).unwrap();
    assert_eq!(
        s.read_active_memory_snapshot(0).unwrap().view_version,
        version
    );
    let mut changed = config.clone();
    changed.target = 40;
    s.begin_maintenance(
        &s.read_active_memory_snapshot(0).unwrap(),
        RecordKind::Reflection,
        "budget",
        &changed,
    )
    .unwrap();
    changed.policy = "p2".into();
    s.begin_maintenance(
        &s.read_active_memory_snapshot(0).unwrap(),
        RecordKind::Reflection,
        "policy",
        &changed,
    )
    .unwrap();
    assert_eq!(
        s.read_maintenance_attempt(0, b.kind, &b.id)
            .unwrap()
            .unwrap()
            .outcome,
        MaintenanceOutcome::NoProgress
    );
}

#[test]
fn reopened_unpublished_attempts_redo_but_committed_checkpoint_does_not() {
    for failed in [false, true] {
        let (d, mut s) = fixture();
        originals(&mut s, 0, "A", &["a", "b"]);
        let scope = s.scope().clone();
        let config = identity("recovery");
        let snapshot = s.read_active_memory_snapshot(0).unwrap();
        let a = s
            .begin_maintenance(&snapshot, RecordKind::Reflection, "lost", &config)
            .unwrap();
        if failed {
            s.fail_maintenance(&a).unwrap();
        }
        drop(s);
        let mut s =
            MemoryStore::open_managed(&d.path().join("memory.sqlite"), scope.clone()).unwrap();
        let fresh = s.read_active_memory_snapshot(0).unwrap();
        let redo = s
            .begin_maintenance(&fresh, a.kind, "redo", &config)
            .unwrap();
        assert_eq!(redo.trigger_digest, a.trigger_digest);
        assert!(redo.revision > a.revision);
        let mut p = MaintenanceProposal {
            attempt: a,
            snapshot,
            batch_id: "old".into(),
            fully_read: vec![],
            additions: vec![],
            changes: vec![],
        };
        assert!(s.publish_maintenance(&p).is_err());
        p.attempt = redo;
        p.snapshot = fresh;
        p.batch_id = "saved".into();
        let batch = s.publish_maintenance(&p).unwrap();
        drop(s); // Lost reply after durable no-progress checkpoint.
        let mut s = MemoryStore::open_managed(&d.path().join("memory.sqlite"), scope).unwrap();
        assert_eq!(
            s.read_maintenance_batch(0, &p.batch_id, &maintenance_proposal_digest(&p).unwrap())
                .unwrap(),
            Some(batch.clone())
        );
        assert_eq!(s.publish_maintenance(&p).unwrap(), batch);
        assert_eq!(
            s.begin_maintenance(
                &s.read_active_memory_snapshot(0).unwrap(),
                p.attempt.kind,
                "duplicate",
                &config
            ),
            Err(StoreError::Validation(
                ValidationError::UnchangedMaintenanceTrigger
            ))
        );
        assert_eq!(
            db(&d)
                .query_row("SELECT count(*) FROM maintenance_batches", [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            1
        );
    }
}

#[test]
fn committed_batch_independently_fences_corrupt_attempt_reclaim() {
    for mutation in [
        "UPDATE maintenance_attempts SET outcome='failed',batch_id=NULL",
        "DELETE FROM maintenance_attempts",
    ] {
        let (d, mut s) = fixture();
        let scope = s.scope().clone();
        let config = identity("recovery");
        let snapshot = s.read_active_memory_snapshot(0).unwrap();
        let attempt = s
            .begin_maintenance(&snapshot, RecordKind::Reflection, "attempt", &config)
            .unwrap();
        let p = MaintenanceProposal {
            attempt,
            snapshot,
            batch_id: "caller-chosen-not-attempt-id".into(),
            fully_read: vec![],
            additions: vec![],
            changes: vec![],
        };
        let batch = s.publish_maintenance(&p).unwrap();
        assert_eq!(batch.outcome, MaintenanceOutcome::NoProgress);
        let original: String = db(&d)
            .query_row("SELECT result FROM maintenance_batches", [], |r| r.get(0))
            .unwrap();
        db(&d).execute_batch(mutation).unwrap();
        drop(s);
        let mut s = MemoryStore::open_managed(&d.path().join("memory.sqlite"), scope).unwrap();
        assert_eq!(
            s.begin_maintenance(
                &s.read_active_memory_snapshot(0).unwrap(),
                p.attempt.kind,
                "duplicate",
                &config,
            ),
            Err(StoreError::InvalidStoredData),
            "{mutation}"
        );
        let mut duplicate = p.clone();
        duplicate.attempt.id = "duplicate".into();
        duplicate.batch_id = "second".into();
        assert!(s.publish_maintenance(&duplicate).is_err());
        assert!(s
            .read_maintenance_attempt(0, p.attempt.kind, "duplicate")
            .unwrap()
            .is_none());
        let results: Vec<String> = db(&d)
            .prepare("SELECT result FROM maintenance_batches")
            .unwrap()
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert_eq!(results, vec![original]);
        assert_eq!(
            s.read_maintenance_batch(0, &p.batch_id, &batch.digest)
                .unwrap(),
            Some(batch)
        );
    }
}

#[test]
fn metadata_ignores_corrupt_bodies_but_refuses_corrupt_metadata_and_bounds() {
    let (d, mut s) = fixture();
    originals(&mut s, 0, "A", &["a", "b"]);
    reflect(&mut s, 0, &[]);
    let view = s.read_active_memory_snapshot(0).unwrap();
    db(&d)
        .execute("UPDATE records SET payload=zeroblob(600000)", [])
        .unwrap();
    assert_eq!(s.read_active_memory_snapshot(0).unwrap(), view);
    let headers = view
        .active
        .iter()
        .map(|r| r.header.clone())
        .collect::<Vec<_>>();
    assert_eq!(s.read_memberships(0, view.cut, &headers).unwrap().len(), 2);
    let mut p = proposal(
        &mut s,
        0,
        RecordKind::Observation,
        "metadata-parents",
        &["a", "b"],
    );
    p.additions
        .push(consolidation("c", RecordKind::Observation, &["a", "b"]));
    s.publish_maintenance(&p).unwrap();
    db(&d)
        .execute("UPDATE record_positions SET bounds='{}' WHERE id='a'", [])
        .unwrap();
    assert!(s.read_active_memory_snapshot(0).is_err());
    for sql in [
        "UPDATE records SET payload_digest='bad'",
        "UPDATE records SET admitted_classification='{}'",
        "UPDATE record_positions SET origin='bad'",
        "UPDATE records SET created_revision=999",
    ] {
        let (d, mut s) = fixture();
        originals(&mut s, 0, "A", &["a"]);
        db(&d)
            .execute_batch(&format!("PRAGMA ignore_check_constraints=ON;{sql}"))
            .unwrap();
        assert!(s.read_active_memory_snapshot(0).is_err(), "{sql}");
    }
}

#[test]
fn membership_events_stale_both_kinds_and_finite_cuts_keep_history() {
    let (d, mut s) = fixture();
    originals(&mut s, 0, "A", &["a", "b"]);
    reflect(&mut s, 0, &["r"]);
    let mut observation = proposal(
        &mut s,
        0,
        RecordKind::Observation,
        "observation",
        &["a", "b"],
    );
    observation
        .additions
        .push(consolidation("ab", RecordKind::Observation, &["a", "b"]));
    let cut = observation.snapshot.cut;
    let h = s
        .read_record_header("r", None, MAX_RECORD_HEADER_BYTES)
        .unwrap()
        .header
        .unwrap();
    let mut reflection = proposal(&mut s, 0, RecordKind::Reflection, "reflection", &["r"]);
    reflection.changes.push(remove("r", &[]));
    s.publish_maintenance(&reflection).unwrap();
    assert!(matches!(
        s.publish_maintenance(&observation),
        Err(StoreError::StaleRevision { .. })
    ));
    assert_eq!(
        s.read_memberships(0, cut, &[h.clone()]).unwrap()[0].state,
        MembershipState::Active
    );
    let removed = s
        .read_memberships(0, s.revision().unwrap(), &[h.clone()])
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(removed.state, MembershipState::Removed);
    assert!(removed.event.is_some());
    let mut p = proposal(&mut s, 0, RecordKind::Reflection, "restore", &["r"]);
    p.changes.push(restore("r"));
    s.publish_maintenance(&p).unwrap();
    assert_eq!(
        s.read_memberships(0, removed.event.unwrap().revision, &[h.clone()])
            .unwrap()[0]
            .state,
        MembershipState::Removed
    );
    assert_eq!(
        s.read_memberships(0, s.revision().unwrap(), &[h]).unwrap()[0].state,
        MembershipState::Active
    );
    db(&d)
        .execute("UPDATE membership_events SET action='{}'", [])
        .unwrap();
    assert!(s.read_active_memory_snapshot(0).is_err());
}

#[test]
fn malformed_bounded_proposals_refuse_without_partial_effects() {
    let (_d, mut s) = fixture();
    originals(&mut s, 0, "A", &["a", "b"]);
    reflect(&mut s, 0, &["r"]);
    let base = proposal(&mut s, 0, RecordKind::Observation, "invalid", &["a", "b"]);
    let mut cases = Vec::new();
    let mut p = base.clone();
    p.additions
        .push(consolidation("bad", RecordKind::Reflection, &["a", "b"]));
    cases.push(p);
    let mut p = base.clone();
    p.additions
        .push(consolidation("bad", RecordKind::Observation, &["a"]));
    cases.push(p);
    let mut p = base.clone();
    p.additions = vec![
        consolidation("first", RecordKind::Observation, &["a", "b"]),
        consolidation("forward", RecordKind::Observation, &["a", "first"]),
    ];
    cases.push(p);
    let mut p = base.clone();
    p.additions.push(consolidation(
        "bad",
        RecordKind::Observation,
        &["a", "missing"],
    ));
    cases.push(p);
    let mut p = base.clone();
    p.fully_read[0].record.header.scope.agent_id = "foreign".into();
    cases.push(p);
    let mut p = base.clone();
    p.fully_read[0].record.bounds.end.message = 999;
    cases.push(p);
    let mut p = base.clone();
    p.changes = vec![remove("a", &["b"]), remove("a", &[])];
    cases.push(p);
    let mut p = base.clone();
    p.changes.push(remove("a", &["r"]));
    cases.push(p);
    let mut p = base.clone();
    p.additions
        .push(consolidation("big", RecordKind::Observation, &["a", "b"]));
    p.additions[0].text = "x".repeat(MAX_APPEND_TEXT_BYTES + 1);
    cases.push(p);
    let mut p = base.clone();
    p.fully_read = vec![base.fully_read[0].clone(); MAX_MEMBERSHIP_INPUTS + 1];
    cases.push(p);
    let mut p = base.clone();
    p.additions = vec![
        consolidation("duplicate", RecordKind::Observation, &["a", "b"]);
        MAX_APPEND_RECORDS + 1
    ];
    cases.push(p);
    let mut p = base.clone();
    p.changes = vec![remove("a", &[]); MAX_MEMBERSHIP_CHANGES + 1];
    cases.push(p);
    let before = s.revision().unwrap();
    let checkpoint = s.read_checkpoint().unwrap();
    for p in cases {
        assert!(s.publish_maintenance(&p).is_err());
        assert_eq!(s.revision().unwrap(), before);
        assert_eq!(s.read_checkpoint().unwrap(), checkpoint);
        assert!(s.get("first").unwrap().is_none());
    }
    let headers = vec![base.fully_read[0].record.header.clone(); MAX_MEMBERSHIP_INPUTS + 1];
    assert!(s.read_memberships(0, before, &headers).is_err());
}

#[test]
fn escaped_replacement_metadata_round_trips_within_contract_bounds() {
    let (_d, mut s) = fixture();
    let mut names = vec!["root".to_owned()];
    names.extend((0..127).map(|i| format!("{}{:06}", "\"".repeat(1018), i)));
    for (batch, chunk) in names.chunks(64).enumerate() {
        let refs = chunk.iter().map(String::as_str).collect::<Vec<_>>();
        originals(&mut s, 0, &format!("capture-{batch}"), &refs);
        reflect(&mut s, 0, &[]);
    }
    let refs = names.iter().map(String::as_str).collect::<Vec<_>>();
    let mut p = proposal(&mut s, 0, RecordKind::Observation, "escaped", &refs);
    p.changes.push(MembershipChange {
        record_id: "root".into(),
        action: MembershipAction::Remove {
            reason: RemovalReason::Superseded,
            rationale: "\"".repeat(4096),
            replacements: names[1..].to_vec(),
        },
    });
    let b = s.publish_maintenance(&p).unwrap();
    assert_eq!(
        s.read_maintenance_batch(0, "escaped", &b.digest).unwrap(),
        Some(b)
    );
    let h = p.fully_read[0].record.header.clone();
    assert_eq!(
        s.read_memberships(0, s.revision().unwrap(), &[h]).unwrap()[0].state,
        MembershipState::Removed
    );
    assert_eq!(s.read_active_memory_snapshot(0).unwrap().active.len(), 127);
}

#[test]
fn active_snapshot_is_complete_or_refuses_at_cardinality_limit() {
    let (_d, mut s) = fixture();
    for batch in 0..64 {
        let names = (0..64)
            .map(|i| format!("r-{batch}-{i}"))
            .collect::<Vec<_>>();
        let refs = names.iter().map(String::as_str).collect::<Vec<_>>();
        originals(&mut s, 0, &format!("capture-{batch}"), &refs);
    }
    let view = s.read_active_memory_snapshot(0).unwrap();
    assert_eq!(view.active.len(), MAX_ACTIVE_RECORDS);
    originals(&mut s, 0, "one-too-many", &["overflow"]);
    assert!(matches!(
        s.read_active_memory_snapshot(0),
        Err(StoreError::Validation(ValidationError::RequestTooLarge))
    ));
}

#[test]
fn complete_snapshot_output_and_cumulative_publication_work_refuse() {
    let (_d, mut s) = fixture();
    for i in 0..17 {
        if i == 14 {
            while s
                .prepare_reflector(0, 64, MAX_REFLECTOR_INPUT_BYTES)
                .unwrap()
                .is_some()
            {
                reflect(&mut s, 0, &[]);
            }
            let mut p = proposal(
                &mut s,
                0,
                RecordKind::Observation,
                "work-bound",
                &["large-0", "large-1"],
            );
            p.additions.push(consolidation(
                "bounded",
                RecordKind::Observation,
                &["large-0", "large-1"],
            ));
            assert!(serde_json::to_vec(&p).unwrap().len() < MAX_MEMBERSHIP_BYTES);
            let revision = s.revision().unwrap();
            // Headers and proposal fit, but complete verification plus
            // examination exceeds the shared metadata-work budget.
            assert_eq!(
                s.publish_maintenance(&p),
                Err(StoreError::Validation(ValidationError::RequestTooLarge))
            );
            assert_eq!(s.revision().unwrap(), revision);
            assert!(s.get("bounded").unwrap().is_none());
        }
        capture(&mut s, &format!("large-{i}"));
        let input = s
            .prepare_observer(0, MAX_STAGE_INPUT_BYTES)
            .unwrap()
            .unwrap();
        let mut metadata = metadata();
        metadata.admitted_classification = Classification::Uncertain {
            catalog_id: None,
            label_ids: vec![],
            basis: None,
            explanation: "x".repeat(500_000),
        };
        let record = MemoryRecord {
            id: format!("large-{i}"),
            text: "observation".into(),
            metadata,
            derivation: Derivation::Observation {
                sources: vec![input.messages[0].binding.source.clone()],
            },
        };
        s.commit_observer(&format!("large-{i}"), &input, &[record])
            .unwrap();
    }
    assert_eq!(
        s.read_active_memory_snapshot(0),
        Err(StoreError::Validation(ValidationError::RequestTooLarge))
    );
}

#[test]
fn schema_twenty_two_without_batch_trigger_index_refuses_without_mutation() {
    let (d, s) = fixture();
    let scope = s.scope().clone();
    let path = d.path().join("memory.sqlite");
    drop(s);
    let c = db(&d);
    c.execute_batch("DROP INDEX maintenance_batches_trigger; PRAGMA user_version=22;")
        .unwrap();
    drop(c);
    let before = std::fs::read(&path).unwrap();
    assert!(matches!(
        MemoryStore::acquire(&path, &locator(), None),
        Err(StoreError::UnsupportedSchema { version: 22 })
    ));
    assert!(matches!(
        MemoryStore::open_managed(&path, scope.clone()),
        Err(StoreError::UnsupportedSchema { version: 22 })
    ));
    assert!(matches!(
        MemoryStore::open_managed_read_only(&path, scope),
        Err(StoreError::UnsupportedSchema { version: 22 })
    ));
    assert_eq!(
        MemoryStore::reset_locator(&path, &locator()),
        Err(StoreError::UnsupportedSchema { version: 22 })
    );
    assert_eq!(
        MemoryStore::retire_locator(&path, &locator()),
        Err(StoreError::UnsupportedSchema { version: 22 })
    );
    assert_eq!(std::fs::read(&path).unwrap(), before);
    assert_eq!(std::fs::read_dir(d.path()).unwrap().count(), 1);
}

#[test]
fn retirement_schema_and_reserved_writer_boundaries() {
    let (d, mut s) = fixture();
    originals(&mut s, 0, "A", &["a", "b"]);
    reflect(&mut s, 0, &[]);
    let mut p = proposal(&mut s, 0, RecordKind::Observation, "publish", &["a", "b"]);
    p.additions
        .push(consolidation("c", RecordKind::Observation, &["a", "b"]));
    p.changes.push(remove("a", &["c"]));
    s.publish_maintenance(&p).unwrap();
    let ro =
        MemoryStore::open_managed_read_only(&d.path().join("memory.sqlite"), s.scope().clone())
            .unwrap();
    let blocker = db(&d);
    blocker.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(ro.read_active_memory_snapshot(0).is_ok());
    let view = s.read_active_memory_snapshot(0).unwrap();
    assert!(s
        .begin_maintenance(&view, RecordKind::Reflection, "busy", &identity("busy"))
        .is_err());
    blocker.execute_batch("ROLLBACK").unwrap();
    s.retire().unwrap();
    assert_eq!(
        ro.read_active_memory_snapshot(0),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(s.publish_maintenance(&p), Err(StoreError::RetiredScope));
    for table in [
        "maintenance_batches",
        "maintenance_attempts",
        "membership_events",
        "maintenance_examination",
    ] {
        assert_eq!(
            db(&d)
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }
    assert_eq!(SCHEMA_VERSION, 23);
    assert_eq!(om_core::BINDING_API_VERSION, 36);
    for version in 1..SCHEMA_VERSION {
        let (d, s) = fixture();
        let c = db(&d);
        c.pragma_update(None, "user_version", version).unwrap();
        assert!(
            matches!(MemoryStore::open_managed(&d.path().join("memory.sqlite"),s.scope().clone()),Err(StoreError::UnsupportedSchema {version:v}) if v==version)
        );
        assert_eq!(
            c.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
                .unwrap(),
            version
        );
    }
}
