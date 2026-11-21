use om_core::{membership::*, memory_render::*, records::*, store::*};

fn input(kind: RecordKind, count: usize) -> CapturedMemoryInput {
    let scope = ScopeIdentity {
        host_namespace: "h".into(),
        persistence_domain: "d".into(),
        agent_id: "a".into(),
        native_store_id: "n".into(),
        session_key: "k".into(),
        session_id: "s".into(),
        lineage_id: "l".into(),
        native_generation: None,
        plugin_scope_epoch: "e".into(),
    };
    let mut input = CapturedMemoryInput {
        snapshot: ActiveMemorySnapshot {
            scope,
            processing_start: 0,
            cut: 10000,
            view_version: 9999,
            active: vec![],
        },
        bodies: vec![],
    };
    for n in 0..count {
        let record = MemoryRecord {
            id: format!("r{n}"),
            text: "original\n雪\\\"".into(),
            metadata: RecordMetadata {
                source_time: EvidenceTime::UnixMillis(-5),
                event_time: EvidenceTime::Unknown,
                importance: Importance::High,
                proposed_classification: Classification::NotConfigured,
                admitted_classification: Classification::NotConfigured,
                policy_revision: None,
                explanation: None,
            },
            derivation: match kind {
                RecordKind::Observation => Derivation::Observation {
                    sources: vec![SourceReference {
                        entry_id: "s".into(),
                        content_digest: "d".into(),
                        parent_entry_id: None,
                        sequence: None,
                        timestamp: EvidenceTime::Unknown,
                    }],
                },
                RecordKind::Reflection => Derivation::Reflection {
                    observation_ids: vec!["p".into()],
                },
            },
        };
        let header = RecordHeader {
            scope: input.snapshot.scope.clone(),
            id: record.id.clone(),
            kind,
            created_revision: 10 + n as u64,
            append_ordinal: 0,
            admitted_classification: record.metadata.admitted_classification.clone(),
            payload_digest: record_payload_digest(&serde_json::to_string(&record).unwrap()),
        };
        let pos = SourcePosition {
            segment: 1,
            item: 1,
            message: 0,
            fragment: 0,
        };
        input.snapshot.active.push(PositionedRecord {
            header: header.clone(),
            birth_window: 0,
            bounds: SourceBounds {
                start: pos,
                end: pos,
            },
            origin: match kind {
                RecordKind::Observation => CreationOrigin::Observer,
                RecordKind::Reflection => CreationOrigin::Reflector,
            },
        });
        input.bodies.push(BoundRecord { header, record });
    }
    input
}
fn proposal(
    input: &CapturedMemoryInput,
    kind: RecordKind,
    support: &[PositionedRecord],
) -> MaintenanceProposal {
    MaintenanceProposal {
        attempt: MaintenanceAttempt {
            scope: input.snapshot.scope.clone(),
            processing_start: input.snapshot.processing_start,
            kind,
            id: "attempt".into(),
            revision: 1,
            trigger_digest: "a".repeat(64),
            snapshot_digest: render_current_memory(input)
                .unwrap()
                .identity
                .snapshot_digest,
            view_version: input.snapshot.view_version,
            cut: input.snapshot.cut,
        },
        snapshot: input.snapshot.clone(),
        batch_id: "batch".into(),
        fully_read: support
            .iter()
            .cloned()
            .map(|record| RecordMembership {
                record,
                state: MembershipState::Active,
                event: None,
            })
            .collect(),
        additions: vec![],
        changes: vec![],
    }
}
fn addition(p: &mut MaintenanceProposal, id: &str, text: &str) {
    let kind = p.attempt.kind;
    p.additions.push(MemoryRecord {
        id: id.into(),
        text: text.into(),
        metadata: input(kind, 1).bodies.remove(0).record.metadata,
        derivation: match kind {
            RecordKind::Observation => Derivation::ConsolidatedObservation {
                observation_ids: vec!["r0".into(), "r1".into()],
            },
            RecordKind::Reflection => Derivation::ConsolidatedReflection {
                reflection_ids: vec!["r0".into(), "r1".into()],
            },
        },
    });
}
fn remove(id: &str) -> MembershipChange {
    MembershipChange {
        record_id: id.into(),
        action: MembershipAction::Remove {
            reason: RemovalReason::LowValue,
            rationale: "bounded test".into(),
            replacements: vec![],
        },
    }
}
fn check_before(c: &MaintenancePressureComparison, input: &CapturedMemoryInput) {
    let r = render_current_memory(input).unwrap();
    assert_eq!(c.identity, r.identity);
    assert_eq!(c.before.text_sha256, r.text_sha256);
    assert_eq!(c.before.emitted_bytes, r.emitted_bytes);
    assert_eq!(c.before.estimated_tokens, r.estimated_tokens);
    assert_eq!(c.before.selected_ids, r.selected_ids);
    assert_eq!(c.renderer_version, r.renderer_version);
    assert_eq!(c.estimator_version, r.estimator_version);
}
#[test]
fn empty_no_change_and_baseline_agree_exactly() {
    for count in [0, 3] {
        let input = input(RecordKind::Observation, count);
        let p = proposal(&input, RecordKind::Observation, &[]);
        let c = compare_maintenance(&input, &p, &[], 1).unwrap();
        check_before(&c, &input);
        assert_eq!(c.before, c.after);
        assert!(c.no_worse);
        assert_eq!(c.proposal_digest, maintenance_proposal_digest(&p).unwrap());
        assert_eq!(c.target_tokens, 1);
        assert_eq!(
            format!("{c:?}"),
            "MaintenancePressureComparison(<protected>)"
        );
    }
}
#[test]
fn excess_not_raw_growth_controls_feedback_and_both_kinds_count() {
    for kind in [RecordKind::Observation, RecordKind::Reflection] {
        let input = input(kind, 3);
        let mut p = proposal(&input, kind, &input.snapshot.active[..1]);
        p.changes.push(remove("r0"));
        let c = compare_maintenance(&input, &p, &input.bodies[..1], 1).unwrap();
        check_before(&c, &input);
        assert!(c.no_worse && c.after_excess > 0 && c.after_excess < c.before_excess);
        assert_eq!(c.after.estimated_tokens, c.after.emitted_bytes.div_ceil(4));
        assert!(c.after.emitted_bytes > input.bodies[1].record.text.len() * 2);
        let mut p = proposal(&input, kind, &input.snapshot.active[..2]);
        addition(&mut p, "new", "\n\"\\雪");
        let c = compare_maintenance(&input, &p, &input.bodies[..2], 10000).unwrap();
        assert!(c.no_worse && c.after.emitted_bytes > c.before.emitted_bytes);
        assert_eq!((c.before_excess, c.after_excess), (0, 0));
        let c = compare_maintenance(&input, &p, &input.bodies[..2], 1).unwrap();
        assert!(!c.no_worse && c.after_excess > c.before_excess);
        assert_eq!(c.after.selected_ids, ["r0", "r1", "r2", "new"]);
    }
}
#[test]
fn pending_ties_union_old_spans_and_restores_keep_real_positions_at_max_cut() {
    let mut input = input(RecordKind::Observation, 3);
    let archived = input.snapshot.active.remove(0);
    let archived_body = input.bodies.remove(0);
    input.snapshot.processing_start = 5;
    input.snapshot.cut = i64::MAX as u64;
    input.snapshot.active[0].birth_window = 5;
    input.snapshot.active[0].bounds.start.item = 6;
    input.snapshot.active[0].bounds.end.item = 6;
    input.snapshot.active[1].birth_window = 5;
    input.snapshot.active[1].bounds.start.item = 6;
    input.snapshot.active[1].bounds.end.item = 6;
    let mut p = proposal(
        &input,
        RecordKind::Observation,
        &[archived.clone(), input.snapshot.active[0].clone()],
    );
    p.fully_read[0].state = MembershipState::ArchivedByReset;
    addition(&mut p, "pending-first", "small");
    addition(&mut p, "pending-second", "small");
    p.changes.push(MembershipChange {
        record_id: "r0".into(),
        action: MembershipAction::Restore {
            rationale: "reconsider reset".into(),
        },
    });
    let bodies = [archived_body, input.bodies[0].clone()];
    let c = compare_maintenance(&input, &p, &bodies, 1).unwrap();
    assert_eq!(
        c.after.selected_ids,
        ["r0", "r1", "r2", "pending-first", "pending-second"]
    );
    // Independently render the same display rows with real, merely illustrative
    // committed coordinates. These are test expectations, never comparator state.
    let mut expected = input.clone();
    expected.snapshot.active.insert(0, archived);
    expected.bodies.insert(0, bodies[0].clone());
    for (ordinal, r) in p.additions.iter().enumerate() {
        let header = RecordHeader {
            scope: expected.snapshot.scope.clone(),
            id: r.id.clone(),
            kind: r.kind(),
            created_revision: 20,
            append_ordinal: ordinal,
            admitted_classification: r.metadata.admitted_classification.clone(),
            payload_digest: record_payload_digest(&serde_json::to_string(r).unwrap()),
        };
        expected.snapshot.active.push(PositionedRecord {
            header: header.clone(),
            birth_window: 5,
            bounds: SourceBounds {
                start: SourcePosition {
                    segment: 1,
                    item: 1,
                    message: 0,
                    fragment: 0,
                },
                end: input.snapshot.active[0].bounds.end,
            },
            origin: CreationOrigin::Maintenance,
        });
        expected.bodies.push(BoundRecord {
            header,
            record: r.clone(),
        });
    }
    let actual = render_current_memory(&expected).unwrap();
    assert_eq!(c.after.text_sha256, actual.text_sha256);
    assert_eq!(c.after.emitted_bytes, actual.emitted_bytes);
}

#[test]
fn exact_support_membership_and_bindings_refuse_inconsistent_inputs() {
    let input = input(RecordKind::Observation, 3);
    let mut p = proposal(&input, RecordKind::Observation, &input.snapshot.active[..2]);
    addition(&mut p, "new", "summary");
    assert!(compare_maintenance(&input, &p, &input.bodies[..2], 1).is_ok());
    for mutation in 0..28 {
        let mut p = p.clone();
        let mut bodies = input.bodies[..2].to_vec();
        match mutation {
            0 => {
                bodies.pop();
            }
            1 => {
                bodies.push(bodies[0].clone());
            }
            2 => bodies[1] = bodies[0].clone(),
            3 => bodies[0].record.text.push('!'),
            4 => bodies[0].header.scope.agent_id = "other".into(),
            5 => p.snapshot.view_version -= 1,
            6 => p.attempt.snapshot_digest = "f".repeat(64),
            7 => p.attempt.scope.agent_id = "other".into(),
            8 => p.attempt.processing_start = 1,
            9 => p.attempt.cut -= 1,
            10 => p.attempt.revision = 0,
            11 => p.fully_read[0].state = MembershipState::NotYetInWindow,
            12 => p.fully_read[0].state = MembershipState::Removed,
            13 => p.fully_read[0].record.bounds.start.item = 2,
            14 => p.fully_read[0].record.origin = CreationOrigin::Reflector,
            15 => p.fully_read[0].record.birth_window = 1,
            16 => p.fully_read[0].record.header.created_revision = 10001,
            17 => p.fully_read[0].record.header.kind = RecordKind::Reflection,
            18 => p.additions[0].id = "r2".into(), // Current but not support.
            19 => {
                p.additions[0].derivation = Derivation::ConsolidatedObservation {
                    observation_ids: vec!["r0".into(), "missing".into()],
                }
            }
            20 => {
                p.additions[0].derivation = Derivation::ConsolidatedReflection {
                    reflection_ids: vec!["r0".into(), "r1".into()],
                }
            }
            21 => p.additions.push(p.additions[0].clone()),
            22 => p.changes.push(remove("missing")),
            23 => {
                p.changes.push(remove("r0"));
                p.changes.push(remove("r0"));
            }
            24 => p.changes.push(MembershipChange {
                record_id: "r0".into(),
                action: MembershipAction::Restore {
                    rationale: "already active".into(),
                },
            }),
            25 => {
                p.fully_read.push(RecordMembership {
                    record: input.snapshot.active[2].clone(),
                    state: MembershipState::Active,
                    event: None,
                });
                bodies.push(input.bodies[2].clone());
            }
            26 => {
                p.changes.push(remove("r0"));
                if let MembershipAction::Remove { replacements, .. } = &mut p.changes[0].action {
                    replacements.push("missing".into());
                }
            }
            _ => {
                p.changes.push(remove("r0"));
                if let MembershipAction::Remove { rationale, .. } = &mut p.changes[0].action {
                    rationale.clear();
                }
            }
        }
        assert_eq!(
            compare_maintenance(&input, &p, &bodies, 1),
            Err(MemoryRenderError::InvalidInput),
            "mutation {mutation}"
        );
    }
    for target in [0, i64::MAX as u64 + 1] {
        assert_eq!(
            compare_maintenance(&input, &p, &input.bodies[..2], target),
            Err(MemoryRenderError::InvalidInput)
        );
    }
}

#[test]
fn historical_events_and_creation_coordinate_collisions_are_checked() {
    let mut input = input(RecordKind::Observation, 3);
    let old = input.snapshot.active.remove(0);
    let old_body = input.bodies.remove(0);
    let mut p = proposal(&input, RecordKind::Observation, &[old]);
    let event = MembershipEvent {
        batch_id: "prior".into(),
        revision: 15,
        ordinal: 0,
        action: remove("r0").action,
    };
    p.fully_read[0].state = MembershipState::Removed;
    p.fully_read[0].event = Some(event);
    p.changes.push(MembershipChange {
        record_id: "r0".into(),
        action: MembershipAction::Restore {
            rationale: "reconsider removal".into(),
        },
    });
    let bodies = vec![old_body];
    let c = compare_maintenance(&input, &p, &bodies, 1).unwrap();
    assert_eq!(c.after.selected_ids, ["r0", "r1", "r2"]);
    assert!(!c.no_worse);
    for mutation in 0..11 {
        let mut bad = p.clone();
        let mut bodies = bodies.clone();
        match mutation {
            0 => bad.fully_read[0].event.as_mut().unwrap().revision = 10,
            1 => bad.fully_read[0].event.as_mut().unwrap().revision = input.snapshot.cut + 1,
            2 => {
                bad.fully_read[0].event.as_mut().unwrap().revision = input.snapshot.view_version + 1
            }
            3 => bad.fully_read[0].event.as_mut().unwrap().ordinal = 64,
            4 => bad.fully_read[0].event.as_mut().unwrap().batch_id.clear(),
            5 => {
                bad.fully_read[0].event.as_mut().unwrap().action = MembershipAction::Restore {
                    rationale: "state disagrees".into(),
                }
            }
            6 => bad.fully_read[0].event = None,
            7 => bad.fully_read[0].state = MembershipState::Active,
            8 => {
                bad.fully_read[0].record.header.created_revision =
                    input.snapshot.active[0].header.created_revision;
                bodies[0].header = bad.fully_read[0].record.header.clone();
            }
            9 => {
                bad.fully_read[0].record.bounds.end.segment = 2;
            }
            _ => {
                bad.changes[0] = remove("r0");
            }
        }
        assert_eq!(
            compare_maintenance(&input, &bad, &bodies, 1),
            Err(MemoryRenderError::InvalidInput),
            "event mutation {mutation}"
        );
    }
    // Active support restored in this window must also exactly match the full view.
    let mut active = p.clone();
    active.fully_read[0].state = MembershipState::Active;
    active.fully_read[0].event.as_mut().unwrap().action = MembershipAction::Restore {
        rationale: "restored".into(),
    };
    active.changes[0] = remove("r0");
    assert!(compare_maintenance(&input, &active, &bodies, 1).is_err());
}

#[test]
fn count_complete_encoded_input_and_escaped_output_limits_refuse() {
    let base = input(RecordKind::Observation, 2);
    let mut p = proposal(&base, RecordKind::Observation, &base.snapshot.active);
    addition(&mut p, "new", "small");
    let mut too_many = base.clone();
    too_many.snapshot.active = vec![base.snapshot.active[0].clone(); MAX_ACTIVE_RECORDS + 1];
    assert_eq!(
        compare_maintenance(&too_many, &p, &base.bodies, 1),
        Err(MemoryRenderError::LimitExceeded)
    );
    let bodies = vec![base.bodies[0].clone(); MAX_MEMBERSHIP_INPUTS + 1];
    assert_eq!(
        compare_maintenance(&base, &p, &bodies, 1),
        Err(MemoryRenderError::LimitExceeded)
    );
    let mut too_many = p.clone();
    too_many.additions = vec![p.additions[0].clone(); MAX_APPEND_RECORDS + 1];
    assert_eq!(
        compare_maintenance(&base, &too_many, &base.bodies, 1),
        Err(MemoryRenderError::LimitExceeded)
    );
    let mut too_many = p.clone();
    too_many.changes = vec![remove("r0"); MAX_MEMBERSHIP_CHANGES + 1];
    assert_eq!(
        compare_maintenance(&base, &too_many, &base.bodies, 1),
        Err(MemoryRenderError::LimitExceeded)
    );
    p.additions[0].text = "x".repeat(MAX_APPEND_TEXT_BYTES + 1);
    assert_eq!(
        compare_maintenance(&base, &p, &base.bodies, 1),
        Err(MemoryRenderError::LimitExceeded)
    );
    let mut many = input(RecordKind::Observation, MAX_ACTIVE_RECORDS);
    let mut p = proposal(&many, RecordKind::Observation, &many.snapshot.active[..2]);
    addition(&mut p, "new", "small");
    assert_eq!(
        compare_maintenance(&many, &p, &many.bodies[..2], 1),
        Err(MemoryRenderError::LimitExceeded)
    );
    // Result count is legal when an explicit removal offsets the addition.
    p.changes.push(remove("r0"));
    assert!(compare_maintenance(&many, &p, &many.bodies[..2], 1).is_ok());
    drop(p);
    many.bodies[0].record.metadata.explanation = Some("x".repeat(MAX_MEMORY_RENDER_BYTES));
    let mut p = proposal(&base, RecordKind::Observation, &[]);
    p.snapshot = many.snapshot.clone(); // Aggregate refusal must precede mismatches.
    assert_eq!(
        compare_maintenance(&many, &p, &[], 1),
        Err(MemoryRenderError::LimitExceeded)
    );
    // Rendered text is legal, but the JSON-escaped result envelope is too large.
    let mut escaped = input(RecordKind::Observation, 19);
    for (p, b) in escaped.snapshot.active.iter_mut().zip(&mut escaped.bodies) {
        b.record.text = "\u{1}".repeat(MAX_APPEND_TEXT_BYTES);
        b.header.payload_digest = record_payload_digest(&serde_json::to_string(&b.record).unwrap());
        p.header = b.header.clone();
    }
    // Build the binding without rendering the intentionally oversized result.
    let mut p = proposal(&base, RecordKind::Observation, &[]);
    p.snapshot = escaped.snapshot.clone();
    p.attempt.scope = escaped.snapshot.scope.clone();
    p.attempt.cut = escaped.snapshot.cut;
    p.attempt.view_version = escaped.snapshot.view_version;
    let bytes = serde_json::to_vec(&p.snapshot).unwrap();
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    let domain = b"om-maintenance-snapshot-v1";
    hash.update((domain.len() as u64).to_be_bytes());
    hash.update(domain);
    hash.update((bytes.len() as u64).to_be_bytes());
    hash.update(bytes);
    p.attempt.snapshot_digest = format!("{:x}", hash.finalize());
    assert!(
        serde_json::to_vec(&(&escaped, &p, &[] as &[BoundRecord], 1u64))
            .unwrap()
            .len()
            < MAX_MEMORY_RENDER_BYTES
    );
    assert_eq!(
        compare_maintenance(&escaped, &p, &[], 1),
        Err(MemoryRenderError::LimitExceeded)
    );
}
