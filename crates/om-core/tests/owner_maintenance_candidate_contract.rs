//! Synthetic trusted-shaped assertions, not source policy, delivery or durable examination.
use om_core::{
    maintenance_candidate::*,
    membership::*,
    memory_render::*,
    recording::{
        maintenance::MaintenanceSubmissionStatus, owner_maintenance::*, RecordingError,
        TerminalStatus, MAX_DRAFTS, MAX_ENCODED_BYTES, MAX_REFERENCES, MAX_TEXT_BYTES,
    },
    records::*,
    stage_candidate::*,
    store::*,
};
use serde::Deserialize;
use serde_json::{json, value::RawValue, Value};
use sha2::{Digest, Sha256};

fn owner() -> MemoryOwnerIdentity {
    MemoryOwnerIdentity {
        host_namespace: "host".into(),
        persistence_domain: "local".into(),
        agent_id: "agent".into(),
        native_store_id: "store".into(),
        session_key: "key".into(),
        session_id: "session".into(),
        lineage_id: "lineage".into(),
        plugin_scope_epoch: "epoch".into(),
    }
}
fn window(n: u64) -> MemoryWindowId {
    MemoryWindowId::try_from(n).unwrap()
}
fn scope() -> ScopeIdentity {
    let o = owner();
    ScopeIdentity {
        host_namespace: o.host_namespace,
        persistence_domain: o.persistence_domain,
        agent_id: o.agent_id,
        native_store_id: o.native_store_id,
        session_key: o.session_key,
        session_id: o.session_id,
        lineage_id: o.lineage_id,
        plugin_scope_epoch: o.plugin_scope_epoch,
        native_generation: None,
    }
}
fn seal(p: &mut PositionedOwnerRecord, b: &mut BoundOwnerRecord) {
    b.header.payload_digest = record_payload_digest(&serde_json::to_string(&b.record).unwrap());
    b.header.admitted_classification = b.record.metadata.admitted_classification.clone();
    b.header.integrity_digest.clear();
    b.header.integrity_digest = format!(
        "{:x}",
        Sha256::new()
            .chain_update(b"om-owner-record-integrity-v1\0")
            .chain_update(serde_json::to_vec(&b.header).unwrap())
            .finalize()
    );
    p.header = b.header.clone();
    p.position_digest.clear();
    let domain = b"om-owner-position-v1";
    let encoded = serde_json::to_vec(p).unwrap();
    p.position_digest = format!(
        "{:x}",
        Sha256::new()
            .chain_update((domain.len() as u64).to_be_bytes())
            .chain_update(domain)
            .chain_update((encoded.len() as u64).to_be_bytes())
            .chain_update(encoded)
            .finalize()
    );
}
fn record(
    id: &str,
    n: u64,
    kind: RecordKind,
    history: bool,
) -> (PositionedOwnerRecord, BoundOwnerRecord) {
    let source = SourceReference {
        entry_id: format!("source-{n}"),
        content_digest: "source-digest".into(),
        parent_entry_id: None,
        sequence: Some(u64::MAX),
        timestamp: EvidenceTime::Unknown,
    };
    let lineage = if kind == RecordKind::Observation {
        vec![OwnerRecordEdge::Terminal {
            reference: TerminalSourceReference {
                scope: scope(),
                source: source.clone(),
                origin: if history {
                    TerminalSourceOrigin::HistoricalFragment {
                        import_id: "unexported-history-container".into(),
                        snapshot_digest: "a".repeat(64),
                        ordinal: 1,
                        manifest_digest: "b".repeat(64),
                        fragment_index: 0,
                    }
                } else {
                    TerminalSourceOrigin::Accepted {
                        delivery: AcceptedOrigin::AcceptedDelivery {
                            advancement_id: "unexported-accepted-container".into(),
                            captured_revision: 1,
                            message_index: 0,
                            message_digest: "c".repeat(64),
                        },
                    }
                },
            },
        }]
    } else {
        vec![OwnerRecordEdge::Memory {
            id: "parent".into(),
            record_kind: RecordKind::Observation,
            created_revision: 1,
            append_ordinal: 0,
        }]
    };
    let mut b = BoundOwnerRecord {
        header: OwnerRecordHeader {
            owner: owner(),
            birth_window: window(9),
            created_at_ms: 123,
            id: id.into(),
            kind,
            created_revision: 10 + n,
            append_ordinal: 0,
            admitted_classification: Classification::NotConfigured,
            payload_digest: String::new(),
            integrity_digest: String::new(),
            lineage,
        },
        record: MemoryRecord {
            id: id.into(),
            text: format!("exact \"雪\" {id}\n"),
            metadata: RecordMetadata {
                source_time: EvidenceTime::Unknown,
                event_time: EvidenceTime::UnixMillis(i64::MAX),
                importance: Importance::High,
                proposed_classification: Classification::NotConfigured,
                admitted_classification: Classification::NotConfigured,
                policy_revision: Some("retained policy".into()),
                explanation: Some("immutable metadata".into()),
            },
            derivation: if kind == RecordKind::Observation {
                Derivation::Observation {
                    sources: vec![source],
                }
            } else {
                Derivation::Reflection {
                    observation_ids: vec!["parent".into()],
                }
            },
        },
    };
    let pos = OwnerSourcePosition {
        window: window(9),
        segment: if history {
            OwnerSourceSegment::History
        } else {
            OwnerSourceSegment::Accepted
        },
        item: if history { 0 } else { n + 1 },
        message: 0,
        fragment: if history { Some(0) } else { None },
    };
    let mut p = PositionedOwnerRecord {
        header: b.header.clone(),
        bounds: OwnerSourceBounds {
            start: pos,
            end: pos,
        },
        origin: if kind == RecordKind::Observation {
            CreationOrigin::Observer
        } else {
            CreationOrigin::Reflector
        },
        position_digest: String::new(),
    };
    seal(&mut p, &mut b);
    (p, b)
}
fn other(k: RecordKind) -> RecordKind {
    if k == RecordKind::Observation {
        RecordKind::Reflection
    } else {
        RecordKind::Observation
    }
}
fn input(k: RecordKind) -> CapturedOwnerMemoryInput {
    let mut result = CapturedOwnerMemoryInput {
        snapshot: OwnerActiveMemorySnapshot {
            owner: owner(),
            window: window(9),
            cut: 100,
            view_version: 90,
            active: vec![],
        },
        bodies: vec![],
    };
    for (id, kind, history) in [
        ("accepted", k, false),
        ("historical", k, true),
        ("orientation", k, false),
        ("opposite", other(k), false),
    ] {
        let (p, b) = record(id, result.bodies.len() as u64, kind, history);
        result.snapshot.active.push(p);
        result.bodies.push(b);
    }
    result
}
fn options(k: RecordKind) -> MaintenanceCandidateOptions {
    MaintenanceCandidateOptions {
        kind: k,
        classification_mode: ClassificationMode::NotConfigured,
        pressure_tokens: 100,
        target_tokens: 50,
        max_candidates: 2,
        max_candidate_text_bytes: 65536,
        max_orientation_records: 64,
        max_orientation_text_bytes: 65536,
        max_output_bytes: MAX_REQUEST_BYTES,
    }
}
fn prepared(k: RecordKind) -> InstalledMaintenanceCandidate {
    prepare_installed_maintenance_candidate(&input(k), options(k)).unwrap()
}
fn body(c: &StageCandidate) -> Value {
    serde_json::from_str(&c.body).unwrap()
}
fn ids(b: &Value, field: &str) -> Vec<String> {
    b[field]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap().into())
        .collect()
}
fn proposal() -> String {
    json!({"outcome":"complete","additions":[{"localKey":"accepted","text":"combined","importance":"high","proposedClassification":{"state":"not_configured"},"parentIds":["historical","accepted"]}],"changes":[{"recordId":"accepted","action":{"action":"remove","reason":"superseded","rationale":"preserved","replacements":[{"kind":"addition","localKey":"accepted"},{"kind":"existing","id":"historical"}]}}]}).to_string()
}
fn register(
    r: &mut OwnerMaintenanceRecorder,
    identity: &CapturedOwnerMemoryIdentity,
    m: &OwnerRecordMembership,
    b: &BoundOwnerRecord,
) -> Result<(), RecordingError> {
    r.register_full_reads(&[OwnerFullReadInput {
        identity,
        membership: m,
        body: b,
    }])
}
fn inactive(k: RecordKind, archived: bool) -> (OwnerRecordMembership, BoundOwnerRecord) {
    let (mut p, mut b) = record("inactive", 20, k, true);
    let event = if archived {
        b.header.birth_window = window(8);
        p.bounds.start.window = window(8);
        p.bounds.end.window = window(8);
        None
    } else {
        Some(MembershipEvent {
            revision: 80,
            ordinal: 0,
            batch_id: "removed-batch".into(),
            action: MembershipAction::Remove {
                reason: RemovalReason::LowValue,
                rationale: "prior removal".into(),
                replacements: vec![],
            },
        })
    };
    seal(&mut p, &mut b);
    (
        OwnerRecordMembership {
            record: p,
            state: if archived {
                MembershipState::ArchivedByReset
            } else {
                MembershipState::Removed
            },
            event,
        },
        b,
    )
}

#[test]
fn mixed_origins_both_kinds_bind_one_true_identity_and_reuse_prompts_tools_and_canonical_records() {
    for k in [RecordKind::Observation, RecordKind::Reflection] {
        let input = input(k);
        let p = prepared(k);
        let c = &p.candidate;
        let b = body(c);
        let mut legacy_scope = scope();
        legacy_scope.native_generation = Some("legacy-only".into());
        let legacy = prepare_maintenance_candidate(
            &CapturedMemoryInput {
                snapshot: ActiveMemorySnapshot {
                    scope: legacy_scope,
                    processing_start: 0,
                    cut: 0,
                    view_version: 0,
                    active: vec![],
                },
                bodies: vec![],
            },
            options(k),
        )
        .unwrap();
        assert_eq!(
            (c.stage, c.prompt_version, c.system_prompt),
            (legacy.stage, legacy.prompt_version, legacy.system_prompt)
        );
        assert_eq!(c.tools, legacy.tools);
        assert_eq!(c.wire_version, 3);
        assert_eq!(
            (c.status, c.completeness, c.input_accounting, c.token_fit),
            (
                "candidate",
                "unassessed",
                "constructed_candidate_only",
                "unassessed"
            )
        );
        assert_eq!(
            c.recorder_request["profile"],
            "installed_owner_maintenance_v1"
        );
        assert_eq!(b["format"], "om-owner-maintenance-input-v1");
        assert_eq!(
            b["memoryIdentity"],
            serde_json::to_value(render_owner_current_memory(&input).unwrap().identity).unwrap()
        );
        assert_eq!(
            p.recorder.binding().identity(),
            &render_owner_current_memory(&input).unwrap().identity
        );
        assert_eq!(p.recorder.binding().kind(), k);
        assert_eq!(ids(&b, "records"), ["historical", "accepted"]); // creation selection, source presentation
        let expected_orientation = if k == RecordKind::Observation {
            ["orientation", "opposite"]
        } else {
            ["opposite", "orientation"]
        };
        assert_eq!(ids(&b, "orientation"), expected_orientation);
        let inventory_ids = c
            .input_inventory
            .iter()
            .map(|v| v["id"].as_str().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(
            inventory_ids,
            [
                "historical",
                "accepted",
                expected_orientation[0],
                expected_orientation[1]
            ]
        );
        assert_eq!(c.input_inventory[0]["citable"], true);
        assert_eq!(c.input_inventory[2]["citable"], false);
        assert_eq!(
            c.input_inventory[0]["integrityDigest"],
            input.bodies[1].header.integrity_digest
        );
        assert_eq!(
            c.input_inventory[0]["positionDigest"],
            input.snapshot.active[1].position_digest
        );
        assert_eq!(
            b["records"][0]["sourceBounds"]["start"],
            json!({"window":"9","segment":"history","item":"0","message":"0","fragment":"0"})
        );
        assert_eq!(
            b["records"][1]["sourceBounds"]["start"]["segment"],
            "accepted"
        );
        #[derive(Deserialize)]
        struct RawRecord {
            record: Box<RawValue>,
        }
        #[derive(Deserialize)]
        struct RawBody {
            records: Vec<RawRecord>,
        }
        let raw: RawBody = serde_json::from_str(&c.body).unwrap();
        assert_eq!(
            raw.records[0].record.get(),
            serde_json::to_string(&input.bodies[1].record).unwrap()
        );
        assert!(raw.records[0].record.get().contains(&i64::MAX.to_string()));
        for forbidden in [
            "unexported-history-container",
            "unexported-accepted-container",
            "native_generation",
            "lineage\":",
            "scope\":",
        ] {
            assert!(!c.body.contains(forbidden));
        }
        assert!(b["orientation"][0].get("record").is_none());
        assert_eq!(
            c.request_bytes,
            c.system_prompt.len() + c.body.len() + serde_json::to_string(&c.tools).unwrap().len()
        );
        assert_eq!(
            p.recorder
                .references()
                .iter()
                .map(OwnerFullReadReference::id)
                .collect::<Vec<_>>(),
            ["historical", "accepted"]
        );
        assert!(p.recorder.preflight(&["orientation"]).is_err());
        assert!(p.recorder.preflight(&["opposite"]).is_err());
        let mut reversed = input.clone();
        reversed.bodies.reverse();
        assert_eq!(
            prepare_installed_maintenance_candidate(&reversed, options(k))
                .unwrap()
                .candidate
                .body,
            c.body
        );
    }
}

#[test]
fn dynamic_full_reads_enable_restoration_consolidation_and_exact_orientation_promotion_only() {
    for k in [RecordKind::Observation, RecordKind::Reflection] {
        for archived in [false, true] {
            let mut p = prepared(k);
            let identity = p.recorder.binding().identity().clone();
            let (m, b) = inactive(k, archived);
            assert!(p.recorder.preflight(&["inactive"]).is_err());
            let mut proposal: Value = serde_json::from_str(&proposal()).unwrap();
            proposal["additions"][0]["parentIds"] = json!(["inactive", "accepted"]);
            proposal["changes"].as_array_mut().unwrap().push(json!({"recordId":"inactive","action":{"action":"restore","rationale":"reconsider"}}));
            assert!(p.recorder.submit(&proposal.to_string()).is_err());
            register(&mut p.recorder, &identity, &m, &b).unwrap();
            register(&mut p.recorder, &identity, &m, &b).unwrap(); // idempotent exact same read
            assert_eq!(p.recorder.references().len(), 3);
            let input = input(k);
            let orientation = OwnerRecordMembership {
                record: input.snapshot.active[2].clone(),
                state: MembershipState::Active,
                event: None,
            };
            register(&mut p.recorder, &identity, &orientation, &input.bodies[2]).unwrap();
            p.recorder
                .preflight(&["orientation", "inactive", "historical"])
                .unwrap();
            assert_eq!(
                p.recorder.submit(&proposal.to_string()),
                Ok(MaintenanceSubmissionStatus::Complete {
                    additions: 1,
                    changes: 2
                })
            );
            register(&mut p.recorder, &identity, &m, &b).unwrap(); // reads do not discard a valid slot
            p.candidate.recorder_request = json!({"binding":"not authority"});
            let OwnerMaintenanceFinishOutcome::Draft(batch) =
                p.recorder.finish(TerminalStatus::Clean)
            else {
                panic!()
            };
            assert_eq!(batch.binding().identity(), &identity);
            assert_eq!(batch.additions()[0].parents()[0].id(), "inactive");
            assert_eq!(batch.additions()[0].parents()[0].state(), &m.state);
            assert_eq!(
                batch.additions()[0].parents()[0].integrity_digest(),
                m.record.header.integrity_digest
            );
            assert_eq!(
                batch.additions()[0].parents()[0].position_digest(),
                m.record.position_digest
            );
            assert!(matches!(
                batch.changes()[1].action(),
                OwnerDraftAction::Restore { .. }
            ));
            let OwnerDraftAction::Remove { replacements, .. } = batch.changes()[0].action() else {
                panic!()
            };
            assert!(
                matches!(&replacements[0], OwnerReplacement::Addition { local_key } if local_key == "accepted")
            );
            assert!(
                matches!(&replacements[1], OwnerReplacement::Existing { reference } if reference.id() == "historical")
            );
            let encoded = serde_json::to_string(&batch).unwrap();
            assert!(
                !encoded.contains("source-")
                    && !encoded.contains("lineage\":")
                    && !encoded.contains("immutable metadata")
            );
        }
    }
}

#[test]
fn registration_rejects_rebinding_position_body_membership_substitution_and_is_atomic() {
    for k in [RecordKind::Observation, RecordKind::Reflection] {
        for field in 0..13 {
            let mut p = prepared(k);
            p.recorder.submit(&proposal()).unwrap();
            let mut identity = p.recorder.binding().identity().clone();
            let (m, b) = inactive(k, false);
            match field {
                0 => identity.owner.session_id.push('x'),
                1 => identity.window = window(8),
                2 => identity.cut -= 1,
                3 => identity.view_version -= 1,
                4 => identity.snapshot_digest = "f".repeat(64),
                _ => {}
            }
            let mut bad = m.clone();
            let mut bad_body = b.clone();
            match field {
                5 => bad.state = MembershipState::NotYetInWindow,
                6 => bad.event.as_mut().unwrap().revision = 101,
                7 => bad.event.as_mut().unwrap().revision = 91,
                8 => bad.record.position_digest = "e".repeat(64),
                9 => bad_body.record.text.push('!'),
                10 => {
                    bad_body.header.created_revision = 101;
                    seal(&mut bad.record, &mut bad_body);
                }
                11 => {
                    bad_body.header.birth_window = window(10);
                    seal(&mut bad.record, &mut bad_body);
                }
                12 => {
                    bad_body.header.kind = other(k);
                    seal(&mut bad.record, &mut bad_body);
                }
                _ => {}
            }
            assert!(
                register(&mut p.recorder, &identity, &bad, &bad_body).is_err(),
                "field {field}"
            );
            assert!(p.recorder.preflight(&["inactive"]).is_err());
            assert!(matches!(
                p.recorder.finish(TerminalStatus::Clean),
                OwnerMaintenanceFinishOutcome::Rejected
            ));
        }
        // Self-consistent same-ID replacement of a captured orientation header/body refuses.
        let input = input(k);
        let mut p = prepared(k);
        let identity = p.recorder.binding().identity().clone();
        let mut m = OwnerRecordMembership {
            record: input.snapshot.active[2].clone(),
            state: MembershipState::Active,
            event: None,
        };
        let mut b = input.bodies[2].clone();
        b.record.text.push('!');
        seal(&mut m.record, &mut b);
        assert!(register(&mut p.recorder, &identity, &m, &b).is_err());
        assert!(p.recorder.preflight(&["orientation"]).is_err());
        // Exact newly registered inactive input cannot later be substituted.
        let (m, b) = inactive(k, false);
        register(&mut p.recorder, &identity, &m, &b).unwrap();
        let mut bad = m.clone();
        let mut bb = b.clone();
        bb.record.text.push('!');
        seal(&mut bad.record, &mut bb);
        assert!(register(&mut p.recorder, &identity, &bad, &bb).is_err());
        let mut changed_event = m.clone();
        changed_event.event.as_mut().unwrap().batch_id.push('x');
        assert!(register(&mut p.recorder, &identity, &changed_event, &b).is_err());
        let (mut collision, mut cb) = record("coordinate-collision", 0, k, true);
        let event = m.event.clone();
        seal(&mut collision, &mut cb);
        assert!(register(
            &mut p.recorder,
            &identity,
            &OwnerRecordMembership {
                record: collision,
                state: MembershipState::Removed,
                event
            },
            &cb
        )
        .is_err());
        let (mut unknown, mut ub) = record("unknown-active", 21, k, true);
        seal(&mut unknown, &mut ub);
        assert!(register(
            &mut p.recorder,
            &identity,
            &OwnerRecordMembership {
                record: unknown,
                state: MembershipState::Active,
                event: None
            },
            &ub
        )
        .is_err());
        let mut p = prepared(k);
        let reads = [
            OwnerFullReadInput {
                identity: &identity,
                membership: &m,
                body: &b,
            },
            OwnerFullReadInput {
                identity: &identity,
                membership: &bad,
                body: &bb,
            },
        ];
        assert_eq!(
            p.recorder.register_full_reads(&reads),
            Err(RecordingError::DuplicateReference { index: 1 })
        );
        assert!(p.recorder.preflight(&["inactive"]).is_err());
        p.recorder.submit(&proposal()).unwrap(); // inventory survived, explicit repair is allowed
    }
}

#[test]
fn shared_submission_grammar_preserves_rejection_repair_empty_inability_and_terminal_withholding() {
    for k in [RecordKind::Observation, RecordKind::Reflection] {
        for invalid in [
            "{}".into(),
            proposal().replace("historical", "orientation"),
            proposal().replace("historical", "unknown"),
            proposal().replace("historical", "accepted"),
            proposal().replace("parentIds", "observationIds"),
            proposal().replace(
                "\"outcome\":\"complete\"",
                "\"outcome\":\"complete\",\"owner\":{}",
            ),
            proposal().replace(
                "\"importance\":\"high\"",
                "\"importance\":\"high\",\"importance\":\"high\"",
            ),
        ] {
            let mut p = prepared(k);
            p.recorder.submit(&proposal()).unwrap();
            assert!(p.recorder.submit(&invalid).is_err());
            assert!(matches!(
                p.recorder.finish(TerminalStatus::Clean),
                OwnerMaintenanceFinishOutcome::Rejected
            ));
        }
        assert!(matches!(
            prepared(k).recorder.finish(TerminalStatus::Clean),
            OwnerMaintenanceFinishOutcome::NoSubmission
        ));
        for (outcome, status) in [
            ("incomplete", MaintenanceSubmissionStatus::Incomplete),
            ("cannot_fit", MaintenanceSubmissionStatus::CannotFit),
        ] {
            let mut p = prepared(k);
            p.recorder.submit(&proposal()).unwrap();
            assert_eq!(
                p.recorder.submit(&json!({"outcome":outcome}).to_string()),
                Ok(status)
            );
            assert!(matches!(
                (outcome, p.recorder.finish(TerminalStatus::Clean)),
                ("incomplete", OwnerMaintenanceFinishOutcome::Incomplete)
                    | ("cannot_fit", OwnerMaintenanceFinishOutcome::CannotFit)
            ));
        }
        let mut p = prepared(k);
        p.recorder.submit(&proposal()).unwrap();
        assert!(p.recorder.submit("{}").is_err());
        p.recorder.submit(&proposal()).unwrap();
        p.recorder
            .submit(r#"{"outcome":"complete","additions":[],"changes":[]}"#)
            .unwrap();
        let OwnerMaintenanceFinishOutcome::Draft(batch) = p.recorder.finish(TerminalStatus::Clean)
        else {
            panic!()
        };
        assert!(batch.additions().is_empty() && batch.changes().is_empty());
        for terminal in [
            TerminalStatus::Failure,
            TerminalStatus::Cancelled,
            TerminalStatus::Length,
            TerminalStatus::Nonterminal,
        ] {
            let mut p = prepared(k);
            p.recorder.submit(&proposal()).unwrap();
            assert!(
                matches!(p.recorder.finish(terminal), OwnerMaintenanceFinishOutcome::Withheld(t) if t == terminal)
            );
        }
    }
}

#[test]
fn complete_input_validation_limits_no_refill_and_combined_text_accounting_remain_strict() {
    let k = RecordKind::Observation;
    let input = input(k);
    let mut o = options(k);
    o.max_candidates = 0;
    o.max_orientation_records = 0;
    for case in 0..8 {
        let mut bad = input.clone();
        match case {
            0 => {
                bad.bodies.pop();
            }
            1 => bad.bodies[3].record.text.push('!'),
            2 => bad.snapshot.active.reverse(),
            3 => {
                bad.bodies[3].record.metadata.proposed_classification = Classification::Uncertain {
                    catalog_id: None,
                    label_ids: vec![],
                    basis: None,
                    explanation: "unknown".into(),
                };
                seal(&mut bad.snapshot.active[3], &mut bad.bodies[3]);
            }
            4 => bad.snapshot.owner.session_id.push('!'),
            5 => bad.snapshot.view_version = 101,
            6 => {
                bad.bodies[3].record.text = "x".repeat(65537);
                seal(&mut bad.snapshot.active[3], &mut bad.bodies[3]);
            }
            _ => {
                bad.bodies[3].record.metadata.admitted_classification = Classification::Uncertain {
                    catalog_id: None,
                    label_ids: vec![],
                    basis: None,
                    explanation: "unknown".into(),
                };
                seal(&mut bad.snapshot.active[3], &mut bad.bodies[3]);
            }
        }
        assert!(
            prepare_installed_maintenance_candidate(&bad, o).is_err(),
            "case {case}"
        );
    }
    let mut o = options(k);
    o.max_orientation_records = 1;
    // Last same-kind orientation winner overlaps a candidate after extending its source end.
    let mut with_overlap = input.clone();
    with_overlap.snapshot.active[0].bounds.end.item = 9;
    seal(
        &mut with_overlap.snapshot.active[0],
        &mut with_overlap.bodies[0],
    );
    assert!(body(
        &prepare_installed_maintenance_candidate(&with_overlap, o)
            .unwrap()
            .candidate
    )["orientation"]
        .as_array()
        .unwrap()
        .is_empty());
    let baseline = prepared(k).candidate;
    let mut o = options(k);
    o.max_output_bytes = baseline.request_bytes;
    assert!(prepare_installed_maintenance_candidate(&input, o).is_ok());
    o.max_output_bytes -= 1;
    assert!(matches!(
        prepare_installed_maintenance_candidate(&input, o),
        Err(CandidateError::CannotFit)
    ));
    for case in 0..10 {
        let mut o = options(k);
        match case {
            0 => o.max_candidates = 65,
            1 => o.max_candidate_text_bytes = 65537,
            2 => o.max_orientation_records = 65,
            3 => o.max_orientation_text_bytes = 65537,
            4 => o.max_output_bytes = 0,
            5 => o.max_output_bytes = MAX_REQUEST_BYTES + 1,
            6 => o.pressure_tokens = 0,
            7 => o.target_tokens = 0,
            8 => o.target_tokens = 101,
            _ => o.classification_mode = ClassificationMode::Required,
        }
        assert!(prepare_installed_maintenance_candidate(&input, o).is_err());
    }
    let mut large = input.clone();
    large.bodies[0].record.text = "é".repeat(32768);
    seal(&mut large.snapshot.active[0], &mut large.bodies[0]);
    let c = prepare_installed_maintenance_candidate(&large, options(k))
        .unwrap()
        .candidate;
    assert_eq!(ids(&body(&c), "records"), ["accepted"]);
    assert!(ids(&body(&c), "orientation").is_empty());
    let mut o = options(k);
    o.max_candidate_text_bytes = 65535;
    o.max_candidates = 1;
    assert_eq!(
        ids(
            &body(
                &prepare_installed_maintenance_candidate(&large, o)
                    .unwrap()
                    .candidate
            ),
            "records"
        ),
        ["historical"]
    );
    let mut empty = input.clone();
    empty.bodies.clear();
    empty.snapshot.active.clear();
    assert!(prepare_installed_maintenance_candidate(&empty, options(k))
        .unwrap()
        .recorder
        .references()
        .is_empty());
}

#[test]
fn reference_draft_and_expanded_output_caps_apply_before_publishing_any_slot() {
    let k = RecordKind::Observation;
    let mut p = prepared(k);
    let identity = p.recorder.binding().identity().clone();
    let (m, b) = inactive(k, false);
    let many = (0..MAX_REFERENCES + 1)
        .map(|_| OwnerFullReadInput {
            identity: &identity,
            membership: &m,
            body: &b,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        p.recorder.register_full_reads(&many),
        Err(RecordingError::TooLarge)
    );
    assert_eq!(
        p.recorder.preflight(&vec!["historical"; 129]),
        Err(RecordingError::TooLarge)
    );
    assert_eq!(
        p.recorder.preflight(&["historical", "historical"]),
        Err(RecordingError::DuplicateCitation { index: 1 })
    );
    let base: Value = serde_json::from_str(&proposal()).unwrap();
    for case in 0..4 {
        let mut v = base.clone();
        let json = match case {
            0 => {
                v["additions"][0]["text"] = json!("x".repeat(MAX_TEXT_BYTES + 1));
                v.to_string()
            }
            1 => {
                v["additions"] = json!(vec![base["additions"][0].clone(); MAX_DRAFTS + 1]);
                v.to_string()
            }
            2 => {
                v["additions"][0]["parentIds"] = json!(vec!["historical"; MAX_REFERENCES + 1]);
                v.to_string()
            }
            _ => " ".repeat(MAX_ENCODED_BYTES + 1),
        };
        let mut p = prepared(k);
        p.recorder.submit(&proposal()).unwrap();
        assert_eq!(p.recorder.submit(&json), Err(RecordingError::TooLarge));
        assert!(matches!(
            p.recorder.finish(TerminalStatus::Clean),
            OwnerMaintenanceFinishOutcome::Rejected
        ));
    }
    // Cumulative registrations stop at 128 without publishing a partial tail.
    let mut expanded_cut = input(k);
    expanded_cut.snapshot.cut = 1000;
    expanded_cut.snapshot.view_version = 900;
    let mut p = prepare_installed_maintenance_candidate(&expanded_cut, options(k)).unwrap();
    let identity = p.recorder.binding().identity().clone();
    let members = (0..127)
        .map(|n| {
            let (pos, b) = record(&format!("late-{n}"), 20 + n, k, true);
            (
                OwnerRecordMembership {
                    record: pos,
                    state: MembershipState::Removed,
                    event: Some(MembershipEvent {
                        revision: 800,
                        ordinal: 0,
                        batch_id: "old-removal".into(),
                        action: MembershipAction::Remove {
                            reason: RemovalReason::LowValue,
                            rationale: "retained".into(),
                            replacements: vec![],
                        },
                    }),
                },
                b,
            )
        })
        .collect::<Vec<_>>();
    let reads = members
        .iter()
        .map(|(m, b)| OwnerFullReadInput {
            identity: &identity,
            membership: m,
            body: b,
        })
        .collect::<Vec<_>>();
    p.recorder.register_full_reads(&reads[..126]).unwrap();
    assert_eq!(p.recorder.references().len(), 128);
    p.recorder.register_full_reads(&reads[..126]).unwrap();
    assert_eq!(
        p.recorder.register_full_reads(&reads[125..]),
        Err(RecordingError::TooLarge)
    );
    assert!(p.recorder.preflight(&["late-125"]).is_ok());
    assert!(p.recorder.preflight(&["late-126"]).is_err());
    // Input JSON fits but repeated compact references exceed the expanded output cap.
    let mut i = input(k);
    i.snapshot.active.clear();
    i.bodies.clear();
    for n in 0..64 {
        let (pos, b) = record(&format!("{n:04}{}", "x".repeat(1020)), n, k, true);
        i.snapshot.active.push(pos);
        i.bodies.push(b);
    }
    let mut o = options(k);
    o.max_candidates = 64;
    let mut p = prepare_installed_maintenance_candidate(&i, o).unwrap();
    let ids = p
        .recorder
        .references()
        .iter()
        .map(|r| r.id().to_owned())
        .collect::<Vec<_>>();
    let mut v = base.clone();
    v["changes"] = json!([]);
    let mut a = base["additions"][0].clone();
    a["parentIds"] = json!(ids);
    v["additions"] = json!((0..7)
        .map(|n| {
            let mut a = a.clone();
            a["localKey"] = json!(format!("k{n}"));
            a
        })
        .collect::<Vec<_>>());
    assert!(v.to_string().len() < MAX_ENCODED_BYTES);
    assert_eq!(
        p.recorder.submit(&v.to_string()),
        Err(RecordingError::TooLarge)
    );
    assert!(matches!(
        p.recorder.finish(TerminalStatus::Clean),
        OwnerMaintenanceFinishOutcome::Rejected
    ));
}
