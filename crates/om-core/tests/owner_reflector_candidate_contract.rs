//! Synthetic trusted-shaped reads only. No store eligibility or delivery claim.
use om_core::{
    memory_render::CapturedOwnerMemoryIdentity,
    recording::{owner_reflector::*, RecordingError, SubmissionStatus, TerminalStatus},
    records::*,
    stage_candidate::*,
    store::*,
};
use serde_json::{json, Value};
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
fn scope(generation: Option<&str>) -> ScopeIdentity {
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
        native_generation: generation.map(str::to_owned),
    }
}
fn seal(b: &mut BoundOwnerRecord) {
    b.header.payload_digest = record_payload_digest(&serde_json::to_string(&b.record).unwrap());
    b.header.integrity_digest.clear();
    b.header.integrity_digest = format!(
        "{:x}",
        Sha256::new()
            .chain_update(b"om-owner-record-integrity-v1\0")
            .chain_update(serde_json::to_string(&b.header).unwrap().as_bytes())
            .finalize()
    );
}
fn body(id: &str, ordinal: usize) -> BoundOwnerRecord {
    let source = SourceReference {
        entry_id: format!("source-{id}"),
        content_digest: "source-claim".into(),
        parent_entry_id: None,
        sequence: Some(ordinal as u64),
        timestamp: EvidenceTime::Unknown,
    };
    let origin = if ordinal == 0 {
        TerminalSourceOrigin::HistoricalFragment {
            import_id: "import".into(),
            snapshot_digest: "a".repeat(64),
            ordinal: 1,
            manifest_digest: "b".repeat(64),
            fragment_index: 0,
        }
    } else {
        TerminalSourceOrigin::Accepted {
            delivery: AcceptedOrigin::AcceptedDelivery {
                advancement_id: "accepted".into(),
                captured_revision: 1,
                message_index: 0,
                message_digest: "c".repeat(64),
            },
        }
    };
    let mut b = BoundOwnerRecord {
        header: OwnerRecordHeader {
            owner: owner(),
            birth_window: MemoryWindowId::INITIAL,
            created_at_ms: 123,
            id: id.into(),
            kind: RecordKind::Observation,
            created_revision: 1,
            append_ordinal: ordinal,
            admitted_classification: Classification::NotConfigured,
            payload_digest: String::new(),
            integrity_digest: String::new(),
            lineage: vec![OwnerRecordEdge::Terminal {
                reference: TerminalSourceReference {
                    scope: scope(if ordinal == 0 {
                        None
                    } else {
                        Some("accepted-generation")
                    }),
                    source: source.clone(),
                    origin,
                },
            }],
        },
        record: MemoryRecord {
            id: id.into(),
            text: format!(" exact {id}\nunknown dates "),
            metadata: RecordMetadata {
                source_time: EvidenceTime::Unknown,
                event_time: EvidenceTime::UnixMillis(i64::MAX),
                importance: Importance::High,
                proposed_classification: Classification::NotConfigured,
                admitted_classification: Classification::NotConfigured,
                policy_revision: None,
                explanation: None,
            },
            derivation: Derivation::Observation {
                sources: vec![source],
            },
        },
    };
    seal(&mut b);
    b
}
fn prior(b: &BoundOwnerRecord) -> OwnerPriorMemory {
    OwnerPriorMemory {
        id: b.header.id.clone(),
        record_kind: b.header.kind,
        text: b.record.text.clone(),
        source_time: b.record.metadata.source_time.clone(),
        event_time: b.record.metadata.event_time.clone(),
        importance: b.record.metadata.importance.clone(),
        classification: b.header.admitted_classification.clone(),
        birth_window: b.header.birth_window,
        created_revision: b.header.created_revision,
        append_ordinal: b.header.append_ordinal,
        payload_digest: b.header.payload_digest.clone(),
        integrity_digest: b.header.integrity_digest.clone(),
    }
}
fn input() -> InstalledReflectorInput {
    let bodies = vec![body("historical", 0), body("accepted", 1)];
    let expected = MemoryOwnerBinding {
        owner: owner(),
        active_window: MemoryWindowId::INITIAL,
    };
    let page = OwnerReflectorPage::from_checkpoint_transport(OwnerReflectorCheckpoint {
        binding: expected.clone(),
        expected_revision: 0,
        after: None,
        upper_graph_revision: 2,
        source_cut: Some((
            HistoricalImportDescriptor {
                scope: scope(None),
                import_id: "import".into(),
                source_format: "synthetic-events-v1".into(),
                snapshot_digest: "a".repeat(64),
                expected_event_count: 1,
                expected_encoded_bytes: 64,
            },
            2,
        )),
        limit: 64,
        max_bytes: MAX_REFLECTOR_INPUT_BYTES,
        headers: bodies.iter().map(|b| b.header.clone()).collect(),
        frontier: OwnerReflectorFrontier::Blocked {
            at: CreationCoordinate {
                revision: 2,
                ordinal: 0,
            },
        },
    })
    .unwrap();
    let mut orientation_only = prior(&body("orientation-only", 2));
    orientation_only.created_revision = 3;
    InstalledReflectorInput {
        expected,
        page,
        bodies,
        classification_mode: ClassificationMode::NotConfigured,
        max_output_bytes: MAX_REQUEST_BYTES,
        owner_orientation: OwnerOrientation {
            purpose: "bounded_orientation".into(),
            identity: CapturedOwnerMemoryIdentity {
                owner: owner(),
                window: MemoryWindowId::INITIAL,
                cut: 4,
                view_version: 3,
                snapshot_digest: "d".repeat(64),
            },
            selected: vec![orientation_only],
        },
    }
}
fn replace_page(r: &mut InstalledReflectorInput, f: impl FnOnce(&mut OwnerReflectorCheckpoint)) {
    let mut p = r.page.checkpoint_transport();
    f(&mut p);
    r.page = OwnerReflectorPage::from_checkpoint_transport(p).unwrap();
}
fn proposal(ids: &[&str]) -> String {
    json!({"outcome":"complete","records":[{"text":" draft ","importance":"high",
        "proposedClassification":{"state":"not_configured"},"supportingObservationIds":ids}]})
    .to_string()
}
fn prepared() -> InstalledReflectorCandidate {
    prepare_installed_reflector_candidate(input()).unwrap()
}

#[test]
fn mixed_origins_use_one_prompt_tools_body_and_frozen_owner_recorder() {
    let InstalledReflectorCandidate {
        candidate,
        mut recorder,
    } = prepared();
    let legacy = prepare_stage_candidate(CandidateInput {
        scope: scope(Some("legacy")),
        provenance: None,
        classification_mode: ClassificationMode::NotConfigured,
        orientation: vec![],
        max_output_bytes: MAX_REQUEST_BYTES,
        evidence: Evidence::Reflector(vec![]),
    })
    .unwrap();
    assert_eq!(candidate.wire_version, 3);
    assert_eq!(candidate.prompt_version, "om-reflector-v5");
    assert_eq!(candidate.system_prompt, REFLECTOR_PROMPT);
    assert_eq!(candidate.system_prompt, legacy.system_prompt);
    assert_eq!(candidate.tools, legacy.tools);
    let body: Value = serde_json::from_str(&candidate.body).unwrap();
    assert_eq!(body["observations"].as_array().unwrap().len(), 2);
    assert_eq!(
        body["observations"][0]["text"],
        input().bodies[0].record.text
    );
    assert_eq!(body["observations"][1]["id"], "accepted");
    for forbidden in [
        "native_generation",
        "accepted-generation",
        "lineage",
        "fragment_index",
        "createdRevision",
    ] {
        assert!(!candidate.body.contains(forbidden));
    }
    assert_eq!(candidate.input_inventory.len(), 2);
    assert_eq!(candidate.input_inventory[0]["citable"], true);
    assert_eq!(
        candidate.owner_orientation_binding.as_ref().unwrap()["selected"][0]["citable"],
        false
    );
    assert_eq!(
        candidate.request_bytes,
        candidate.system_prompt.len()
            + candidate.body.len()
            + serde_json::to_string(&candidate.tools).unwrap().len()
    );
    let binding = recorder.binding().clone();
    assert_eq!(binding.owner(), &input().expected);
    assert_eq!(binding.observation_ids(), &["historical", "accepted"]);
    assert_eq!(binding.page_digest().len(), 64);
    assert!(recorder.preflight(&["accepted", "historical"]).is_ok());
    assert_eq!(
        recorder.preflight(&["orientation-only"]),
        Err(RecordingError::UnknownCitation { index: 0 })
    );
    assert_eq!(
        recorder
            .submit(&proposal(&["accepted", "historical"]))
            .unwrap(),
        SubmissionStatus::Complete { count: 1 }
    );
    let OwnerReflectorFinishOutcome::Draft(batch) = recorder.finish(TerminalStatus::Clean) else {
        panic!()
    };
    assert_eq!(batch.binding(), &binding);
    assert_eq!(batch.drafts()[0].observation_indices(), &[1, 0]);
    assert_eq!(batch.drafts()[0].content().text(), " draft ");
    let serialized = serde_json::to_string(&batch).unwrap();
    assert!(!serialized.contains("generation"));
    assert!(!serialized.contains("\"lineage\":")); // Owner lineage_id is present, not ancestry.
}

#[test]
fn exact_overlap_is_rendered_and_charged_once_at_independent_orientation_cut() {
    let baseline = prepared().candidate;
    let mut r = input();
    r.owner_orientation.selected.push(prior(&r.bodies[0]));
    r.max_output_bytes = baseline.request_bytes;
    let with_overlap = prepare_installed_reflector_candidate(r).unwrap().candidate;
    assert_eq!(with_overlap.body, baseline.body);
    assert_eq!(with_overlap.request_bytes, baseline.request_bytes);
    // The overlap is also only charged once against the 64 KiB text ceiling.
    let mut r = input();
    r.bodies[0].record.text = "x".repeat(65000);
    seal(&mut r.bodies[0]);
    let h = r.bodies[0].header.clone();
    replace_page(&mut r, |p| p.headers[0] = h);
    r.owner_orientation.selected.push(prior(&r.bodies[0]));
    assert!(prepare_installed_reflector_candidate(r).is_ok());
    // A lower, independently valid cut may also include the same record.
    let mut r = input();
    r.owner_orientation.selected = vec![prior(&r.bodies[0])];
    r.owner_orientation.identity.cut = 1;
    r.owner_orientation.identity.view_version = 1;
    assert!(prepare_installed_reflector_candidate(r).is_ok());
}

#[test]
fn duplicate_and_conflicting_ids_refuse_without_promoting_orientation() {
    for field in 0..12 {
        let mut r = input();
        let mut v = prior(&r.bodies[0]);
        match field {
            0 => v.record_kind = RecordKind::Reflection,
            1 => v.text.push('!'),
            2 => v.source_time = EvidenceTime::UnixMillis(0),
            3 => v.event_time = EvidenceTime::Unknown,
            4 => v.importance = Importance::Low,
            5 => v.birth_window = MemoryWindowId::try_from(2).unwrap(),
            6 => v.created_revision = 2,
            7 => v.append_ordinal = 3,
            8 => v.payload_digest = format!("om-record-payload-v1-sha256:{}", "e".repeat(64)),
            9 => v.integrity_digest = "f".repeat(64),
            10 => {
                v.classification = Classification::Uncertain {
                    catalog_id: None,
                    label_ids: vec![],
                    basis: None,
                    explanation: "unknown".into(),
                }
            }
            _ => r.owner_orientation.identity.owner.session_id = "other".into(),
        }
        r.owner_orientation.selected = vec![v];
        assert!(
            prepare_installed_reflector_candidate(r).is_err(),
            "field {field}"
        );
    }
    let mut r = input();
    r.owner_orientation.selected = vec![prior(&r.bodies[0]), prior(&r.bodies[0])];
    assert!(matches!(
        prepare_installed_reflector_candidate(r),
        Err(CandidateError::DuplicateReference)
    ));
    let mut r = input();
    r.bodies[1] = r.bodies[0].clone();
    let h = r.bodies[0].header.clone();
    replace_page(&mut r, |p| p.headers[1] = h);
    assert!(matches!(
        prepare_installed_reflector_candidate(r),
        Err(CandidateError::DuplicateReference)
    ));
}

#[test]
fn page_header_body_owner_and_window_substitutions_refuse() {
    for field in 0..8 {
        let mut r = input();
        let o = &mut r.expected.owner;
        let s = match field {
            0 => &mut o.host_namespace,
            1 => &mut o.persistence_domain,
            2 => &mut o.agent_id,
            3 => &mut o.native_store_id,
            4 => &mut o.session_key,
            5 => &mut o.session_id,
            6 => &mut o.lineage_id,
            _ => &mut o.plugin_scope_epoch,
        };
        *s = "foreign".into();
        assert!(matches!(
            prepare_installed_reflector_candidate(r),
            Err(CandidateError::ForeignScope)
        ));
    }
    for case in 0..14 {
        let mut r = input();
        match case {
            0 => r.bodies[0].record.text.push('!'),
            1 => r.bodies[0].header.created_at_ms += 1,
            2 => r.bodies.swap(0, 1),
            3 => {
                r.bodies.pop();
            }
            4 => r.bodies.push(body("extra", 2)),
            5 => replace_page(&mut r, |p| p.headers.swap(0, 1)),
            6 => replace_page(&mut r, |p| {
                p.binding.active_window = MemoryWindowId::try_from(2).unwrap()
            }),
            7 => replace_page(&mut r, |p| p.upper_graph_revision = 0),
            8 => replace_page(&mut r, |p| {
                p.after = Some(CreationCoordinate {
                    revision: 1,
                    ordinal: 0,
                })
            }),
            9 => replace_page(&mut r, |p| {
                p.frontier = OwnerReflectorFrontier::Blocked {
                    at: CreationCoordinate {
                        revision: 1,
                        ordinal: 0,
                    },
                }
            }),
            10 => {
                r.bodies[0].header.birth_window = MemoryWindowId::try_from(2).unwrap();
                seal(&mut r.bodies[0]);
                let h = r.bodies[0].header.clone();
                replace_page(&mut r, |p| p.headers[0] = h);
            }
            11 => {
                r.bodies[0].header.integrity_digest = "f".repeat(64);
                let h = r.bodies[0].header.clone();
                replace_page(&mut r, |p| p.headers[0] = h);
            }
            12 => {
                r.bodies[0].record.derivation = Derivation::ConsolidatedObservation {
                    observation_ids: vec!["parent".into()],
                };
                seal(&mut r.bodies[0]);
                let h = r.bodies[0].header.clone();
                replace_page(&mut r, |p| p.headers[0] = h);
            }
            _ => {
                r.bodies[0].header.kind = RecordKind::Reflection;
                seal(&mut r.bodies[0]);
                let h = r.bodies[0].header.clone();
                replace_page(&mut r, |p| p.headers[0] = h);
            }
        }
        assert!(
            prepare_installed_reflector_candidate(r).is_err(),
            "case {case}"
        );
    }
}

#[test]
fn frozen_digest_commits_page_expectations_cuts_frontier_limits_and_headers() {
    let original = prepared().recorder.binding().clone();
    assert_eq!(prepared().recorder.binding(), &original);
    for case in 0..9 {
        let mut r = input();
        match case {
            0 => replace_page(&mut r, |p| p.upper_graph_revision = 3),
            1 => replace_page(&mut r, |p| {
                p.expected_revision = 1;
                p.after = Some(CreationCoordinate {
                    revision: 1,
                    ordinal: 0,
                });
                p.headers.remove(0);
            }),
            2 => replace_page(&mut r, |p| p.limit = 63),
            3 => replace_page(&mut r, |p| p.max_bytes -= 1),
            4 => replace_page(&mut r, |p| p.frontier = OwnerReflectorFrontier::EndOfCut),
            5 => {
                r.bodies[0].header.created_at_ms += 1;
                seal(&mut r.bodies[0]);
                let h = r.bodies[0].header.clone();
                replace_page(&mut r, |p| p.headers[0] = h);
            }
            6 => replace_page(&mut r, |p| p.frontier = OwnerReflectorFrontier::PageLimit),
            7 => replace_page(&mut r, |p| p.source_cut.as_mut().unwrap().1 += 1),
            _ => replace_page(&mut r, |p| {
                p.source_cut.as_mut().unwrap().0.snapshot_digest = "f".repeat(64)
            }),
        }
        if case == 1 {
            r.bodies.remove(0);
        }
        let changed = prepare_installed_reflector_candidate(r).unwrap();
        assert_ne!(
            changed.recorder.binding().page_digest(),
            original.page_digest(),
            "case {case}"
        );
    }
    // Captured owner identity/table cannot be replaced by mutating the returned descriptor.
    let mut p = prepared();
    p.candidate.recorder_request = json!({"binding":"replacement"});
    p.recorder.submit(&proposal(&["historical"])).unwrap();
    let OwnerReflectorFinishOutcome::Draft(batch) = p.recorder.finish(TerminalStatus::Clean) else {
        panic!()
    };
    assert_eq!(batch.binding(), &original);
}

#[test]
fn complete_pages_refuse_fit_without_trimming_and_empty_input_is_not_clean_empty_output() {
    let size = prepared().candidate.request_bytes;
    let mut r = input();
    r.max_output_bytes = size;
    assert!(prepare_installed_reflector_candidate(r).is_ok());
    let mut r = input();
    r.max_output_bytes = size - 1;
    assert!(matches!(
        prepare_installed_reflector_candidate(r),
        Err(CandidateError::CannotFit)
    ));
    let mut r = input();
    r.bodies[0].record.text = "x".repeat(65536);
    seal(&mut r.bodies[0]);
    let h = r.bodies[0].header.clone();
    replace_page(&mut r, |p| p.headers[0] = h);
    assert!(matches!(
        prepare_installed_reflector_candidate(r),
        Err(CandidateError::CannotFit)
    ));
    let mut r = input();
    replace_page(&mut r, |p| {
        p.max_bytes = serde_json::to_string(&input().page).unwrap().len() + 1
    });
    assert!(matches!(
        prepare_installed_reflector_candidate(r),
        Err(CandidateError::CannotFit)
    ));
    for frontier in [
        OwnerReflectorFrontier::EndOfCut,
        OwnerReflectorFrontier::Blocked {
            at: CreationCoordinate {
                revision: 2,
                ordinal: 0,
            },
        },
    ] {
        let mut r = input();
        r.bodies.clear();
        replace_page(&mut r, |p| {
            p.headers.clear();
            p.frontier = frontier;
        });
        assert!(prepare_installed_reflector_candidate(r).is_err());
    }
    let mut recorder = prepared().recorder;
    assert_eq!(
        recorder
            .submit(r#"{"outcome":"complete","records":[]}"#)
            .unwrap(),
        SubmissionStatus::Complete { count: 0 }
    );
    let OwnerReflectorFinishOutcome::Draft(batch) = recorder.finish(TerminalStatus::Clean) else {
        panic!()
    };
    assert!(batch.drafts().is_empty());
    assert_eq!(batch.binding().observation_ids().len(), 2);
}

#[test]
fn owner_table_and_expanded_output_are_bounded_and_clear_prior_drafts() {
    let mut r = input();
    r.owner_orientation.selected.clear();
    r.bodies = (0..64)
        .map(|i| {
            let mut b = body(&format!("item-{i}"), i);
            let id = format!("{i:04}{}", "x".repeat(1020));
            b.header.id = id.clone();
            b.record.id = id;
            b.record.text = "v".into();
            seal(&mut b);
            b
        })
        .collect();
    let headers = r.bodies.iter().map(|b| b.header.clone()).collect();
    replace_page(&mut r, |p| p.headers = headers);
    let mut recorder = prepare_installed_reflector_candidate(r).unwrap().recorder;
    let id = recorder.binding().observation_ids()[0].clone();
    recorder.submit(&proposal(&[&id])).unwrap();
    let record = json!({"text":"v","importance":"high","proposedClassification":{
        "state":"uncertain","catalogId":null,"labelIds":[],"basis":null,"explanation":"x".repeat(8192)},
        "supportingObservationIds":[id]});
    let submission = json!({"outcome":"complete","records":vec![record;55]}).to_string();
    assert!(submission.len() < om_core::recording::MAX_ENCODED_BYTES);
    assert_eq!(recorder.submit(&submission), Err(RecordingError::TooLarge));
    assert!(matches!(
        recorder.finish(TerminalStatus::Clean),
        OwnerReflectorFinishOutcome::Rejected
    ));
    let mut r = input();
    r.bodies = (0..65).map(|i| body(&format!("id-{i}"), i)).collect();
    assert!(matches!(
        prepare_installed_reflector_candidate(r),
        Err(CandidateError::CannotFit)
    ));
}

#[test]
fn owner_recorder_reuses_rejection_replacement_classification_and_terminal_rules() {
    for invalid in [
        proposal(&["orientation-only"]),
        proposal(&["historical", "historical"]),
        proposal(&["unknown"]),
        "{}".into(),
        proposal(&["accepted"]).replace("not_configured", "invented"),
        proposal(&["accepted"]).replace("supportingObservationIds", "sourceEntryIds"),
    ] {
        let mut recorder = prepared().recorder;
        recorder.submit(&proposal(&["historical"])).unwrap();
        assert!(recorder.submit(&invalid).is_err());
        assert!(matches!(
            recorder.finish(TerminalStatus::Clean),
            OwnerReflectorFinishOutcome::Rejected
        ));
    }
    for terminal in [
        TerminalStatus::Failure,
        TerminalStatus::Cancelled,
        TerminalStatus::Length,
        TerminalStatus::Nonterminal,
    ] {
        let mut recorder = prepared().recorder;
        recorder.submit(&proposal(&["accepted"])).unwrap();
        assert!(
            matches!(recorder.finish(terminal), OwnerReflectorFinishOutcome::Withheld(t) if t == terminal)
        );
    }
    for outcome in ["incomplete", "cannot_fit"] {
        let mut recorder = prepared().recorder;
        recorder.submit(&proposal(&["historical"])).unwrap();
        recorder
            .submit(&json!({"outcome":outcome}).to_string())
            .unwrap();
        assert!(matches!(
            (outcome, recorder.finish(TerminalStatus::Clean)),
            ("incomplete", OwnerReflectorFinishOutcome::Incomplete)
                | ("cannot_fit", OwnerReflectorFinishOutcome::CannotFit)
        ));
    }
    let mut recorder = prepared().recorder;
    assert!(recorder.submit("{}").is_err());
    recorder.submit(&proposal(&["historical"])).unwrap();
    recorder.submit(&proposal(&["accepted"])).unwrap();
    let OwnerReflectorFinishOutcome::Draft(batch) = recorder.finish(TerminalStatus::Clean) else {
        panic!()
    };
    assert_eq!(batch.drafts()[0].observation_indices(), &[1]);
    assert!(matches!(
        prepared().recorder.finish(TerminalStatus::Clean),
        OwnerReflectorFinishOutcome::NoSubmission
    ));
}
