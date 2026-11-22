use om_core::{
    maintenance_candidate::*,
    membership::*,
    memory_render::*,
    recording::{maintenance::*, TerminalStatus},
    records::*,
    stage_candidate::*,
    store::*,
};
use serde::Deserialize;
use serde_json::{json, value::RawValue, Value};

fn scope() -> ScopeIdentity {
    ScopeIdentity {
        host_namespace: "host".into(),
        persistence_domain: "domain".into(),
        agent_id: "agent".into(),
        native_store_id: "store".into(),
        session_key: "key".into(),
        session_id: "session".into(),
        lineage_id: "lineage".into(),
        native_generation: Some("generation".into()),
        plugin_scope_epoch: "epoch".into(),
    }
}
fn empty() -> CapturedMemoryInput {
    CapturedMemoryInput {
        snapshot: ActiveMemorySnapshot {
            scope: scope(),
            processing_start: 0,
            cut: i64::MAX as u64,
            view_version: 9007199254740993,
            active: vec![],
        },
        bodies: vec![],
    }
}
fn push(
    input: &mut CapturedMemoryInput,
    id: &str,
    text: &str,
    source: u64,
    created: u64,
    kind: RecordKind,
) {
    let record = MemoryRecord {
        id: id.into(),
        text: text.into(),
        metadata: RecordMetadata {
            source_time: EvidenceTime::UnixMillis(i64::MIN),
            event_time: EvidenceTime::UnixMillis(i64::MAX),
            importance: Importance::High,
            proposed_classification: Classification::NotConfigured,
            admitted_classification: Classification::NotConfigured,
            policy_revision: Some("retained policy revision".into()),
            explanation: Some("exact stored metadata \"雪\"".into()),
        },
        derivation: match kind {
            RecordKind::Observation => Derivation::Observation {
                sources: vec![SourceReference {
                    entry_id: "source".into(),
                    content_digest: "source digest".into(),
                    parent_entry_id: Some("parent".into()),
                    sequence: Some(u64::MAX),
                    timestamp: EvidenceTime::UnixMillis(9007199254740993),
                }],
            },
            RecordKind::Reflection => Derivation::Reflection {
                observation_ids: vec!["parent".into()],
            },
        },
    };
    let header = RecordHeader {
        scope: input.snapshot.scope.clone(),
        id: id.into(),
        kind,
        created_revision: created,
        append_ordinal: 0,
        admitted_classification: Classification::NotConfigured,
        payload_digest: record_payload_digest(&serde_json::to_string(&record).unwrap()),
    };
    let pos = SourcePosition {
        segment: 1,
        item: source,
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
fn rebind(input: &mut CapturedMemoryInput, i: usize) {
    let b = &mut input.bodies[i];
    b.header.payload_digest = record_payload_digest(&serde_json::to_string(&b.record).unwrap());
    b.header.admitted_classification = b.record.metadata.admitted_classification.clone();
    input.snapshot.active[i].header = b.header.clone();
}
fn options(kind: RecordKind) -> MaintenanceCandidateOptions {
    MaintenanceCandidateOptions {
        kind,
        classification_mode: ClassificationMode::NotConfigured,
        pressure_tokens: i64::MAX as u64,
        target_tokens: 9007199254740993,
        max_candidates: 64,
        max_candidate_text_bytes: 65536,
        max_orientation_records: 64,
        max_orientation_text_bytes: 65536,
        max_output_bytes: MAX_REQUEST_BYTES,
    }
}
fn candidate(input: &CapturedMemoryInput, kind: RecordKind) -> StageCandidate {
    prepare_maintenance_candidate(input, options(kind)).unwrap()
}
fn body(c: &StageCandidate) -> Value {
    serde_json::from_str(&c.body).unwrap()
}
fn record_ids(c: &StageCandidate, field: &str) -> Vec<String> {
    body(c)[field]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["id"].as_str().unwrap().to_owned())
        .collect()
}
fn refused(input: &CapturedMemoryInput, o: MaintenanceCandidateOptions, expected: CandidateError) {
    match prepare_maintenance_candidate(input, o) {
        Err(e) => assert_eq!(e, expected),
        Ok(_) => panic!("unexpected candidate"),
    }
}
#[test]
fn both_kinds_borrow_complete_canonical_records_and_exact_candidate_assertions() {
    for kind in [RecordKind::Observation, RecordKind::Reflection] {
        let other = if kind == RecordKind::Observation {
            RecordKind::Reflection
        } else {
            RecordKind::Observation
        };
        let mut input = empty();
        push(
            &mut input,
            "own\"雪",
            "full\ntext\\é",
            9007199254740993,
            9007199254740994,
            kind,
        );
        push(
            &mut input,
            "other",
            "orientation",
            2,
            9007199254740995,
            other,
        );
        input.bodies[1].record.metadata.source_time = EvidenceTime::Unknown;
        rebind(&mut input, 1);
        let c = candidate(&input, kind);
        let b = body(&c);
        let rendered = render_current_memory(&input).unwrap();
        let (stage, prompt, version, role) = if kind == RecordKind::Observation {
            (
                "observation_maintenance",
                OBSERVATION_MAINTENANCE_PROMPT,
                "om-observation-maintenance-v1",
                "observation",
            )
        } else {
            (
                "reflection_maintenance",
                REFLECTION_MAINTENANCE_PROMPT,
                "om-reflection-maintenance-v1",
                "reflection",
            )
        };
        assert_eq!(
            (c.stage, c.prompt_version, c.system_prompt),
            (stage, version, prompt)
        );
        assert_eq!(
            (
                c.wire_version,
                c.status,
                c.completeness,
                c.input_accounting,
                c.token_fit
            ),
            (
                1,
                "candidate",
                "unassessed",
                "constructed_candidate_only",
                "unassessed"
            )
        );
        assert!(c.excluded.is_empty());
        assert_eq!(b["format"], "om-maintenance-input-v1");
        assert_eq!(b["stage"], stage);
        assert_eq!(b["classificationMode"], "not_configured");
        assert_eq!(
            b["memoryIdentity"],
            json!({"scope":scope_wire(&scope()),"processingStart":"0","cut":i64::MAX.to_string(),"viewVersion":"9007199254740993","snapshotDigest":rendered.identity.snapshot_digest})
        );
        assert_eq!(
            b["budget"],
            json!({"pressureTokens":i64::MAX.to_string(),"targetTokens":"9007199254740993","estimatedTokens":rendered.estimated_tokens,"rendererVersion":MEMORY_RENDERER_VERSION,"estimatorVersion":MEMORY_ESTIMATOR_VERSION})
        );
        assert_eq!(
            b["records"][0]["record"],
            serde_json::to_value(&input.bodies[0].record).unwrap()
        );
        // Extract the record without a Value roundtrip so exact canonical spelling is checked.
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
            serde_json::to_string(&input.bodies[0].record).unwrap()
        );
        assert!(raw.records[0]
            .record
            .get()
            .contains(&format!("{{\"UnixMillis\":{}}}", i64::MAX)));
        if kind == RecordKind::Observation {
            assert!(raw.records[0].record.get().contains("18446744073709551615"));
        }
        assert_eq!(
            b["records"][0]["sourceBounds"]["start"],
            json!({"segment":1,"item":"9007199254740993","message":"0","fragment":"0"})
        );
        assert_eq!(
            b["records"][0]["contentDigest"],
            input.bodies[0].header.payload_digest
        );
        assert_eq!(b["records"][0]["recordKind"], role);
        assert_eq!(b["records"][0]["state"], "active");
        assert_eq!(record_ids(&c, "orientation"), ["other"]);
        assert!(b["orientation"][0].get("scope").is_none());
        assert!(b["orientation"][0].get("record").is_none());
        assert_eq!(b["orientation"][0]["sourceTime"], json!({"kind":"unknown"}));
        assert_eq!(
            b["orientation"][0]["eventTime"]["value"],
            i64::MAX.to_string()
        );
        assert_eq!(
            c.recorder_request,
            json!({"wireVersion":1,"scope":scope_wire(&scope()),"stage":stage,"references":[{"kind":"full_read","scope":scope_wire(&scope()),"id":"own\"雪","recordKind":role,"state":"active"}]})
        );
        assert_eq!(
            c.input_inventory,
            vec![
                json!({"role":role,"id":"own\"雪","scope":scope_wire(&scope()),"contentDigest":input.bodies[0].header.payload_digest,"classification":{"kind":"not_configured"}}),
                json!({"role":"orientation","id":"other","scope":scope_wire(&scope()),"contentDigest":input.bodies[1].header.payload_digest,"classification":{"kind":"not_configured"}})
            ]
        );
        assert_eq!(
            c.request_bytes,
            prompt.len() + c.body.len() + serde_json::to_string(&c.tools).unwrap().len()
        );
        input.bodies.reverse();
        assert_eq!(
            encode_bounded(&candidate(&input, kind), MAX_WIRE_BYTES).unwrap(),
            encode_bounded(&c, MAX_WIRE_BYTES).unwrap()
        );
    }
}
#[test]
fn selection_uses_creation_order_but_rendering_uses_source_order_and_no_overlap_refill() {
    let mut input = empty();
    push(
        &mut input,
        "old-created-new-source",
        "a",
        9,
        20,
        RecordKind::Observation,
    );
    push(
        &mut input,
        "new-created-old-source",
        "b",
        1,
        21,
        RecordKind::Observation,
    );
    push(
        &mut input,
        "not-candidate",
        "c",
        2,
        22,
        RecordKind::Observation,
    );
    push(&mut input, "reflect", "d", 3, 23, RecordKind::Reflection);
    let mut o = options(RecordKind::Observation);
    o.max_candidates = 2;
    o.max_orientation_records = 1;
    let c = prepare_maintenance_candidate(&input, o).unwrap();
    assert_eq!(
        record_ids(&c, "records"),
        ["new-created-old-source", "old-created-new-source"]
    );
    assert!(record_ids(&c, "orientation").is_empty()); // latest source was a candidate; no refill
    assert_eq!(
        body(&c)["selection"],
        json!({"eligibleCandidateCount":3,"selectedCandidateCount":2,"omittedCandidateCount":1,"selectedOrientationCount":0,"unshownActiveCount":2})
    );
    let refs = c.recorder_request["references"].as_array().unwrap();
    for (i, id) in record_ids(&c, "records").iter().enumerate() {
        assert_eq!(&refs[i]["id"], id);
        assert_eq!(&c.input_inventory[i]["id"], id);
    }
    o.max_orientation_records = 4;
    let c = prepare_maintenance_candidate(&input, o).unwrap();
    assert_eq!(record_ids(&c, "orientation"), ["not-candidate", "reflect"]);
    assert_eq!(body(&c)["selection"]["unshownActiveCount"], 0);
}
#[test]
fn whole_record_skips_zero_limits_empty_pool_and_shared_raw_byte_ceiling() {
    let mut input = empty();
    push(&mut input, "too-large", "éé", 1, 2, RecordKind::Observation);
    push(&mut input, "fits", "雪", 1, 3, RecordKind::Observation);
    push(&mut input, "later", "x", 1, 4, RecordKind::Observation);
    let mut o = options(RecordKind::Observation);
    o.max_candidate_text_bytes = 3;
    o.max_orientation_records = 0;
    let c = prepare_maintenance_candidate(&input, o).unwrap();
    assert_eq!(record_ids(&c, "records"), ["fits"]);
    assert_eq!(body(&c)["selection"]["omittedCandidateCount"], 2);
    for (count, bytes) in [(0, 3), (64, 0)] {
        o.max_candidates = count;
        o.max_candidate_text_bytes = bytes;
        assert!(record_ids(
            &prepare_maintenance_candidate(&input, o).unwrap(),
            "records"
        )
        .is_empty());
    }
    let c = candidate(&input, RecordKind::Reflection);
    assert!(record_ids(&c, "records").is_empty());
    assert_eq!(record_ids(&c, "orientation").len(), 3);
    assert!(c.recorder_request["references"]
        .as_array()
        .unwrap()
        .is_empty());
    let c = candidate(&empty(), RecordKind::Observation);
    assert_eq!(
        body(&c)["selection"],
        json!({"eligibleCandidateCount":0,"selectedCandidateCount":0,"omittedCandidateCount":0,"selectedOrientationCount":0,"unshownActiveCount":0})
    );
    let mut input = empty();
    push(
        &mut input,
        "full",
        &"é".repeat(32768),
        1,
        2,
        RecordKind::Observation,
    );
    push(&mut input, "extra", "x", 1, 3, RecordKind::Reflection);
    let c = candidate(&input, RecordKind::Observation);
    assert_eq!(record_ids(&c, "records"), ["full"]);
    assert!(record_ids(&c, "orientation").is_empty());
    let mut o = options(RecordKind::Observation);
    o.max_candidate_text_bytes = 65535;
    let c = prepare_maintenance_candidate(&input, o).unwrap();
    assert!(record_ids(&c, "records").is_empty());
    assert_eq!(record_ids(&c, "orientation"), ["extra"]); // full cannot fit remaining orientation bytes
}
#[test]
fn complete_validation_and_standalone_classification_refuse_even_unselected_records() {
    let mut input = empty();
    push(&mut input, "a", "one", 1, 2, RecordKind::Observation);
    push(&mut input, "r", "two", 1, 3, RecordKind::Reflection);
    let mut o = options(RecordKind::Observation);
    o.max_candidates = 0;
    o.max_orientation_records = 0;
    for mutation in 0..8 {
        let mut bad = input.clone();
        match mutation {
            0 => {
                bad.bodies.pop();
            }
            1 => bad.bodies[1].record.text.push('x'),
            2 => bad.bodies[1].header.scope.session_id = "foreign".into(),
            3 => {
                bad.bodies[1].record.derivation = Derivation::Observation { sources: vec![] };
                rebind(&mut bad, 1);
            }
            4 => {
                bad.bodies[1].record.text = "x".repeat(65537);
                rebind(&mut bad, 1);
            }
            5 => bad.snapshot.active.reverse(),
            6 => {
                bad.bodies[1] = bad.bodies[0].clone();
            }
            _ => {
                bad.bodies[1].record.metadata.explanation =
                    Some("x".repeat(MAX_APPEND_ENCODED_BYTES));
                rebind(&mut bad, 1);
            }
        }
        assert!(prepare_maintenance_candidate(&bad, o).is_err());
    }
    for class in [
        Classification::Uncertain {
            catalog_id: None,
            label_ids: vec![],
            basis: None,
            explanation: "unknown".into(),
        },
        Classification::Classified {
            catalog_id: "c".into(),
            label_ids: vec!["l".into()],
            basis: ClassificationBasis::Inherited,
            explanation: None,
        },
    ] {
        for proposed in [true, false] {
            let mut bad = input.clone();
            if proposed {
                bad.bodies[1].record.metadata.proposed_classification = class.clone();
            } else {
                bad.bodies[1].record.metadata.admitted_classification = class.clone();
            }
            rebind(&mut bad, 1);
            refused(&bad, o, CandidateError::UnsupportedPolicy);
        }
    }
    o.classification_mode = ClassificationMode::Required;
    refused(&input, o, CandidateError::UnsupportedPolicy);
}
#[test]
fn options_and_exact_utf8_request_boundary_refuse_without_truncation() {
    let mut input = empty();
    push(
        &mut input,
        "escaped",
        "\u{1}\"\\雪",
        1,
        2,
        RecordKind::Observation,
    );
    let o = options(RecordKind::Observation);
    let c = prepare_maintenance_candidate(&input, o).unwrap();
    assert_eq!(
        body(&c)["records"][0]["record"]["text"],
        input.bodies[0].record.text
    );
    let mut exact = o;
    exact.max_output_bytes = c.request_bytes;
    assert_eq!(
        prepare_maintenance_candidate(&input, exact).unwrap().body,
        c.body
    );
    exact.max_output_bytes -= 1;
    refused(&input, exact, CandidateError::CannotFit);
    for mutation in 0..10 {
        let mut bad = o;
        match mutation {
            0 => bad.pressure_tokens = 0,
            1 => bad.pressure_tokens = i64::MAX as u64 + 1,
            2 => bad.target_tokens = 0,
            3 => bad.target_tokens = u64::MAX,
            4 => bad.max_candidates = 65,
            5 => bad.max_candidate_text_bytes = 65537,
            6 => bad.max_orientation_records = 65,
            7 => bad.max_orientation_text_bytes = 65537,
            8 => bad.max_output_bytes = 0,
            _ => bad.max_output_bytes = MAX_REQUEST_BYTES + 1,
        }
        refused(&input, bad, CandidateError::InvalidRequest);
    }
    // Raw text fits; metadata expansion alone makes this request exceed 2 MiB.
    let mut expanded = empty();
    for i in 0..5 {
        push(
            &mut expanded,
            &format!("id{i}"),
            "x",
            1,
            2 + i,
            RecordKind::Observation,
        );
        expanded.bodies[i as usize].record.metadata.explanation = Some("x".repeat(450000));
        rebind(&mut expanded, i as usize);
    }
    assert!(render_current_memory(&expanded).is_ok());
    refused(&expanded, o, CandidateError::CannotFit);
}
#[test]
fn descriptor_shapes_reuse_classification_and_current_maintenance_language() {
    for kind in [RecordKind::Observation, RecordKind::Reflection] {
        let c = candidate(&empty(), kind);
        let role = if kind == RecordKind::Observation {
            "observation"
        } else {
            "reflection"
        };
        assert_eq!(
            c.tools
                .iter()
                .map(|t| t["name"].as_str().unwrap())
                .collect::<Vec<_>>(),
            vec![
                "search_memory",
                "read_memory",
                &format!("validate_{role}_maintenance"),
                &format!("record_{role}_maintenance")
            ]
        );
        assert!(c.tools[0]["description"]
            .as_str()
            .unwrap()
            .contains("omitted kind searches both"));
        let search = &c.tools[0]["inputSchema"];
        assert_eq!(search["additionalProperties"], false);
        assert_eq!(search["required"], json!(["query"]));
        assert_eq!(
            search["properties"]["query"],
            json!({"type":"string","minLength":1,"maxLength":4096,"pattern":"\\S"})
        );
        assert_eq!(
            search["properties"]["kind"]["enum"],
            json!(["observation", "reflection"])
        );
        assert_eq!(search["properties"]["state"]["default"], "all");
        assert_eq!(
            search["properties"]["limit"],
            json!({"type":"integer","minimum":1,"maximum":8,"default":8})
        );
        let read = &c.tools[1]["inputSchema"];
        assert_eq!(read["additionalProperties"], false);
        assert_eq!(read["required"], json!(["ids"]));
        assert_eq!(read["properties"]["ids"]["minItems"], 1);
        assert_eq!(read["properties"]["ids"]["maxItems"], 8);
        assert_eq!(read["properties"]["ids"]["uniqueItems"], true);
        assert_eq!(read["properties"]["cursor"]["maxLength"], 1024);
        assert_eq!(
            c.tools[2]["inputSchema"]["properties"]["ids"]["minItems"],
            0
        );
        assert_eq!(
            c.tools[2]["inputSchema"]["properties"]["ids"]["maxItems"],
            128
        );
        let root = &c.tools[3]["inputSchema"];
        assert_eq!(root.as_object().unwrap().len(), 2);
        assert_eq!(root["type"], "object");
        assert_eq!(root["allOf"].as_array().unwrap().len(), 1);
        let union = &root["allOf"][0]["oneOf"];
        assert_eq!(union.as_array().unwrap().len(), 2);
        let complete = &union[0];
        assert_eq!(
            complete["required"],
            json!(["outcome", "additions", "changes"])
        );
        assert_eq!(complete["additionalProperties"], false);
        for field in ["additions", "changes"] {
            assert_eq!(complete["properties"][field]["maxItems"], 64);
        }
        let addition = &complete["properties"]["additions"]["items"];
        assert_eq!(
            addition["required"],
            json!([
                "localKey",
                "text",
                "importance",
                "proposedClassification",
                "parentIds"
            ])
        );
        assert_eq!(addition["additionalProperties"], false);
        assert_eq!(addition["properties"]["parentIds"]["minItems"], 2);
        assert_eq!(addition["properties"]["parentIds"]["uniqueItems"], true);
        let extraction = prepare_stage_candidate(CandidateInput {
            scope: scope(),
            provenance: None,
            classification_mode: ClassificationMode::NotConfigured,
            evidence: Evidence::Reflector(vec![]),
            orientation: vec![],
            max_output_bytes: MAX_REQUEST_BYTES,
        })
        .unwrap();
        assert_eq!(
            addition["properties"]["proposedClassification"],
            extraction.tools[1]["inputSchema"]["allOf"][0]["oneOf"][0]["properties"]["records"]
                ["items"]["properties"]["proposedClassification"]
        );
        let actions = &complete["properties"]["changes"]["items"]["properties"]["action"]["oneOf"];
        assert_eq!(actions.as_array().unwrap().len(), 3);
        assert_eq!(
            actions[0]["properties"]["reason"]["enum"],
            json!(["duplicate", "superseded"])
        );
        assert_eq!(actions[0]["properties"]["replacements"]["minItems"], 1);
        assert_eq!(actions[1]["properties"]["replacements"]["minItems"], 0);
        assert_eq!(actions[2]["properties"]["action"]["const"], "restore");
        for action in actions.as_array().unwrap() {
            assert_eq!(action["additionalProperties"], false);
            assert_eq!(action["properties"]["rationale"]["maxLength"], 4096);
            assert_eq!(action["properties"]["rationale"]["pattern"], "\\S");
        }
        let replacements = &actions[0]["properties"]["replacements"]["items"]["oneOf"];
        assert_eq!(replacements[0]["required"], json!(["kind", "id"]));
        assert_eq!(replacements[1]["required"], json!(["kind", "localKey"]));
        assert_eq!(
            union[1]["properties"]["outcome"]["enum"],
            json!(["incomplete", "cannot_fit"])
        );
        assert_eq!(union[1]["required"], json!(["outcome"]));
        assert_eq!(union[1]["additionalProperties"], false);
    }
}
#[test]
fn exact_candidate_recorder_supports_replacement_repair_and_withholds_nonclean_finish() {
    for kind in [RecordKind::Observation, RecordKind::Reflection] {
        let mut input = empty();
        push(&mut input, "a", "one", 1, 2, kind);
        push(&mut input, "b", "two", 1, 3, kind);
        let other = if kind == RecordKind::Observation {
            RecordKind::Reflection
        } else {
            RecordKind::Observation
        };
        push(&mut input, "orientation", "context", 1, 4, other);
        let c = candidate(&input, kind);
        let ids = c.recorder_request["references"].as_array().unwrap();
        let s = scope();
        let reads: Vec<_> = ids
            .iter()
            .map(|r| FullReadInput {
                scope: &s,
                id: r["id"].as_str().unwrap(),
                kind,
                state: &MembershipState::Active,
            })
            .collect();
        let proposal = json!({"outcome":"complete","additions":[{"localKey":"a","text":"combined","importance":"high","proposedClassification":{"state":"not_configured"},"parentIds":["a","b"]}],"changes":[{"recordId":"a","action":{"action":"remove","reason":"superseded","rationale":"preserved in derivative","replacements":[{"kind":"addition","localKey":"a"},{"kind":"existing","id":"b"}]}}]}).to_string();
        for terminal in [
            TerminalStatus::Clean,
            TerminalStatus::Failure,
            TerminalStatus::Cancelled,
            TerminalStatus::Length,
        ] {
            let mut recorder = MaintenanceDraftRecorder::new(&s, kind, &reads).unwrap();
            recorder.preflight(&[]).unwrap();
            assert!(recorder.preflight(&["orientation"]).is_err());
            recorder.submit(&proposal).unwrap();
            assert!(recorder.submit("{}").is_err());
            recorder.submit(&proposal).unwrap(); // no first-proposal seal
            match recorder.finish(terminal) {
                MaintenanceFinishOutcome::Draft(batch) => {
                    assert_eq!(terminal, TerminalStatus::Clean);
                    assert_eq!(batch.additions()[0].local_key(), "a");
                    assert_eq!(
                        batch.additions()[0]
                            .parents()
                            .iter()
                            .map(FullReadReference::id)
                            .collect::<Vec<_>>(),
                        ["a", "b"]
                    );
                    assert_eq!(batch.changes()[0].target().id(), "a");
                }
                MaintenanceFinishOutcome::Withheld(t) => assert_eq!(t, terminal),
                _ => panic!("unexpected finish"),
            }
        }
    }
}
