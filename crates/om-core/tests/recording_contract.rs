use om_core::{recording::*, records::*, store::MemoryStore};
use serde_json::{json, Value};

fn scope() -> ScopeIdentity {
    ScopeIdentity {
        host_namespace: "host".into(),
        persistence_domain: "local".into(),
        agent_id: "agent".into(),
        native_store_id: "store".into(),
        session_key: "key".into(),
        session_id: "session".into(),
        lineage_id: "lineage".into(),
        native_generation: None,
        plugin_scope_epoch: "epoch".into(),
    }
}
fn source(id: &str) -> SourceReference {
    SourceReference {
        entry_id: id.into(),
        content_digest: "caller-digest".into(),
        parent_entry_id: Some("parent".into()),
        sequence: Some(u64::MAX),
        timestamp: EvidenceTime::UnixMillis(-123),
    }
}
fn recorder(stage: Stage) -> DraftRecorder {
    DraftRecorder::new(
        &scope(),
        stage,
        &[
            ReferenceInput::Source {
                scope: &scope(),
                source: &source("shared"),
            },
            ReferenceInput::Source {
                scope: &scope(),
                source: &source("other"),
            },
            ReferenceInput::Memory {
                scope: &scope(),
                id: "shared",
                kind: RecordKind::Observation,
            },
            ReferenceInput::Memory {
                scope: &scope(),
                id: "reflection",
                kind: RecordKind::Reflection,
            },
        ],
    )
    .unwrap()
}
fn proposal(stage: Stage, ids: &[&str], classification: Value) -> Value {
    let mut record = json!({"text":"The service rejected requests after the configuration changed. café", "importance":"high", "proposedClassification":classification});
    record[match stage {
        Stage::Observer => "sourceEntryIds",
        Stage::Reflector => "supportingObservationIds",
    }] = json!(ids);
    json!({"outcome":"complete","records":[record]})
}
fn basic(stage: Stage) -> Value {
    proposal(stage, &["shared"], json!({"state":"not_configured"}))
}
fn finish(recorder: DraftRecorder) -> UnadmittedDraftBatch {
    match recorder.finish(TerminalStatus::Clean) {
        FinishOutcome::Draft(batch) => batch,
        other => panic!("{other:?}"),
    }
}

#[test]
fn owned_exact_scope_source_metadata_and_order_are_preserved() {
    let mut identity = scope();
    let mut a = source("a");
    let mut b = source("b");
    b.parent_entry_id = None;
    b.sequence = None;
    b.timestamp = EvidenceTime::Unknown;
    let expected = vec![b.clone(), a.clone()];
    let mut r = DraftRecorder::new(
        &identity,
        Stage::Observer,
        &[
            ReferenceInput::Source {
                scope: &identity,
                source: &a,
            },
            ReferenceInput::Source {
                scope: &identity,
                source: &b,
            },
        ],
    )
    .unwrap();
    a.content_digest = "mutated".into();
    identity.agent_id = "mutated".into();
    r.submit(
        &proposal(
            Stage::Observer,
            &["b", "a"],
            json!({"state":"not_configured"}),
        )
        .to_string(),
    )
    .unwrap();
    let batch = finish(r);
    assert_eq!(batch.scope(), &scope());
    assert_eq!(batch.stage(), Stage::Observer);
    match &batch.drafts()[0] {
        UnadmittedDraft::Observer { sources, content } => {
            assert_eq!(sources, &expected);
            assert!(content.text().contains("café"));
            assert_eq!(content.importance(), &Importance::High);
        }
        _ => panic!(),
    }
}

#[test]
fn namespaces_kinds_and_preflight_are_stage_specific_and_read_only() {
    let mut observer = recorder(Stage::Observer);
    observer
        .submit(&basic(Stage::Observer).to_string())
        .unwrap();
    assert_eq!(
        observer.preflight(&["reflection"]),
        Err(RecordingError::UnknownCitation { index: 0 })
    );
    observer.preflight(&[]).unwrap();
    observer.preflight(&["other"]).unwrap();
    assert_eq!(finish(observer).drafts().len(), 1);
    let mut reflector = recorder(Stage::Reflector);
    assert_eq!(
        reflector.preflight(&["reflection"]),
        Err(RecordingError::WrongKind { index: 0 })
    );
    reflector.preflight(&["shared"]).unwrap();
    reflector
        .submit(&basic(Stage::Reflector).to_string())
        .unwrap();
    match &finish(reflector).drafts()[0] {
        UnadmittedDraft::Reflector { observations, .. } => {
            assert_eq!(observations[0].id(), "shared");
            assert_eq!(observations[0].scope(), &scope());
            assert_eq!(observations[0].kind(), RecordKind::Observation);
        }
        _ => panic!(),
    }
    let mut observer = recorder(Stage::Observer);
    observer.preflight(&["shared"]).unwrap();
    // Preflight did not restrict later citations to its tested subset.
    observer
        .submit(
            &proposal(
                Stage::Observer,
                &["other"],
                json!({"state":"not_configured"}),
            )
            .to_string(),
        )
        .unwrap();
    assert_eq!(finish(observer).drafts().len(), 1);
}

#[test]
fn inventory_refuses_duplicates_invalid_metadata_and_every_foreign_scope_dimension() {
    let identity = scope();
    let s = source("a");
    assert!(matches!(
        DraftRecorder::new(
            &identity,
            Stage::Observer,
            &[
                ReferenceInput::Source {
                    scope: &identity,
                    source: &s
                },
                ReferenceInput::Source {
                    scope: &identity,
                    source: &s
                }
            ]
        ),
        Err(RecordingError::DuplicateReference { index: 1 })
    ));
    assert!(matches!(
        DraftRecorder::new(
            &identity,
            Stage::Reflector,
            &[
                ReferenceInput::Memory {
                    scope: &identity,
                    id: "a",
                    kind: RecordKind::Observation
                },
                ReferenceInput::Memory {
                    scope: &identity,
                    id: "a",
                    kind: RecordKind::Reflection
                }
            ]
        ),
        Err(RecordingError::DuplicateReference { index: 1 })
    ));
    for i in 0..9 {
        let mut foreign = identity.clone();
        match i {
            0 => foreign.host_namespace.push('x'),
            1 => foreign.persistence_domain.push('x'),
            2 => foreign.agent_id.push('x'),
            3 => foreign.native_store_id.push('x'),
            4 => foreign.session_key.push('x'),
            5 => foreign.session_id.push('x'),
            6 => foreign.lineage_id.push('x'),
            7 => foreign.native_generation = Some("g".into()),
            _ => foreign.plugin_scope_epoch.push('x'),
        }
        assert!(matches!(
            DraftRecorder::new(
                &identity,
                Stage::Observer,
                &[ReferenceInput::Source {
                    scope: &foreign,
                    source: &s
                }]
            ),
            Err(RecordingError::ForeignScope { index: 0 })
        ));
    }
    for field in 0..3 {
        let mut invalid = s.clone();
        match field {
            0 => invalid.entry_id = " ".into(),
            1 => invalid.content_digest = " ".into(),
            _ => invalid.parent_entry_id = Some(" ".into()),
        }
        assert!(matches!(
            DraftRecorder::new(
                &identity,
                Stage::Observer,
                &[ReferenceInput::Source {
                    scope: &identity,
                    source: &invalid
                }]
            ),
            Err(RecordingError::InvalidReference { index: 0 })
        ));
    }
    let mut invalid_scope = identity.clone();
    invalid_scope.session_id.clear();
    assert!(matches!(
        DraftRecorder::new(&invalid_scope, Stage::Observer, &[]),
        Err(RecordingError::InvalidScope)
    ));
}

#[test]
fn bad_citations_refuse_whole_submission_and_clear_previous_slot() {
    for (stage, ids, expected) in [
        (
            Stage::Observer,
            vec!["shared", "missing"],
            RecordingError::UnknownCitation { index: 1 },
        ),
        (
            Stage::Observer,
            vec!["shared", "shared"],
            RecordingError::DuplicateCitation { index: 1 },
        ),
        (
            Stage::Observer,
            vec![" "],
            RecordingError::InvalidCitation { index: 0 },
        ),
        (
            Stage::Reflector,
            vec!["shared", "reflection"],
            RecordingError::WrongKind { index: 1 },
        ),
    ] {
        let mut r = recorder(stage);
        r.submit(&basic(stage).to_string()).unwrap();
        let mut p = basic(stage);
        p["records"]
            .as_array_mut()
            .unwrap()
            .push(proposal(stage, &ids, json!({"state":"not_configured"}))["records"][0].clone());
        assert_eq!(r.submit(&p.to_string()), Err(expected));
        assert!(matches!(
            r.finish(TerminalStatus::Clean),
            FinishOutcome::Rejected
        ));
    }
}

#[test]
fn classifications_preserve_all_bases_nullable_distinctions_and_order() {
    for basis in ["inherited", "inferred", "mixed"] {
        for explanation in [Value::Null, json!(""), json!("untrusted explanation")] {
            let classification = json!({"state":"classified","catalogId":"catalog","labelIds":["b","a"],"basis":basis,"explanation":explanation});
            let mut r = recorder(Stage::Observer);
            r.submit(&proposal(Stage::Observer, &["shared"], classification).to_string())
                .unwrap();
            let batch = finish(r);
            let Classification::Classified {
                catalog_id,
                label_ids,
                basis: actual,
                explanation: actual_explanation,
            } = batch.drafts()[0].content().proposed_classification()
            else {
                panic!()
            };
            assert_eq!(catalog_id, "catalog");
            assert_eq!(label_ids, &["b", "a"]);
            assert_eq!(
                *actual,
                match basis {
                    "inherited" => ClassificationBasis::Inherited,
                    "inferred" => ClassificationBasis::Inferred,
                    _ => ClassificationBasis::Mixed,
                }
            );
            assert_eq!(actual_explanation.as_deref(), explanation.as_str());
        }
    }
    for catalog in [Value::Null, json!("catalog")] {
        for basis in [
            Value::Null,
            json!("inherited"),
            json!("inferred"),
            json!("mixed"),
        ] {
            let mut r = recorder(Stage::Reflector);
            r.submit(&proposal(Stage::Reflector, &["shared"], json!({"state":"uncertain","catalogId":catalog,"labelIds":[],"basis":basis,"explanation":"Needs verification"})).to_string()).unwrap();
            let batch = finish(r);
            let Classification::Uncertain {
                catalog_id,
                label_ids,
                basis: actual,
                explanation,
            } = batch.drafts()[0].content().proposed_classification()
            else {
                panic!()
            };
            assert_eq!(catalog_id.as_deref(), catalog.as_str());
            assert!(label_ids.is_empty());
            assert_eq!(actual.is_none(), basis.is_null());
            assert_eq!(explanation, "Needs verification");
        }
    }
}

#[test]
fn strict_json_rejects_missing_nullable_unknown_duplicate_and_authority_fields() {
    let classified = json!({"state":"classified","catalogId":"c","labelIds":["l"],"basis":"mixed","explanation":null});
    let uncertain = json!({"state":"uncertain","catalogId":null,"labelIds":[],"basis":null,"explanation":"why"});
    let mut invalid = Vec::new();
    for c in [classified.clone(), uncertain.clone()] {
        for field in ["state", "catalogId", "labelIds", "basis", "explanation"] {
            let mut missing = c.clone();
            missing.as_object_mut().unwrap().remove(field);
            invalid.push(proposal(Stage::Observer, &["shared"], missing).to_string());
        }
    }
    let mut missing = basic(Stage::Observer);
    missing["records"][0]
        .as_object_mut()
        .unwrap()
        .remove("proposedClassification");
    invalid.push(missing.to_string());
    for field in [
        "id",
        "scope",
        "sourceTime",
        "eventTime",
        "admittedClassification",
        "policyRevision",
        "derivation",
        "supportingObservationIds",
    ] {
        let mut p = basic(Stage::Observer);
        p["records"][0][field] = json!("forbidden");
        invalid.push(p.to_string());
    }
    for c in [
        json!({"state":"not_configured","unknown":true}),
        json!({"state":"classified","catalogId":"c","labelIds":["l"],"basis":"mixed","explanation":null,"unknown":true}),
    ] {
        invalid.push(proposal(Stage::Observer, &["shared"], c).to_string());
    }
    invalid.extend([
        "{\"outcome\":\"incomplete\",\"records\":[]}".into(),
        "{\"outcome\":\"cannot_fit\",\"unknown\":0}".into(),
        "{\"outcome\":\"complete\",\"outcome\":\"complete\",\"records\":[]}".into(),
        basic(Stage::Observer).to_string().replace(
            "\"state\":\"not_configured\"",
            "\"state\":\"not_configured\",\"state\":\"not_configured\"",
        ),
        basic(Stage::Observer).to_string().replace(
            "\"importance\":\"high\"",
            "\"importance\":\"high\",\"importance\":\"low\"",
        ),
        proposal(Stage::Observer, &["shared"], classified)
            .to_string()
            .replace(
                "\"catalogId\":\"c\"",
                "\"catalogId\":\"c\",\"catalogId\":\"d\"",
            ),
    ]);
    for (index, json) in invalid.iter().enumerate() {
        assert_eq!(
            recorder(Stage::Observer).submit(json),
            Err(RecordingError::InvalidJson),
            "case {index}"
        );
    }
    assert!(recorder(Stage::Reflector)
        .submit(&basic(Stage::Observer).to_string())
        .is_err());
}

#[test]
fn invalid_classification_values_are_not_admitted_or_defaulted() {
    for c in [
        json!({"state":"classified","catalogId":"c","labelIds":[],"basis":"mixed","explanation":null}),
        json!({"state":"classified","catalogId":"c","labelIds":["l","l"],"basis":"mixed","explanation":null}),
        json!({"state":"classified","catalogId":" ","labelIds":["l"],"basis":"mixed","explanation":null}),
        json!({"state":"uncertain","catalogId":null,"labelIds":["l"],"basis":null,"explanation":"why"}),
        json!({"state":"uncertain","catalogId":null,"labelIds":[],"basis":null,"explanation":" "}),
        json!({"state":"classified","catalogId":"c","labelIds":["l"],"basis":"mixed","explanation":"x".repeat(MAX_EXPLANATION_BYTES+1)}),
        json!({"state":"uncertain","catalogId":"c","labelIds":vec!["l";129],"basis":null,"explanation":"why"}),
    ] {
        assert_eq!(
            recorder(Stage::Observer)
                .submit(&proposal(Stage::Observer, &["shared"], c).to_string()),
            Err(RecordingError::InvalidClassification { index: 0 })
        );
    }
    for c in [
        json!({"state":"admitted"}),
        json!({"state":"classified","catalogId":"c","labelIds":["l"],"basis":"trusted","explanation":null}),
    ] {
        assert_eq!(
            recorder(Stage::Observer)
                .submit(&proposal(Stage::Observer, &["shared"], c).to_string()),
            Err(RecordingError::InvalidJson)
        );
    }
}

#[test]
fn replacement_rejection_repair_inability_empty_and_terminal_precedence() {
    assert!(matches!(
        recorder(Stage::Observer).finish(TerminalStatus::Clean),
        FinishOutcome::NoSubmission
    ));
    for outcome in ["incomplete", "cannot_fit"] {
        let mut r = recorder(Stage::Observer);
        r.submit(&basic(Stage::Observer).to_string()).unwrap();
        r.submit(&json!({"outcome":outcome}).to_string()).unwrap();
        let result = r.finish(TerminalStatus::Clean);
        assert!(matches!(
            (outcome, result),
            ("incomplete", FinishOutcome::Incomplete) | ("cannot_fit", FinishOutcome::CannotFit)
        ));
        let mut r = recorder(Stage::Observer);
        r.submit(&json!({"outcome":outcome}).to_string()).unwrap();
        r.submit(&basic(Stage::Observer).to_string()).unwrap();
        assert_eq!(finish(r).drafts().len(), 1);
    }
    let mut r = recorder(Stage::Observer);
    r.submit(&basic(Stage::Observer).to_string()).unwrap();
    assert!(r.submit("not json").is_err());
    r.submit(&basic(Stage::Observer).to_string()).unwrap();
    r.submit(r#"{"outcome":"complete","records":[]}"#).unwrap();
    assert!(finish(r).drafts().is_empty());
    for terminal in [
        TerminalStatus::Failure,
        TerminalStatus::Cancelled,
        TerminalStatus::Length,
        TerminalStatus::Nonterminal,
    ] {
        let mut r = recorder(Stage::Observer);
        r.submit(&basic(Stage::Observer).to_string()).unwrap();
        assert!(matches!(r.finish(terminal), FinishOutcome::Withheld(t) if t == terminal));
    }
    let mut r = recorder(Stage::Observer);
    let mut p = basic(Stage::Observer);
    let repeated = p["records"][0].clone();
    p["records"].as_array_mut().unwrap().push(repeated);
    r.submit(&p.to_string()).unwrap();
    r.submit(&basic(Stage::Observer).to_string()).unwrap();
    assert_eq!(finish(r).drafts().len(), 1);
}

#[test]
fn bounded_input_inventory_text_citations_and_expansion_never_leave_prior_drafts() {
    let identity = scope();
    let ids = (0..129).map(|i| format!("id{i}")).collect::<Vec<_>>();
    let refs = ids
        .iter()
        .map(|id| ReferenceInput::Memory {
            scope: &identity,
            id,
            kind: RecordKind::Observation,
        })
        .collect::<Vec<_>>();
    assert!(matches!(
        DraftRecorder::new(&identity, Stage::Reflector, &refs),
        Err(RecordingError::TooLarge)
    ));
    let mut huge_scope = identity.clone();
    huge_scope.host_namespace = "\"".repeat(1024);
    // Encoded per-reference scopes count, not just ID bytes.
    huge_scope.persistence_domain = "\"".repeat(1024);
    let refs = ids[..128]
        .iter()
        .map(|id| ReferenceInput::Memory {
            scope: &huge_scope,
            id,
            kind: RecordKind::Observation,
        })
        .collect::<Vec<_>>();
    assert!(matches!(
        DraftRecorder::new(&huge_scope, Stage::Reflector, &refs),
        Err(RecordingError::TooLarge)
    ));
    let mut p = basic(Stage::Observer);
    p["records"][0]["text"] = json!("x".repeat(MAX_TEXT_BYTES + 1));
    let mut too_many = basic(Stage::Observer);
    too_many["records"] = json!(vec![too_many["records"][0].clone(); 65]);
    let mut too_many_cites = basic(Stage::Observer);
    too_many_cites["records"][0]["sourceEntryIds"] = json!(ids);
    for json in [
        " ".repeat(MAX_ENCODED_BYTES + 1),
        p.to_string(),
        too_many.to_string(),
        too_many_cites.to_string(),
    ] {
        let mut r = recorder(Stage::Observer);
        r.submit(&basic(Stage::Observer).to_string()).unwrap();
        assert_eq!(r.submit(&json), Err(RecordingError::TooLarge));
        assert!(matches!(
            r.finish(TerminalStatus::Clean),
            FinishOutcome::Rejected
        ));
    }
    let sources = (0..128)
        .map(|i| {
            let mut s = source(&format!("s{i}"));
            s.content_digest = "d".repeat(1024);
            s
        })
        .collect::<Vec<_>>();
    let refs = sources
        .iter()
        .map(|source| ReferenceInput::Source {
            scope: &identity,
            source,
        })
        .collect::<Vec<_>>();
    let mut r = DraftRecorder::new(&identity, Stage::Observer, &refs).unwrap();
    let names = sources
        .iter()
        .map(|s| s.entry_id.as_str())
        .collect::<Vec<_>>();
    let mut p = proposal(Stage::Observer, &names, json!({"state":"not_configured"}));
    p["records"] = json!(vec![p["records"][0].clone(); 8]);
    assert!(p.to_string().len() < 16 * 1024);
    assert_eq!(r.submit(&p.to_string()), Err(RecordingError::TooLarge));
    r.submit(&basic(Stage::Observer).to_string()).unwrap_err();
    let valid = proposal(
        Stage::Observer,
        &names[..1],
        json!({"state":"not_configured"}),
    );
    r.submit(&valid.to_string()).unwrap();
    let batch = finish(r);
    assert!(serde_json::to_vec(&batch).unwrap().len() <= MAX_ENCODED_BYTES);
}

#[test]
fn exact_draft_text_and_citation_limits_accept_without_truncation() {
    let mut r = recorder(Stage::Observer);
    let mut p = basic(Stage::Observer);
    p["records"][0]["text"] = json!("é".repeat(512));
    p["records"] = json!(vec![p["records"][0].clone(); MAX_DRAFTS]);
    assert_eq!(
        r.submit(&p.to_string()),
        Ok(SubmissionStatus::Complete { count: MAX_DRAFTS })
    );
    let batch = finish(r);
    assert_eq!(batch.drafts().len(), MAX_DRAFTS);
    assert_eq!(
        batch
            .drafts()
            .iter()
            .map(|d| d.content().text().len())
            .sum::<usize>(),
        MAX_TEXT_BYTES
    );
    for (text, ids) in [(" ", vec!["shared"]), ("A substantive claim", vec![])] {
        let mut p = proposal(Stage::Observer, &ids, json!({"state":"not_configured"}));
        p["records"][0]["text"] = json!(text);
        assert_eq!(
            recorder(Stage::Observer).submit(&p.to_string()),
            Err(RecordingError::InvalidDraft { index: 0 })
        );
    }
    let identity = scope();
    let sources = (0..MAX_REFERENCES)
        .map(|i| source(&format!("s{i}")))
        .collect::<Vec<_>>();
    let refs = sources
        .iter()
        .map(|source| ReferenceInput::Source {
            scope: &identity,
            source,
        })
        .collect::<Vec<_>>();
    let mut r = DraftRecorder::new(&identity, Stage::Observer, &refs).unwrap();
    let ids = sources
        .iter()
        .map(|s| s.entry_id.as_str())
        .collect::<Vec<_>>();
    r.preflight(&ids).unwrap();
    r.submit(&proposal(Stage::Observer, &ids, json!({"state":"classified","catalogId":"c","labelIds":["l"],"basis":"mixed","explanation":"x".repeat(MAX_EXPLANATION_BYTES)})).to_string()).unwrap();
    let batch = finish(r);
    let UnadmittedDraft::Observer {
        sources: captured, ..
    } = &batch.drafts()[0]
    else {
        panic!()
    };
    assert_eq!(captured, &sources);
}

#[test]
fn feedback_and_debug_never_include_input_content() {
    let identity = scope();
    let mut s = source("SECRET_ID");
    s.content_digest = "SECRET_DIGEST".into();
    let input = ReferenceInput::Source {
        scope: &identity,
        source: &s,
    };
    let mut r = DraftRecorder::new(&identity, Stage::Observer, &[input]).unwrap();
    let mut p = proposal(
        Stage::Observer,
        &["SECRET_ID"],
        json!({"state":"classified","catalogId":"SECRET_CATALOG","labelIds":["SECRET_LABEL"],"basis":"inherited","explanation":"SECRET_REASON"}),
    );
    p["records"][0]["text"] = json!("SECRET_TEXT");
    r.submit(&p.to_string()).unwrap();
    let debug = format!("{r:?}");
    let batch = finish(r);
    let debug = format!(
        "{debug} {batch:?} {:?} {:?}",
        batch.drafts()[0],
        batch.drafts()[0].content()
    );
    assert!(!debug.contains("SECRET"));
    let mut r = recorder(Stage::Observer);
    let error = r.submit("SECRET malformed").unwrap_err();
    assert_eq!(format!("{error:?}"), "InvalidJson");
    let error = r.preflight(&["SECRET_ID"]).unwrap_err();
    assert_eq!(format!("{error:?}"), "UnknownCitation { index: 0 }");
}

#[test]
fn real_sqlite_observation_and_reflection_fixture_is_unchanged_by_recording() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("memory.sqlite");
    let identity = scope();
    let mut store = MemoryStore::open(&path, identity.clone()).unwrap();
    let metadata = RecordMetadata {
        source_time: EvidenceTime::Unknown,
        event_time: EvidenceTime::Unknown,
        importance: Importance::High,
        proposed_classification: Classification::NotConfigured,
        admitted_classification: Classification::NotConfigured,
        policy_revision: None,
        explanation: None,
    };
    let observation = MemoryRecord {
        id: "o1".into(),
        text: "The service requires a configured endpoint.".into(),
        metadata: metadata.clone(),
        derivation: Derivation::Observation {
            sources: vec![source("s1")],
        },
    };
    store.append(0, &[observation.clone()]).unwrap();
    let reflection = MemoryRecord {
        id: "r1".into(),
        text: "Configuration should be verified before endpoint diagnosis.".into(),
        metadata,
        derivation: Derivation::Reflection {
            observation_ids: vec!["o1".into()],
        },
    };
    store.append(1, &[reflection.clone()]).unwrap();
    let stored_o = store.get("o1").unwrap().unwrap();
    let stored_r = store.get("r1").unwrap().unwrap();
    let counts = || {
        let db = rusqlite::Connection::open(&path).unwrap();
        ["scopes", "records", "sources", "edges", "admission_targets"].map(|table| {
            db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap()
        })
    };
    let before = counts();
    let Derivation::Observation { sources } = &stored_o.derivation else {
        panic!()
    };
    let inventory = [
        ReferenceInput::Source {
            scope: &identity,
            source: &sources[0],
        },
        ReferenceInput::Memory {
            scope: &identity,
            id: &stored_o.id,
            kind: stored_o.kind(),
        },
        ReferenceInput::Memory {
            scope: &identity,
            id: &stored_r.id,
            kind: stored_r.kind(),
        },
    ];
    for (stage, id) in [(Stage::Observer, "s1"), (Stage::Reflector, "o1")] {
        let mut r = DraftRecorder::new(&identity, stage, &inventory).unwrap();
        r.preflight(&[id]).unwrap();
        r.submit(&proposal(stage, &[id], json!({"state":"not_configured"})).to_string())
            .unwrap();
        assert_eq!(finish(r).drafts().len(), 1);
    }
    assert_eq!(store.revision().unwrap(), 2);
    assert_eq!(counts(), before);
    assert_eq!(store.get("o1").unwrap(), Some(observation));
    assert_eq!(store.get("r1").unwrap(), Some(reflection));
}
