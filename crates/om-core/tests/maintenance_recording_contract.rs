use om_core::{
    membership::{MembershipState, RemovalReason},
    recording::{
        maintenance::*, RecordingError, TerminalStatus, MAX_DRAFTS, MAX_ENCODED_BYTES,
        MAX_EXPLANATION_BYTES, MAX_REFERENCES, MAX_TEXT_BYTES,
    },
    records::*,
};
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
fn input<'a>(
    scope: &'a ScopeIdentity,
    id: &'a str,
    kind: RecordKind,
    state: &'a MembershipState,
) -> FullReadInput<'a> {
    FullReadInput {
        scope,
        id,
        kind,
        state,
    }
}
fn recorder(kind: RecordKind) -> MaintenanceDraftRecorder {
    let s = scope();
    MaintenanceDraftRecorder::new(
        &s,
        kind,
        &[
            input(&s, "a", kind, &MembershipState::Active),
            input(&s, "b", kind, &MembershipState::Removed),
            input(&s, "c", kind, &MembershipState::ArchivedByReset),
            input(&s, "combined", kind, &MembershipState::Removed),
            input(&s, "d", kind, &MembershipState::Active),
        ],
    )
    .unwrap()
}
fn addition(key: &str, parents: &[&str]) -> Value {
    json!({"localKey":key,"text":"Consolidated claim. café","importance":"high","proposedClassification":{"state":"not_configured"},"parentIds":parents})
}
fn proposal() -> Value {
    json!({"outcome":"complete","additions":[addition("combined", &["b","a"])],"changes":[
        {"recordId":"a","action":{"action":"remove","reason":"superseded","rationale":"Meaning retained.","replacements":[{"kind":"addition","localKey":"combined"},{"kind":"existing","id":"combined"}]}},
        {"recordId":"b","action":{"action":"restore","rationale":"Prior removal no longer applies."}},
        {"recordId":"c","action":{"action":"restore","rationale":"Reconsider after reset."}},
        {"recordId":"d","action":{"action":"remove","reason":"low_value","rationale":"No longer useful.","replacements":[]}}
    ]})
}
fn finish(r: MaintenanceDraftRecorder) -> MaintenanceDraftBatch {
    match r.finish(TerminalStatus::Clean) {
        MaintenanceFinishOutcome::Draft(batch) => batch,
        other => panic!("{other:?}"),
    }
}
fn assert_rejected(json: &str) {
    let mut r = recorder(RecordKind::Observation);
    r.submit(&proposal().to_string()).unwrap();
    assert!(r.submit(json).is_err());
    assert!(matches!(
        r.finish(TerminalStatus::Clean),
        MaintenanceFinishOutcome::Rejected
    ));
}

#[test]
fn both_kinds_preserve_exact_owned_assertions_and_typed_local_namespace() {
    for kind in [RecordKind::Observation, RecordKind::Reflection] {
        let mut s = scope();
        let mut state = MembershipState::Active;
        let mut r = MaintenanceDraftRecorder::new(
            &s,
            kind,
            &[
                input(&s, "a", kind, &state),
                input(&s, "b", kind, &MembershipState::Removed),
            ],
        )
        .unwrap();
        s.agent_id = "changed".into();
        state = MembershipState::NotYetInWindow;
        assert_eq!(state, MembershipState::NotYetInWindow);
        r.register_full_reads(&[
            input(&scope(), "c", kind, &MembershipState::ArchivedByReset),
            input(&scope(), "combined", kind, &MembershipState::Removed),
            input(&scope(), "d", kind, &MembershipState::Active),
        ])
        .unwrap();
        assert_eq!(
            r.submit(&proposal().to_string()),
            Ok(MaintenanceSubmissionStatus::Complete {
                additions: 1,
                changes: 4
            })
        );
        let batch = finish(r);
        assert_eq!(batch.scope(), &scope());
        assert_eq!(batch.kind(), kind);
        let a = &batch.additions()[0];
        assert_eq!(a.local_key(), "combined");
        assert_eq!(a.content().text(), "Consolidated claim. café");
        assert_eq!(a.content().importance(), &Importance::High);
        assert_eq!(
            a.content().proposed_classification(),
            &Classification::NotConfigured
        );
        assert_eq!(
            a.parents()
                .iter()
                .map(FullReadReference::id)
                .collect::<Vec<_>>(),
            ["b", "a"]
        );
        assert_eq!(a.parents()[0].state(), &MembershipState::Removed);
        assert_eq!(a.parents()[1].state(), &MembershipState::Active);
        for p in a.parents() {
            assert_eq!(p.scope(), &scope());
            assert_eq!(p.kind(), kind);
        }
        assert_eq!(batch.changes()[0].target(), &a.parents()[1]);
        let DraftAction::Remove {
            reason,
            rationale,
            replacements,
        } = batch.changes()[0].action()
        else {
            panic!()
        };
        assert_eq!(reason, &RemovalReason::Superseded);
        assert_eq!(rationale, "Meaning retained.");
        assert!(
            matches!(&replacements[0], Replacement::Addition { local_key } if local_key == "combined")
        );
        assert!(
            matches!(&replacements[1], Replacement::Existing { reference } if reference.id() == "combined" && reference.state() == &MembershipState::Removed)
        );
        assert_eq!(
            batch.changes()[1].target().state(),
            &MembershipState::Removed
        );
        assert_eq!(
            batch.changes()[2].target().state(),
            &MembershipState::ArchivedByReset
        );
        assert!(matches!(
            batch.changes()[2].action(),
            DraftAction::Restore { .. }
        ));
        assert!(serde_json::to_vec(&batch).unwrap().len() <= MAX_ENCODED_BYTES);
    }
}

#[test]
fn registration_is_atomic_idempotent_and_preserves_or_rejects_the_slot_as_specified() {
    let s = scope();
    let kind = RecordKind::Observation;
    let mut r = recorder(kind);
    r.submit(&proposal().to_string()).unwrap();
    r.register_full_reads(&[input(&s, "a", kind, &MembershipState::Active)])
        .unwrap();
    r.register_full_reads(&[input(&s, "new", kind, &MembershipState::Active)])
        .unwrap();
    assert_eq!(finish(r).changes().len(), 4);

    let mut r = recorder(kind);
    r.submit(&proposal().to_string()).unwrap();
    assert_eq!(
        r.register_full_reads(&[
            input(&s, "new", kind, &MembershipState::Active),
            input(&s, "a", kind, &MembershipState::Removed),
        ]),
        Err(RecordingError::InvalidReference { index: 1 })
    );
    r.preflight(&["a", "b"]).unwrap();
    assert_eq!(
        r.preflight(&["new"]),
        Err(RecordingError::UnknownCitation { index: 0 })
    );
    // Rejection does not destroy the prior inventory, and a valid later submit repairs it.
    let mut p = proposal();
    p["changes"][0]["action"]["replacements"] = json!([{"kind":"existing","id":"b"}]);
    r.submit(&p.to_string()).unwrap();
    assert_eq!(
        finish(r).changes()[0].target().state(),
        &MembershipState::Active
    );

    let mut r = recorder(kind);
    r.submit(&proposal().to_string()).unwrap();
    assert_eq!(
        r.register_full_reads(&[
            input(&s, "new", kind, &MembershipState::Active),
            input(&s, "new", kind, &MembershipState::Active),
        ]),
        Err(RecordingError::DuplicateReference { index: 1 })
    );
    assert!(r.preflight(&["new"]).is_err());
    // A successful registration after rejection does not repair the proposal.
    r.register_full_reads(&[input(&s, "new", kind, &MembershipState::Active)])
        .unwrap();
    assert!(matches!(
        r.finish(TerminalStatus::Clean),
        MaintenanceFinishOutcome::Rejected
    ));
}

#[test]
fn full_reads_refuse_foreign_scopes_wrong_kinds_and_ineligible_states() {
    let s = scope();
    let kind = RecordKind::Reflection;
    for i in 0..9 {
        let mut foreign = s.clone();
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
        let mut r = recorder(kind);
        r.submit(&proposal().to_string()).unwrap();
        assert_eq!(
            r.register_full_reads(&[input(&foreign, "a", kind, &MembershipState::Active)]),
            Err(RecordingError::ForeignScope { index: 0 })
        );
        assert!(matches!(
            r.finish(TerminalStatus::Clean),
            MaintenanceFinishOutcome::Rejected
        ));
    }
    let mut r = recorder(kind);
    assert_eq!(
        r.register_full_reads(&[input(
            &s,
            "a",
            RecordKind::Observation,
            &MembershipState::Active
        )]),
        Err(RecordingError::WrongKind { index: 0 })
    );
    for (id, state) in [
        ("a", MembershipState::NotYetInWindow),
        (" ", MembershipState::Active),
    ] {
        assert!(matches!(
            MaintenanceDraftRecorder::new(&s, kind, &[input(&s, id, kind, &state)]),
            Err(RecordingError::InvalidReference { index: 0 })
        ));
    }
    let mut invalid = s.clone();
    invalid.session_id.clear();
    assert!(matches!(
        MaintenanceDraftRecorder::new(&invalid, kind, &[]),
        Err(RecordingError::InvalidScope)
    ));
}

#[test]
fn parents_changes_and_replacements_require_exact_registered_references() {
    let mut bad = Vec::new();
    for parents in [
        vec!["a"],
        vec!["a", "a"],
        vec!["a", "search-only"],
        vec!["a", "local-only"],
        vec!["a", " "],
    ] {
        let mut p = proposal();
        p["additions"][0]["parentIds"] = json!(parents);
        bad.push(p);
    }
    // A local key is not a committed parent, even when defined in the same submission.
    let mut p = proposal();
    p["additions"][0]["localKey"] = json!("local-only");
    p["additions"][0]["parentIds"] = json!(["a", "local-only"]);
    bad.push(p);
    for key in ["", " "] {
        let mut p = proposal();
        p["additions"][0]["localKey"] = json!(key);
        bad.push(p);
    }
    let mut p = proposal();
    p["additions"][0]["text"] = json!(" \n");
    bad.push(p);
    let mut p = proposal();
    p["additions"]
        .as_array_mut()
        .unwrap()
        .push(addition("combined", &["a", "b"]));
    bad.push(p);
    let mut p = proposal();
    let repeated = p["changes"][0].clone();
    p["changes"].as_array_mut().unwrap().push(repeated);
    bad.push(p);
    let mut p = proposal();
    p["changes"][0]["recordId"] = json!("search-only");
    bad.push(p);
    for replacements in [
        json!([]),
        json!([{"kind":"existing","id":"a"}]),
        json!([{"kind":"existing","id":"search-only"}]),
        json!([{"kind":"addition","localKey":"a"}]),
        json!([{"kind":"addition","localKey":"combined"},{"kind":"addition","localKey":"combined"}]),
        json!([{"kind":"existing","id":"b"},{"kind":"existing","id":"b"}]),
    ] {
        let mut p = proposal();
        p["changes"][0]["action"]["replacements"] = replacements;
        bad.push(p);
    }
    for target in ["b", "c"] {
        let mut p = proposal();
        p["changes"][0]["recordId"] = json!(target);
        bad.push(p);
    }
    let mut p = proposal();
    p["changes"][1]["recordId"] = json!("a");
    bad.push(p);
    for rationale in [" ".into(), "é".repeat(MAX_RATIONALE_BYTES / 2 + 1)] {
        for change in [0, 1] {
            let mut p = proposal();
            p["changes"][change]["action"]["rationale"] = json!(rationale);
            bad.push(p);
        }
    }
    for p in bad {
        assert_rejected(&p.to_string());
    }
    // Duplicate uses the same replacement rule, without claiming semantic validity.
    let mut p = proposal();
    p["changes"][0]["action"]["reason"] = json!("duplicate");
    recorder(RecordKind::Observation)
        .submit(&p.to_string())
        .unwrap();
}

#[test]
fn preflight_is_bounded_read_only_and_does_not_limit_later_proposals() {
    let mut r = recorder(RecordKind::Observation);
    r.submit(&proposal().to_string()).unwrap();
    r.preflight(&[]).unwrap();
    r.preflight(&["c", "a"]).unwrap();
    assert_eq!(
        r.preflight(&["a", "a"]),
        Err(RecordingError::DuplicateCitation { index: 1 })
    );
    assert_eq!(
        r.preflight(&["search-only"]),
        Err(RecordingError::UnknownCitation { index: 0 })
    );
    assert_eq!(
        r.preflight(&[" "]),
        Err(RecordingError::InvalidCitation { index: 0 })
    );
    assert_eq!(
        r.preflight(&vec!["a"; MAX_REFERENCES + 1]),
        Err(RecordingError::TooLarge)
    );
    assert_eq!(finish(r).changes().len(), 4);
    let mut r = recorder(RecordKind::Reflection);
    r.preflight(&["c"]).unwrap();
    r.submit(&proposal().to_string()).unwrap();
    assert_eq!(finish(r).additions()[0].parents()[0].id(), "b");
}

#[test]
fn whole_replacement_inability_repair_and_terminal_withholding_are_distinct() {
    assert!(matches!(
        recorder(RecordKind::Observation).finish(TerminalStatus::Clean),
        MaintenanceFinishOutcome::NoSubmission
    ));
    for outcome in ["incomplete", "cannot_fit"] {
        let mut r = recorder(RecordKind::Observation);
        r.submit(&proposal().to_string()).unwrap();
        r.submit(&json!({"outcome":outcome}).to_string()).unwrap();
        assert!(matches!(
            (outcome, r.finish(TerminalStatus::Clean)),
            ("incomplete", MaintenanceFinishOutcome::Incomplete)
                | ("cannot_fit", MaintenanceFinishOutcome::CannotFit)
        ));
        let mut r = recorder(RecordKind::Observation);
        r.submit(&json!({"outcome":outcome}).to_string()).unwrap();
        r.submit(&proposal().to_string()).unwrap();
        assert!(r.submit("not json").is_err());
        r.submit(&proposal().to_string()).unwrap();
        r.submit(r#"{"outcome":"complete","additions":[],"changes":[]}"#)
            .unwrap();
        let batch = finish(r);
        assert!(batch.additions().is_empty() && batch.changes().is_empty());
    }
    for terminal in [
        TerminalStatus::Failure,
        TerminalStatus::Cancelled,
        TerminalStatus::Length,
        TerminalStatus::Nonterminal,
    ] {
        let mut r = recorder(RecordKind::Observation);
        r.submit(&proposal().to_string()).unwrap();
        assert!(
            matches!(r.finish(terminal), MaintenanceFinishOutcome::Withheld(t) if t == terminal)
        );
        assert!(
            matches!(recorder(RecordKind::Observation).finish(terminal), MaintenanceFinishOutcome::Withheld(t) if t == terminal)
        );
    }
    let mut p = proposal();
    p["changes"] = json!([]);
    let mut r = recorder(RecordKind::Observation);
    r.submit(&proposal().to_string()).unwrap();
    r.submit(&p.to_string()).unwrap();
    assert!(finish(r).changes().is_empty()); // parents are not implicitly removed
}

#[test]
fn strict_shapes_reject_missing_extra_duplicate_decoded_fields_and_malformed_unicode() {
    let p = proposal();
    let mut bad = Vec::new();
    for path in [
        vec!["outcome"],
        vec!["additions"],
        vec!["changes"],
        vec!["additions", "0", "localKey"],
        vec!["additions", "0", "text"],
        vec!["additions", "0", "importance"],
        vec!["additions", "0", "proposedClassification"],
        vec!["additions", "0", "parentIds"],
        vec!["changes", "0", "recordId"],
        vec!["changes", "0", "action"],
        vec!["changes", "0", "action", "reason"],
        vec!["changes", "0", "action", "rationale"],
        vec!["changes", "0", "action", "replacements"],
    ] {
        let mut v = p.clone();
        let mut current = &mut v;
        for part in &path[..path.len() - 1] {
            current = if *part == "0" {
                &mut current[0]
            } else {
                &mut current[*part]
            };
        }
        current
            .as_object_mut()
            .unwrap()
            .remove(path[path.len() - 1]);
        bad.push(v.to_string());
    }
    for field in [
        "id",
        "scope",
        "kind",
        "sourceBounds",
        "timestamp",
        "creationCoordinate",
        "admittedClassification",
        "policyRevision",
    ] {
        let mut v = p.clone();
        v["additions"][0][field] = json!("forbidden");
        bad.push(v.to_string());
    }
    for pointer in [
        "",
        "/changes/0",
        "/changes/0/action",
        "/changes/0/action/replacements/0",
        "/additions/0/proposedClassification",
    ] {
        let mut v = p.clone();
        v.pointer_mut(pointer)
            .unwrap()
            .as_object_mut()
            .unwrap()
            .insert("extra".into(), json!(true));
        bad.push(v.to_string());
    }
    for (from, to) in [
        (
            "\"outcome\":\"complete\"",
            "\"outcome\":\"complete\",\"outcome\":\"complete\"",
        ),
        (
            "\"localKey\":\"combined\"",
            "\"localKey\":\"combined\",\"local\\u004bey\":\"combined\"",
        ),
        (
            "\"recordId\":\"a\"",
            "\"recordId\":\"a\",\"recordId\":\"a\"",
        ),
        (
            "\"action\":\"remove\"",
            "\"action\":\"remove\",\"action\":\"remove\"",
        ),
        (
            "\"kind\":\"addition\"",
            "\"kind\":\"addition\",\"kind\":\"addition\"",
        ),
        (
            "\"state\":\"not_configured\"",
            "\"state\":\"not_configured\",\"state\":\"not_configured\"",
        ),
        ("Consolidated claim. café", "\\uD800"),
        ("\"importance\":\"high\"", "\"importance\":7"),
        ("\"reason\":\"superseded\"", "\"reason\":\"unknown\""),
    ] {
        bad.push(p.to_string().replace(from, to));
    }
    bad.extend([
        r#"{"outcome":"incomplete","additions":[]}"#.into(),
        r#"{"outcome":"cannot_fit","changes":[]}"#.into(),
    ]);
    for (i, json) in bad.iter().enumerate() {
        let mut r = recorder(RecordKind::Observation);
        assert_eq!(r.submit(json), Err(RecordingError::InvalidJson), "case {i}");
    }
}

#[test]
fn classifications_reuse_strict_nullable_and_structural_rules() {
    for (classification, expected) in [
        (
            json!({"state":"classified","catalogId":"catalog","labelIds":["b","a"],"basis":"mixed","explanation":null}),
            Classification::Classified {
                catalog_id: "catalog".into(),
                label_ids: vec!["b".into(), "a".into()],
                basis: ClassificationBasis::Mixed,
                explanation: None,
            },
        ),
        (
            json!({"state":"uncertain","catalogId":null,"labelIds":[],"basis":null,"explanation":"Needs verification"}),
            Classification::Uncertain {
                catalog_id: None,
                label_ids: vec![],
                basis: None,
                explanation: "Needs verification".into(),
            },
        ),
    ] {
        let mut p = proposal();
        p["additions"][0]["proposedClassification"] = classification.clone();
        let mut r = recorder(RecordKind::Reflection);
        r.submit(&p.to_string()).unwrap();
        assert_eq!(
            finish(r).additions()[0].content().proposed_classification(),
            &expected
        );
        for field in ["catalogId", "labelIds", "basis", "explanation"] {
            let mut c = classification.clone();
            c.as_object_mut().unwrap().remove(field);
            p["additions"][0]["proposedClassification"] = c;
            assert_eq!(
                recorder(RecordKind::Observation).submit(&p.to_string()),
                Err(RecordingError::InvalidJson)
            );
        }
    }
    for c in [
        json!({"state":"classified","catalogId":"c","labelIds":[],"basis":"mixed","explanation":null}),
        json!({"state":"classified","catalogId":"c","labelIds":["l","l"],"basis":"mixed","explanation":null}),
        json!({"state":"uncertain","catalogId":null,"labelIds":["l"],"basis":null,"explanation":"why"}),
        json!({"state":"uncertain","catalogId":null,"labelIds":[],"basis":null,"explanation":" "}),
        json!({"state":"uncertain","catalogId":null,"labelIds":[],"basis":null,"explanation":"x".repeat(MAX_EXPLANATION_BYTES+1)}),
        json!({"state":"classified","catalogId":"c","labelIds":(0..129).map(|i|format!("l{i}")).collect::<Vec<_>>(),"basis":"mixed","explanation":null}),
    ] {
        let mut p = proposal();
        p["additions"][0]["proposedClassification"] = c;
        assert_eq!(
            recorder(RecordKind::Observation).submit(&p.to_string()),
            Err(RecordingError::InvalidClassification { index: 0 })
        );
        assert_rejected(&p.to_string());
    }
}

#[test]
fn inventory_capacity_includes_prospective_scope_expansion_and_never_partially_registers() {
    let kind = RecordKind::Observation;
    let s = scope();
    let ids = (0..129).map(|i| format!("id{i}")).collect::<Vec<_>>();
    let refs = ids
        .iter()
        .map(|id| input(&s, id, kind, &MembershipState::Active))
        .collect::<Vec<_>>();
    assert!(matches!(
        MaintenanceDraftRecorder::new(&s, kind, &refs),
        Err(RecordingError::TooLarge)
    ));
    let mut r = MaintenanceDraftRecorder::new(&s, kind, &refs[..128]).unwrap();
    r.preflight(&ids[..128].iter().map(String::as_str).collect::<Vec<_>>())
        .unwrap();
    r.register_full_reads(&refs[..128]).unwrap(); // identical assertions at capacity
    assert_eq!(
        r.register_full_reads(&refs[127..]),
        Err(RecordingError::TooLarge)
    );
    r.preflight(&["id127"]).unwrap();
    assert!(r.preflight(&["id128"]).is_err());
    let mut huge = s.clone();
    huge.host_namespace = "\"".repeat(1024);
    huge.persistence_domain = "\"".repeat(1024);
    let refs = ids[..128]
        .iter()
        .map(|id| input(&huge, id, kind, &MembershipState::Active))
        .collect::<Vec<_>>();
    let mut r = MaintenanceDraftRecorder::new(&huge, kind, &refs[..1]).unwrap();
    assert_eq!(
        r.register_full_reads(&refs[1..]),
        Err(RecordingError::TooLarge)
    );
    r.preflight(&["id0"]).unwrap();
    assert!(r.preflight(&["id1"]).is_err());
    assert!(matches!(
        MaintenanceDraftRecorder::new(&huge, kind, &refs),
        Err(RecordingError::TooLarge)
    ));
}

#[test]
fn request_text_count_parent_replacement_and_expanded_draft_bounds_are_enforced() {
    let mut too_many = proposal();
    too_many["changes"] = json!([]);
    too_many["additions"] = json!((0..65)
        .map(|i| addition(&format!("k{i}"), &["a", "b"]))
        .collect::<Vec<_>>());
    let mut too_much_text = proposal();
    too_much_text["additions"][0]["text"] = json!("x".repeat(MAX_TEXT_BYTES + 1));
    for p in [
        too_many.to_string(),
        too_much_text.to_string(),
        " ".repeat(MAX_ENCODED_BYTES + 1),
    ] {
        let mut r = recorder(RecordKind::Observation);
        r.submit(&proposal().to_string()).unwrap();
        assert_eq!(r.submit(&p), Err(RecordingError::TooLarge));
        assert!(matches!(
            r.finish(TerminalStatus::Clean),
            MaintenanceFinishOutcome::Rejected
        ));
    }
    let s = scope();
    let kind = RecordKind::Reflection;
    let ids = (0..128).map(|i| format!("id{i}")).collect::<Vec<_>>();
    let refs = ids
        .iter()
        .map(|id| input(&s, id, kind, &MembershipState::Active))
        .collect::<Vec<_>>();
    let mut r = MaintenanceDraftRecorder::new(&s, kind, &refs).unwrap();
    let names = ids.iter().map(String::as_str).collect::<Vec<_>>();
    let mut p = json!({"outcome":"complete","additions":[addition("k",&names)],"changes":[]});
    r.submit(&p.to_string()).unwrap();
    assert_eq!(finish(r).additions()[0].parents().len(), MAX_REFERENCES);
    p["additions"][0]["parentIds"]
        .as_array_mut()
        .unwrap()
        .push(json!("id0"));
    assert_eq!(
        MaintenanceDraftRecorder::new(&s, kind, &refs)
            .unwrap()
            .submit(&p.to_string()),
        Err(RecordingError::TooLarge)
    );

    let mut p = json!({"outcome":"complete","additions":(0..MAX_DRAFTS).map(|i|{let mut a=addition(&format!("k{i}"), &["id0","id1"]); a["text"]=json!("é".repeat(512)); a}).collect::<Vec<_>>(),"changes":[]});
    let mut r = MaintenanceDraftRecorder::new(&s, kind, &refs).unwrap();
    r.submit(&p.to_string()).unwrap();
    let b = finish(r);
    assert_eq!(
        b.additions()
            .iter()
            .map(|a| a.content().text().len())
            .sum::<usize>(),
        MAX_TEXT_BYTES
    );
    p["additions"] = json!([addition("k", &["id0", "id1"])]);
    p["changes"] = json!((0..64).map(|i|json!({"recordId":format!("id{i}"),"action":{"action":"remove","reason":"low_value","rationale":"x".repeat(MAX_RATIONALE_BYTES),"replacements":[]}})).collect::<Vec<_>>());
    let mut r = MaintenanceDraftRecorder::new(&s, kind, &refs).unwrap();
    r.submit(&p.to_string()).unwrap();
    assert_eq!(finish(r).changes().len(), 64);
    let extra = p["changes"][0].clone();
    p["changes"].as_array_mut().unwrap().push(extra);
    assert_eq!(
        MaintenanceDraftRecorder::new(&s, kind, &refs)
            .unwrap()
            .submit(&p.to_string()),
        Err(RecordingError::TooLarge)
    );
    p["changes"] = json!([{"recordId":"id0","action":{"action":"remove","reason":"duplicate","rationale":"why","replacements":names[1..].iter().map(|id|json!({"kind":"existing","id":id})).chain(std::iter::once(json!({"kind":"addition","localKey":"k"}))).collect::<Vec<_>>()}}]);
    let mut r = MaintenanceDraftRecorder::new(&s, kind, &refs).unwrap();
    r.submit(&p.to_string()).unwrap();
    let b = finish(r);
    assert!(serde_json::to_vec(&b).unwrap().len() <= MAX_ENCODED_BYTES);
    p["changes"][0]["action"]["replacements"]
        .as_array_mut()
        .unwrap()
        .push(json!({"kind":"addition","localKey":"k"}));
    assert_eq!(
        MaintenanceDraftRecorder::new(&s, kind, &refs)
            .unwrap()
            .submit(&p.to_string()),
        Err(RecordingError::TooLarge)
    );

    // Small wire input, large repeated scoped output, for both parent and replacement paths.
    let mut wide = s.clone();
    wide.host_namespace = "w".repeat(1024);
    let refs = ids
        .iter()
        .map(|id| input(&wide, id, kind, &MembershipState::Active))
        .collect::<Vec<_>>();
    for replacements in [false, true] {
        let mut p = json!({"outcome":"complete","additions":[],"changes":[]});
        if replacements {
            p["changes"] = json!((0..8).map(|i|json!({"recordId":format!("id{i}"),"action":{"action":"remove","reason":"superseded","rationale":"why","replacements":names.iter().filter(|id|**id!=format!("id{i}")).map(|id|json!({"kind":"existing","id":id})).collect::<Vec<_>>()}})).collect::<Vec<_>>());
        } else {
            p["additions"] = json!((0..8)
                .map(|i| addition(&format!("k{i}"), &names))
                .collect::<Vec<_>>());
        }
        assert!(p.to_string().len() < 64 * 1024);
        let mut r = MaintenanceDraftRecorder::new(&wide, kind, &refs).unwrap();
        r.submit(r#"{"outcome":"complete","additions":[],"changes":[]}"#)
            .unwrap();
        assert_eq!(r.submit(&p.to_string()), Err(RecordingError::TooLarge));
        assert!(matches!(
            r.finish(TerminalStatus::Clean),
            MaintenanceFinishOutcome::Rejected
        ));
    }
}

#[test]
fn debug_and_errors_do_not_disclose_protected_content() {
    let mut s = scope();
    s.agent_id = "SECRET_SCOPE".into();
    let kind = RecordKind::Observation;
    let inputs = [
        input(&s, "SECRET_A", kind, &MembershipState::Active),
        input(&s, "SECRET_B", kind, &MembershipState::Removed),
    ];
    let mut r = MaintenanceDraftRecorder::new(&s, kind, &inputs).unwrap();
    let mut p = json!({"outcome":"complete","additions":[addition("SECRET_KEY",&["SECRET_A","SECRET_B"])],"changes":[{"recordId":"SECRET_A","action":{"action":"remove","reason":"duplicate","rationale":"SECRET_RATIONALE","replacements":[{"kind":"addition","localKey":"SECRET_KEY"},{"kind":"existing","id":"SECRET_B"}]}}]});
    p["additions"][0]["text"] = json!("SECRET_TEXT");
    p["additions"][0]["proposedClassification"] = json!({"state":"classified","catalogId":"SECRET_CATALOG","labelIds":["SECRET_LABEL"],"basis":"mixed","explanation":"SECRET_EXPLANATION"});
    r.submit(&p.to_string()).unwrap();
    let debug = format!("{inputs:?} {r:?}");
    let b = finish(r);
    let DraftAction::Remove { replacements, .. } = b.changes()[0].action() else {
        panic!()
    };
    let debug = format!(
        "{debug} {b:?} {:?} {:?} {:?} {:?} {:?} {replacements:?}",
        b.additions(),
        b.additions()[0].content(),
        b.additions()[0].parents(),
        b.changes(),
        b.changes()[0].action()
    );
    assert!(!debug.contains("SECRET"));
    assert_eq!(
        format!("{:?}", recorder(kind).submit("SECRET_JSON").unwrap_err()),
        "InvalidJson"
    );
    assert_eq!(
        format!(
            "{:?}",
            recorder(kind).preflight(&["SECRET_UNKNOWN"]).unwrap_err()
        ),
        "UnknownCitation { index: 0 }"
    );
}
