use om_core::{
    records::*, source_json::PathPart, source_prepare::SourceFields, stage_candidate::*,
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
fn path(s: &str) -> Vec<PathPart> {
    vec![PathPart::Key(s.into())]
}
fn source(id: &str) -> SourceInput {
    SourceInput{fields:SourceFields{source_id:id.into(),captured_json:"{\"v\": { \"n\":9007199254740993,\"n\":1e400,\"s\":\"\\u0061\" },\"secret\":\"NEVER_RENDER\"}".into(),object_paths:vec![vec![]],value_paths:vec![path("v")],excluded_paths:vec![path("secret")]},scope:scope(),source:SourceReference{entry_id:id.into(),content_digest:"caller-claim".into(),parent_entry_id:None,sequence:Some(u64::MAX),timestamp:EvidenceTime::UnixMillis(i64::MIN)},classification:Classification::NotConfigured}
}
fn view(id: &str) -> MemoryView {
    MemoryView {
        scope: scope(),
        id: id.into(),
        record_kind: RecordKind::Observation,
        text: " Full observation\nwith dates unknown, concrete 9007199254740993. ".into(),
        content_digest: "claimed-memory".into(),
        source_time: EvidenceTime::Unknown,
        event_time: EvidenceTime::UnixMillis(i64::MAX),
        importance: Importance::High,
        classification: Classification::NotConfigured,
    }
}
fn request(observer: bool) -> CandidateInput {
    CandidateInput {
        scope: scope(),
        provenance: None,
        classification_mode: ClassificationMode::NotConfigured,
        evidence: if observer {
            Evidence::Observer(vec![source("source")])
        } else {
            Evidence::Reflector(vec![view("observation")])
        },
        orientation: vec![view("orientation")],
        max_output_bytes: MAX_REQUEST_BYTES,
    }
}
fn refused(r: CandidateInput, expected: CandidateError) {
    match prepare_stage_candidate(r) {
        Err(e) => assert_eq!(e, expected),
        Ok(_) => panic!("unexpected candidate"),
    }
}
#[test]
fn provenance_changes_only_body_framing_not_stage_prompt_orientation_or_tools() {
    for observer in [true, false] {
        let baseline = prepare_stage_candidate(request(observer)).unwrap();
        let mut historical = request(observer);
        historical.provenance = Some(CandidateProvenance::HistoricalSnapshot {
            acceptance: HistoricalAcceptance::AcceptanceUnknown,
        });
        let candidate = prepare_stage_candidate(historical).unwrap();
        let mut body: Value = serde_json::from_str(&candidate.body).unwrap();
        assert_eq!(
            body["provenance"],
            json!({"kind":"historical_snapshot","acceptance":"acceptance_unknown"})
        );
        assert_eq!(body["orientation"][0]["id"], "orientation");
        assert_eq!(body["orientation"][0]["text"], view("orientation").text);
        body.as_object_mut().unwrap().remove("provenance");
        assert_eq!(body, serde_json::from_str::<Value>(&baseline.body).unwrap());
        assert!(!baseline.body.contains("provenance"));
        assert_eq!(candidate.tools, baseline.tools);
        assert_eq!(candidate.recorder_request, baseline.recorder_request);
        assert_eq!(candidate.input_inventory, baseline.input_inventory);
        assert_eq!(
            candidate.prompt_version,
            if observer {
                "om-observer-v5"
            } else {
                "om-reflector-v5"
            }
        );
        assert_eq!(candidate.prompt_version, baseline.prompt_version);
        assert_eq!(candidate.system_prompt, baseline.system_prompt);
        let stage_text = if observer {
            include_str!("../prompts/om-observer-v5.txt")
        } else {
            include_str!("../prompts/om-reflector-v5.txt")
        };
        assert_eq!(
            candidate.system_prompt,
            format!(
                "{}{}",
                stage_text,
                include_str!("../prompts/om-evidence-guidance-v1.txt")
            )
        );
        assert_eq!(
            candidate.request_bytes - baseline.request_bytes,
            candidate.body.len() - baseline.body.len()
        );
        assert_eq!(candidate.status, baseline.status);
        assert_eq!(candidate.completeness, baseline.completeness);
        assert_eq!(candidate.input_accounting, baseline.input_accounting);
        assert_eq!(candidate.token_fit, baseline.token_fit);
        assert_eq!(
            candidate.recorder_request["references"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            candidate.request_bytes,
            candidate.system_prompt.len()
                + candidate.body.len()
                + serde_json::to_string(&candidate.tools).unwrap().len()
        );
        for provenance in [
            None,
            Some(CandidateProvenance::HistoricalSnapshot {
                acceptance: HistoricalAcceptance::AcceptanceUnknown,
            }),
        ] {
            let mut r = request(observer);
            r.provenance = provenance;
            let bytes = prepare_stage_candidate(r).unwrap().request_bytes;
            let mut r = request(observer);
            r.provenance = provenance;
            r.max_output_bytes = bytes;
            assert!(prepare_stage_candidate(r).is_ok());
            let mut r = request(observer);
            r.provenance = provenance;
            r.max_output_bytes = bytes - 1;
            refused(r, CandidateError::CannotFit);
            let mut r = request(observer);
            r.provenance = provenance;
            r.orientation[0].scope.native_generation = Some("foreign".into());
            refused(r, CandidateError::ForeignScope);
            let mut r = request(observer);
            r.provenance = provenance;
            r.orientation[0].id = if observer { "source" } else { "observation" }.into();
            refused(r, CandidateError::DuplicateReference);
            let mut r = request(observer);
            r.provenance = provenance;
            r.orientation[0].text = "x".repeat(65536);
            r.orientation.push(view("second-orientation"));
            refused(r, CandidateError::CannotFit);
            let mut r = request(observer);
            r.provenance = provenance;
            r.orientation = (0..65).map(|i| view(&format!("orientation-{i}"))).collect();
            refused(r, CandidateError::CannotFit);
        }
    }
}
// Structural checks only. Expected/forbidden meanings are a human-review rubric,
// never model evidence or an automated semantic acceptance judge.
#[test]
fn fidelity_cases_preserve_exact_evidence_and_citations_without_review_rubric() {
    let cases: Value = serde_json::from_str(include_str!("fixtures/stage-fidelity.json")).unwrap();
    assert_eq!(cases.as_array().unwrap().len(), 6);
    for case in cases.as_array().unwrap() {
        for observer in [true, false] {
            let stage = if observer { "observer" } else { "reflector" };
            let texts = case[stage]["texts"].as_array().unwrap();
            assert!(!case[stage]["expected"].as_array().unwrap().is_empty());
            assert!(!case[stage]["forbidden"].as_array().unwrap().is_empty());
            for historical in [false, true] {
                let mut r = request(observer);
                r.orientation.clear();
                if historical {
                    r.provenance = Some(CandidateProvenance::HistoricalSnapshot {
                        acceptance: HistoricalAcceptance::AcceptanceUnknown,
                    });
                }
                let ids: Vec<_> = (0..texts.len()).map(|i| format!("evidence-{i}")).collect();
                r.evidence = if observer {
                    Evidence::Observer(
                        texts
                            .iter()
                            .zip(&ids)
                            .map(|(text, id)| {
                                let mut s = source(id);
                                s.fields.captured_json = json!({"text": text}).to_string();
                                s.fields.value_paths = vec![path("text")];
                                s.fields.excluded_paths.clear();
                                s.source.timestamp = EvidenceTime::Unknown;
                                s
                            })
                            .collect(),
                    )
                } else {
                    Evidence::Reflector(
                        texts
                            .iter()
                            .zip(&ids)
                            .map(|(text, id)| {
                                let mut v = view(id);
                                v.text = text.as_str().unwrap().into();
                                v.event_time = EvidenceTime::Unknown;
                                v
                            })
                            .collect(),
                    )
                };
                let c = prepare_stage_candidate(r).unwrap();
                assert_eq!(c.prompt_version, format!("om-{stage}-v5"));
                let b: Value = serde_json::from_str(&c.body).unwrap();
                assert_eq!(b["orientation"], json!([]));
                for (i, text) in texts.iter().enumerate() {
                    if observer {
                        assert_eq!(
                            b["sourceFields"]["sources"][i]["fields"],
                            json!([{"path":["text"],"valueJson":text.to_string()}])
                        );
                        assert_eq!(b["sourceFields"]["sources"][i]["sourceId"], ids[i]);
                        assert_eq!(
                            c.recorder_request["references"][i]["source"]["entryId"],
                            ids[i]
                        );
                    } else {
                        assert_eq!(b["observations"][i]["text"], *text);
                        assert_eq!(b["observations"][i]["id"], ids[i]);
                        assert_eq!(c.recorder_request["references"][i]["id"], ids[i]);
                    }
                    assert_eq!(c.input_inventory[i]["id"], ids[i]);
                }
                assert_eq!(
                    c.recorder_request["references"].as_array().unwrap().len(),
                    texts.len()
                );
                assert!(!c.body.contains("expected"));
                assert!(!c.body.contains("forbidden"));
            }
        }
    }
}
#[test]
fn fidelity_instructions_are_in_both_base_prompts() {
    for prompt in [OBSERVER_PROMPT, REFLECTOR_PROMPT] {
        assert!(prompt.contains("specific later exception or revocation"));
        assert!(prompt.contains("not repetition or position alone"));
        assert!(prompt.contains("Permission or a request does not prove"));
        assert!(prompt.contains("with the number or claim they constrain"));
        assert!(prompt.contains("Do not recover absent facts from uncitable orientation"));
    }
    assert!(
        REFLECTOR_PROMPT.contains("Do not invent an exception missing from supplied observations")
    );
}
#[test]
fn exact_source_envelope_exclusions_claims_and_deterministic_accounting() {
    let a = prepare_stage_candidate(request(true)).unwrap();
    let b = prepare_stage_candidate(request(true)).unwrap();
    assert_eq!(
        encode_bounded(&a, MAX_WIRE_BYTES).unwrap(),
        encode_bounded(&b, MAX_WIRE_BYTES).unwrap()
    );
    let body: Value = serde_json::from_str(&a.body).unwrap();
    assert!(body["sourceFields"].is_object());
    assert_eq!(
        body["sourceFields"]["sources"][0]["fields"][0]["valueJson"],
        "{ \"n\":9007199254740993,\"n\":1e400,\"s\":\"\\u0061\" }"
    );
    assert!(!a.body.contains("NEVER_RENDER"));
    assert_eq!(
        serde_json::to_value(&a.excluded).unwrap(),
        json!([{"sourceId":"source","paths":[["secret"]]}])
    );
    assert_eq!(
        body["sourceMetadata"][0]["timestamp"],
        json!({"kind":"unix_millis","value":i64::MIN.to_string()})
    );
    assert_eq!(
        a.recorder_request["references"][0]["source"]["sequence"],
        u64::MAX.to_string()
    );
    assert_eq!(a.input_inventory.len(), 2);
    assert_eq!(a.input_inventory[0]["contentDigest"], "caller-claim");
    assert_eq!(a.input_inventory[1]["role"], "orientation");
    assert_eq!(
        a.request_bytes,
        a.system_prompt.len() + a.body.len() + serde_json::to_string(&a.tools).unwrap().len()
    );
    assert_eq!(
        (a.status, a.completeness, a.input_accounting, a.token_fit),
        (
            "candidate",
            "unassessed",
            "constructed_candidate_only",
            "unassessed"
        )
    );
    assert_eq!(a.system_prompt, OBSERVER_PROMPT);
}
#[test]
fn reflector_preserves_entire_views_unknown_dates_and_non_citable_orientation() {
    let c = prepare_stage_candidate(request(false)).unwrap();
    let b: Value = serde_json::from_str(&c.body).unwrap();
    assert_eq!(b["observations"][0]["text"], view("observation").text);
    assert_eq!(
        b["observations"][0]["sourceTime"],
        json!({"kind":"unknown"})
    );
    assert_eq!(
        b["observations"][0]["eventTime"]["value"],
        i64::MAX.to_string()
    );
    assert!(b["observations"][0].get("scope").is_none());
    assert_eq!(
        c.recorder_request["references"],
        json!([{"kind":"memory","scope":scope_wire(&scope()),"id":"observation","recordKind":"observation"}])
    );
    assert_eq!(
        c.tools
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["validate_supporting_observation_ids", "record_reflections"]
    );
    assert_eq!(c.system_prompt, REFLECTOR_PROMPT);
}
#[test]
fn recorder_object_root_preserves_closed_proposal_union() {
    for observer in [true, false] {
        let c = prepare_stage_candidate(request(observer)).unwrap();
        let root = &c.tools[1]["inputSchema"];
        assert_eq!(root.as_object().unwrap().len(), 2);
        assert_eq!(root["type"], "object");
        let conjunction = root["allOf"].as_array().unwrap();
        assert_eq!(conjunction.len(), 1);
        assert_eq!(conjunction[0].as_object().unwrap().len(), 1);
        let branches = conjunction[0]["oneOf"].as_array().unwrap();
        assert_eq!(branches.len(), 2);
        assert_eq!(branches[0]["required"], json!(["outcome", "records"]));
        assert_eq!(branches[0]["additionalProperties"], false);
        assert_eq!(
            branches[0]["properties"]["outcome"],
            json!({"const":"complete"})
        );
        assert_eq!(branches[0]["properties"]["records"]["maxItems"], 64);
        assert_eq!(
            branches[1],
            json!({"type":"object","properties":{"outcome":{"enum":["incomplete","cannot_fit"]}},"required":["outcome"],"additionalProperties":false})
        );
        let record = &branches[0]["properties"]["records"]["items"];
        let citation = if observer {
            "sourceEntryIds"
        } else {
            "supportingObservationIds"
        };
        assert_eq!(
            record["required"],
            json!(["text", "importance", "proposedClassification", citation])
        );
        assert_eq!(record["additionalProperties"], false);
        assert_eq!(record["properties"][citation]["minItems"], 1);
        assert_eq!(
            record["properties"]["proposedClassification"]["oneOf"]
                .as_array()
                .unwrap()
                .len(),
            3
        );
    }
}
#[test]
fn rejects_mismatched_logical_ids_duplicates_and_wrong_kind() {
    let mut r = request(true);
    if let Evidence::Observer(s) = &mut r.evidence {
        s[0].fields.source_id = "other".into();
    }
    refused(r, CandidateError::InvalidReference);
    let mut r = request(true);
    r.orientation[0].id = "source".into();
    refused(r, CandidateError::DuplicateReference);
    let mut r = request(false);
    r.orientation[0].id = "observation".into();
    refused(r, CandidateError::DuplicateReference);
    let mut r = request(false);
    r.orientation.push(view("orientation"));
    refused(r, CandidateError::DuplicateReference);
    let mut r = request(false);
    if let Evidence::Reflector(v) = &mut r.evidence {
        v[0].record_kind = RecordKind::Reflection;
    }
    refused(r, CandidateError::InvalidReference);
    let mut r = request(true);
    r.orientation[0].record_kind = RecordKind::Reflection;
    assert!(prepare_stage_candidate(r).is_ok());
}
#[test]
fn every_scope_field_must_match_for_sources_views_and_orientation() {
    for i in 0..9 {
        for role in 0..3 {
            let mut r = request(role == 0);
            let s = match role {
                0 => match &mut r.evidence {
                    Evidence::Observer(v) => &mut v[0].scope,
                    _ => unreachable!(),
                },
                1 => match &mut r.evidence {
                    Evidence::Reflector(v) => &mut v[0].scope,
                    _ => unreachable!(),
                },
                _ => &mut r.orientation[0].scope,
            };
            match i {
                0 => s.host_namespace.push('x'),
                1 => s.persistence_domain.push('x'),
                2 => s.agent_id.push('x'),
                3 => s.native_store_id.push('x'),
                4 => s.session_key.push('x'),
                5 => s.session_id.push('x'),
                6 => s.lineage_id.push('x'),
                7 => s.native_generation = Some("x".into()),
                _ => s.plugin_scope_epoch.push('x'),
            };
            refused(r, CandidateError::ForeignScope);
        }
    }
}
#[test]
fn explicit_policy_limit_never_downgrades_views_or_sources() {
    let mut r = request(true);
    r.classification_mode = ClassificationMode::Required;
    refused(r, CandidateError::UnsupportedPolicy);
    for c in [
        Classification::Classified {
            catalog_id: "catalog".into(),
            label_ids: vec!["label".into()],
            basis: ClassificationBasis::Inherited,
            explanation: None,
        },
        Classification::Uncertain {
            catalog_id: None,
            label_ids: vec![],
            basis: None,
            explanation: "uncertain".into(),
        },
    ] {
        for role in 0..3 {
            let mut r = request(role == 0);
            match role {
                0 => {
                    if let Evidence::Observer(v) = &mut r.evidence {
                        v[0].classification = c.clone();
                    }
                }
                1 => {
                    if let Evidence::Reflector(v) = &mut r.evidence {
                        v[0].classification = c.clone();
                    }
                }
                _ => r.orientation[0].classification = c.clone(),
            };
            refused(r, CandidateError::UnsupportedPolicy);
        }
    }
}
#[test]
fn whole_candidate_bounds_and_unresolved_source_refuse_without_prefixes() {
    let n = prepare_stage_candidate(request(true))
        .unwrap()
        .request_bytes;
    let mut r = request(true);
    r.max_output_bytes = n;
    assert!(prepare_stage_candidate(r).is_ok());
    let mut r = request(true);
    r.max_output_bytes = n - 1;
    refused(r, CandidateError::CannotFit);
    let mut r = request(true);
    r.max_output_bytes = 0;
    refused(r, CandidateError::InvalidRequest);
    let mut r = request(true);
    if let Evidence::Observer(v) = &mut r.evidence {
        v.push(source("second"));
        v[1].fields.captured_json = "{".into();
    }
    refused(r, CandidateError::UnresolvedSource);
    let mut r = request(false);
    r.orientation[0].text = "x".repeat(65536);
    refused(r, CandidateError::CannotFit);
    let mut r = request(true);
    if let Evidence::Observer(v) = &mut r.evidence {
        v[0].source.content_digest = "".into();
    }
    refused(r, CandidateError::InvalidReference);
    let mut r = request(false);
    r.evidence = Evidence::Reflector(vec![]);
    assert!(prepare_stage_candidate(r).is_ok());
    let mut r = request(true);
    r.evidence = Evidence::Observer(vec![]);
    refused(r, CandidateError::InvalidRequest);
}
