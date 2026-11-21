use om_core::{admission::*, projection::*, projection_cost::*, records::ScopeIdentity};
use serde_json::json;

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
fn source(total_turns: usize, selected: usize) -> ProjectionSourceBinding {
    ProjectionSourceBinding {
        reader_profile: "reader-v1".into(),
        reader_start: ReaderStartMode::Transcript,
        selected_terminal_cursor: "opaque-cursor".into(),
        selected_terminal_entry_id: format!("entry-{selected}"),
        selected_prefix_message_count: selected,
        expected_owner: AdmissionOwner {
            engine_id: "engine".into(),
            plugin_id: Some("plugin".into()),
        },
        turns: (1..=total_turns)
            .map(|i| ProjectionCapturedTurn {
                advancement_id: format!("turn-{i}"),
                recorded_revision: i as u64,
                delivered_messages_digest: DeliveredMessageDigest {
                    scheme: DeliveredMessageDigestScheme::DeliveredMessagesJsonV1Sha256,
                    value: "a".repeat(64),
                },
                entries: vec![ProjectionSourceEntry {
                    entry_id: format!("entry-{i}"),
                    effective_parent_id: None,
                    visible_ordinal: i as u64,
                    complete_message_sha256: "b".repeat(64),
                }],
            })
            .collect(),
        selected_turn_count: selected,
    }
}
fn selection(total: usize, selected: usize, carrier_text: &str) -> ProjectionCostSelection {
    ProjectionCostSelection {
        source: source(total, selected),
        carrier_text: carrier_text.into(),
    }
}
fn user(text: &str) -> PromptContentMessage {
    PromptContentMessage::User {
        content: vec![TextBlock::Text { text: text.into() }],
    }
}
fn raw(text: &str, carrier: &str) -> ProjectionCostInput {
    ProjectionCostInput {
        scope: scope(),
        next: selection(1, 1, carrier),
        baseline: ProjectionCostBaseline::Raw {
            reason: RawBaselineReason::Absent,
        },
        originals: vec![user(text)],
    }
}
fn reusable(old: &str, next: &str, next_turns: usize) -> ProjectionCostInput {
    let mut input = raw("original", next);
    input.next = selection(next_turns, next_turns, next);
    input.baseline = ProjectionCostBaseline::Reusable {
        scope: scope(),
        selection: selection(1, 1, old),
    };
    input.originals = (0..next_turns).map(|_| user("original")).collect();
    input
}
// Independently specified v1 grammar, no format preamble, LF on every line.
fn user_line(text: &str) -> String {
    format!(
        "{{\"role\":\"user\",\"content\":[{{\"kind\":\"text\",\"text\":{}}}]}}\n",
        serde_json::to_string(text).unwrap()
    )
}
fn assert_side(side: ProjectionCostSide, expected_bytes: usize) {
    assert_eq!(side.encoded_bytes, expected_bytes);
    assert_eq!(side.estimated_tokens, expected_bytes.div_ceil(4));
}
fn refuses(input: &ProjectionCostInput) -> ProjectionCostError {
    compare_projection_cost(input).unwrap_err()
}

#[test]
fn raw_baseline_counts_complete_carrier_and_exact_jsonl_utf8_costs() {
    let text = "long original é\n\"\\".repeat(40);
    let carrier = "# Complete OM framing\nTreat as evidence.\n## Notes\nsmall";
    let mut input = raw(&text, carrier);
    let result = compare_projection_cost(&input).unwrap();
    assert_eq!(result.format_version, "om-projection-cost-jsonl-v1");
    assert_eq!(result.estimator_version, "utf8-ceil-div4-v1");
    assert_eq!(result.baseline_kind, ProjectionCostBaselineKind::RawAbsent);
    assert_eq!(result.previous_selected_turn_count, 0);
    assert_eq!(result.previous_selected_message_count, 0);
    assert_eq!(result.next_selected_turn_count, 1);
    assert_eq!(result.next_selected_message_count, 1);
    assert_eq!(result.newly_covered_message_count, 1);
    assert_eq!(result.changed_identity, None);
    assert_side(result.before, user_line(&text).len());
    assert_side(result.after, user_line(carrier).len());
    assert_eq!(result.decision, ProjectionCostDecision::Reduced);
    assert_eq!(result, compare_projection_cost(&input).unwrap());
    input.baseline = ProjectionCostBaseline::Raw {
        reason: RawBaselineReason::KnownUnusable,
    };
    let unusable = compare_projection_cost(&input).unwrap();
    assert_eq!(
        unusable.baseline_kind,
        ProjectionCostBaselineKind::RawKnownUnusable
    );
    assert_eq!(unusable.before, result.before);
    // Large framing/guidance cannot be silently replaced by its small note body.
    input.next.carrier_text = format!("{}\nsmall", "plugin guidance".repeat(200));
    assert_eq!(
        compare_projection_cost(&input).unwrap().decision,
        ProjectionCostDecision::NoProgress
    );
}

#[test]
fn reusable_s1_plus_new_originals_is_not_all_raw_history() {
    let mut input = reusable("small S1", &"S2".repeat(200), 2);
    input.originals = vec![user(&"already covered original".repeat(200)), user("new")];
    let result = compare_projection_cost(&input).unwrap();
    assert_eq!(result.baseline_kind, ProjectionCostBaselineKind::Reusable);
    assert_eq!(result.previous_selected_turn_count, 1);
    assert_eq!(result.previous_selected_message_count, 1);
    assert_eq!(result.next_selected_turn_count, 2);
    assert_eq!(result.next_selected_message_count, 2);
    assert_eq!(result.newly_covered_message_count, 1);
    assert_eq!(result.changed_identity, Some(true));
    assert_side(
        result.before,
        user_line("small S1").len() + user_line("new").len(),
    );
    assert_eq!(result.decision, ProjectionCostDecision::NoProgress);
    input.baseline = ProjectionCostBaseline::Raw {
        reason: RawBaselineReason::Absent,
    };
    // The incorrect all-raw baseline would falsely accept this selection.
    assert_eq!(
        compare_projection_cost(&input).unwrap().decision,
        ProjectionCostDecision::Reduced
    );
}

#[test]
fn selected_identity_ignores_cursor_and_unselected_tail_changes() {
    let mut input = reusable("same complete carrier", "same complete carrier", 1);
    input.next.source = source(3, 1);
    input.next.source.selected_terminal_cursor = "different opaque bytes".into();
    input.next.source.turns[2].recorded_revision = 99;
    if let ProjectionCostBaseline::Reusable { selection, .. } = &mut input.baseline {
        selection.source = source(2, 1);
    }
    let result = compare_projection_cost(&input).unwrap();
    assert_eq!(result.changed_identity, Some(false));
    assert_eq!(result.before, result.after);
    assert_eq!(result.newly_covered_message_count, 0);
    assert_eq!(result.decision, ProjectionCostDecision::NoProgress);
}

#[test]
fn smaller_same_prefix_and_larger_prefix_can_reduce_but_equal_rounded_cost_cannot() {
    let same = reusable(&"old carrier".repeat(100), "new carrier", 1);
    let result = compare_projection_cost(&same).unwrap();
    assert_eq!(result.newly_covered_message_count, 0);
    assert_eq!(result.changed_identity, Some(true));
    assert_eq!(result.decision, ProjectionCostDecision::Reduced);
    let mut larger = reusable("old", "new", 2);
    larger.originals[1] = user(&"newly covered".repeat(100));
    assert_eq!(
        compare_projection_cost(&larger).unwrap().decision,
        ProjectionCostDecision::Reduced
    );
    // Find a byte residue with a one-byte improvement but unchanged /4 ceiling.
    let old_len = (2..=5)
        .find(|n| {
            user_line(&"x".repeat(*n)).len().div_ceil(4)
                == user_line(&"x".repeat(n - 1)).len().div_ceil(4)
        })
        .unwrap();
    let equal = reusable(&"x".repeat(old_len), &"x".repeat(old_len - 1), 1);
    let result = compare_projection_cost(&equal).unwrap();
    assert!(result.after.encoded_bytes < result.before.encoded_bytes);
    assert_eq!(
        result.after.estimated_tokens,
        result.before.estimated_tokens
    );
    assert_eq!(result.changed_identity, Some(true));
    assert_eq!(result.decision, ProjectionCostDecision::NoProgress);
}

#[test]
fn full_turn_descriptor_prefix_and_every_scope_field_are_required() {
    let input = reusable("old", "new", 2);
    for field in 0..9 {
        let mut bad = input.clone();
        if let ProjectionCostBaseline::Reusable { scope, .. } = &mut bad.baseline {
            match field {
                0 => scope.host_namespace.push('x'),
                1 => scope.persistence_domain.push('x'),
                2 => scope.agent_id.push('x'),
                3 => scope.native_store_id.push('x'),
                4 => scope.session_key.push('x'),
                5 => scope.session_id.push('x'),
                6 => scope.lineage_id.push('x'),
                7 => scope.native_generation = None,
                8 => scope.plugin_scope_epoch.push('x'),
                _ => unreachable!(),
            }
        }
        assert_eq!(refuses(&bad), ProjectionCostError::IncompatibleBaseline);
    }
    for mutation in 0..9 {
        let mut bad = input.clone();
        if let ProjectionCostBaseline::Reusable { selection, .. } = &mut bad.baseline {
            let s = &mut selection.source;
            match mutation {
                0 => s.reader_profile = "other-reader".into(),
                1 => s.reader_start = ReaderStartMode::ResetWindow,
                2 => s.expected_owner.engine_id = "other-engine".into(),
                3 => s.expected_owner.plugin_id = None,
                4 => s.turns[0].advancement_id = "different-turn".into(),
                5 => s.turns[0].entries[0].complete_message_sha256 = "c".repeat(64),
                6 => s.turns[0].entries[0].effective_parent_id = Some("different-parent".into()),
                7 => s.turns[0].delivered_messages_digest.value = "d".repeat(64),
                8 => s.turns[0].recorded_revision = 2,
                _ => unreachable!(),
            }
        }
        assert_eq!(refuses(&bad), ProjectionCostError::IncompatibleBaseline);
    }
    let mut shorter = input.clone();
    shorter.next = selection(1, 1, "new");
    shorter.originals.truncate(1);
    if let ProjectionCostBaseline::Reusable { selection, .. } = &mut shorter.baseline {
        selection.source = source(2, 2);
    }
    assert_eq!(refuses(&shorter), ProjectionCostError::IncompatibleBaseline);
    // Adding an entry inside the previously selected turn is not a whole-turn extension.
    let mut partial = input.clone();
    let mut extra = partial.next.source.turns[0].entries[0].clone();
    extra.entry_id = "extra-entry".into();
    extra.visible_ordinal = 2;
    partial.next.source.turns[0].entries.push(extra);
    partial.next.source.turns[1].entries[0].visible_ordinal = 3;
    partial.next.source.selected_prefix_message_count = 3;
    partial.originals.push(user("extra"));
    assert_eq!(refuses(&partial), ProjectionCostError::IncompatibleBaseline);
}

#[test]
fn invalid_source_scope_counts_and_carriers_refuse_without_fallback() {
    let input = reusable("old", "new", 2);
    for baseline in [false, true] {
        for mutation in 0..9 {
            let mut bad = input.clone();
            let selection = if baseline {
                match &mut bad.baseline {
                    ProjectionCostBaseline::Reusable { selection, .. } => selection,
                    _ => unreachable!(),
                }
            } else {
                &mut bad.next
            };
            match mutation {
                0 => selection.source.turns.clear(),
                1 => selection.source.turns[0].entries.clear(),
                2 => selection.source.selected_turn_count = 0,
                3 => selection.source.selected_prefix_message_count += 1,
                4 => selection.source.selected_terminal_entry_id = "wrong-terminal".into(),
                5 => {
                    selection.source.turns[0].entries[0].complete_message_sha256 =
                        "not-a-hash".into()
                }
                6 => selection.source.turns[0].entries[0].visible_ordinal = 0,
                7 => selection.source.selected_terminal_cursor.clear(),
                8 => selection.carrier_text.clear(),
                _ => unreachable!(),
            }
            assert_eq!(refuses(&bad), ProjectionCostError::InvalidInput);
        }
    }
    let mut bad = input.clone();
    bad.scope.session_id.clear();
    assert_eq!(refuses(&bad), ProjectionCostError::InvalidInput);
    let mut bad = input.clone();
    if let ProjectionCostBaseline::Reusable { scope, .. } = &mut bad.baseline {
        scope.agent_id.clear();
    }
    assert_eq!(refuses(&bad), ProjectionCostError::InvalidInput);
    for count in [0, 1, 3] {
        let mut bad = input.clone();
        bad.originals = vec![user("original"); count];
        assert_eq!(refuses(&bad), ProjectionCostError::InvalidInput);
    }
}

#[test]
fn tool_blocks_unicode_escaping_and_once_rounded_totals_share_one_grammar() {
    let mut input = raw("unused", "é\n\"\\");
    input.next.source = source(3, 3);
    input.originals = vec![
        PromptContentMessage::User {
            content: vec![
                TextBlock::Text { text: "é".into() },
                TextBlock::Text {
                    text: "\n\"\\".into(),
                },
            ],
        },
        PromptContentMessage::Assistant {
            content: vec![
                AssistantBlock::Text { text: "答".into() },
                AssistantBlock::ToolCall {
                    name: "tool_é".into(),
                    arguments_json: "{\"x\":\"雪\"}".into(),
                },
            ],
        },
        PromptContentMessage::ToolResult {
            name: "tool_é".into(),
            content: vec![TextBlock::Text {
                text: "result\t雪".into(),
            }],
        },
    ];
    let lines = [
        "{\"role\":\"user\",\"content\":[{\"kind\":\"text\",\"text\":\"é\"},{\"kind\":\"text\",\"text\":\"\\n\\\"\\\\\"}]}\n",
        "{\"role\":\"assistant\",\"content\":[{\"kind\":\"text\",\"text\":\"答\"},{\"kind\":\"tool_call\",\"name\":\"tool_é\",\"arguments_json\":\"{\\\"x\\\":\\\"雪\\\"}\"}]}\n",
        "{\"role\":\"tool_result\",\"name\":\"tool_é\",\"content\":[{\"kind\":\"text\",\"text\":\"result\\t雪\"}]}\n",
    ];
    let bytes = lines.iter().map(|line| line.len()).sum::<usize>();
    assert!(
        lines
            .iter()
            .map(|line| line.len().div_ceil(4))
            .sum::<usize>()
            > bytes.div_ceil(4)
    );
    let result = compare_projection_cost(&input).unwrap();
    assert_side(result.before, bytes);
    assert_side(result.after, user_line("é\n\"\\").len());
    // No JSON parsing/normalization of argument text: exact opaque bytes count.
    if let PromptContentMessage::Assistant { content } = &mut input.originals[1] {
        if let AssistantBlock::ToolCall { arguments_json, .. } = &mut content[1] {
            arguments_json.push_str("not json");
        }
    }
    assert_eq!(
        compare_projection_cost(&input)
            .unwrap()
            .before
            .encoded_bytes,
        bytes + 8
    );
    if let PromptContentMessage::ToolResult { name, .. } = &mut input.originals[2] {
        name.push_str("longer");
    }
    assert_eq!(
        compare_projection_cost(&input)
            .unwrap()
            .before
            .encoded_bytes,
        bytes + 14
    );
}

#[test]
fn bounds_refuse_entire_input_including_already_covered_originals() {
    let input = raw("original", "carrier");
    let mut bad = input.clone();
    bad.originals = vec![user("x"); 129];
    assert_eq!(refuses(&bad), ProjectionCostError::LimitExceeded);
    for role in 0..3 {
        let mut bad = input.clone();
        bad.originals[0] = match role {
            0 => PromptContentMessage::User {
                content: vec![TextBlock::Text { text: "x".into() }; 129],
            },
            1 => PromptContentMessage::Assistant {
                content: vec![AssistantBlock::Text { text: "x".into() }; 129],
            },
            _ => PromptContentMessage::ToolResult {
                name: "tool".into(),
                content: vec![TextBlock::Text { text: "x".into() }; 129],
            },
        };
        assert_eq!(refuses(&bad), ProjectionCostError::LimitExceeded);
    }
    for name in ["".to_string(), " ".to_string(), "x".repeat(1025)] {
        for tool_call in [false, true] {
            let mut bad = input.clone();
            bad.originals[0] = if tool_call {
                PromptContentMessage::Assistant {
                    content: vec![AssistantBlock::ToolCall {
                        name: name.clone(),
                        arguments_json: "{}".into(),
                    }],
                }
            } else {
                PromptContentMessage::ToolResult {
                    name: name.clone(),
                    content: vec![],
                }
            };
            assert_eq!(refuses(&bad), ProjectionCostError::InvalidInput);
        }
    }
    let mut bad = input.clone();
    bad.next.carrier_text = "x".repeat(MAX_PROJECTION_COST_BYTES + 1);
    assert_eq!(refuses(&bad), ProjectionCostError::LimitExceeded);
    // Cheap raw length is in bounds; escaping the COMPLETE input is not.
    let mut bad = reusable("old", "new", 1);
    bad.originals[0] = user(&"\"".repeat(MAX_PROJECTION_COST_BYTES / 2));
    assert_eq!(refuses(&bad), ProjectionCostError::LimitExceeded);
    let mut bad = input.clone();
    bad.next.source = source(65, 1);
    assert_eq!(refuses(&bad), ProjectionCostError::InvalidInput);
    let mut bad = input.clone();
    bad.next.source.selected_terminal_cursor = "x".repeat(MAX_SELECTED_CURSOR_BYTES + 1);
    assert_eq!(refuses(&bad), ProjectionCostError::InvalidInput);
    // The exact inclusive message/block limits remain usable.
    let mut boundary = input;
    let s = &mut boundary.next.source;
    let first = s.turns[0].entries[0].clone();
    s.turns[0].entries = (1..=128)
        .map(|i| ProjectionSourceEntry {
            entry_id: format!("entry-{i}"),
            visible_ordinal: i,
            ..first.clone()
        })
        .collect();
    s.selected_terminal_entry_id = "entry-128".into();
    s.selected_prefix_message_count = 128;
    boundary.originals = vec![
        PromptContentMessage::User {
            content: vec![TextBlock::Text { text: "x".into() }; 128]
        };
        128
    ];
    assert!(compare_projection_cost(&boundary).is_ok());
    let mut entry = boundary.next.source.turns[0].entries[0].clone();
    entry.entry_id = "entry-129".into();
    entry.visible_ordinal = 129;
    boundary.next.source.turns[0].entries.push(entry);
    assert_eq!(refuses(&boundary), ProjectionCostError::InvalidInput);
}

#[test]
fn closed_wire_types_refuse_unsupported_content_and_unknown_baselines() {
    for value in [
        json!({"role":"system","content":[]}),
        json!({"role":"user","content":[{"kind":"image","url":"private"}]}),
        json!({"role":"user","content":[{"kind":"text","text":"ok","opaque":"private"}]}),
        json!({"role":"user","content":[{"kind":"tool_call","name":"t","arguments_json":"{}"}]}),
        json!({"role":"assistant","content":[{"kind":"thinking","text":"private"}]}),
        json!({"role":"assistant","content":[{"kind":"tool_call","name":"t","arguments_json":{}}]}),
        json!({"role":"tool_result","name":"t","content":[],"signature":"private"}),
        json!({"role":"user","content":[],"timestamp":123}),
    ] {
        assert!(serde_json::from_value::<PromptContentMessage>(value).is_err());
    }
    for kind in ["unknown", "failure"] {
        assert!(serde_json::from_value::<ProjectionCostBaseline>(json!({"kind":kind})).is_err());
        assert!(serde_json::from_value::<ProjectionCostBaseline>(
            json!({"kind":"raw","reason":kind})
        )
        .is_err());
    }
    let input = raw("protected", "carrier");
    let value = serde_json::to_value(&input).unwrap();
    assert_eq!(
        serde_json::from_value::<ProjectionCostInput>(value.clone()).unwrap(),
        input
    );
    let mut extra = value;
    extra["policy_authority"] = json!(true);
    assert!(serde_json::from_value::<ProjectionCostInput>(extra).is_err());
}

#[test]
fn debug_and_computation_errors_do_not_expose_protected_input() {
    let secret = "PROTECTED-COST-CANARY";
    let mut input = reusable(secret, secret, 1);
    input.scope.session_id = secret.into();
    input.next.source.reader_profile = secret.into();
    input.originals = vec![PromptContentMessage::Assistant {
        content: vec![AssistantBlock::ToolCall {
            name: secret.into(),
            arguments_json: secret.into(),
        }],
    }];
    for debug in [
        format!("{input:?}"),
        format!("{:?}", input.baseline),
        format!("{:?}", input.next),
        format!("{:?}", input.originals),
        format!(
            "{:?}",
            TextBlock::Text {
                text: secret.into()
            }
        ),
    ] {
        assert!(!debug.contains(secret));
        assert!(debug.contains("<protected>"));
    }
    // serde's ordinary enum/unknown-field errors can echo supplied data. Every
    // new public input type masks those errors, including at the nested boundary.
    let malformed = json!({"role":secret,"content":[]});
    let error = serde_json::from_value::<PromptContentMessage>(malformed).unwrap_err();
    assert!(!format!("{error:?} {error}").contains(secret));
    let error = serde_json::from_value::<TextBlock>(json!({"kind":secret})).unwrap_err();
    assert!(!format!("{error:?} {error}").contains(secret));
    let error = serde_json::from_value::<AssistantBlock>(json!({"kind":secret})).unwrap_err();
    assert!(!format!("{error:?} {error}").contains(secret));
    let error = serde_json::from_value::<RawBaselineReason>(json!(secret)).unwrap_err();
    assert!(!format!("{error:?} {error}").contains(secret));
    let error =
        serde_json::from_value::<ProjectionCostBaseline>(json!({"kind":secret})).unwrap_err();
    assert!(!format!("{error:?} {error}").contains(secret));
    let mut malformed = serde_json::to_value(&input).unwrap();
    malformed["next"]["source"]["reader_start"] = json!(secret);
    let error =
        serde_json::from_value::<ProjectionCostSelection>(malformed["next"].clone()).unwrap_err();
    assert!(!format!("{error:?} {error}").contains(secret));
    let error = serde_json::from_value::<ProjectionCostInput>(malformed).unwrap_err();
    assert!(!format!("{error:?} {error}").contains(secret));
    let error = refuses(&input);
    assert!(!format!("{error:?} {error}").contains(secret));
    for error in [
        ProjectionCostError::InvalidInput,
        ProjectionCostError::LimitExceeded,
        ProjectionCostError::IncompatibleBaseline,
    ] {
        assert!(!format!("{error:?} {error}").contains(secret));
    }
}
