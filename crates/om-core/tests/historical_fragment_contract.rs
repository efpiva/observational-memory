use om_core::{records::*, source_json::PathPart, source_prepare::SourceFields, store::*};
use sha2::{Digest, Sha256};

const PROFILE: &str = HISTORICAL_FRAGMENT_SELECTION_PROFILE;
fn path(key: &str) -> Vec<PathPart> {
    vec![PathPart::Key(key.into())]
}
fn hash(domain: &[u8], bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(domain);
    h.update(bytes);
    format!("{:x}", h.finalize())
}
// Pure synthetic historical bindings, using the existing exact digest domains.
// No store, filesystem, database, stage commit, or model is involved.
fn fixture(
    raw: &str,
    selected: &[&str],
    excluded: &[&str],
) -> (HistoricalImportDescriptor, HistoricalEntry, SourceFields) {
    let scope = ScopeIdentity {
        host_namespace: "host".into(),
        persistence_domain: "plugin".into(),
        agent_id: "agent".into(),
        native_store_id: "native".into(),
        session_key: "key".into(),
        session_id: "session".into(),
        lineage_id: "lineage".into(),
        native_generation: None,
        plugin_scope_epoch: "epoch".into(),
    };
    let d = HistoricalImportDescriptor {
        scope,
        import_id: "snapshot".into(),
        source_format: "test-opaque-json-v1".into(),
        snapshot_digest: hash(b"", format!("{raw}\n").as_bytes()),
        expected_event_count: 1,
        expected_encoded_bytes: raw.len() as u64 + 1,
    };
    let native = HistoricalNativeMetadata {
        entry_id: "native-A".into(),
        parent_entry_id: Some("native-parent".into()),
        timestamp: EvidenceTime::UnixMillis(-123),
    };
    let content_digest = hash(b"om-historical-event-json-v1\0", raw.as_bytes());
    let entry_id = format!(
        "historical:{}",
        hash(
            b"om-historical-source-id-v1\0",
            serde_json::to_string(&(
                &d.scope,
                &d.import_id,
                &d.snapshot_digest,
                0u64,
                &content_digest
            ))
            .unwrap()
            .as_bytes()
        )
    );
    let source = SourceReference {
        entry_id,
        content_digest,
        parent_entry_id: None,
        sequence: None,
        timestamp: native.timestamp.clone(),
    };
    let e = HistoricalEntry {
        ordinal: 0,
        raw_json: raw.into(),
        native,
        source,
        origin: HistoricalOrigin {
            kind: HistoricalSourceKind::HistoricalSnapshot,
            acceptance: HistoricalAcceptance::AcceptanceUnknown,
        },
    };
    let s = SourceFields {
        source_id: e.source.entry_id.clone(),
        captured_json: raw.into(),
        object_paths: vec![vec![]],
        value_paths: selected.iter().map(|s| path(s)).collect(),
        excluded_paths: excluded.iter().map(|s| path(s)).collect(),
    };
    (d, e, s)
}
fn plan(
    d: &HistoricalImportDescriptor,
    e: &HistoricalEntry,
    s: &SourceFields,
    c: &[Vec<PathPart>],
) -> HistoricalFragmentPlan {
    plan_historical_fragments(d, e, s, PROFILE, c).unwrap()
}
fn rendered(
    d: &HistoricalImportDescriptor,
    e: &HistoricalEntry,
    s: &SourceFields,
    c: &[Vec<PathPart>],
    p: &HistoricalFragmentPlan,
    i: usize,
) -> HistoricalRenderedFragment {
    render_historical_fragment(d, e, s, PROFILE, c, p, i).unwrap()
}

#[test]
fn small_whole_values_keep_opaque_spelling_order_and_content_free_metadata() {
    let opaque = r#"{ "n":9007199254740993,"n":1e400,"e":1.20E+03,"s":"\u0061\n\"" }"#;
    let raw = format!(
        r#"{{"opaque":{opaque},"number":1.20E+03,"empty":"","secret":"EXCLUDED_PAYLOAD"}}"#
    );
    let (d, e, s) = fixture(&raw, &["number", "opaque", "empty"], &["secret"]);
    let p = plan(&d, &e, &s, &[]);
    assert_eq!(p, plan(&d, &e, &s, &[]));
    assert_eq!(p.fragments.len(), 1);
    // Golden values captured from the pre-change actual addon.
    assert_eq!(
        p.manifest_digest,
        "dea83034742c4750528f8cf2eec063cf506de296a45566d7de803aaa680388a9"
    );
    assert_eq!(
        p.fragments[0].fragment_id,
        "historical-fragment:591f0c318fd54d4ee1bf50c7aca5fbec30a8a3de61c0775de4a3d46708c66c2a"
    );
    assert_eq!(
        p.fragments[0].body_digest,
        "777b8f9c196421e49a05877b85ce20778f18b80be6e97dcf23c7370d7327abf8"
    );
    assert_eq!(p.fragments[0].body_bytes, 766);
    assert_eq!(
        p.manifest.coverage_parts,
        vec![
            HistoricalCoveragePart::WholeJson { field_index: 0 },
            HistoricalCoveragePart::WholeJson { field_index: 1 },
            HistoricalCoveragePart::WholeJson { field_index: 2 },
        ]
    );
    assert!(p.manifest.excluded_paths == s.excluded_paths);
    let b = rendered(&d, &e, &s, &[], &p, 0);
    let v: serde_json::Value = serde_json::from_str(&b.body).unwrap();
    assert_eq!(v["format"], "om-historical-source-fragment-v1");
    assert_eq!(v["parentSourceId"], e.source.entry_id);
    assert_eq!(v["parentContentDigest"], e.source.content_digest);
    assert_eq!(v["fields"][0]["path"], serde_json::json!(["number"]));
    assert_eq!(v["fields"][0]["valueJson"], "1.20E+03");
    assert_eq!(v["fields"][1]["valueJson"], opaque);
    assert_eq!(v["fields"][2]["valueJson"], "\"\"");
    assert!(!b.body.contains("EXCLUDED_PAYLOAD"));
    let metadata = serde_json::to_string(&p).unwrap();
    for absent in [
        "EXCLUDED_PAYLOAD",
        "9007199254740993",
        "valueJson",
        "sliceJson",
        "captured_json",
        "raw_json",
    ] {
        assert!(!metadata.contains(absent));
    }
    assert!(!format!("{p:?}").contains("native-A"));
    let encoded = serde_json::to_string(&p.manifest).unwrap();
    assert_eq!(
        p.manifest_digest,
        hash(b"om-historical-fragment-manifest-v1\0", encoded.as_bytes())
    );
    assert_eq!(
        p.fragments[0].fragment_id,
        format!(
            "historical-fragment:{}",
            hash(
                b"om-historical-fragment-id-v1\0",
                serde_json::to_string(&(&p.manifest_digest, 0usize))
                    .unwrap()
                    .as_bytes()
            )
        )
    );
    assert_eq!(
        p.fragments[0].body_digest,
        hash(b"om-historical-fragment-body-v1\0", b.body.as_bytes())
    );
    assert_eq!(
        p.manifest.fields[1].field_digest,
        hash(b"om-historical-fragment-field-v1\0", opaque.as_bytes())
    );
}

#[test]
fn megabyte_raw_string_reassembles_losslessly_with_repeated_context_not_extra_coverage() {
    let unit = "é🦀\\\"\\\\\\n\\u0061\\uD83D\\uDE00";
    let interior = unit.repeat(1024 * 1024 / unit.len());
    let raw = format!(
        r#"{{"role":"tool","timestamp":"yesterday","toolId":"tool-7","text":"{interior}","secret":"EXCLUDED_PAYLOAD"}}"#
    );
    let (d, e, s) = fixture(&raw, &["role", "timestamp", "toolId", "text"], &["secret"]);
    let contexts = vec![path("role"), path("timestamp"), path("toolId")];
    let p = plan(&d, &e, &s, &contexts);
    assert!(p.fragments.len() > 16);
    assert_eq!(p.manifest.context_field_indices, vec![0, 1, 2]);
    assert_eq!(
        p.manifest
            .coverage_parts
            .iter()
            .filter(|p| matches!(p, HistoricalCoveragePart::WholeJson { .. }))
            .count(),
        3
    );
    let mut joined = String::new();
    let mut decoded = String::new();
    let mut coverage_count = 0;
    for (i, correspondence) in p.fragments.iter().enumerate() {
        let b = rendered(&d, &e, &s, &contexts, &p, i);
        assert!(b.body.len() <= MAX_HISTORICAL_FRAGMENT_BODY_BYTES);
        assert_eq!(b.body_bytes, b.body.len());
        assert_eq!(correspondence.body_bytes, b.body_bytes);
        assert_eq!(correspondence.body_digest, b.body_digest);
        assert!(!b.body.contains("EXCLUDED_PAYLOAD"));
        let v: serde_json::Value = serde_json::from_str(&b.body).unwrap();
        assert_eq!(v["fragmentIndex"], i);
        assert_eq!(v["contextFields"].as_array().unwrap().len(), 3);
        assert_eq!(v["contextFields"][0]["kind"], "repeated_context");
        assert_eq!(v["contextFields"][0]["valueJson"], "\"tool\"");
        for f in v["fields"].as_array().unwrap() {
            coverage_count += 1;
            if f["kind"] == "json_string_slice" {
                let start = f["start"].as_u64().unwrap() as usize;
                let end = f["end"].as_u64().unwrap() as usize;
                assert_eq!(start, joined.len());
                assert!(end > start);
                assert_eq!(f["total"], interior.len());
                let slice = f["sliceJson"].as_str().unwrap();
                assert_eq!(&slice[1..slice.len() - 1], &interior[start..end]);
                joined.push_str(&slice[1..slice.len() - 1]);
                decoded.push_str(&serde_json::from_str::<String>(slice).unwrap());
            }
        }
    }
    assert_eq!(coverage_count, p.manifest.coverage_parts.len());
    assert_eq!(joined, interior);
    assert_eq!(
        decoded,
        serde_json::from_str::<String>(&format!("\"{interior}\"")).unwrap()
    );
    let mut last_end = 0;
    for part in &p.manifest.coverage_parts {
        if let HistoricalCoveragePart::JsonStringSlice {
            field_index,
            start,
            end,
            total,
            slice_digest,
        } = part
        {
            assert_eq!(*field_index, 3);
            assert_eq!(*start, last_end);
            assert_eq!(*total, interior.len());
            assert_eq!(
                slice_digest,
                &hash(
                    b"om-historical-fragment-slice-v1\0",
                    interior[*start..*end].as_bytes()
                )
            );
            last_end = *end;
        }
    }
    assert_eq!(last_end, interior.len());
}

#[test]
fn installed_profile_charges_the_canonical_final_envelope_and_binds_its_ceiling() {
    let interior = "é🦀\\\"\\\\\\n\\u0061\\uD83D\\uDE00".repeat(350);
    let raw = format!(r#"{{"role":"tool","text":"{interior}"}}"#);
    let (d, e, s) = fixture(&raw, &["role", "text"], &[]);
    let contexts = vec![path("role")];
    let p = plan_installed_historical_fragments(&d, &e, &s, PROFILE, &contexts, 4096).unwrap();
    assert_eq!(p.manifest.format, "om-historical-fragment-plan-v2");
    assert_eq!(
        p.manifest.fragmentation_profile,
        "installed-source-envelope-v1"
    );
    assert_eq!(p.manifest.body_limit, 4096);
    assert!(p.fragments.len() >= 2);
    let mut joined = String::new();
    for (i, f) in p.fragments.iter().enumerate() {
        let b = rendered(&d, &e, &s, &contexts, &p, i);
        let final_fields = SourceFields {
            source_id: f.fragment_id.clone(),
            captured_json: format!("{{\"fragment\":{}}}", b.body),
            object_paths: vec![vec![]],
            value_paths: vec![path("fragment")],
            excluded_paths: vec![],
        };
        let prepared =
            om_core::source_prepare::prepare_source_fields(&[final_fields], 4096).unwrap();
        assert!(prepared.body_bytes.div_ceil(4) <= 1024);
        let v: serde_json::Value = serde_json::from_str(&b.body).unwrap();
        for field in v["fields"].as_array().unwrap() {
            if field["path"] == serde_json::json!(["text"]) {
                let slice = field["sliceJson"].as_str().unwrap();
                assert_eq!(field["start"], joined.len());
                joined.push_str(&slice[1..slice.len() - 1]);
            }
        }
    }
    assert_eq!(joined, interior);
    let larger = plan_installed_historical_fragments(&d, &e, &s, PROFILE, &contexts, 8192).unwrap();
    assert_ne!(p.manifest_digest, larger.manifest_digest);
    assert_ne!(p.fragments[0].fragment_id, larger.fragments[0].fragment_id);
    for limit in [0, 1, 65537] {
        assert!(
            plan_installed_historical_fragments(&d, &e, &s, PROFILE, &contexts, limit).is_err()
        );
    }
    // Rehashing an altered ceiling is not enough: rendering must rederive ranges.
    let mut altered = p.clone();
    altered.manifest.body_limit = 2048;
    altered.manifest_digest = hash(
        b"om-historical-fragment-manifest-v1\0",
        serde_json::to_string(&altered.manifest).unwrap().as_bytes(),
    );
    for (i, fragment) in altered.fragments.iter_mut().enumerate() {
        fragment.fragment_id = format!(
            "historical-fragment:{}",
            hash(
                b"om-historical-fragment-id-v1\0",
                serde_json::to_string(&(&altered.manifest_digest, i))
                    .unwrap()
                    .as_bytes()
            )
        );
    }
    assert!(render_historical_fragment(&d, &e, &s, PROFILE, &contexts, &altered, 0).is_err());
    altered.manifest.fragmentation_profile = "unknown".into();
    assert!(render_historical_fragment(&d, &e, &s, PROFILE, &contexts, &altered, 0).is_err());
}

#[test]
fn exact_body_limit_and_whole_value_flush_before_splitting() {
    let (d, e, s) = fixture(r#"{"v":""}"#, &["v"], &[]);
    let overhead = rendered(&d, &e, &s, &[], &plan(&d, &e, &s, &[]), 0).body_bytes;
    let count = MAX_HISTORICAL_FRAGMENT_BODY_BYTES - overhead;
    let raw = format!(r#"{{"v":"{}"}}"#, "x".repeat(count));
    let (d, e, s) = fixture(&raw, &["v"], &[]);
    let p = plan(&d, &e, &s, &[]);
    assert_eq!(p.fragments.len(), 1);
    assert_eq!(
        p.fragments[0].body_bytes,
        MAX_HISTORICAL_FRAGMENT_BODY_BYTES
    );
    assert!(matches!(
        p.manifest.coverage_parts[0],
        HistoricalCoveragePart::WholeJson { .. }
    ));
    let raw = format!(r#"{{"v":"{}"}}"#, "x".repeat(count + 1));
    let (d, e, s) = fixture(&raw, &["v"], &[]);
    let p = plan(&d, &e, &s, &[]);
    assert_eq!(p.fragments.len(), 2);
    assert_eq!(
        p.fragments[0].body_bytes,
        MAX_HISTORICAL_FRAGMENT_BODY_BYTES
    );
    assert!(p
        .manifest
        .coverage_parts
        .iter()
        .all(|p| matches!(p, HistoricalCoveragePart::JsonStringSlice { .. })));
    let mut changed = p.clone();
    if let HistoricalCoveragePart::JsonStringSlice { start, .. } =
        &mut changed.manifest.coverage_parts[0]
    {
        *start += 1;
    }
    assert_eq!(
        render_historical_fragment(&d, &e, &s, PROFILE, &[], &changed, 0).err(),
        Some(StoreError::ReadBindingMismatch)
    );
    let raw = format!(r#"{{"a":0,"v":"{}"}}"#, "x".repeat(count));
    let (d, e, s) = fixture(&raw, &["a", "v"], &[]);
    let p = plan(&d, &e, &s, &[]);
    assert_eq!(p.fragments.len(), 2);
    assert_eq!(
        p.manifest.coverage_parts,
        vec![
            HistoricalCoveragePart::WholeJson { field_index: 0 },
            HistoricalCoveragePart::WholeJson { field_index: 1 }
        ]
    );
}

#[test]
fn ordered_inspection_paths_including_repetitions_bind_identity_and_old_plan_refuses() {
    let (d, e, mut s) = fixture(r#"{"v":0,"container":{"x":1}}"#, &["v"], &[]);
    let old = plan(&d, &e, &s, &[]);
    for objects in [
        vec![vec![], path("container")],
        vec![path("container"), vec![]],
        vec![vec![], vec![]],
    ] {
        s.object_paths = objects;
        let new = plan(&d, &e, &s, &[]);
        assert!(new.manifest.object_paths == s.object_paths);
        assert_ne!(new.manifest_digest, old.manifest_digest);
        assert_ne!(new.fragments[0].fragment_id, old.fragments[0].fragment_id);
        assert_eq!(
            render_historical_fragment(&d, &e, &s, PROFILE, &[], &old, 0).err(),
            Some(StoreError::ReadBindingMismatch)
        );
    }
    s.object_paths = vec![vec![], path("container")];
    let a = plan(&d, &e, &s, &[]);
    s.object_paths.reverse();
    assert_ne!(plan(&d, &e, &s, &[]).manifest_digest, a.manifest_digest);
}

#[test]
fn selection_and_context_order_exclusion_changes_and_mutated_claims_refuse() {
    let (d, e, mut s) = fixture(r#"{"a":0,"b":1,"secret":2}"#, &["a", "b"], &["secret"]);
    let contexts = vec![path("a"), path("b")];
    let p = plan(&d, &e, &s, &contexts);
    let reversed = vec![path("b"), path("a")];
    assert_ne!(
        p.manifest_digest,
        plan(&d, &e, &s, &reversed).manifest_digest
    );
    assert!(render_historical_fragment(&d, &e, &s, PROFILE, &reversed, &p, 0).is_err());
    s.value_paths.reverse();
    assert_ne!(
        p.manifest_digest,
        plan(&d, &e, &s, &contexts).manifest_digest
    );
    assert!(render_historical_fragment(&d, &e, &s, PROFILE, &contexts, &p, 0).is_err());
    s.value_paths.reverse();
    s.excluded_paths.clear();
    assert_ne!(
        p.manifest_digest,
        plan(&d, &e, &s, &contexts).manifest_digest
    );
    s.excluded_paths.push(path("secret"));
    for change in 0..7 {
        let mut changed = p.clone();
        match change {
            0 => changed.manifest.fragment_ranges[0].end = 0,
            1 => changed.manifest.coverage_parts.reverse(),
            2 => changed.manifest.fields.reverse(),
            3 => changed.manifest_digest.push('a'),
            4 => changed.fragments[0].body_bytes += 1,
            5 => changed.fragments[0].body_digest.push('a'),
            _ => changed.fragments[0].fragment_id.push('a'),
        }
        assert_eq!(
            render_historical_fragment(&d, &e, &s, PROFILE, &contexts, &changed, 0).err(),
            Some(StoreError::ReadBindingMismatch)
        );
    }
    assert_eq!(
        render_historical_fragment(&d, &e, &s, PROFILE, &contexts, &p, 1).err(),
        Some(StoreError::InvalidCursor)
    );
}

#[test]
fn invalid_binding_profile_scope_ordinal_and_later_field_refuse_entire_plan() {
    let (d, e, s) = fixture(r#"{"v":0}"#, &["v"], &[]);
    assert!(plan_historical_fragments(&d, &e, &s, "unknown", &[]).is_err());
    for kind in 0..10 {
        let mut changed_d = d.clone();
        let mut changed_e = e.clone();
        let mut changed_s = SourceFields {
            source_id: s.source_id.clone(),
            captured_json: s.captured_json.clone(),
            object_paths: s.object_paths.clone(),
            value_paths: s.value_paths.clone(),
            excluded_paths: s.excluded_paths.clone(),
        };
        match kind {
            0 => changed_d.scope.session_id = "other".into(),
            1 => changed_d.scope.session_id.clear(),
            2 => changed_e.ordinal = 1,
            3 => changed_e.source.content_digest = "0".repeat(64),
            4 => changed_e.native.timestamp = EvidenceTime::Unknown,
            5 => changed_e.raw_json = "{}".into(),
            6 => changed_s.captured_json = "{}".into(),
            7 => changed_s.source_id = "other".into(),
            8 => changed_s.value_paths.push(path("missing-later")),
            _ => changed_s.excluded_paths.push(path("missing")),
        }
        assert!(
            plan_historical_fragments(&changed_d, &changed_e, &changed_s, PROFILE, &[]).is_err(),
            "case {kind}"
        );
    }
}

#[test]
fn partitions_contexts_and_input_caps_are_bounded_without_normalizing_selection() {
    let (d, e, mut s) = fixture(r#"{"v":{"x":0},"s":null}"#, &["v"], &["s"]);
    for (selected, excluded) in [
        (vec![path("v"), path("v")], vec![]),
        (vec![path("v")], vec![path("v")]),
        (
            vec![
                path("v"),
                vec![PathPart::Key("v".into()), PathPart::Key("x".into())],
            ],
            vec![],
        ),
        (vec![vec![]], vec![]),
        (vec![], vec![]),
    ] {
        s.value_paths = selected;
        s.excluded_paths = excluded;
        assert!(plan_historical_fragments(&d, &e, &s, PROFILE, &[]).is_err());
    }
    s.value_paths = vec![path("v")];
    s.excluded_paths = vec![path("s")];
    for c in [
        vec![path("s")],
        vec![path("v"), path("v")],
        vec![path("v"); 33],
    ] {
        assert!(plan_historical_fragments(&d, &e, &s, PROFILE, &c).is_err());
    }
    s.object_paths = vec![vec![]; 511];
    assert_eq!(
        plan_historical_fragments(&d, &e, &s, PROFILE, &[]).err(),
        Some(StoreError::Validation(ValidationError::RequestTooLarge))
    );
    s.object_paths = vec![vec![]];
    s.value_paths = vec![vec![PathPart::Index(0); 17]];
    assert!(plan_historical_fragments(&d, &e, &s, PROFILE, &[]).is_err());
    let raw = format!(r#"{{"v":"{}"}}"#, "x".repeat(MAX_HISTORICAL_PAGE_BYTES));
    let (d, e, s) = fixture(&raw, &["v"], &[]);
    assert_eq!(
        plan_historical_fragments(&d, &e, &s, PROFILE, &[]).err(),
        Some(StoreError::Validation(ValidationError::RequestTooLarge))
    );
    let context_overhead = serde_json::to_string(&serde_json::json!({
        "contextFields": [{"path": ["v"], "kind": "repeated_context", "valueJson": "\"\""}]
    }))
    .unwrap()
    .len();
    let capacity = 8192 - context_overhead;
    let raw = format!(r#"{{"v":"{}"}}"#, "x".repeat(capacity));
    let (d, e, s) = fixture(&raw, &["v"], &[]);
    assert!(plan_historical_fragments(&d, &e, &s, PROFILE, &[path("v")]).is_ok());
    let raw = format!(r#"{{"v":"{}"}}"#, "x".repeat(capacity + 1));
    let (d, e, s) = fixture(&raw, &["v"], &[]);
    assert!(plan_historical_fragments(&d, &e, &s, PROFILE, &[path("v")]).is_err());
}

#[test]
fn oversized_opaque_values_malformed_split_strings_and_later_oversized_fields_refuse() {
    let opaque = format!(r#"{{"text":"{}"}}"#, "x".repeat(70_000));
    let raw = format!(r#"{{"first":0,"v":{opaque}}}"#);
    let (d, e, s) = fixture(&raw, &["first", "v"], &[]);
    assert!(plan_historical_fragments(&d, &e, &s, PROFILE, &[]).is_err());
    for suffix in ["\\uD800", "\\uDC00", "\\uD800\\u0061", "\\q"] {
        let raw = format!(r#"{{"v":"{}{suffix}"}}"#, "x".repeat(70_000));
        let (d, e, s) = fixture(&raw, &["v"], &[]);
        assert!(plan_historical_fragments(&d, &e, &s, PROFILE, &[]).is_err());
    }
    let (d, e, s) = fixture("{", &["v"], &[]);
    assert!(plan_historical_fragments(&d, &e, &s, PROFILE, &[]).is_err());
    // A legal selected path can itself expand beyond the serialized body limit.
    // Even the empty-string case must refuse, never return an empty plan.
    let key = "\0".repeat(1024);
    let mut value = serde_json::json!("");
    for _ in 0..16 {
        value = serde_json::Value::Object([(key.clone(), value)].into_iter().collect());
    }
    let raw = serde_json::to_string(&value).unwrap();
    let (d, e, mut s) = fixture(&raw, &["placeholder"], &[]);
    s.value_paths = vec![vec![PathPart::Key(key); 16]];
    assert_eq!(
        plan_historical_fragments(&d, &e, &s, PROFILE, &[]).err(),
        Some(StoreError::Validation(ValidationError::RequestTooLarge))
    );
}
