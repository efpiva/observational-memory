use om_core::{
    source_json::{JsonError, PathPart, MAX_CAPTURE},
    source_prepare::{prepare_source_fields, SourceFields},
};
use PathPart::{Index, Key};
fn path(key: &str) -> Vec<PathPart> {
    vec![Key(key.into())]
}
fn source(id: &str, capture: &str) -> SourceFields {
    SourceFields {
        source_id: id.into(),
        captured_json: capture.into(),
        object_paths: vec![vec![]],
        value_paths: vec![path("v")],
        excluded_paths: vec![],
    }
}
#[test]
fn exact_spelling_safe_encoding_order_null_and_exclusion_audit() {
    let opaque = r#"{ "n":9007199254740993,"n":1e400,"e":1.20E+03,"s":"\u0061\n\"" }"#;
    let mut first = source(
        "z\"\n",
        &format!(r#"{{"v":{opaque},"secret":{{"TOKEN":true}},"null":null}}"#),
    );
    first.value_paths.push(path("null"));
    first.excluded_paths.push(path("secret"));
    let result = prepare_source_fields(&[first, source("a", r#"{"v":[]}"#)], MAX_CAPTURE).unwrap();
    assert_eq!(result.body_bytes, result.body.len());
    assert!(!result.body.contains("TOKEN"));
    let parsed: serde_json::Value = serde_json::from_str(&result.body).unwrap();
    assert_eq!(parsed["format"], "om-source-fields-v1");
    assert_eq!(parsed["sources"][0]["sourceId"], "z\"\n");
    assert_eq!(parsed["sources"][0]["fields"][0]["valueJson"], opaque);
    assert_eq!(parsed["sources"][0]["fields"][1]["valueJson"], "null");
    assert_eq!(parsed["sources"][1]["sourceId"], "a");
    assert_eq!(parsed["sources"][1]["fields"][0]["valueJson"], "[]");
    let audit = serde_json::to_value(result.excluded).unwrap();
    assert_eq!(
        audit,
        serde_json::json!([{"sourceId":"z\"\n","paths":[["secret"]]},{"sourceId":"a","paths":[]}])
    );
}
#[test]
fn partitions_reject_duplicates_and_ancestor_overlaps_but_allow_object_ancestors() {
    for (selected, excluded) in [
        (vec![path("v"), path("v")], vec![]),
        (vec![path("v")], vec![path("v")]),
        (
            vec![path("v")],
            vec![vec![Key("v".into()), Key("x".into())]],
        ),
        (
            vec![vec![Key("v".into()), Key("x".into())]],
            vec![path("v")],
        ),
        (vec![path("v")], vec![path("s"), path("s")]),
        (vec![vec![]], vec![]),
        (vec![path("v")], vec![vec![]]),
        (vec![], vec![]),
    ] {
        let mut s = source("id", r#"{"v":{"x":0},"s":null}"#);
        s.value_paths = selected;
        s.excluded_paths = excluded;
        assert_eq!(
            prepare_source_fields(&[s], MAX_CAPTURE).err(),
            Some(JsonError::InvalidRequest)
        );
    }
    let mut s = source("id", r#"{"v":{"x":0}}"#);
    s.object_paths.push(path("v"));
    s.value_paths = vec![vec![Key("v".into()), Key("x".into())]];
    assert!(prepare_source_fields(&[s], MAX_CAPTURE).is_ok());
}
#[test]
fn ambiguity_missing_exclusions_and_bad_later_sources_refuse_entire_batch() {
    for (capture, expected) in [
        (r#"{"v":0,"\u0076":1}"#, JsonError::AmbiguousObject),
        ("{}", JsonError::InvalidPath),
        ("{", JsonError::InvalidJson),
    ] {
        assert_eq!(
            prepare_source_fields(
                &[source("first", r#"{"v":0}"#), source("last", capture)],
                MAX_CAPTURE
            )
            .err(),
            Some(expected)
        );
    }
    let mut s = source("id", r#"{"v":0}"#);
    s.excluded_paths.push(path("missing"));
    assert_eq!(
        prepare_source_fields(&[s], MAX_CAPTURE).err(),
        Some(JsonError::InvalidPath)
    );
    assert_eq!(
        prepare_source_fields(
            &[source("same", r#"{"v":0}"#), source("same", r#"{"v":1}"#)],
            MAX_CAPTURE
        )
        .err(),
        Some(JsonError::InvalidRequest)
    );
}
#[test]
fn writer_enforces_exact_byte_limit_during_json_escape_expansion() {
    let sources = [source("é", &format!(r#"{{"v":"{}"}}"#, "\\\"".repeat(100)))];
    let full = prepare_source_fields(&sources, MAX_CAPTURE).unwrap();
    assert!(full.body.len() > sources[0].captured_json.len());
    assert_eq!(
        prepare_source_fields(&sources, full.body.len())
            .unwrap()
            .body,
        full.body
    );
    assert_eq!(
        prepare_source_fields(&sources, full.body.len() - 1).err(),
        Some(JsonError::CannotFit)
    );
    assert_eq!(
        prepare_source_fields(&sources, 1).err(),
        Some(JsonError::CannotFit)
    );
    assert_eq!(
        prepare_source_fields(&sources, 0).err(),
        Some(JsonError::InvalidRequest)
    );
    assert_eq!(
        prepare_source_fields(&sources, MAX_CAPTURE + 1).err(),
        Some(JsonError::CannotFit)
    );
}
#[test]
fn batch_capture_extraction_and_shared_scan_limits_are_cumulative() {
    let big = format!(r#"{{"v":0,"secret":"{}"}}"#, "x".repeat(1024 * 1024 - 19));
    assert_eq!(big.len(), 1024 * 1024);
    let mut a = source("a", &big);
    let mut b = source("b", &big);
    a.object_paths = vec![vec![]; 7];
    b.object_paths = vec![vec![]; 7];
    // Per source: one validation + seven objects + one value = nine MiB scans.
    assert!(prepare_source_fields(&[a, b], MAX_CAPTURE).is_ok());
    let mut a = source("a", &big);
    let mut b = source("b", &big);
    a.object_paths = vec![vec![]; 15];
    b.object_paths = vec![vec![]; 15];
    assert_eq!(
        prepare_source_fields(&[a, b], MAX_CAPTURE).err(),
        Some(JsonError::CannotFit)
    );
    assert_eq!(
        prepare_source_fields(
            &[source("a", &big), source("b", &big), source("c", "{}")],
            MAX_CAPTURE
        )
        .err(),
        Some(JsonError::CannotFit)
    );
    // Exclusions participate in aggregate extraction accounting without entering the body.
    let mut s = source("a", &big);
    s.excluded_paths.push(path("secret"));
    assert!(prepare_source_fields(&[s], MAX_CAPTURE).is_ok());
}
#[test]
fn structural_and_batch_limits_and_fixed_content_free_codes() {
    assert_eq!(
        prepare_source_fields(&[], MAX_CAPTURE).err(),
        Some(JsonError::InvalidRequest)
    );
    let sixteen: Vec<_> = (0..16)
        .map(|i| source(&i.to_string(), r#"{"v":0}"#))
        .collect();
    assert!(prepare_source_fields(&sixteen, MAX_CAPTURE).is_ok());
    let seventeen: Vec<_> = (0..17)
        .map(|i| source(&i.to_string(), r#"{"v":0}"#))
        .collect();
    assert_eq!(
        prepare_source_fields(&seventeen, MAX_CAPTURE).err(),
        Some(JsonError::CannotFit)
    );
    for (id, code) in [
        (" ".into(), JsonError::InvalidRequest),
        ("x".repeat(1025), JsonError::CannotFit),
    ] {
        assert_eq!(
            prepare_source_fields(&[source(&id, r#"{"v":0}"#)], MAX_CAPTURE).err(),
            Some(code)
        );
    }
    for p in [vec![Key("x".repeat(1025))], vec![Index(0); 17]] {
        let mut s = source("id", "{}");
        s.value_paths = vec![p];
        assert_eq!(
            prepare_source_fields(&[s], MAX_CAPTURE).err(),
            Some(JsonError::CannotFit)
        );
    }
    let mut s = source("id", r#"{"v":0}"#);
    s.object_paths = vec![vec![]; 511];
    assert!(prepare_source_fields(&[s], MAX_CAPTURE).is_ok());
    let mut s = source("id", r#"{"v":0}"#);
    s.object_paths = vec![vec![]; 512];
    assert_eq!(
        prepare_source_fields(&[s], MAX_CAPTURE).err(),
        Some(JsonError::CannotFit)
    );
    let e = prepare_source_fields(&[source("PROTECTED", "PROTECTED")], MAX_CAPTURE)
        .err()
        .unwrap();
    assert_eq!(e.code(), "INVALID_JSON");
    assert_eq!(format!("{e:?}"), "InvalidJson");
}
