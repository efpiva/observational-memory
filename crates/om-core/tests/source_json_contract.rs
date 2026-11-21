use om_core::source_json::{inspect_json, JsonError, PathPart::*};

#[test]
fn exact_opaque_values_and_null_in_request_order() {
    let raw =
        r#" {"opaque": { "n":9007199254740993,"n":1e400,"e":1.20E+03,"s":"\u0061" },"a":[null]} "#;
    let values = inspect_json(
        raw,
        &[vec![]],
        &[vec![Key("opaque".into())], vec![Key("a".into()), Index(0)]],
    )
    .unwrap();
    assert_eq!(
        values.values,
        [
            r#"{ "n":9007199254740993,"n":1e400,"e":1.20E+03,"s":"\u0061" }"#,
            "null"
        ]
    );
}
#[test]
fn ambiguous_decoded_controls_and_paths_refuse_all() {
    assert_eq!(
        inspect_json(r#"{"a":1,"\u0061":2}"#, &[vec![]], &[]).err(),
        Some(JsonError::AmbiguousObject)
    );
    for path in [
        vec![Key("missing".into())],
        vec![Index(0)],
        vec![Key("a".into()), Index(0)],
    ] {
        assert_eq!(
            inspect_json(r#"{"a":null}"#, &[], &[vec![], path]).err(),
            Some(JsonError::InvalidPath)
        );
    }
    assert_eq!(
        inspect_json("null", &[vec![]], &[]).err(),
        Some(JsonError::InvalidPath)
    );
    assert_eq!(
        inspect_json("{} trailing", &[], &[]).err(),
        Some(JsonError::InvalidJson)
    );
}
#[test]
fn exact_development_boundaries_remain_supported() {
    let root = format!("\"{}\"", "x".repeat(2 * 1024 * 1024 - 2));
    let result = inspect_json(&root, &[], &[vec![]]).unwrap();
    assert_eq!(result.values[0], root);
    assert_eq!(
        inspect_json(&root, &[], &[vec![], vec![]]).err(),
        Some(JsonError::CannotFit)
    );
    let array = format!("[{}]", vec!["null"; 4096].join(","));
    assert_eq!(
        inspect_json(&array, &[], &[vec![Index(4095)]])
            .unwrap()
            .values,
        ["null"]
    );
    assert_eq!(
        inspect_json(&array, &[], &[vec![Index(4096)]]).err(),
        Some(JsonError::InvalidPath)
    );
    let nested = format!("{}null{}", "[".repeat(16), "]".repeat(16));
    assert_eq!(
        inspect_json(&nested, &[], &[vec![Index(0); 16]])
            .unwrap()
            .values,
        ["null"]
    );
    let key = "é".repeat(512);
    let keyed = format!("{{\"{key}\":null}}");
    assert_eq!(
        inspect_json(&keyed, &[], &[vec![Key(key)]]).unwrap().values,
        ["null"]
    );
    let object = format!("{{\"a\":\"{}\"}}", "x".repeat(1024 * 1024 - 8));
    assert_eq!(object.len(), 1024 * 1024);
    assert!(inspect_json(&object, &vec![vec![]; 31], &[]).is_ok());
    assert_eq!(
        inspect_json(&object, &vec![vec![]; 32], &[]).err(),
        Some(JsonError::CannotFit)
    );
}
#[test]
fn request_capture_container_work_and_output_bounds() {
    assert_eq!(
        inspect_json(&" ".repeat(2 * 1024 * 1024 + 1), &[], &[]).err(),
        Some(JsonError::CannotFit)
    );
    assert_eq!(
        inspect_json("{}", &vec![vec![]; 513], &[]).err(),
        Some(JsonError::CannotFit)
    );
    for path in [vec![Key("a".into()); 17], vec![Key("x".repeat(1025))]] {
        assert_eq!(
            inspect_json("{}", &[], &[path]).err(),
            Some(JsonError::CannotFit)
        );
    }
    assert_eq!(
        inspect_json("{}", &[], &[vec![Key("".into())]]).err(),
        Some(JsonError::InvalidRequest)
    );
    let array = format!("[{}]", vec!["0"; 4097].join(","));
    assert_eq!(
        inspect_json(&array, &[], &[vec![Index(0)]]).err(),
        Some(JsonError::CannotFit)
    );
    let object = format!(
        "{{{}}}",
        (0..4097)
            .map(|i| format!("\"k{i}\":0"))
            .collect::<Vec<_>>()
            .join(",")
    );
    assert_eq!(
        inspect_json(&object, &[vec![]], &[]).err(),
        Some(JsonError::CannotFit)
    );
    let big = format!("{{\"a\":\"{}\"}}", "x".repeat(1024 * 1024));
    assert_eq!(
        inspect_json(&big, &[], &vec![vec![Key("a".into())]; 3]).err(),
        Some(JsonError::CannotFit)
    );
    assert_eq!(
        inspect_json(&big, &vec![vec![]; 32], &[]).err(),
        Some(JsonError::CannotFit)
    );
    assert_eq!(format!("{:?}", JsonError::InvalidJson), "InvalidJson");
}
