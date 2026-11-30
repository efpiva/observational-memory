use super::*;
#[test]
fn fragment_carrier_limits_are_separate_and_never_truncate() {
    assert_eq!(REQUEST_BYTES, 16 * 1024 * 1024);
    assert_eq!(REPLY_BYTES, 8 * 1024 * 1024);
    assert_eq!(execute(&" ".repeat(REQUEST_BYTES + 1)), Err("CANNOT_FIT"));
    assert_eq!(execute(&" ".repeat(REQUEST_BYTES)), Err("INVALID_REQUEST"));
    // A JSON string adds exactly two quote bytes.
    let fits = reply(json!("x".repeat(REPLY_BYTES - 2))).unwrap();
    assert_eq!(fits.len(), REPLY_BYTES);
    assert_eq!(reply(json!("x".repeat(REPLY_BYTES - 1))), Err("CANNOT_FIT"));
}
#[test]
fn fragment_wire_decimal_and_path_indices_stay_lossless_and_bounded() {
    assert_eq!(revision(Decimal(i64::MAX as u64)), Ok(i64::MAX as u64));
    assert_eq!(
        revision(Decimal(i64::MAX as u64 + 1)),
        Err("INVALID_REQUEST")
    );
    assert_eq!(count(Decimal(u64::MAX), 4096), Err("INVALID_REQUEST"));
    assert!(serde_json::from_str::<Path>("[4294967295]").is_ok());
    assert!(serde_json::from_str::<Path>("[4294967296]").is_err());
    assert!(serde_json::from_str::<Path>("[\"key\",0]").is_ok());
    assert!(serde_json::from_value::<Path>(json!(vec!["x"; 17])).is_err());
    assert!(serde_json::from_value::<Bounded<RangeIn, 1024>>(json!(vec![
        json!({"start":"0","end":"1"});
        1025
    ]))
    .is_err());
}
#[test]
fn fragment_metadata_adds_only_its_version_to_accepted_api_and_schema() {
    let b = crate::get_binding_info();
    assert_eq!(b.api_version, 36);
    assert_eq!(b.store_schema_version, 23);
    assert_eq!(b.historical_fragment_wire_version, 1);
    assert_eq!(b.runtime_store_wire_version, 3);
    assert_eq!(b.admission_wire_version, 1);
    assert_eq!(b.recording_wire_version, 1);
    assert_eq!(b.json_wire_version, 1);
    assert_eq!(b.source_wire_version, 1);
    assert_eq!(b.stage_wire_version, 3);
    assert_eq!(b.work_wire_version, 1);
    assert_eq!(b.memory_view_wire_version, 1);
}
