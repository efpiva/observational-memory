//! Parser evidence only. Actual writes are covered by core persistence tests and
//! the staged matched-addon witness, not a substituted transport callback.
use super::*;
fn fixtures() -> Vec<Value> {
    let scope = json!({"hostNamespace":"host","persistenceDomain":"domain","agentId":"agent","nativeStoreId":"store","sessionKey":"key","sessionId":"session","lineageId":"lineage","pluginScopeEpoch":"epoch","nativeGeneration":"generation"});
    let mut owner = scope.clone();
    owner.as_object_mut().unwrap().remove("nativeGeneration");
    let snapshot = json!({"owner":owner,"window":"1","cut":"0","viewVersion":"0","active":[]});
    let attempt = json!({"owner":owner,"window":"1","kind":"observation","id":"attempt","revision":"9007199254740993","triggerDigest":"b".repeat(64),"snapshotDigest":"c".repeat(64),"viewVersion":"0","cut":"0"});
    let proposal = json!({"attempt":attempt,"snapshot":snapshot,"batchId":"batch","fullyRead":[],"additions":[],"changes":[]});
    let commands = vec![
        json!({"operation":"read_owner_memberships","owner":owner,"window":"1","cut":"0","headers":[]}),
        json!({"operation":"begin_owner_maintenance","snapshot":snapshot,"kind":"observation","attemptId":"attempt","identity":{"pressure":"100","target":"1","renderer":"renderer","estimator":"estimator","policy":"policy","operatorRetry":null}}),
        json!({"operation":"read_owner_maintenance_attempt","owner":owner,"window":"1","kind":"observation","attemptId":"attempt"}),
        json!({"operation":"fail_owner_maintenance","attempt":attempt}),
        json!({"operation":"publish_owner_maintenance","proposal":proposal,"expectedComparedDigest":"c".repeat(64)}),
        json!({"operation":"read_owner_maintenance_batch","owner":owner,"window":"1","batchId":"batch","expectedDigest":"c".repeat(64)}),
    ];
    commands
        .into_iter()
        .map(|mut c| {
            c["scope"] = scope.clone();
            json!({"wireVersion":3,"databasePath":"/synthetic/memory.sqlite","command":c})
        })
        .collect()
}
#[test]
fn owner_store_six_operations_share_closed_runtime_route_and_owner_codecs() {
    for value in fixtures() {
        let parsed: Request = serde_json::from_value(value.clone()).unwrap();
        assert!(matches!(parsed.command, RoutedCommand::OwnerMaintenance(_)));
        let mut extra = value.clone();
        extra["command"]["extra"] = json!(true);
        assert!(serde_json::from_value::<Request>(extra).is_err());
        let mut source = value.clone();
        source["command"]["scope"]
            .as_object_mut()
            .unwrap()
            .remove("nativeGeneration");
        assert!(serde_json::from_value::<Request>(source).is_err());
        let encoded = value.to_string();
        let duplicate = encoded.replacen(
            "\"operation\":",
            "\"operation\":\"read_owner_memberships\",\"operation\":",
            1,
        );
        assert!(serde_json::from_str::<Request>(&duplicate).is_err());
    }
    let mut values = fixtures();
    values[0]["command"]["cut"] = json!(0);
    values[1]["command"]["identity"]
        .as_object_mut()
        .unwrap()
        .remove("operatorRetry");
    values[2]["command"]["owner"]["nativeGeneration"] = Value::Null;
    values[3]["command"]["attempt"]["revision"] = json!(9007199254740993u64);
    values[4]["command"]
        .as_object_mut()
        .unwrap()
        .remove("expectedComparedDigest");
    values[5]["command"]["window"] = json!("01");
    for v in values {
        assert!(serde_json::from_value::<Request>(v).is_err());
    }
}
#[test]
fn owner_store_reply_attempt_preserves_decimal_identity_without_source_generation() {
    let values = fixtures();
    let a: crate::owner_memory_wire::Attempt =
        serde_json::from_value(values[3]["command"]["attempt"].clone()).unwrap();
    let output = crate::owner_memory_wire::attempt(&a.core().unwrap());
    assert_eq!(output, values[3]["command"]["attempt"]);
}
