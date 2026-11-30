use super::*;
fn request() -> Value {
    let o: OwnerIn = serde_json::from_value(json!({"hostNamespace":"host","persistenceDomain":"domain","agentId":"agent","nativeStoreId":"store","sessionKey":"key","sessionId":"session","lineageId":"lineage","pluginScopeEpoch":"epoch"})).unwrap();
    let s = OwnerActiveMemorySnapshot {
        owner: o.core(),
        window: MemoryWindowId::try_from(i64::MAX as u64).unwrap(),
        cut: 0,
        view_version: 0,
        active: vec![],
    };
    let identity = render_owner_current_memory(&CapturedOwnerMemoryInput {
        snapshot: s.clone(),
        bodies: vec![],
    })
    .unwrap()
    .identity;
    json!({"wireVersion":1,"operation":"compare_owner_maintenance","snapshot":snapshot(&s),"bodies":[],"proposal":{
        "attempt":{"owner":owner(&s.owner),"window":s.window.get().to_string(),"kind":"observation","id":"attempt","revision":"9007199254740993","triggerDigest":"b".repeat(64),"snapshotDigest":identity.snapshot_digest,"viewVersion":"0","cut":"0"},
        "snapshot":snapshot(&s),"batchId":"batch","fullyRead":[],"additions":[],"changes":[]},"supportBodies":[],"targetTokens":"9007199254740993"})
}
#[test]
fn owner_comparison_wire_roundtrip_is_lossless_and_noop_is_exact() {
    let v = request();
    let result: Value =
        serde_json::from_str(&crate::memory_view::prepare(&v.to_string()).unwrap()).unwrap();
    assert_eq!(result["status"], "owner_compared");
    let r = &result["result"];
    assert_eq!(r["identity"]["window"], i64::MAX.to_string());
    assert_eq!(r["identity"]["cut"], "0");
    assert_eq!(r["targetTokens"], "9007199254740993");
    assert_eq!(r["before"], r["hypotheticalAfter"]);
    assert_eq!(r["noWorse"], true);
    assert_eq!(r["beforeExcess"], 0);
    assert!(r["identity"].get("scope").is_none());
    let mut changed = v;
    changed["proposal"]["batchId"] = json!("other");
    let other: Value =
        serde_json::from_str(&crate::memory_view::prepare(&changed.to_string()).unwrap()).unwrap();
    assert_ne!(r["proposalDigest"], other["result"]["proposalDigest"]);
}
#[test]
fn owner_comparison_wire_rejects_malformed_closed_inputs_without_details() {
    for variant in 0..10 {
        let mut v = request();
        match variant {
            0 => v["proposal"]["attempt"]["scope"] = json!({}),
            1 => v["proposal"]["attempt"]["window"] = json!("1"),
            2 => v["proposal"]["snapshot"]["owner"]["nativeGeneration"] = Value::Null,
            3 => v["targetTokens"] = json!(9007199254740993u64),
            4 => v["targetTokens"] = json!("0"),
            5 => v["targetTokens"] = json!("01"),
            6 => {
                v["proposal"]["changes"] = json!([{"recordId":"missing","action":{"action":"restore","rationale":"protected","extra":true}}])
            }
            7 => v["proposal"]["fullyRead"] = json!([{"record":{},"state":"active"}]),
            8 => v["proposal"]["attempt"]["snapshotDigest"] = json!("0".repeat(64)),
            _ => v["supportBodies"] = json!(vec![json!({}); 129]),
        }
        assert_eq!(
            crate::memory_view::prepare(&v.to_string()),
            Err("INVALID_REQUEST"),
            "variant {variant}"
        );
    }
    let wire = request().to_string();
    let duplicate = wire.replacen(
        "\"targetTokens\":",
        "\"targetTokens\":\"1\",\"targetTokens\":",
        1,
    );
    assert_eq!(
        crate::memory_view::prepare(&duplicate),
        Err("INVALID_REQUEST")
    );
    let incompatible = wire.replacen("\"wireVersion\":1", "\"wireVersion\":2", 1);
    assert_eq!(
        crate::memory_view::prepare(&incompatible),
        Err("INCOMPATIBLE_WIRE")
    );
}
#[test]
fn owner_membership_event_and_action_codecs_are_shared_and_closed() {
    use crate::membership_store_wire::{ChangeIn, EventIn};
    for raw in [
        r#"{"recordId":"x","action":{"action":"restore","rationale":"x","reason":"low_value"}}"#,
        r#"{"recordId":"x","action":{"action":"restore","rationale":"x","rationale":"y"}}"#,
    ] {
        assert!(serde_json::from_str::<ChangeIn>(raw).is_err());
    }
    assert!(serde_json::from_str::<EventIn>(r#"{"batchId":"b","revision":1,"ordinal":"0","action":{"action":"restore","rationale":"x"}}"#).is_err());
}
