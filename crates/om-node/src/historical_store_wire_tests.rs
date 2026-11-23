//! Focused adapter evidence through the actual runtime command parser and reply encoder.
use super::*;
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicU64, Ordering};

struct Fixture {
    directory: std::path::PathBuf,
    path: std::path::PathBuf,
    scope: Value,
}
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let directory = std::env::temp_dir().join(format!(
            "om-history-wire-{}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&directory).unwrap();
        let path = directory.join("memory.sqlite");
        let locator = NativeSessionLocator {
            host_namespace: "host".into(),
            agent_id: "agent".into(),
            native_store_id: "native".into(),
            session_key: "key".into(),
            session_id: "session".into(),
        };
        let store = MemoryStore::acquire(&path, &locator, None).unwrap();
        let scope = scope_value(store.scope());
        Self {
            directory,
            path,
            scope,
        }
    }
    fn envelope(&self, mut command: Value) -> Value {
        command["scope"] = self.scope.clone();
        json!({"wireVersion":2,"databasePath":self.path.to_str().unwrap(),"command":command})
    }
    fn run(&self, command: Value) -> std::result::Result<Value, &'static str> {
        let request = self.envelope(command);
        let reply = execute(&request.to_string(), &mut None)?;
        let reply: Value = serde_json::from_str(&reply).unwrap();
        assert_eq!(reply["wireVersion"], 2);
        assert_eq!(reply["status"], "ok");
        assert_eq!(reply["scope"], self.scope);
        assert_eq!(reply["operation"], request["command"]["operation"]);
        Ok(reply["result"].clone())
    }
    fn descriptor(&self, raw: &str) -> Value {
        let mut hash = Sha256::new();
        hash.update(raw);
        hash.update(b"\n");
        json!({"scope":self.scope,"importId":"snapshot","sourceFormat":"opaque-test-v1","snapshotDigest":format!("{:x}", hash.finalize()),"expectedEventCount":"1","expectedEncodedBytes":(raw.len()+1).to_string()})
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}
fn metadata() -> Value {
    json!({"sourceTime":{"kind":"unknown"},"eventTime":{"kind":"unknown"},"importance":"medium","proposedClassification":{"kind":"not_configured"},"admittedClassification":{"kind":"not_configured"},"policyRevision":null,"explanation":null})
}
#[test]
fn historical_wire_routes_all_operations_and_roundtrips_protected_payloads() {
    let f = Fixture::new();
    // Duplicate keys here belong to the original event, not the native envelope.
    let raw = " {\"opaque\":1,\"opaque\":2,\"text\":\"café\"} \n";
    let d = f.descriptor(raw);
    let descriptor_command = |op: &str| json!({"operation":op,"descriptor":d});
    assert_eq!(
        f.run(json!({"operation":"read_historical_import_status","importId":"snapshot"}))
            .unwrap(),
        Value::Null
    );
    assert_eq!(
        f.run(descriptor_command("begin_historical_import"))
            .unwrap(),
        json!({"outcome":"stored"})
    );
    assert_eq!(
        f.run(descriptor_command("begin_historical_import"))
            .unwrap(),
        json!({"outcome":"duplicate"})
    );
    let append = json!({"operation":"append_historical_entries","descriptor":d,"startOrdinal":"0","entries":[{"rawJson":raw,"native":{"entryId":"native-entry","parentEntryId":null,"timestamp":{"kind":"unix_millis","value":"-9007199254740993"}}}]});
    assert_eq!(f.run(append.clone()).unwrap(), json!({"outcome":"stored"}));
    assert_eq!(f.run(append).unwrap(), json!({"outcome":"duplicate"}));
    assert_eq!(
        f.run(descriptor_command("seal_historical_import")).unwrap(),
        json!({"outcome":"stored"})
    );
    let status = f
        .run(json!({"operation":"read_historical_import_status","importId":"snapshot"}))
        .unwrap();
    assert_eq!(status["descriptor"], d);
    assert_eq!(status["storedEventCount"], "1");
    assert_eq!(status["storedEncodedBytes"], d["expectedEncodedBytes"]);
    assert_eq!(
        status["origin"],
        json!({"kind":"historical_snapshot","acceptance":"acceptance_unknown"})
    );
    let page = f.run(json!({"operation":"read_sealed_historical_entries","descriptor":d,"startOrdinal":"0","limit":16,"maxBytes":2097152})).unwrap();
    assert_eq!(page["entries"][0]["rawJson"], raw);
    assert_eq!(page["entries"][0]["ordinal"], "0");
    assert_eq!(page["entries"][0]["native"]["parentEntryId"], Value::Null);
    assert_eq!(page["entries"][0]["source"]["sequence"], Value::Null);
    assert_eq!(
        page["entries"][0]["source"]["timestamp"]["value"],
        "-9007199254740993"
    );
    assert_eq!(page["nextOrdinal"], "1");
    let prepare = |stage: &str| json!({"operation":format!("prepare_historical_{stage}"),"descriptor":d,"limit":16,"maxBytes":2097152});
    assert_eq!(f.run(prepare("reflector")).unwrap(), Value::Null);
    let input = f.run(prepare("observer")).unwrap();
    assert_eq!(input["entries"], page["entries"]);
    let observation = json!({"id":"observation","text":"bounded observation","metadata":metadata(),"derivation":{"kind":"observation","sources":[input["entries"][0]["source"]]}});
    let commit = json!({"operation":"commit_historical_observer","batchId":"observer-batch","input":input,"dispositions":[{"ordinal":"0","disposition":{"kind":"examined"}}],"records":[observation]});
    let mut accepted_origin = commit.clone();
    accepted_origin["input"]["entries"][0]["origin"]["acceptance"] = json!("accepted");
    assert_eq!(f.run(accepted_origin), Err("INVALID_REQUEST"));
    let committed = f.run(commit.clone()).unwrap();
    assert_eq!(
        committed,
        json!({"stageRevision":"1","cursor":{"stage":"observer","nextOrdinal":"1","fragment":null},"recordIds":["observation"]})
    );
    assert_eq!(f.run(commit.clone()).unwrap(), committed);
    let mut conflict = commit;
    conflict["records"][0]["text"] = json!("changed");
    assert_eq!(f.run(conflict), Err("BATCH_CONFLICT"));
    assert_eq!(f.run(prepare("observer")).unwrap(), Value::Null);
    let progress = f
        .run(
            json!({"operation":"read_historical_stage_progress","descriptor":d,"stage":"observer"}),
        )
        .unwrap();
    assert_eq!(progress["revision"], "1");
    assert_eq!(progress["lastResult"], committed);
    let headers_request = json!({"operation":"read_historical_record_headers","descriptor":d,"kind":"observation","cut":null,"after":null,"limit":64});
    let headers = f.run(headers_request.clone()).unwrap();
    assert_eq!(headers["kind"], "observation");
    assert_eq!(
        headers["headers"][0]["coordinate"],
        json!({"stageRevision":"1","appendOrdinal":"0"})
    );
    assert!(headers["headers"][0]["encodedBytes"].is_string());
    assert_eq!(headers["cut"]["reflectedAfter"], Value::Null);
    let body_request = json!({"operation":"read_historical_record_body","descriptor":d,"cut":headers["cut"],"header":headers["headers"][0]});
    let body = f.run(body_request.clone()).unwrap();
    assert_eq!(body["record"], observation);
    let reflector = f.run(prepare("reflector")).unwrap();
    assert_eq!(reflector["after"], Value::Null);
    assert_eq!(reflector["observations"][0], body);
    let reflection = json!({"id":"reflection","text":"bounded reflection","metadata":metadata(),"derivation":{"kind":"reflection","observationIds":["observation"]}});
    let reflected = f.run(json!({"operation":"commit_historical_reflector","batchId":"reflector-batch","input":reflector,"records":[reflection]})).unwrap();
    assert_eq!(
        reflected["cursor"],
        json!({"stage":"reflector","after":{"stageRevision":"1","appendOrdinal":"0"}})
    );
    // Fixed-cut metadata/body reads survive later examination without source hydration.
    assert_eq!(f.run(body_request).unwrap(), body);
    let headers = f.run(headers_request).unwrap();
    assert_eq!(headers["headers"][0]["reflected"], true);
    let mut next = json!({"operation":"read_historical_record_headers","descriptor":d,"kind":"observation","cut":headers["cut"],"after":headers["next"],"limit":64});
    assert_eq!(f.run(next.clone()).unwrap()["next"], Value::Null);
    next["cut"] = Value::Null;
    assert_eq!(f.run(next), Err("INVALID_CURSOR"));
    assert_eq!(f.run(json!({"operation":"read_historical_dispositions","descriptor":d,"startOrdinal":"0","limit":16})).unwrap(), json!([{"ordinal":"0","disposition":{"kind":"examined"}}]));
    let scope: ScopeWire = serde_json::from_value(f.scope.clone()).unwrap();
    let s = MemoryStore::open_managed_read_only(&f.path, scope.into()).unwrap();
    let checkpoint = s.read_checkpoint().unwrap();
    assert_eq!(
        s.read_stage_progress(checkpoint.start, Stage::Observer)
            .unwrap()
            .revision,
        0
    );
    assert_eq!(
        s.read_stage_progress(checkpoint.start, Stage::Reflector)
            .unwrap()
            .revision,
        0
    );
}
#[test]
fn historical_wire_refuses_malformed_envelopes_scopes_nulls_and_decimal_loss() {
    let f = Fixture::new();
    let d = f.descriptor("{}");
    let command = json!({"operation":"read_historical_record_headers","descriptor":d,"kind":"observation","cut":null,"after":null,"limit":16});
    let valid = f.envelope(command.clone()).to_string();
    for malformed in [
        valid.replacen("\"wireVersion\":2", "\"wireVersion\":2,\"wireVersion\":2", 1),
        valid.replacen("\"operation\":\"read_historical_record_headers\"", "\"operation\":\"read_historical_record_headers\",\"operation\":\"read_historical_record_headers\"", 1),
        valid.replacen("\"expectedEventCount\":\"1\"", "\"expectedEventCount\":\"1\",\"expectedEventCount\":\"1\"", 1),
        valid.replacen("\"command\":", "\"unknown\":null,\"command\":", 1),
        valid.replacen("\"limit\":16", "\"limit\":16,\"unknown\":null", 1),
        valid.replacen("\"cut\":null,", "", 1),
        valid.replacen("\"after\":null,", "", 1),
        valid.replacen("\"expectedEventCount\":\"1\"", "\"expectedEventCount\":1", 1),
        valid.replacen("\"expectedEventCount\":\"1\"", "\"expectedEventCount\":\"01\"", 1),
        valid.replacen("\"kind\":\"observation\"", "\"kind\":\"Observation\"", 1),
    ] { assert_eq!(execute(&malformed, &mut None), Err("INVALID_REQUEST")); }
    let missing = f.directory.join("not-created.sqlite");
    for key in f.scope.as_object().unwrap().keys() {
        let mut envelope =
            f.envelope(json!({"operation":"begin_historical_import","descriptor":d}));
        envelope["databasePath"] = json!(missing.to_str().unwrap());
        envelope["command"]["descriptor"]["scope"][key] = json!("mismatch");
        assert_eq!(
            execute(&envelope.to_string(), &mut None),
            Err("INVALID_REQUEST")
        );
        assert!(!missing.exists());
    }
    for op in ["commit_historical_observer", "commit_historical_reflector"] {
        let mut nested = d.clone();
        nested["scope"]["sessionId"] = json!("other");
        let input = if op.ends_with("observer") {
            json!({"descriptor":nested,"expectedStageRevision":"0","startOrdinal":"0","endOrdinal":"0","entries":[],"limit":16,"maxBytes":2097152})
        } else {
            json!({"descriptor":nested,"expectedStageRevision":"0","after":null,"upperObserverRevision":"0","observations":[],"limit":64,"maxBytes":2097152})
        };
        let mut c = json!({"operation":op,"batchId":"batch","input":input,"records":[]});
        if op.ends_with("observer") {
            c["dispositions"] = json!([]);
        }
        let mut envelope = f.envelope(c);
        envelope["databasePath"] = json!(missing.to_str().unwrap());
        assert_eq!(
            execute(&envelope.to_string(), &mut None),
            Err("INVALID_REQUEST")
        );
        assert!(!missing.exists());
    }
    let mut wrong_scope = f.envelope(json!({"operation":"begin_historical_import","descriptor":d}));
    wrong_scope["command"]["scope"]["nativeGeneration"] = json!("absent");
    wrong_scope["command"]["descriptor"]["scope"] = wrong_scope["command"]["scope"].clone();
    assert_eq!(
        execute(&wrong_scope.to_string(), &mut None),
        Err("SCOPE_NOT_FOUND")
    );
}
#[test]
fn historical_wire_bounds_arrays_raw_strings_and_fixed_origin() {
    let f = Fixture::new();
    let d = f.descriptor("{}");
    let native = json!({"entryId":"native","parentEntryId":null,"timestamp":{"kind":"unknown"}});
    let entry = json!({"rawJson":"{}","native":native});
    assert_eq!(f.run(json!({"operation":"append_historical_entries","descriptor":d,"startOrdinal":"0","entries":vec![entry.clone();17]})), Err("INVALID_REQUEST"));
    let mut too_large = entry.clone();
    too_large["rawJson"] = json!(" ".repeat(2097153));
    assert_eq!(f.run(json!({"operation":"append_historical_entries","descriptor":d,"startOrdinal":"0","entries":[too_large]})), Err("INVALID_REQUEST"));
    let mut missing_null = entry;
    missing_null["native"]
        .as_object_mut()
        .unwrap()
        .remove("parentEntryId");
    assert_eq!(f.run(json!({"operation":"append_historical_entries","descriptor":d,"startOrdinal":"0","entries":[missing_null]})), Err("INVALID_REQUEST"));
    let origin: std::result::Result<HistoricalOrigin, _> =
        serde_json::from_value(json!({"kind":"historical_snapshot","acceptance":"accepted"}));
    assert!(origin.is_err());
    // Full u64 transport is lossless even when the core rejects an excessive descriptor.
    let mut big = d;
    big["expectedEventCount"] = json!(u64::MAX.to_string());
    assert_eq!(
        f.run(json!({"operation":"begin_historical_import","descriptor":big})),
        Err("TOO_LARGE")
    );
}

#[test]
fn historical_wire_clean_empty_progress_and_retirement_remain_isolated() {
    let f = Fixture::new();
    let d = f.descriptor("{}");
    f.run(json!({"operation":"begin_historical_import","descriptor":d}))
        .unwrap();
    let p = f.run(json!({"operation":"read_historical_stage_progress","descriptor":d,"stage":"reflector"})).unwrap();
    assert_eq!(
        p,
        json!({"stage":"reflector","revision":"0","cursor":{"stage":"reflector","after":null},"lastBatchId":null,"lastBatchDigest":null,"lastResult":null})
    );
    f.run(json!({"operation":"append_historical_entries","descriptor":d,"startOrdinal":"0","entries":[{"rawJson":"{}","native":{"entryId":"empty","parentEntryId":null,"timestamp":{"kind":"unknown"}}}]})).unwrap();
    f.run(json!({"operation":"seal_historical_import","descriptor":d}))
        .unwrap();
    let input = f.run(json!({"operation":"prepare_historical_observer","descriptor":d,"limit":16,"maxBytes":2097152})).unwrap();
    let result = f.run(json!({"operation":"commit_historical_observer","batchId":"empty","input":input,"dispositions":[{"ordinal":"0","disposition":{"kind":"excluded","reason":"runtime_bookkeeping"}}],"records":[]})).unwrap();
    assert_eq!(
        result,
        json!({"stageRevision":"1","cursor":{"stage":"observer","nextOrdinal":"1","fragment":null},"recordIds":[]})
    );
    assert_eq!(f.run(json!({"operation":"prepare_historical_observer","descriptor":d,"limit":16,"maxBytes":2097152})).unwrap(), Value::Null);
    assert_eq!(f.run(json!({"operation":"prepare_historical_reflector","descriptor":d,"limit":64,"maxBytes":2097152})).unwrap(), Value::Null);
    f.run(json!({"operation":"retire"})).unwrap();
    for operation in ["begin_historical_import", "read_historical_stage_progress"] {
        let mut command = json!({"operation":operation,"descriptor":d});
        if operation == "read_historical_stage_progress" {
            command["stage"] = json!("observer");
        }
        assert_eq!(f.run(command), Err("RETIRED_SCOPE"));
    }
}
