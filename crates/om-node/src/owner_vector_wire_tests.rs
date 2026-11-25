//! Source-only parse/route evidence. Actual storage uses the staged matched-addon
//! witness, not a callback pretending to be the native boundary.
use super::*;
fn fixtures() -> Vec<Value> {
    let scope = json!({"hostNamespace":"host","persistenceDomain":"domain","agentId":"agent","nativeStoreId":"store","sessionKey":"key","sessionId":"session","lineageId":"lineage","pluginScopeEpoch":"epoch","nativeGeneration":"generation"});
    let mut owner = scope.clone();
    owner.as_object_mut().unwrap().remove("nativeGeneration");
    let expected = json!({"owner":owner,"activeWindow":"1"});
    let space = json!({"formatVersion":1,"protocol":"openai-compatible","provider":"synthetic","model":"test","profileVersion":"test","dimensions":2,"endpointDigest":format!("om-embedding-endpoint-v1-sha256:{}", "a".repeat(64)),"textRecipe":"raw-text-json-string-v1"});
    let commands = vec![
        json!({"operation":"read_owner_record_headers","after":null,"upperRevision":null,"limit":1,"maxBytes":2097152}),
        json!({"operation":"read_owner_vector_metadata","space":space,"candidateHeaders":[],"upperRevision":"9007199254740993","maxBytes":2097152}),
        json!({"operation":"put_owner_vectors","space":space,"items":[]}),
        json!({"operation":"rank_owner_vectors","space":space,"candidateHeaders":[],"queryValues":[1.0,0.5],"upperRevision":"0","limit":1,"maxBytes":2097152}),
    ];
    commands
        .into_iter()
        .map(|mut c| {
            c["scope"] = scope.clone();
            c["expected"] = expected.clone();
            json!({"wireVersion":3,"databasePath":"/synthetic/memory.sqlite","command":c})
        })
        .collect()
}
#[test]
fn owner_vector_four_commands_have_closed_independent_identity_and_lossless_cuts() {
    for value in fixtures() {
        let parsed: Request = serde_json::from_value(value.clone()).unwrap();
        assert!(matches!(parsed.command, RoutedCommand::Existing(_)));
        let mut extra = value.clone();
        extra["command"]["extra"] = json!(true);
        assert!(serde_json::from_value::<Request>(extra).is_err());
        let mut missing = value.clone();
        missing["command"]["scope"]
            .as_object_mut()
            .unwrap()
            .remove("nativeGeneration");
        assert!(serde_json::from_value::<Request>(missing).is_err());
        let mut fabricated = value.clone();
        fabricated["command"]["expected"]["owner"]["nativeGeneration"] = Value::Null;
        assert!(serde_json::from_value::<Request>(fabricated).is_err());
        let duplicate = value.to_string().replacen(
            "\"operation\":",
            "\"operation\":\"put_owner_vectors\",\"operation\":",
            1,
        );
        assert!(serde_json::from_str::<Request>(&duplicate).is_err());
    }
    let mut commands = fixtures();
    commands[0]["command"]
        .as_object_mut()
        .unwrap()
        .remove("after");
    commands[1]["command"]["upperRevision"] = Value::Null;
    commands[2]["command"]["expected"]["activeWindow"] = json!(1);
    commands[3]["command"]["upperRevision"] = json!(0);
    for value in commands {
        assert!(serde_json::from_value::<Request>(value).is_err());
    }
    let input = fixtures().remove(1);
    let Command::ReadOwnerVectorMetadata {
        upper_revision,
        expected,
        ..
    } = (match serde_json::from_value::<Request>(input).unwrap().command {
        RoutedCommand::Existing(c) => c,
        _ => panic!(),
    })
    else {
        panic!()
    };
    assert_eq!(upper_revision.0, 9007199254740993);
    assert_eq!(
        owner_index_binding(&expected.core().unwrap())["activeWindow"],
        "1"
    );
}
#[test]
fn owner_vector_array_limits_and_installed_header_codec_are_shared() {
    let mut values = fixtures();
    let header = json!({"owner":values[0]["command"]["expected"]["owner"],"birthWindow":"1","createdAtMs":"9007199254740993","id":"record","kind":"observation","createdRevision":"9007199254740993","appendOrdinal":"0","admittedClassification":{"kind":"not_configured"},"payloadDigest":format!("om-record-payload-v1-sha256:{}", "a".repeat(64)),"lineage":[],"integrityDigest":"b".repeat(64)});
    let h: crate::installed_stage_wire::Header = serde_json::from_value(header.clone()).unwrap();
    assert_eq!(
        crate::installed_stage_wire::header(&h.core().unwrap()),
        header
    );
    values[0]["command"]["after"] = header.clone();
    assert!(serde_json::from_value::<Request>(values[0].clone()).is_ok());
    values[1]["command"]["candidateHeaders"] = json!(vec![header.clone(); 129]);
    values[2]["command"]["items"] = json!(vec![
        json!({"header":header,"inputDigest":format!("om-embedding-input-v1-sha256:{}", "b".repeat(64)),"values":[1.0,0.0]});
        17
    ]);
    values[3]["command"]["queryValues"] = json!(vec![1.0; 4097]);
    for value in values.into_iter().skip(1) {
        assert!(serde_json::from_value::<Request>(value).is_err());
    }
}
#[test]
fn owner_vector_read_routes_do_not_acquire_or_create_a_database() {
    let path = std::env::temp_dir().join(format!(
        "om-owner-vector-{}-{}.sqlite",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    assert!(!path.exists());
    for mut value in fixtures()
        .into_iter()
        .filter(|v| v["command"]["operation"] != "put_owner_vectors")
    {
        value["databasePath"] = json!(path);
        assert!(execute(&value.to_string(), &mut None).is_err());
        assert!(!path.exists());
    }
}
