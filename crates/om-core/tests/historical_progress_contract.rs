use om_core::{admission::*, records::*, store::*};
use rusqlite::Connection;
use sha2::{Digest, Sha256};
use tempfile::TempDir;

fn locator() -> NativeSessionLocator {
    NativeSessionLocator {
        host_namespace: "host".into(),
        agent_id: "agent".into(),
        native_store_id: "native".into(),
        session_key: "key".into(),
        session_id: "session".into(),
    }
}
fn fixture() -> (TempDir, MemoryStore) {
    let d = tempfile::tempdir().unwrap();
    let s = MemoryStore::acquire(&d.path().join("memory.sqlite"), &locator(), None).unwrap();
    (d, s)
}
fn db(d: &TempDir) -> Connection {
    Connection::open(d.path().join("memory.sqlite")).unwrap()
}
fn entry(id: &str, raw: &str) -> HistoricalInputEntry {
    HistoricalInputEntry {
        raw_json: raw.into(),
        native: HistoricalNativeMetadata {
            entry_id: id.into(),
            parent_entry_id: Some("adapter-parent".into()),
            timestamp: EvidenceTime::UnixMillis(-123),
        },
    }
}
fn entries() -> Vec<HistoricalInputEntry> {
    vec![
        entry("native-A", " {\"role\":\"user\",\"text\":\"café\"}\n"),
        entry("native-B", "{\"opaque\": [1, true]}"),
        entry("native-C", "{}"),
    ]
}
fn descriptor(
    s: &MemoryStore,
    id: &str,
    entries: &[HistoricalInputEntry],
) -> HistoricalImportDescriptor {
    let mut hash = Sha256::new();
    let mut bytes = 0;
    for entry in entries {
        hash.update(entry.raw_json.as_bytes());
        hash.update(b"\n");
        bytes += entry.raw_json.len() as u64 + 1;
    }
    HistoricalImportDescriptor {
        scope: s.scope().clone(),
        import_id: id.into(),
        source_format: "test-opaque-json-v1".into(),
        snapshot_digest: format!("{:x}", hash.finalize()),
        expected_event_count: entries.len() as u64,
        expected_encoded_bytes: bytes,
    }
}
fn status(s: &MemoryStore, d: &HistoricalImportDescriptor) -> HistoricalImportStatus {
    s.read_historical_import_status(&d.import_id)
        .unwrap()
        .unwrap()
}
fn load(s: &MemoryStore, d: &HistoricalImportDescriptor) -> HistoricalEntryPage {
    s.read_sealed_historical_entries(d, 0, 16, MAX_HISTORICAL_PAGE_BYTES)
        .unwrap()
}
fn intake_counts(d: &TempDir) -> (i64, i64) {
    let c = db(d);
    (
        c.query_row("SELECT count(*) FROM historical_imports", [], |r| r.get(0))
            .unwrap(),
        c.query_row("SELECT count(*) FROM historical_entries", [], |r| r.get(0))
            .unwrap(),
    )
}
fn seed_live(s: &mut MemoryStore) {
    let scope = s.scope();
    let anchor = AdmissionAnchor {
        agent_id: scope.agent_id.clone(),
        native_store_id: scope.native_store_id.clone(),
        session_key: scope.session_key.clone(),
        session_id: scope.session_id.clone(),
        native_generation: scope.native_generation.clone(),
        entry_id: "accepted-native".into(),
        sequence: Some(17),
        effective_parent_id: None,
        message_position: None,
        idempotency_key: None,
    };
    let body = "[{\"role\":\"user\",\"content\":\"live\"}]";
    let mut hash = Sha256::new();
    hash.update(b"om-delivered-messages-json-v1\0");
    hash.update(body.as_bytes());
    let t = AdmissionTarget {
        advancement_id: "live".into(),
        owner: AdmissionOwner {
            engine_id: "engine".into(),
            plugin_id: None,
        },
        admission: UserAdmission {
            anchor: anchor.clone(),
            logical_turn_id: "turn".into(),
            role: AdmissionRole::User,
        },
        terminal: anchor,
        delivered_messages_digest: DeliveredMessageDigest {
            scheme: DeliveredMessageDigestScheme::DeliveredMessagesJsonV1Sha256,
            value: format!("{:x}", hash.finalize()),
        },
    };
    s.capture_turn(&t, CAPTURE_FORMAT, body).unwrap();
    let input = s
        .prepare_observer(0, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .unwrap();
    s.commit_observer("live-empty", &input, &[]).unwrap();
}

#[test]
fn begin_append_seal_reopen_preserves_exact_bytes_metadata_and_citable_binding() {
    let (dir, mut s) = fixture();
    let e = entries();
    let d = descriptor(&s, "import", &e);
    assert_eq!(s.read_historical_import_status("import").unwrap(), None);
    assert_eq!(
        s.begin_historical_import(&d).unwrap(),
        HistoricalIntakeOutcome::Stored
    );
    assert_eq!(
        s.begin_historical_import(&d).unwrap(),
        HistoricalIntakeOutcome::Duplicate
    );
    assert!(s
        .read_sealed_historical_entries(&d, 0, 16, MAX_HISTORICAL_PAGE_BYTES)
        .is_err());
    assert_eq!(
        s.append_historical_entries(&d, 0, &e[..1]).unwrap(),
        HistoricalIntakeOutcome::Stored
    );
    assert_eq!(
        status(&s, &d).stored_encoded_bytes,
        e[0].raw_json.len() as u64 + 1
    );
    let scope = s.scope().clone();
    drop(s);
    let mut s =
        MemoryStore::open_managed(&dir.path().join("memory.sqlite"), scope.clone()).unwrap();
    assert_eq!(status(&s, &d).stored_event_count, 1);
    assert_eq!(
        s.append_historical_entries(&d, 1, &e[1..]).unwrap(),
        HistoricalIntakeOutcome::Stored
    );
    assert_eq!(
        s.seal_historical_import(&d).unwrap(),
        HistoricalIntakeOutcome::Stored
    );
    assert!(status(&s, &d).sealed);
    assert_eq!(
        status(&s, &d).stored_encoded_bytes,
        d.expected_encoded_bytes
    );
    drop(s);
    let s = MemoryStore::open_managed_read_only(&dir.path().join("memory.sqlite"), scope).unwrap();
    let p = load(&s, &d);
    assert_eq!(p.next_ordinal, 3);
    assert_eq!(p.descriptor, d);
    for (ordinal, (saved, original)) in p.entries.iter().zip(&e).enumerate() {
        assert_eq!(saved.raw_json, original.raw_json);
        assert_eq!(saved.native, original.native);
        assert_eq!(saved.ordinal, ordinal as u64);
        assert_eq!(saved.source.parent_entry_id, None);
        assert_eq!(saved.source.sequence, None);
        assert_eq!(saved.source.timestamp, original.native.timestamp);
        assert_eq!(saved.origin.kind, HistoricalSourceKind::HistoricalSnapshot);
        assert_eq!(
            saved.origin.acceptance,
            HistoricalAcceptance::AcceptanceUnknown
        );
        let mut hash = Sha256::new();
        hash.update(b"om-historical-event-json-v1\0");
        hash.update(original.raw_json.as_bytes());
        let digest = format!("{:x}", hash.finalize());
        assert_eq!(saved.source.content_digest, digest);
        let tuple = serde_json::to_string(&(
            &d.scope,
            &d.import_id,
            &d.snapshot_digest,
            ordinal as u64,
            &digest,
        ))
        .unwrap();
        let mut hash = Sha256::new();
        hash.update(b"om-historical-source-id-v1\0");
        hash.update(tuple.as_bytes());
        assert_eq!(
            saved.source.entry_id,
            format!("historical:{:x}", hash.finalize())
        );
        assert!(!format!("{saved:?}").contains("café"));
        assert!(!format!("{saved:?}").contains("native-A"));
    }
}

#[test]
fn seal_requires_complete_matching_framed_stream_and_contiguous_rows() {
    let (dir, mut s) = fixture();
    let e = entries();
    let d = descriptor(&s, "import", &e);
    s.begin_historical_import(&d).unwrap();
    assert!(s.seal_historical_import(&d).is_err());
    s.append_historical_entries(&d, 0, &e[..1]).unwrap();
    assert!(s.seal_historical_import(&d).is_err());
    assert!(!status(&s, &d).sealed);
    s.append_historical_entries(&d, 1, &e[1..]).unwrap();
    db(&dir)
        .execute("DELETE FROM historical_entries WHERE ordinal=1", [])
        .unwrap();
    assert!(s.seal_historical_import(&d).is_err());
    assert!(!status(&s, &d).sealed);

    for wrong in ["digest", "bytes", "unframed"] {
        let (_dir, mut s) = fixture();
        let mut d = descriptor(&s, "import", &e);
        match wrong {
            "digest" => d.snapshot_digest = "0".repeat(64),
            "bytes" => d.expected_encoded_bytes += 1,
            _ => {
                let mut h = Sha256::new();
                for x in &e {
                    h.update(x.raw_json.as_bytes());
                }
                d.snapshot_digest = format!("{:x}", h.finalize());
            }
        }
        s.begin_historical_import(&d).unwrap();
        s.append_historical_entries(&d, 0, &e).unwrap();
        let before = status(&s, &d);
        assert!(s.seal_historical_import(&d).is_err(), "{wrong}");
        assert_eq!(status(&s, &d), before);
    }
}

#[test]
fn append_refuses_holes_changed_overlaps_mixed_ranges_and_duplicate_native_ids_atomically() {
    let (dir, mut s) = fixture();
    let e = entries();
    let d = descriptor(&s, "import", &e);
    s.begin_historical_import(&d).unwrap();
    assert!(s.append_historical_entries(&d, 1, &e[1..]).is_err());
    s.append_historical_entries(&d, 0, &e[..2]).unwrap();
    let before = status(&s, &d);
    assert_eq!(
        s.append_historical_entries(&d, 0, &e[..2]).unwrap(),
        HistoricalIntakeOutcome::Duplicate
    );
    assert_eq!(
        s.append_historical_entries(&d, 1, &e[1..2]).unwrap(),
        HistoricalIntakeOutcome::Duplicate
    );
    assert!(s.append_historical_entries(&d, 1, &e[1..]).is_err());
    for field in ["raw", "id", "parent", "time"] {
        let mut changed = e[..2].to_vec();
        match field {
            "raw" => changed[1].raw_json = "{ }".into(),
            "id" => changed[1].native.entry_id = "other".into(),
            "parent" => changed[1].native.parent_entry_id = None,
            _ => changed[1].native.timestamp = EvidenceTime::Unknown,
        }
        assert!(
            s.append_historical_entries(&d, 0, &changed).is_err(),
            "{field}"
        );
    }
    let mut duplicate = e[2].clone();
    duplicate.native.entry_id = e[0].native.entry_id.clone();
    assert!(s.append_historical_entries(&d, 2, &[duplicate]).is_err());
    assert_eq!(status(&s, &d), before);
    assert_eq!(intake_counts(&dir), (1, 2));
    // A collision encountered after the first insert rolls back the entire page.
    let mut s2_entries = e[1..].to_vec();
    s2_entries[1].native.entry_id = e[0].native.entry_id.clone();
    let d2 = descriptor(&s, "rollback", &e);
    s.begin_historical_import(&d2).unwrap();
    s.append_historical_entries(&d2, 0, &e[..1]).unwrap();
    assert!(s.append_historical_entries(&d2, 1, &s2_entries).is_err());
    assert_eq!(status(&s, &d2).stored_event_count, 1);
    assert_eq!(intake_counts(&dir), (2, 3));
}

#[test]
fn descriptor_is_immutable_and_exact_import_scope_snapshot_ids_are_distinct() {
    let (_dir, mut s) = fixture();
    let e = entries();
    let d = descriptor(&s, "one", &e);
    s.begin_historical_import(&d).unwrap();
    s.append_historical_entries(&d, 0, &e).unwrap();
    s.seal_historical_import(&d).unwrap();
    for field in ["scope", "format", "digest", "count", "bytes"] {
        let mut changed = d.clone();
        match field {
            "scope" => changed.scope.native_generation = Some("other".into()),
            "format" => changed.source_format = "other-format-v1".into(),
            "digest" => changed.snapshot_digest = "0".repeat(64),
            "count" => changed.expected_event_count += 1,
            _ => changed.expected_encoded_bytes += 1,
        }
        assert!(s.begin_historical_import(&changed).is_err());
        assert!(s.append_historical_entries(&changed, 0, &e).is_err());
        assert!(s.seal_historical_import(&changed).is_err());
        assert!(s
            .read_sealed_historical_entries(&changed, 0, 16, MAX_HISTORICAL_PAGE_BYTES)
            .is_err());
    }
    let d2 = descriptor(&s, "two", &e);
    s.begin_historical_import(&d2).unwrap();
    s.append_historical_entries(&d2, 0, &e).unwrap();
    s.seal_historical_import(&d2).unwrap();
    assert_ne!(
        load(&s, &d).entries[0].source.entry_id,
        load(&s, &d2).entries[0].source.entry_id
    );
    let (_other_dir, mut other) = fixture();
    let foreign = descriptor(&other, "one", &e);
    other.begin_historical_import(&foreign).unwrap();
    other.append_historical_entries(&foreign, 0, &e).unwrap();
    other.seal_historical_import(&foreign).unwrap();
    assert_ne!(
        load(&s, &d).entries[0].source.entry_id,
        load(&other, &foreign).entries[0].source.entry_id
    );
}

#[test]
fn sealed_duplicates_are_read_only_and_new_or_changed_intake_refuses() {
    let (dir, mut s) = fixture();
    let e = entries();
    let d = descriptor(&s, "import", &e);
    s.begin_historical_import(&d).unwrap();
    s.append_historical_entries(&d, 0, &e).unwrap();
    s.seal_historical_import(&d).unwrap();
    let bytes = std::fs::read(dir.path().join("memory.sqlite")).unwrap();
    assert_eq!(
        s.begin_historical_import(&d).unwrap(),
        HistoricalIntakeOutcome::Duplicate
    );
    assert_eq!(
        s.append_historical_entries(&d, 0, &e).unwrap(),
        HistoricalIntakeOutcome::Duplicate
    );
    assert_eq!(
        s.seal_historical_import(&d).unwrap(),
        HistoricalIntakeOutcome::Duplicate
    );
    assert_eq!(
        std::fs::read(dir.path().join("memory.sqlite")).unwrap(),
        bytes
    );
    assert!(s.append_historical_entries(&d, 3, &e[..1]).is_err());
    let mut changed = e.clone();
    changed[0].raw_json = "{}".into();
    assert!(s.append_historical_entries(&d, 0, &changed).is_err());
    assert_eq!(load(&s, &d).entries[0].raw_json, e[0].raw_json);
}

#[test]
fn intake_bounds_and_json_shape_refuse_without_mutation() {
    let (dir, mut s) = fixture();
    let e = entries();
    let d = descriptor(&s, "import", &e);
    for field in ["count", "bytes", "digest", "id", "format", "empty_bytes"] {
        let mut bad = d.clone();
        match field {
            "count" => bad.expected_event_count = MAX_HISTORICAL_EVENTS + 1,
            "bytes" => bad.expected_encoded_bytes = MAX_HISTORICAL_BYTES + 1,
            "digest" => bad.snapshot_digest = "A".repeat(64),
            "id" => bad.import_id = "x".repeat(MAX_ID_BYTES + 1),
            "format" => bad.source_format = " ".into(),
            _ => {
                bad.expected_event_count = 0;
                bad.expected_encoded_bytes = 1;
            }
        }
        assert!(s.begin_historical_import(&bad).is_err(), "{field}");
        assert_eq!(intake_counts(&dir), (0, 0));
    }
    s.begin_historical_import(&d).unwrap();
    for raw in ["[]", "null", "\"string\"", "{", "{}{}"] {
        assert!(
            s.append_historical_entries(&d, 0, &[entry("bad", raw)])
                .is_err(),
            "{raw}"
        );
    }
    for field in ["id", "parent", "large", "duplicate"] {
        let mut bad = e.clone();
        match field {
            "id" => bad[0].native.entry_id.clear(),
            "parent" => bad[0].native.parent_entry_id = Some("x".repeat(MAX_ID_BYTES + 1)),
            "large" => {
                bad[0].raw_json =
                    format!("{{\"text\":\"{}\"}}", "x".repeat(MAX_HISTORICAL_PAGE_BYTES))
            }
            _ => bad[1].native.entry_id = bad[0].native.entry_id.clone(),
        }
        assert!(s.append_historical_entries(&d, 0, &bad).is_err(), "{field}");
    }
    assert!(s.append_historical_entries(&d, 0, &[]).is_err());
    assert!(s.append_historical_entries(&d, u64::MAX, &e).is_err());
    let many: Vec<_> = (0..17).map(|n| entry(&format!("n{n}"), "{}")).collect();
    let large_d = descriptor(&s, "many", &many);
    s.begin_historical_import(&large_d).unwrap();
    assert!(s.append_historical_entries(&large_d, 0, &many).is_err());
    let raw = format!(
        "{{\"text\":\"{}\"}}",
        "x".repeat(MAX_HISTORICAL_PAGE_BYTES / 2)
    );
    let pair = vec![entry("a", &raw), entry("b", &raw)];
    let pair_d = descriptor(&s, "pair", &pair);
    s.begin_historical_import(&pair_d).unwrap();
    assert!(s.append_historical_entries(&pair_d, 0, &pair).is_err());
    assert_eq!(intake_counts(&dir), (3, 0));
    // Descriptor totals cannot be exceeded even by an otherwise bounded valid page.
    let small_d = descriptor(&s, "small", &[entry("a", "{}")]);
    s.begin_historical_import(&small_d).unwrap();
    assert!(s
        .append_historical_entries(&small_d, 0, &[entry("a", "{\"long\":true}")])
        .is_err());
}

#[test]
fn empty_import_and_bounded_whole_entry_pages_have_no_fabricated_progress() {
    let (_dir, mut s) = fixture();
    let empty = descriptor(&s, "empty", &[]);
    s.begin_historical_import(&empty).unwrap();
    s.seal_historical_import(&empty).unwrap();
    assert!(load(&s, &empty).entries.is_empty());
    let e = entries();
    let d = descriptor(&s, "import", &e);
    s.begin_historical_import(&d).unwrap();
    s.append_historical_entries(&d, 0, &e).unwrap();
    s.seal_historical_import(&d).unwrap();
    let first = s
        .read_sealed_historical_entries(&d, 0, 16, e[0].raw_json.len())
        .unwrap();
    assert_eq!(first.next_ordinal, 1);
    assert_eq!(first.entries.len(), 1);
    let second = s
        .read_sealed_historical_entries(&d, 1, 1, MAX_HISTORICAL_PAGE_BYTES)
        .unwrap();
    assert_eq!(second.next_ordinal, 2);
    assert!(s.read_sealed_historical_entries(&d, 0, 16, 1).is_err());
    for (count, bytes) in [(0, 1), (17, 1), (1, 0), (1, MAX_HISTORICAL_PAGE_BYTES + 1)] {
        assert!(s
            .read_sealed_historical_entries(&d, 0, count, bytes)
            .is_err());
    }
    assert!(s.read_sealed_historical_entries(&d, 4, 1, 1).is_err());
    assert!(s
        .read_sealed_historical_entries(&d, 3, 1, 1)
        .unwrap()
        .entries
        .is_empty());
}

#[test]
fn ordinary_progress_and_visibility_unchanged_reset_retains_and_retirement_revokes_all_handles() {
    let (dir, mut s) = fixture();
    seed_live(&mut s);
    let ordinary = s.read_projection_state().unwrap();
    assert_eq!(ordinary.checkpoint.current, 1);
    let ordinary_counts = || {
        [
            "records",
            "sources",
            "edges",
            "source_bindings",
            "record_positions",
            "vectors",
            "projection_manifests",
            "admission_targets",
            "stage_progress",
        ]
        .map(|table| {
            db(&dir)
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| {
                    r.get::<_, i64>(0)
                })
                .unwrap()
        })
    };
    let before = ordinary_counts();
    let e = entries();
    let d = descriptor(&s, "import", &e);
    s.begin_historical_import(&d).unwrap();
    s.append_historical_entries(&d, 0, &e).unwrap();
    s.seal_historical_import(&d).unwrap();
    assert_eq!(s.read_projection_state().unwrap(), ordinary);
    assert_eq!(ordinary_counts(), before);
    assert!(s
        .prepare_observer(0, MAX_STAGE_INPUT_BYTES)
        .unwrap()
        .is_none());
    assert!(s
        .prepare_reflector(0, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .is_none());
    assert_eq!(
        s.get_capture("live").unwrap().target.unwrap().messages_json,
        "[{\"role\":\"user\",\"content\":\"live\"}]"
    );
    let import_before = status(&s, &d);
    let original_page = load(&s, &d);
    MemoryStore::reset_locator(&dir.path().join("memory.sqlite"), &locator()).unwrap();
    assert_eq!(status(&s, &d), import_before);
    assert_eq!(load(&s, &d), original_page);
    let ro =
        MemoryStore::open_managed_read_only(&dir.path().join("memory.sqlite"), s.scope().clone())
            .unwrap();
    let mut old =
        MemoryStore::open_managed(&dir.path().join("memory.sqlite"), s.scope().clone()).unwrap();
    s.retire().unwrap();
    assert_eq!(intake_counts(&dir), (0, 0));
    assert_eq!(
        ro.read_historical_import_status("import"),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(
        ro.read_sealed_historical_entries(&d, 0, 16, MAX_HISTORICAL_PAGE_BYTES),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(
        old.begin_historical_import(&d),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(
        old.append_historical_entries(&d, 0, &e),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(
        old.seal_historical_import(&d),
        Err(StoreError::RetiredScope)
    );
}

#[test]
fn reads_work_under_reserved_writer_and_writes_refuse_without_wait_or_progress() {
    let (dir, mut s) = fixture();
    let e = entries();
    let d = descriptor(&s, "import", &e);
    s.begin_historical_import(&d).unwrap();
    s.append_historical_entries(&d, 0, &e).unwrap();
    s.seal_historical_import(&d).unwrap();
    let before = status(&s, &d);
    let p = load(&s, &d);
    let ro =
        MemoryStore::open_managed_read_only(&dir.path().join("memory.sqlite"), s.scope().clone())
            .unwrap();
    let c = db(&dir);
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(status(&s, &d), before);
    assert_eq!(status(&ro, &d), before);
    assert_eq!(load(&s, &d), p);
    assert_eq!(load(&ro, &d), p);
    let start = std::time::Instant::now();
    for result in [
        s.begin_historical_import(&d),
        s.append_historical_entries(&d, 0, &e),
        s.seal_historical_import(&d),
    ] {
        assert!(matches!(
            result,
            Err(StoreError::Storage {
                sqlite_code: Some(5)
            })
        ));
    }
    assert!(start.elapsed() < std::time::Duration::from_secs(1));
    c.execute_batch("ROLLBACK").unwrap();
    assert_eq!(status(&s, &d), before);
}

#[test]
fn metadata_status_never_hydrates_event_bodies_and_corrupt_originals_refuse() {
    let (dir, mut s) = fixture();
    let e = entries();
    let d = descriptor(&s, "import", &e);
    s.begin_historical_import(&d).unwrap();
    s.append_historical_entries(&d, 0, &e).unwrap();
    s.seal_historical_import(&d).unwrap();
    let before = status(&s, &d);
    db(&dir)
        .execute_batch(
            "UPDATE historical_entries SET raw_json='not json',native_metadata='not json'",
        )
        .unwrap();
    assert_eq!(status(&s, &d), before);
    assert!(s
        .read_sealed_historical_entries(&d, 0, 16, MAX_HISTORICAL_PAGE_BYTES)
        .is_err());
    db(&dir)
        .execute_batch("DELETE FROM historical_entries")
        .unwrap();
    assert!(s
        .read_sealed_historical_entries(&d, 0, 16, MAX_HISTORICAL_PAGE_BYTES)
        .is_err());
}

#[test]
fn ignored_sqlite_writes_never_claim_saved_intake_or_seal() {
    for operation in ["begin", "insert", "frontier", "seal"] {
        let (dir, mut s) = fixture();
        let e = entries();
        let d = descriptor(&s, "import", &e);
        if operation != "begin" {
            s.begin_historical_import(&d).unwrap();
        }
        if operation == "seal" {
            s.append_historical_entries(&d, 0, &e).unwrap();
        }
        let before = s.read_historical_import_status("import").unwrap();
        let counts = intake_counts(&dir);
        let sql = match operation {
            "begin" => "CREATE TRIGGER obstruction BEFORE INSERT ON historical_imports BEGIN SELECT RAISE(IGNORE); END",
            "insert" => "CREATE TRIGGER obstruction BEFORE INSERT ON historical_entries WHEN NEW.ordinal=1 BEGIN SELECT RAISE(IGNORE); END",
            "frontier" => "CREATE TRIGGER obstruction BEFORE UPDATE ON historical_imports BEGIN SELECT RAISE(IGNORE); END",
            _ => "CREATE TRIGGER obstruction BEFORE UPDATE OF sealed ON historical_imports BEGIN SELECT RAISE(IGNORE); END",
        };
        db(&dir).execute_batch(sql).unwrap();
        let result = match operation {
            "begin" => s.begin_historical_import(&d),
            "seal" => s.seal_historical_import(&d),
            _ => s.append_historical_entries(&d, 0, &e),
        };
        assert_eq!(result, Err(StoreError::InvalidStoredData), "{operation}");
        assert_eq!(s.read_historical_import_status("import").unwrap(), before);
        assert_eq!(intake_counts(&dir), counts);
        assert_eq!(s.revision().unwrap(), 0);
    }
}

#[test]
fn schema_twelve_is_refused_without_mutating_existing_state() {
    let (dir, s) = fixture();
    let scope = s.scope().clone();
    drop(s);
    let c = db(&dir);
    c.execute_batch(
        "DROP TABLE historical_entries; DROP TABLE historical_imports; PRAGMA user_version=12;",
    )
    .unwrap();
    let metadata: (String, i64) = c
        .query_row("SELECT identity,revision FROM scopes", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    drop(c);
    let path = dir.path().join("memory.sqlite");
    let bytes = std::fs::read(&path).unwrap();
    assert_eq!(SCHEMA_VERSION, 13);
    assert!(matches!(
        MemoryStore::acquire(&path, &locator(), None),
        Err(StoreError::UnsupportedSchema { version: 12 })
    ));
    assert!(matches!(
        MemoryStore::open_managed(&path, scope.clone()),
        Err(StoreError::UnsupportedSchema { version: 12 })
    ));
    assert!(matches!(
        MemoryStore::open_managed_read_only(&path, scope),
        Err(StoreError::UnsupportedSchema { version: 12 })
    ));
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    assert_eq!(
        db(&dir)
            .query_row("SELECT identity,revision FROM scopes", [], |r| Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?
            )))
            .unwrap(),
        metadata
    );
}

#[test]
fn unmanaged_and_missing_exact_scope_cannot_access_intake() {
    let (dir, s) = fixture();
    let e = entries();
    let d = descriptor(&s, "import", &e);
    let mut unmanaged =
        MemoryStore::open(&dir.path().join("plain.sqlite"), s.scope().clone()).unwrap();
    assert!(unmanaged.begin_historical_import(&d).is_err());
    assert!(unmanaged.read_historical_import_status("import").is_err());
    assert!(unmanaged.append_historical_entries(&d, 0, &e).is_err());
    assert!(unmanaged.seal_historical_import(&d).is_err());
    assert!(unmanaged
        .read_sealed_historical_entries(&d, 0, 16, MAX_HISTORICAL_PAGE_BYTES)
        .is_err());
    db(&dir)
        .execute_batch("DELETE FROM stage_progress; DELETE FROM scopes;")
        .unwrap();
    assert_eq!(
        s.read_historical_import_status("import"),
        Err(StoreError::ScopeNotFound)
    );
}
