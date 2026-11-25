#[path = "fixtures/terminal.rs"]
mod terminal;
use om_core::{admission::*, records::*, store::*};

#[test]
fn task_1b_historical_event_terminal_immutable_bounds_exact_bytes_and_no_body_metadata() {
    let (dir, mut s) = fixture();
    let e = entries();
    let d = sealed(&mut s, "terminal-import", &e);
    // Deliberately no accepted captures: ordinal is never an accepted revision.
    let h0 = s
        .read_historical_source_headers(&d, 1, 1, MAX_HISTORICAL_PAGE_BYTES)
        .unwrap()
        .headers
        .remove(0);
    let r = TerminalSourceReference {
        scope: s.scope().clone(),
        source: h0.source,
        origin: TerminalSourceOrigin::HistoricalEvent {
            import_id: d.import_id.clone(),
            snapshot_digest: d.snapshot_digest.clone(),
            ordinal: 1,
        },
    };
    let owner = s.read_memory_owner_binding().unwrap().owner;
    let path = dir.path().join("memory.sqlite");
    let before = std::fs::read(&path).unwrap();
    let h = terminal::exact(&s, &r, &e[1].raw_json);
    terminal::isolation(&s, &h);
    for i in 0..3 {
        let mut bad = h.clone();
        if let TerminalSourceOrigin::HistoricalEvent {
            import_id,
            snapshot_digest,
            ordinal,
        } = &mut bad.reference.origin
        {
            match i {
                0 => import_id.push('x'),
                1 => *snapshot_digest = "0".repeat(64),
                _ => *ordinal = 2,
            }
        }
        let metadata =
            s.read_terminal_source_header(&owner, &bad.reference, MAX_TERMINAL_HEADER_BYTES);
        let body = s.read_terminal_source_bound(&owner, &bad, MAX_BOUND_TERMINAL_BYTES);
        if i == 0 {
            assert_eq!(metadata.unwrap(), None);
            assert_eq!(body.unwrap(), None);
        } else {
            assert_eq!(metadata.unwrap_err(), StoreError::ReadBindingMismatch);
            assert_eq!(body.unwrap_err(), StoreError::ReadBindingMismatch);
        }
    }
    let mut bad = h.clone();
    if let TerminalSourceContainer::HistoricalEvent { descriptor, .. } = &mut bad.container {
        descriptor.source_format.push('x');
    }
    assert_eq!(
        s.read_terminal_source_bound(&owner, &bad, MAX_BOUND_TERMINAL_BYTES),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(std::fs::read(&path).unwrap(), before);
    db(&dir)
        .execute("UPDATE historical_imports SET sealed=0", [])
        .unwrap();
    let unsealed = std::fs::read(&path).unwrap();
    assert_eq!(
        s.read_terminal_source_header(&owner, &r, MAX_TERMINAL_HEADER_BYTES),
        Err(StoreError::Validation(ValidationError::InvalidSource))
    );
    assert_eq!(
        s.read_terminal_source_bound(&owner, &h, MAX_BOUND_TERMINAL_BYTES),
        Err(StoreError::Validation(ValidationError::InvalidSource))
    );
    assert_eq!(std::fs::read(&path).unwrap(), unsealed);
    db(&dir)
        .execute("UPDATE historical_imports SET sealed=1", [])
        .unwrap();
    let other = MemoryStore::acquire(&path, &locator(), Some("other-generation".into())).unwrap();
    terminal::refuses(&other, &owner, &h);
    MemoryStore::reset_locator(&path, &locator()).unwrap();
    let ro = MemoryStore::open_managed_read_only(&path, s.scope().clone()).unwrap();
    assert_eq!(terminal::exact(&ro, &r, &e[1].raw_json), h);
    // Neither memory/progress payloads nor neighboring events are dependencies.
    db(&dir).execute_batch("UPDATE historical_records SET payload='invalid'; UPDATE historical_entries SET raw_json='{}' WHERE ordinal!=1").unwrap();
    assert_eq!(terminal::exact(&ro, &r, &e[1].raw_json), h);
    db(&dir)
        .execute(
            "UPDATE historical_entries SET raw_json=?1 WHERE ordinal=1",
            ["x".repeat(e[1].raw_json.len())],
        )
        .unwrap();
    let before = std::fs::read(&path).unwrap();
    assert_eq!(
        ro.read_terminal_source_header(&owner, &r, MAX_TERMINAL_HEADER_BYTES)
            .unwrap(),
        Some(h.clone())
    );
    assert_eq!(
        ro.read_terminal_source_bound(&owner, &h, MAX_BOUND_TERMINAL_BYTES),
        Err(StoreError::InvalidStoredData)
    );
    let mut stale = h.clone();
    if let TerminalSourceContainer::HistoricalEvent { header, .. } = &mut stale.container {
        header.encoded_bytes += 1;
    }
    assert_eq!(
        ro.read_terminal_source_bound(&owner, &stale, MAX_BOUND_TERMINAL_BYTES),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(std::fs::read(&path).unwrap(), before);
    s.retire().unwrap();
    assert_eq!(
        ro.read_terminal_source_header(&owner, &r, MAX_TERMINAL_HEADER_BYTES),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(
        ro.read_terminal_source_bound(&owner, &h, MAX_BOUND_TERMINAL_BYTES),
        Err(StoreError::RetiredScope)
    );
}

use rusqlite::Connection;
use sha2::{Digest, Sha256};
use tempfile::TempDir;

#[test]
fn source_headers_budget_exact_bytes_and_bound_reads_preserve_metadata_without_progress() {
    let (dir, mut s) = fixture();
    seed_live(&mut s);
    let ordinary = s.read_projection_state().unwrap();
    let e = entries();
    let d = sealed(&mut s, "import", &e);
    let before = progress(&s, &d, Stage::Observer);
    let page = s
        .read_historical_source_headers(&d, 0, 16, e[0].raw_json.len())
        .unwrap();
    assert_eq!(page.next_ordinal, 1);
    assert_eq!(page.headers.len(), 1);
    let h = &page.headers[0];
    assert_eq!(h.encoded_bytes, e[0].raw_json.len());
    assert_eq!(h.native, e[0].native);
    assert_eq!(h.source, load(&s, &d).entries[0].source);
    assert!(!format!("{h:?}").contains("native-A"));
    assert_eq!(
        s.read_historical_entries_bound(&d, &page.headers, h.encoded_bytes)
            .unwrap()
            .entries[0],
        load(&s, &d).entries[0]
    );
    assert!(s
        .read_historical_source_headers(&d, 0, 16, h.encoded_bytes - 1)
        .is_err());
    assert!(s
        .read_historical_entries_bound(&d, &page.headers, h.encoded_bytes - 1)
        .is_err());
    for (limit, bytes) in [(0, 1), (17, 1), (1, 0), (1, MAX_HISTORICAL_PAGE_BYTES + 1)] {
        assert!(s
            .read_historical_source_headers(&d, 0, limit, bytes)
            .is_err());
    }
    assert!(s.read_historical_entries_bound(&d, &[], 1).is_err());
    assert!(s.read_historical_source_headers(&d, 4, 1, 1).is_err());
    assert!(s
        .read_historical_source_headers(&d, 3, 1, 1)
        .unwrap()
        .headers
        .is_empty());
    let empty = sealed(&mut s, "empty", &[]);
    assert!(s
        .read_historical_source_headers(&empty, 0, 1, 1)
        .unwrap()
        .headers
        .is_empty());
    let path = dir.path().join("memory.sqlite");
    let bytes = std::fs::read(&path).unwrap();
    let reopened = MemoryStore::open_managed_read_only(&path, s.scope().clone()).unwrap();
    assert_eq!(
        reopened
            .read_historical_source_headers(&d, 0, 16, h.encoded_bytes)
            .unwrap(),
        page
    );
    assert_eq!(s.read_projection_state().unwrap(), ordinary);
    assert_eq!(progress(&s, &d, Stage::Observer), before);
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
}

#[test]
fn source_bound_reads_validate_all_headers_before_any_body_and_never_look_ahead() {
    let (dir, mut s) = fixture();
    let e = entries();
    let d = sealed(&mut s, "import", &e);
    let page = s
        .read_historical_source_headers(&d, 0, 16, MAX_HISTORICAL_PAGE_BYTES)
        .unwrap();
    // The first corrupt body would be an integrity error if read before the later mismatch.
    let corrupt = "x".repeat(e[0].raw_json.len());
    db(&dir)
        .execute(
            "UPDATE historical_entries SET raw_json=?1 WHERE ordinal=0",
            [&corrupt],
        )
        .unwrap();
    assert_eq!(
        s.read_historical_source_headers(&d, 0, 16, MAX_HISTORICAL_PAGE_BYTES)
            .unwrap(),
        page
    );
    let mut changed = page.headers[..2].to_vec();
    changed[1].native.entry_id = "changed".into();
    assert_eq!(
        s.read_historical_entries_bound(&d, &changed, MAX_HISTORICAL_PAGE_BYTES),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(
        s.read_historical_entries_bound(&d, &page.headers[..1], MAX_HISTORICAL_PAGE_BYTES),
        Err(StoreError::InvalidStoredData)
    );
    // A requested later entry ignores corrupt bodies outside that exact range.
    assert_eq!(
        s.read_historical_entries_bound(&d, &page.headers[1..2], MAX_HISTORICAL_PAGE_BYTES)
            .unwrap()
            .entries[0]
            .raw_json,
        e[1].raw_json
    );
    db(&dir)
        .execute(
            "UPDATE historical_entries SET raw_json=?1 WHERE ordinal=0",
            [&e[0].raw_json],
        )
        .unwrap();
    db(&dir)
        .execute(
            "UPDATE historical_entries SET raw_json='not JSON' WHERE ordinal=1",
            [],
        )
        .unwrap();
    assert_eq!(
        s.read_historical_entries_bound(&d, &page.headers[..1], MAX_HISTORICAL_PAGE_BYTES)
            .unwrap()
            .next_ordinal,
        1
    );
    // Budget lookahead is metadata only, despite a same-length corrupt body.
    db(&dir)
        .execute(
            "UPDATE historical_entries SET raw_json=?1 WHERE ordinal=1",
            ["x".repeat(e[1].raw_json.len())],
        )
        .unwrap();
    assert_eq!(
        s.read_historical_source_headers(&d, 0, 16, e[0].raw_json.len())
            .unwrap()
            .headers,
        page.headers[..1]
    );
    db(&dir)
        .execute(
            "UPDATE historical_entries SET event_digest=?1 WHERE ordinal=1",
            ["g".repeat(64)],
        )
        .unwrap();
    assert_eq!(
        s.read_historical_source_headers(&d, 0, 16, e[0].raw_json.len()),
        Err(StoreError::InvalidStoredData)
    );
}

#[test]
fn exact_source_headers_refuse_rebinding_and_remain_fixed_across_progress_reset_and_retirement() {
    let (dir, mut s) = fixture();
    let d = sealed(&mut s, "import", &entries());
    let page = s
        .read_historical_source_headers(&d, 0, 16, MAX_HISTORICAL_PAGE_BYTES)
        .unwrap();
    for field in ["ordinal", "native", "source", "origin", "bytes", "time"] {
        let mut hs = page.headers.clone();
        match field {
            "ordinal" => hs.swap(0, 1),
            "native" => hs[1].native.parent_entry_id = None,
            "source" => hs[1].source.sequence = Some(1),
            "origin" => hs[1].source.entry_id = "historical:wrong".into(),
            "bytes" => hs[1].encoded_bytes += 1,
            _ => hs[1].native.timestamp = EvidenceTime::Unknown,
        }
        assert_eq!(
            s.read_historical_entries_bound(&d, &hs, MAX_HISTORICAL_PAGE_BYTES),
            Err(StoreError::ReadBindingMismatch),
            "{field}"
        );
    }
    let mut wrong = d.clone();
    wrong.snapshot_digest = "0".repeat(64);
    assert!(s
        .read_historical_source_headers(&wrong, 0, 16, MAX_HISTORICAL_PAGE_BYTES)
        .is_err());
    assert!(s
        .read_historical_entries_bound(&wrong, &page.headers, MAX_HISTORICAL_PAGE_BYTES)
        .is_err());
    let unsealed = descriptor(&s, "unsealed", &entries());
    s.begin_historical_import(&unsealed).unwrap();
    assert!(s
        .read_historical_source_headers(&unsealed, 0, 16, MAX_HISTORICAL_PAGE_BYTES)
        .is_err());
    assert!(s
        .read_historical_entries_bound(&unsealed, &page.headers, MAX_HISTORICAL_PAGE_BYTES)
        .is_err());
    let input = HistoricalObserverInput {
        descriptor: d.clone(),
        expected_stage_revision: 0,
        start_ordinal: 0,
        end_ordinal: page.next_ordinal,
        entries: s
            .read_historical_entries_bound(&d, &page.headers, MAX_HISTORICAL_PAGE_BYTES)
            .unwrap()
            .entries,
        limit: page.headers.len(),
        max_bytes: MAX_HISTORICAL_PAGE_BYTES,
    };
    s.commit_historical_observer("advance", &input, &examined(&input), &[])
        .unwrap();
    assert_eq!(
        s.read_historical_source_headers(&d, 0, 16, MAX_HISTORICAL_PAGE_BYTES)
            .unwrap(),
        page
    );
    assert_eq!(
        s.read_historical_entries_bound(&d, &page.headers, MAX_HISTORICAL_PAGE_BYTES)
            .unwrap()
            .entries,
        input.entries
    );
    assert!(s
        .commit_historical_observer("stale", &input, &examined(&input), &[])
        .is_err());
    MemoryStore::reset_locator(&dir.path().join("memory.sqlite"), &locator()).unwrap();
    assert_eq!(
        s.read_historical_source_headers(&d, 0, 16, MAX_HISTORICAL_PAGE_BYTES)
            .unwrap(),
        page
    );
    s.retire().unwrap();
    assert_eq!(
        s.read_historical_source_headers(&d, 0, 16, MAX_HISTORICAL_PAGE_BYTES),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(
        s.read_historical_entries_bound(&d, &page.headers, MAX_HISTORICAL_PAGE_BYTES),
        Err(StoreError::RetiredScope)
    );
}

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
    let op = observer(&s, &d, 1);
    s.commit_historical_observer("o", &op, &examined(&op), &[observation("o", &op, &[0])])
        .unwrap();
    let rp = reflector(&s, &d, 64);
    let op_next = observer(&s, &d, 16);
    let headers = s
        .read_historical_record_headers(&d, RecordKind::Observation, None, None, 64)
        .unwrap();
    let body = s
        .read_historical_record_body(&d, &headers.cut, &headers.headers[0])
        .unwrap();
    let ro =
        MemoryStore::open_managed_read_only(&dir.path().join("memory.sqlite"), s.scope().clone())
            .unwrap();
    let c = db(&dir);
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(status(&s, &d), before);
    assert_eq!(status(&ro, &d), before);
    assert_eq!(load(&s, &d), p);
    assert_eq!(load(&ro, &d), p);
    assert_eq!(
        ro.read_historical_record_headers(&d, RecordKind::Observation, None, None, 64)
            .unwrap(),
        headers
    );
    assert_eq!(
        ro.read_historical_record_body(&d, &headers.cut, &headers.headers[0])
            .unwrap(),
        body
    );
    assert_eq!(
        ro.prepare_historical_reflector(&d, 64, MAX_REFLECTOR_INPUT_BYTES)
            .unwrap()
            .unwrap(),
        rp
    );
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
    assert!(matches!(
        s.commit_historical_observer("blocked", &op_next, &examined(&op_next), &[]),
        Err(StoreError::Storage {
            sqlite_code: Some(5)
        })
    ));
    assert!(matches!(
        s.commit_historical_reflector("blocked", &rp, &[]),
        Err(StoreError::Storage {
            sqlite_code: Some(5)
        })
    ));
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
    assert_eq!(SCHEMA_VERSION, 23);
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
        .execute_batch(
            "DELETE FROM managed_source_owners; DELETE FROM stage_progress; DELETE FROM scopes;",
        )
        .unwrap();
    assert_eq!(
        s.read_historical_import_status("import"),
        Err(StoreError::ScopeNotFound)
    );
}

fn sealed(s: &mut MemoryStore, id: &str, e: &[HistoricalInputEntry]) -> HistoricalImportDescriptor {
    let d = descriptor(s, id, e);
    s.begin_historical_import(&d).unwrap();
    for (page, entries) in e.chunks(16).enumerate() {
        s.append_historical_entries(&d, (page * 16) as u64, entries)
            .unwrap();
    }
    s.seal_historical_import(&d).unwrap();
    d
}
fn observer(
    s: &MemoryStore,
    d: &HistoricalImportDescriptor,
    limit: usize,
) -> HistoricalObserverInput {
    s.prepare_historical_observer(d, limit, MAX_HISTORICAL_PAGE_BYTES)
        .unwrap()
        .unwrap()
}
fn reflector(
    s: &MemoryStore,
    d: &HistoricalImportDescriptor,
    limit: usize,
) -> HistoricalReflectorInput {
    s.prepare_historical_reflector(d, limit, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .unwrap()
}
fn examined(p: &HistoricalObserverInput) -> Vec<HistoricalEntryDisposition> {
    p.entries
        .iter()
        .map(|e| HistoricalEntryDisposition {
            ordinal: e.ordinal,
            disposition: HistoricalDisposition::Examined,
        })
        .collect()
}
fn metadata() -> RecordMetadata {
    RecordMetadata {
        source_time: EvidenceTime::Unknown,
        event_time: EvidenceTime::Unknown,
        importance: Importance::Medium,
        proposed_classification: Classification::NotConfigured,
        admitted_classification: Classification::NotConfigured,
        policy_revision: None,
        explanation: None,
    }
}
fn observation(id: &str, p: &HistoricalObserverInput, indices: &[usize]) -> MemoryRecord {
    MemoryRecord {
        id: id.into(),
        text: "historical observation".into(),
        metadata: metadata(),
        derivation: Derivation::Observation {
            sources: indices
                .iter()
                .map(|i| p.entries[*i].source.clone())
                .collect(),
        },
    }
}
fn reflection(id: &str, parents: &[&str]) -> MemoryRecord {
    MemoryRecord {
        id: id.into(),
        text: "historical reflection".into(),
        metadata: metadata(),
        derivation: Derivation::Reflection {
            observation_ids: parents.iter().map(|id| (*id).into()).collect(),
        },
    }
}
fn historical_counts(d: &TempDir) -> Vec<i64> {
    [
        "historical_records",
        "historical_dispositions",
        "historical_progress",
    ]
    .iter()
    .map(|t| {
        db(d)
            .query_row(&format!("SELECT count(*) FROM {t}"), [], |r| r.get(0))
            .unwrap()
    })
    .collect()
}
fn progress(
    s: &MemoryStore,
    d: &HistoricalImportDescriptor,
    stage: Stage,
) -> HistoricalStageProgress {
    s.read_historical_stage_progress(d, stage).unwrap()
}

#[test]
fn independent_clean_empty_and_all_excluded_progress_survives_reopen() {
    let (dir, mut s) = fixture();
    let d = sealed(&mut s, "import", &entries());
    let empty = sealed(&mut s, "empty", &[]);
    assert!(s
        .prepare_historical_observer(&empty, 16, MAX_HISTORICAL_PAGE_BYTES)
        .unwrap()
        .is_none());
    assert!(s
        .prepare_historical_reflector(&d, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .is_none());
    let first = observer(&s, &d, 1);
    let result = s
        .commit_historical_observer("clean", &first, &examined(&first), &[])
        .unwrap();
    assert_eq!(
        result.cursor,
        HistoricalCursor::Observer {
            next_ordinal: 1,
            fragment: None
        }
    );
    assert_eq!(progress(&s, &d, Stage::Reflector).revision, 0);
    let p = observer(&s, &d, 1);
    let r = observation("o", &p, &[0]);
    s.commit_historical_observer("observation", &p, &examined(&p), &[r])
        .unwrap();
    let p = reflector(&s, &d, 64);
    s.commit_historical_reflector("clean-reflector", &p, &[])
        .unwrap();
    assert!(s
        .prepare_historical_reflector(&d, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .is_none());
    let last = observer(&s, &d, 16);
    let dispositions = vec![HistoricalEntryDisposition {
        ordinal: 2,
        disposition: HistoricalDisposition::Excluded {
            reason: HistoricalExclusion::GeneratedSummary,
        },
    }];
    s.commit_historical_observer("excluded", &last, &dispositions, &[])
        .unwrap();
    let o = progress(&s, &d, Stage::Observer);
    let r = progress(&s, &d, Stage::Reflector);
    let scope = s.scope().clone();
    drop(s);
    let s = MemoryStore::open_managed_read_only(&dir.path().join("memory.sqlite"), scope).unwrap();
    assert_eq!(progress(&s, &d, Stage::Observer), o);
    assert_eq!(progress(&s, &d, Stage::Reflector), r);
    assert!(s
        .prepare_historical_observer(&d, 16, MAX_HISTORICAL_PAGE_BYTES)
        .unwrap()
        .is_none());
    assert_eq!(
        s.read_historical_dispositions(&d, 2, 16).unwrap(),
        dispositions
    );
    assert_eq!(s.revision().unwrap(), 0);
    let page = s
        .read_historical_record_headers(&d, RecordKind::Observation, None, None, 64)
        .unwrap();
    assert!(page.headers[0].reflected);
    assert_eq!(
        page.headers[0].span,
        HistoricalSpan {
            start_ordinal: 1,
            end_ordinal: 1
        }
    );
}

#[test]
fn exact_observer_binding_dispositions_and_citations_refuse_without_progress() {
    let (dir, mut s) = fixture();
    let d = sealed(&mut s, "import", &entries());
    let d2 = sealed(&mut s, "foreign", &entries());
    let p = observer(&s, &d, 16);
    assert!(s.prepare_historical_observer(&d, 16, 1).is_err());
    assert_eq!(
        s.prepare_historical_observer(&d, 16, p.entries[0].raw_json.len())
            .unwrap()
            .unwrap()
            .entries
            .len(),
        1
    );
    let before = progress(&s, &d, Stage::Observer);
    for field in [
        "raw", "native", "source", "omit", "reorder", "range", "limit", "import", "scope",
        "revision",
    ] {
        let mut changed = p.clone();
        match field {
            "raw" => changed.entries[0].raw_json = "{}".into(),
            "native" => changed.entries[0].native.entry_id = "rebound".into(),
            "source" => changed.entries[0].source.sequence = Some(1),
            "omit" => {
                changed.entries.pop();
            }
            "reorder" => changed.entries.swap(0, 1),
            "range" => changed.end_ordinal -= 1,
            "limit" => changed.limit = 1,
            "import" => changed.descriptor = d2.clone(),
            "scope" => changed.descriptor.scope.session_id = "foreign".into(),
            _ => changed.expected_stage_revision = 9,
        }
        assert!(
            s.commit_historical_observer("bad", &changed, &examined(&changed), &[])
                .is_err(),
            "{field}"
        );
    }
    let mut a = examined(&p);
    a[1].ordinal = 0;
    assert!(s.commit_historical_observer("bad", &p, &a, &[]).is_err());
    assert!(s
        .commit_historical_observer("bad", &p, &a[..2], &[])
        .is_err());
    let mut a = examined(&p);
    a[0].disposition = HistoricalDisposition::Excluded {
        reason: HistoricalExclusion::RuntimeBookkeeping,
    };
    let good = observation("o", &p, &[0, 2]);
    assert!(s
        .commit_historical_observer("bad", &p, &a, &[good.clone()])
        .is_err());
    let foreign = observer(&s, &d2, 16);
    assert!(s
        .commit_historical_observer(
            "bad",
            &p,
            &examined(&p),
            &[observation("o", &foreign, &[0])]
        )
        .is_err());
    for field in [
        "digest",
        "sequence",
        "parent",
        "time",
        "id",
        "consolidation",
        "blank",
        "text",
        "metadata",
        "encoding",
    ] {
        let mut r = good.clone();
        if let Derivation::Observation { sources } = &mut r.derivation {
            match field {
                "digest" => sources[0].content_digest = "0".repeat(64),
                "sequence" => sources[0].sequence = Some(7),
                "parent" => sources[0].parent_entry_id = Some("native-A".into()),
                "time" => sources[0].timestamp = EvidenceTime::Unknown,
                "id" => sources[0].entry_id = "native-A".into(),
                _ => {}
            }
        }
        match field {
            "consolidation" => {
                r.derivation = Derivation::ConsolidatedObservation {
                    observation_ids: vec!["a".into(), "b".into()],
                }
            }
            "blank" => r.text = " ".into(),
            "text" => r.text = "x".repeat(MAX_APPEND_TEXT_BYTES + 1),
            "metadata" => r.metadata.policy_revision = Some(" ".into()),
            "encoding" => r.metadata.explanation = Some("x".repeat(MAX_APPEND_ENCODED_BYTES)),
            _ => {}
        }
        assert!(
            s.commit_historical_observer("bad", &p, &examined(&p), &[r])
                .is_err(),
            "{field}"
        );
    }
    let excessive = vec![good.clone(); MAX_APPEND_RECORDS + 1];
    assert!(s
        .commit_historical_observer("bad", &p, &examined(&p), &excessive)
        .is_err());
    assert_eq!(progress(&s, &d, Stage::Observer), before);
    assert_eq!(historical_counts(&dir), vec![0, 0, 4]);
    assert!(serde_json::from_str::<HistoricalDisposition>(
        r#"{"kind":"excluded","reason":"duplicate"}"#
    )
    .is_err());
    s.commit_historical_observer("good", &p, &examined(&p), &[good])
        .unwrap();
    let page = s
        .read_historical_record_headers(&d, RecordKind::Observation, None, None, 64)
        .unwrap();
    assert_eq!(
        page.headers[0].span,
        HistoricalSpan {
            start_ordinal: 0,
            end_ordinal: 2
        }
    );
}

#[test]
fn most_recent_exact_replay_conflicts_and_older_stale_requests_refuse() {
    let (dir, mut s) = fixture();
    let d = sealed(&mut s, "import", &entries());
    let p = observer(&s, &d, 1);
    let records = vec![observation("o", &p, &[0])];
    let result = s
        .commit_historical_observer("batch", &p, &examined(&p), &records)
        .unwrap();
    let before = historical_counts(&dir);
    assert_eq!(
        s.commit_historical_observer("batch", &p, &examined(&p), &records)
            .unwrap(),
        result
    );
    let mut altered = records.clone();
    altered[0].text = "changed".into();
    assert!(s
        .commit_historical_observer("batch", &p, &examined(&p), &altered)
        .is_err());
    let mut rebound = p.clone();
    rebound.start_ordinal = 1;
    assert!(s
        .commit_historical_observer("batch", &rebound, &examined(&p), &records)
        .is_err());
    assert_eq!(historical_counts(&dir), before);
    let rp = reflector(&s, &d, 1);
    let rr = vec![reflection("r", &["o"])];
    let saved = s.commit_historical_reflector("r-batch", &rp, &rr).unwrap();
    assert_eq!(
        s.commit_historical_reflector("r-batch", &rp, &rr).unwrap(),
        saved
    );
    assert!(s.commit_historical_reflector("r-batch", &rp, &[]).is_err());
    let p2 = observer(&s, &d, 1);
    s.commit_historical_observer("next", &p2, &examined(&p2), &[observation("o2", &p2, &[0])])
        .unwrap();
    assert!(s
        .commit_historical_observer("batch", &p, &examined(&p), &records)
        .is_err());
    let rp2 = reflector(&s, &d, 1);
    s.commit_historical_reflector("r-next", &rp2, &[]).unwrap();
    assert!(s.commit_historical_reflector("r-batch", &rp, &rr).is_err());
    let p3 = observer(&s, &d, 1);
    assert!(s
        .commit_historical_observer(
            "reuse-id",
            &p3,
            &examined(&p3),
            &[observation("r", &p3, &[0])]
        )
        .is_err());
}

#[test]
fn finite_reflector_cut_ignores_new_observer_results_and_rejects_wrong_parents() {
    let (_dir, mut s) = fixture();
    let d = sealed(&mut s, "import", &entries());
    let p = observer(&s, &d, 1);
    let rs: Vec<_> = (0..64)
        .map(|n| observation(&format!("o{n}"), &p, &[0]))
        .collect();
    s.commit_historical_observer("o", &p, &examined(&p), &rs)
        .unwrap();
    assert!(s
        .prepare_historical_reflector(&d, 65, MAX_REFLECTOR_INPUT_BYTES)
        .is_err());
    assert!(s.prepare_historical_reflector(&d, 64, 1).is_err());
    let rp = reflector(&s, &d, 64);
    assert_eq!(rp.observations.len(), 64);
    let byte_page = s
        .prepare_historical_reflector(&d, 64, 8192)
        .unwrap()
        .unwrap();
    assert!(byte_page.observations.len() < 64);
    assert!(serde_json::to_vec(&byte_page).unwrap().len() <= 8192);
    // Historical prepared work is not fenced by ordinary accepted capture/progress.
    seed_live(&mut s);
    let p2 = observer(&s, &d, 1);
    s.commit_historical_observer("o2", &p2, &examined(&p2), &[observation("new", &p2, &[0])])
        .unwrap();
    let o_saved = progress(&s, &d, Stage::Observer);
    for field in [
        "omit", "reorder", "body", "digest", "upper", "frontier", "foreign",
    ] {
        let mut changed = rp.clone();
        match field {
            "omit" => {
                changed.observations.pop();
            }
            "reorder" => changed.observations.swap(0, 1),
            "body" => changed.observations[0].record.text = "changed".into(),
            "digest" => changed.observations[0].header.payload_digest = "0".repeat(64),
            "upper" => changed.upper_observer_revision = 999,
            "frontier" => changed.after = Some(changed.observations[0].header.coordinate),
            _ => changed.descriptor.import_id = "foreign".into(),
        }
        assert!(
            s.commit_historical_reflector("bad", &changed, &[]).is_err(),
            "{field}"
        );
    }
    for parents in [
        vec!["missing"],
        vec!["new"],
        vec!["o0", "o0"],
        vec!["ordinary-live"],
    ] {
        assert!(s
            .commit_historical_reflector("bad", &rp, &[reflection("r", &parents)])
            .is_err());
    }
    assert!(s
        .commit_historical_reflector("bad", &rp, &[observation("wrong-kind", &p, &[0])])
        .is_err());
    assert_eq!(progress(&s, &d, Stage::Observer), o_saved);
    assert_eq!(progress(&s, &d, Stage::Reflector).revision, 0);
    s.commit_historical_reflector("good", &rp, &[reflection("r", &["o0", "o63"])])
        .unwrap();
    let next = reflector(&s, &d, 64);
    assert_eq!(next.observations.len(), 1);
    assert_eq!(next.observations[0].record.id, "new");
    assert_eq!(next.observations[0].header.coordinate.stage_revision, 2);
    assert_eq!(progress(&s, &d, Stage::Observer), o_saved);
}

#[test]
fn failed_inserts_dispositions_and_checkpoints_roll_back_both_stages() {
    for operation in [
        "progress-init",
        "observation",
        "disposition",
        "observer-checkpoint",
        "reflection",
        "reflector-checkpoint",
        "reflector-examination",
    ] {
        let (dir, mut s) = fixture();
        if operation == "progress-init" {
            let d = descriptor(&s, "import", &entries());
            db(&dir).execute_batch("CREATE TRIGGER obstruction BEFORE INSERT ON historical_progress WHEN NEW.stage='reflector' BEGIN SELECT RAISE(IGNORE); END").unwrap();
            assert!(s.begin_historical_import(&d).is_err());
            assert_eq!(intake_counts(&dir), (0, 0));
            assert_eq!(historical_counts(&dir), vec![0, 0, 0]);
            continue;
        }
        let d = sealed(&mut s, "import", &entries());
        let p = observer(&s, &d, 16);
        let is_reflector = operation.starts_with("reflect");
        if is_reflector {
            s.commit_historical_observer(
                "o",
                &p,
                &examined(&p),
                &[observation("o", &p, &[0]), observation("other", &p, &[1])],
            )
            .unwrap();
        }
        let o = progress(&s, &d, Stage::Observer);
        let r = progress(&s, &d, Stage::Reflector);
        let counts = historical_counts(&dir);
        let sql = match operation {
            "observation" => "CREATE TRIGGER obstruction BEFORE INSERT ON historical_records WHEN NEW.append_ordinal=1 BEGIN SELECT RAISE(ABORT,'blocked'); END",
            "disposition" => "CREATE TRIGGER obstruction BEFORE INSERT ON historical_dispositions WHEN NEW.ordinal=1 BEGIN SELECT RAISE(IGNORE); END",
            "observer-checkpoint" => "CREATE TRIGGER obstruction BEFORE UPDATE ON historical_progress WHEN NEW.stage='observer' BEGIN SELECT RAISE(IGNORE); END",
            "reflection" => "CREATE TRIGGER obstruction BEFORE INSERT ON historical_records WHEN NEW.kind=1 AND NEW.append_ordinal=1 BEGIN SELECT RAISE(ABORT,'blocked'); END",
            "reflector-examination" => "CREATE TRIGGER obstruction BEFORE UPDATE OF first_reflector_revision ON historical_records WHEN NEW.id='other' BEGIN SELECT RAISE(IGNORE); END",
            _ => "CREATE TRIGGER obstruction BEFORE UPDATE ON historical_progress WHEN NEW.stage='reflector' BEGIN SELECT RAISE(IGNORE); END",
        };
        db(&dir).execute_batch(sql).unwrap();
        if is_reflector {
            let rp = reflector(&s, &d, 64);
            assert!(s
                .commit_historical_reflector(
                    "bad",
                    &rp,
                    &[reflection("r0", &["o"]), reflection("r1", &["o"])]
                )
                .is_err());
        } else {
            assert!(s
                .commit_historical_observer(
                    "bad",
                    &p,
                    &examined(&p),
                    &[observation("o0", &p, &[0]), observation("o1", &p, &[1])]
                )
                .is_err());
        }
        assert_eq!(progress(&s, &d, Stage::Observer), o, "{operation}");
        assert_eq!(progress(&s, &d, Stage::Reflector), r, "{operation}");
        assert_eq!(historical_counts(&dir), counts, "{operation}");
        assert_eq!(db(&dir).query_row("SELECT count(*) FROM historical_records WHERE first_reflector_revision IS NOT NULL", [], |r| r.get::<_, i64>(0)).unwrap(), 0, "{operation}");
        assert_eq!(s.revision().unwrap(), 0);
    }
}

#[test]
fn bounded_metadata_first_body_binding_and_corruption_refusal() {
    let (dir, mut s) = fixture();
    let d = sealed(&mut s, "import", &entries());
    let p = observer(&s, &d, 1);
    s.commit_historical_observer("o", &p, &examined(&p), &[observation("o", &p, &[0])])
        .unwrap();
    let page = s
        .read_historical_record_headers(&d, RecordKind::Observation, None, None, 1)
        .unwrap();
    let header = &page.headers[0];
    let body = s
        .read_historical_record_body(&d, &page.cut, header)
        .unwrap();
    assert_eq!(body.record.id, "o");
    assert!(!format!("{body:?}").contains("historical observation"));
    for field in ["digest", "span", "coordinate", "bytes", "kind", "reflected"] {
        let mut changed = header.clone();
        match field {
            "digest" => changed.payload_digest = "0".repeat(64),
            "span" => changed.span.end_ordinal = 2,
            "coordinate" => changed.coordinate.append_ordinal = 1,
            "bytes" => changed.encoded_bytes += 1,
            "kind" => changed.kind = RecordKind::Reflection,
            _ => changed.reflected = true,
        }
        assert!(
            s.read_historical_record_body(&d, &page.cut, &changed)
                .is_err(),
            "{field}"
        );
    }
    let mut bad_cut = page.cut.clone();
    bad_cut.observer_revision = 0;
    assert!(s.read_historical_record_body(&d, &bad_cut, header).is_err());
    for n in [0, 65] {
        assert!(s
            .read_historical_record_headers(&d, RecordKind::Observation, None, None, n)
            .is_err());
    }
    let rp = reflector(&s, &d, 64);
    s.commit_historical_reflector("r", &rp, &[reflection("r", &["o"])])
        .unwrap();
    // Older exact header/cut remains valid after independent later stage progress.
    assert_eq!(
        s.read_historical_record_body(&d, &page.cut, header)
            .unwrap(),
        body
    );
    let current = s
        .read_historical_record_headers(&d, RecordKind::Observation, None, None, 1)
        .unwrap();
    assert!(current.headers[0].reflected);
    assert!(s
        .read_historical_record_body(&d, &current.cut, header)
        .is_err());
    let refl = s
        .read_historical_record_headers(&d, RecordKind::Reflection, None, None, 1)
        .unwrap();
    assert_eq!(
        s.read_historical_record_body(&d, &refl.cut, &refl.headers[0])
            .unwrap()
            .header
            .span,
        header.span
    );
    // Metadata reads survive same-sized corrupt bodies and corrupt sources/parents.
    db(&dir).execute_batch("UPDATE historical_records SET payload=replace(payload,'historical observation','xxxxxxxxxx observation') WHERE id='o'; UPDATE historical_entries SET raw_json='not json',native_metadata='not json'").unwrap();
    assert_eq!(
        s.read_historical_record_headers(&d, RecordKind::Observation, None, None, 1)
            .unwrap(),
        current
    );
    assert!(s
        .read_historical_record_body(&d, &page.cut, header)
        .is_err());
    assert!(s
        .prepare_historical_reflector(&d, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .is_none());
    assert_eq!(progress(&s, &d, Stage::Observer).revision, 1);
}

#[test]
fn stage_records_are_invisible_reset_retains_and_retirement_revokes() {
    let (dir, mut s) = fixture();
    seed_live(&mut s);
    let ordinary = s.read_projection_state().unwrap();
    let rev = s.revision().unwrap();
    let d = sealed(&mut s, "import", &entries());
    let p = observer(&s, &d, 16);
    s.commit_historical_observer("o", &p, &examined(&p), &[observation("o", &p, &[1])])
        .unwrap();
    let rp = reflector(&s, &d, 64);
    s.commit_historical_reflector("r", &rp, &[reflection("r", &["o"])])
        .unwrap();
    assert_eq!(s.get("o").unwrap(), None);
    assert_eq!(s.get("r").unwrap(), None);
    assert_eq!(s.revision().unwrap(), rev);
    assert_eq!(s.read_projection_state().unwrap(), ordinary);
    for t in [
        "records",
        "sources",
        "edges",
        "source_bindings",
        "record_positions",
        "vectors",
        "projection_manifests",
    ] {
        assert_eq!(
            db(&dir)
                .query_row(&format!("SELECT count(*) FROM {t}"), [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            0,
            "{t}"
        );
    }
    let o = progress(&s, &d, Stage::Observer);
    let r = progress(&s, &d, Stage::Reflector);
    let page = s
        .read_historical_record_headers(&d, RecordKind::Observation, None, None, 64)
        .unwrap();
    MemoryStore::reset_locator(&dir.path().join("memory.sqlite"), &locator()).unwrap();
    assert_eq!(progress(&s, &d, Stage::Observer), o);
    assert_eq!(progress(&s, &d, Stage::Reflector), r);
    assert_eq!(
        s.read_historical_record_headers(&d, RecordKind::Observation, None, None, 64)
            .unwrap(),
        page
    );
    let mut old =
        MemoryStore::open_managed(&dir.path().join("memory.sqlite"), s.scope().clone()).unwrap();
    s.retire().unwrap();
    assert_eq!(historical_counts(&dir), vec![0, 0, 0]);
    assert_eq!(intake_counts(&dir), (0, 0));
    assert_eq!(
        old.read_historical_stage_progress(&d, Stage::Observer),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(
        old.prepare_historical_observer(&d, 16, MAX_HISTORICAL_PAGE_BYTES),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(
        old.prepare_historical_reflector(&d, 64, MAX_REFLECTOR_INPUT_BYTES),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(
        old.read_historical_record_body(&d, &page.cut, &page.headers[0]),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(
        old.commit_historical_observer("o", &p, &examined(&p), &[]),
        Err(StoreError::RetiredScope)
    );
    assert_eq!(
        old.commit_historical_reflector("r", &rp, &[]),
        Err(StoreError::RetiredScope)
    );
}

#[test]
fn exact_old_reflector_cuts_survive_later_clean_empty_commits_and_reopen() {
    let (dir, mut s) = fixture();
    let d = sealed(&mut s, "import", &entries());
    let p = observer(&s, &d, 16);
    let records: Vec<_> = (0..3)
        .map(|n| observation(&format!("o{n}"), &p, &[n]))
        .collect();
    s.commit_historical_observer("o", &p, &examined(&p), &records)
        .unwrap();
    let first = reflector(&s, &d, 1);
    s.commit_historical_reflector("r1", &first, &[]).unwrap();
    let old = s
        .read_historical_record_headers(&d, RecordKind::Observation, None, None, 64)
        .unwrap();
    assert_eq!(old.cut.reflector_revision, 1);
    assert_eq!(
        old.cut.reflected_after,
        Some(HistoricalCoordinate {
            stage_revision: 1,
            append_ordinal: 0
        })
    );
    assert_eq!(
        old.headers.iter().map(|h| h.reflected).collect::<Vec<_>>(),
        vec![true, false, false]
    );
    let second = reflector(&s, &d, 64);
    s.commit_historical_reflector("r2", &second, &[]).unwrap();
    let current = s
        .read_historical_record_headers(&d, RecordKind::Observation, None, None, 64)
        .unwrap();
    assert_eq!(current.cut.reflector_revision, 2);
    assert_eq!(
        current.cut.reflected_after,
        Some(HistoricalCoordinate {
            stage_revision: 1,
            append_ordinal: 2
        })
    );
    assert!(current.headers.iter().all(|h| h.reflected));
    let scope = s.scope().clone();
    drop(s);
    let s = MemoryStore::open_managed_read_only(&dir.path().join("memory.sqlite"), scope).unwrap();
    assert_eq!(
        s.read_historical_record_headers(&d, RecordKind::Observation, Some(&old.cut), None, 64)
            .unwrap(),
        old
    );
    for h in &old.headers {
        assert_eq!(
            s.read_historical_record_body(&d, &old.cut, h)
                .unwrap()
                .record,
            records[h.coordinate.append_ordinal]
        );
    }
    for (revision, frontier) in [
        (1, current.cut.reflected_after),
        (2, old.cut.reflected_after),
    ] {
        let mixed = HistoricalRecordCut {
            reflector_revision: revision,
            reflected_after: frontier,
            ..old.cut.clone()
        };
        assert_eq!(
            s.read_historical_record_headers(&d, RecordKind::Observation, Some(&mixed), None, 64),
            Err(StoreError::ReadBindingMismatch)
        );
        assert_eq!(
            s.read_historical_record_body(&d, &mixed, &old.headers[0]),
            Err(StoreError::ReadBindingMismatch)
        );
    }
    let c = db(&dir);
    let revisions: Vec<i64> = c
        .prepare("SELECT first_reflector_revision FROM historical_records ORDER BY append_ordinal")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .map(Result::unwrap)
        .collect();
    assert_eq!(revisions, vec![1, 2, 2]);
    // Current checkpoint consistency is checked from scalar metadata, too.
    for sql in [
        "UPDATE historical_records SET first_reflector_revision=NULL WHERE id='o1'",
        "UPDATE historical_records SET first_reflector_revision=2 WHERE id='o0'",
        "UPDATE historical_records SET first_reflector_revision=3 WHERE id='o2'",
        "UPDATE historical_records SET first_reflector_revision=1 WHERE id='o2'",
    ] {
        c.execute_batch(sql).unwrap();
        assert_eq!(
            s.read_historical_stage_progress(&d, Stage::Reflector),
            Err(StoreError::InvalidStoredData),
            "{sql}"
        );
        c.execute_batch("UPDATE historical_records SET first_reflector_revision=CASE id WHEN 'o0' THEN 1 ELSE 2 END").unwrap();
    }
}

#[test]
fn header_continuations_and_restarts_keep_the_saved_cut() {
    let (_dir, mut s) = fixture();
    let d = sealed(&mut s, "import", &entries());
    let p = observer(&s, &d, 1);
    s.commit_historical_observer(
        "o1",
        &p,
        &examined(&p),
        &[observation("a", &p, &[0]), observation("b", &p, &[0])],
    )
    .unwrap();
    let first = s
        .read_historical_record_headers(&d, RecordKind::Observation, None, None, 1)
        .unwrap();
    let rp = reflector(&s, &d, 1);
    s.commit_historical_reflector("r1", &rp, &[reflection("r", &["a"])])
        .unwrap();
    let p = observer(&s, &d, 1);
    s.commit_historical_observer("o2", &p, &examined(&p), &[observation("new", &p, &[0])])
        .unwrap();
    let rp = reflector(&s, &d, 64);
    s.commit_historical_reflector("r2", &rp, &[]).unwrap();
    let continuation = s
        .read_historical_record_headers(
            &d,
            RecordKind::Observation,
            Some(&first.cut),
            first.next,
            64,
        )
        .unwrap();
    assert_eq!(continuation.cut, first.cut);
    assert_eq!(
        continuation
            .headers
            .iter()
            .map(|h| h.id.as_str())
            .collect::<Vec<_>>(),
        vec!["b"]
    );
    assert!(!continuation.headers[0].reflected);
    let restart = s
        .read_historical_record_headers(&d, RecordKind::Observation, Some(&first.cut), None, 64)
        .unwrap();
    assert_eq!(
        restart.headers,
        [first.headers.clone(), continuation.headers.clone()].concat()
    );
    assert_eq!(
        s.read_historical_record_headers(&d, RecordKind::Observation, None, first.next, 1),
        Err(StoreError::InvalidCursor)
    );
    let current = s
        .read_historical_record_headers(&d, RecordKind::Observation, None, None, 64)
        .unwrap();
    assert_eq!(
        current
            .headers
            .iter()
            .map(|h| h.id.as_str())
            .collect::<Vec<_>>(),
        vec!["a", "b", "new"]
    );
    assert!(current.headers.iter().all(|h| h.reflected));
    for after in [
        HistoricalCoordinate {
            stage_revision: 0,
            append_ordinal: 0,
        },
        HistoricalCoordinate {
            stage_revision: 1,
            append_ordinal: 63,
        },
        current.headers[2].coordinate,
    ] {
        assert_eq!(
            s.read_historical_record_headers(
                &d,
                RecordKind::Observation,
                Some(&first.cut),
                Some(after),
                1
            ),
            Err(StoreError::InvalidCursor)
        );
    }
    assert!(s
        .read_historical_record_headers(&d, RecordKind::Reflection, Some(&first.cut), None, 64)
        .unwrap()
        .headers
        .is_empty());
    assert_eq!(
        s.read_historical_record_headers(
            &d,
            RecordKind::Reflection,
            Some(&first.cut),
            first.next,
            1
        ),
        Err(StoreError::InvalidCursor)
    );
    let mut foreign = d.clone();
    foreign.scope.session_id = "foreign".into();
    assert!(s
        .read_historical_record_headers(
            &foreign,
            RecordKind::Observation,
            Some(&first.cut),
            None,
            1
        )
        .is_err());
    let mut inconsistent = d.clone();
    inconsistent.snapshot_digest = "0".repeat(64);
    assert!(s
        .read_historical_record_headers(
            &inconsistent,
            RecordKind::Observation,
            Some(&first.cut),
            None,
            1
        )
        .is_err());
}

#[test]
fn older_schemas_including_twenty_two_are_refused_without_mutation_and_current_reopens() {
    assert_eq!(SCHEMA_VERSION, 23);
    for version in [14, 16, 17, 18, 19, 20, 21, 22] {
        let (dir, s) = fixture();
        let scope = s.scope().clone();
        let path = dir.path().join("memory.sqlite");
        drop(s);
        let s = MemoryStore::open_managed(&path, scope.clone()).unwrap();
        assert_eq!(
            db(&dir)
                .pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
                .unwrap(),
            SCHEMA_VERSION
        );
        drop(s);
        let c = db(&dir);
        c.execute_batch("DROP INDEX maintenance_batches_trigger;")
            .unwrap();
        if version < 22 {
            c.execute_batch("DROP TABLE delivery_order;").unwrap();
        }
        if version < 21 {
            c.execute_batch("ALTER TABLE historical_entries DROP COLUMN raw_json_bytes;")
                .unwrap();
        }
        if version < 20 {
            c.execute_batch("DROP TRIGGER accepted_capture_immutable; DROP TABLE accepted_receipts; DROP TABLE accepted_activations; DROP INDEX captured_delivery_metadata;").unwrap();
        }
        if version == 16 || version == 17 {
            c.execute_batch("DROP TABLE accepted_owner_outputs;")
                .unwrap();
        }
        if version == 16 {
            // Synthetic actual pre-Reflector shape, not just a version stamp.
            c.execute_batch(
                "DROP TABLE owner_reflector_examinations;
                DROP TABLE owner_reflector_progress;
                ALTER TABLE historical_owner_outputs DROP COLUMN encoded_bytes;",
            )
            .unwrap();
        }
        c.pragma_update(None, "user_version", version).unwrap();
        drop(c);
        let bytes = std::fs::read(&path).unwrap();
        assert!(matches!(
            MemoryStore::acquire(&path, &locator(), None),
            Err(StoreError::UnsupportedSchema { version: v }) if v == version
        ));
        assert!(matches!(
            MemoryStore::open_managed(&path, scope.clone()),
            Err(StoreError::UnsupportedSchema { version: v }) if v == version
        ));
        assert!(matches!(
            MemoryStore::open_managed_read_only(&path, scope),
            Err(StoreError::UnsupportedSchema { version: v }) if v == version
        ));
        assert_eq!(
            MemoryStore::reset_locator(&path, &locator()),
            Err(StoreError::UnsupportedSchema { version })
        );
        assert_eq!(
            MemoryStore::retire_locator(&path, &locator()),
            Err(StoreError::UnsupportedSchema { version })
        );
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}

#[test]
fn record_citations_verify_metadata_without_hydrating_original_json() {
    let (dir, mut s) = fixture();
    let raw = format!("{{\"large\":\"{}\"}}", "x".repeat(1_500_000));
    let d = sealed(&mut s, "import", &[entry("large", &raw)]);
    let p = observer(&s, &d, 1);
    s.commit_historical_observer("o", &p, &examined(&p), &[observation("o", &p, &[0])])
        .unwrap();
    let page = s
        .read_historical_record_headers(&d, RecordKind::Observation, None, None, 1)
        .unwrap();
    let original = s
        .read_historical_record_body(&d, &page.cut, &page.headers[0])
        .unwrap();
    let prepared = reflector(&s, &d, 1);
    db(&dir)
        .execute_batch("UPDATE historical_entries SET raw_json='not json'")
        .unwrap();
    assert_eq!(
        s.read_historical_record_body(&d, &page.cut, &page.headers[0])
            .unwrap(),
        original
    );
    assert_eq!(reflector(&s, &d, 1), prepared);
    assert!(s
        .read_sealed_historical_entries(&d, 0, 1, MAX_HISTORICAL_PAGE_BYTES)
        .is_err());
    let c = db(&dir);
    let saved: (String, String, String, String) = c
        .query_row(
            "SELECT native_metadata,native_entry_id,event_digest,source_id FROM historical_entries",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap();
    for sql in [
        "UPDATE historical_entries SET event_digest=printf('%064d',0)",
        "UPDATE historical_entries SET source_id='historical:invalid'",
        "UPDATE historical_entries SET native_entry_id='changed'",
        "UPDATE historical_entries SET native_metadata='{}'",
        "UPDATE historical_entries SET native_metadata=replace(native_metadata,'-123','-124')",
        "UPDATE historical_dispositions SET disposition='runtime_bookkeeping'",
        "UPDATE historical_dispositions SET observer_revision=2",
    ] {
        c.execute_batch(sql).unwrap();
        assert!(
            s.read_historical_record_body(&d, &page.cut, &page.headers[0])
                .is_err(),
            "{sql}"
        );
        assert!(
            s.prepare_historical_reflector(&d, 1, MAX_REFLECTOR_INPUT_BYTES)
                .is_err(),
            "{sql}"
        );
        c.execute("UPDATE historical_entries SET native_metadata=?1,native_entry_id=?2,event_digest=?3,source_id=?4", rusqlite::params![saved.0,saved.1,saved.2,saved.3]).unwrap();
        c.execute_batch(
            "UPDATE historical_dispositions SET disposition='examined',observer_revision=1",
        )
        .unwrap();
    }
}

#[test]
fn missing_corrupt_progress_is_not_initialized_on_reopen_or_read() {
    for defect in ["missing", "cursor", "result", "id", "digest", "accounting"] {
        let (dir, mut s) = fixture();
        let d = sealed(&mut s, "import", &entries());
        let p = observer(&s, &d, 1);
        s.commit_historical_observer("o", &p, &examined(&p), &[])
            .unwrap();
        let sql = match defect {
            "missing" => "DELETE FROM historical_progress WHERE stage='reflector'",
            "cursor" => "UPDATE historical_progress SET cursor='{}' WHERE stage='observer'",
            "result" => "UPDATE historical_progress SET last_result='{}' WHERE stage='observer'",
            "id" => "UPDATE historical_progress SET last_batch_id='' WHERE stage='observer'",
            "digest" => {
                "UPDATE historical_progress SET last_batch_digest='broken' WHERE stage='observer'"
            }
            _ => "DELETE FROM historical_dispositions",
        };
        db(&dir).execute_batch(sql).unwrap();
        let counts = historical_counts(&dir);
        let scope = s.scope().clone();
        drop(s);
        let mut s = MemoryStore::open_managed(&dir.path().join("memory.sqlite"), scope).unwrap();
        assert!(
            s.read_historical_stage_progress(&d, Stage::Observer)
                .is_err(),
            "{defect}"
        );
        assert!(s
            .prepare_historical_observer(&d, 16, MAX_HISTORICAL_PAGE_BYTES)
            .is_err());
        assert!(s
            .prepare_historical_reflector(&d, 64, MAX_REFLECTOR_INPUT_BYTES)
            .is_err());
        assert!(s.begin_historical_import(&d).is_err());
        assert_eq!(historical_counts(&dir), counts);
    }
}
