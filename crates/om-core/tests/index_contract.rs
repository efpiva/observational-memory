use om_core::{admission::*, index::*, records::*, store::*};
use rusqlite::{params, Connection};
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
fn capture(s: &mut MemoryStore) {
    let scope = s.scope();
    let anchor = AdmissionAnchor {
        agent_id: scope.agent_id.clone(),
        native_store_id: scope.native_store_id.clone(),
        session_key: scope.session_key.clone(),
        session_id: scope.session_id.clone(),
        native_generation: scope.native_generation.clone(),
        entry_id: "native-user".into(),
        sequence: None,
        effective_parent_id: None,
        message_position: None,
        idempotency_key: None,
    };
    let messages = "[{\"role\":\"user\",\"content\":\"protected capture\"}]";
    let target = AdmissionTarget {
        advancement_id: "accepted".into(),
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
            value: digest("om-delivered-messages-json-v1", messages.as_bytes())
                .split(":")
                .last()
                .unwrap()
                .into(),
        },
    };
    s.capture_turn(&target, CAPTURE_FORMAT, messages).unwrap();
}
fn db(d: &TempDir) -> Connection {
    Connection::open(d.path().join("memory.sqlite")).unwrap()
}
fn observation(id: &str) -> MemoryRecord {
    MemoryRecord {
        id: id.into(),
        text: "protected memory café".into(),
        metadata: RecordMetadata {
            source_time: EvidenceTime::Unknown,
            event_time: EvidenceTime::Unknown,
            importance: Importance::High,
            proposed_classification: Classification::NotConfigured,
            admitted_classification: Classification::NotConfigured,
            policy_revision: None,
            explanation: None,
        },
        derivation: Derivation::Observation {
            sources: vec![SourceReference {
                entry_id: "source".into(),
                content_digest: "digest".into(),
                parent_entry_id: None,
                sequence: None,
                timestamp: EvidenceTime::Unknown,
            }],
        },
    }
}
fn digest(domain: &str, bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(domain.as_bytes());
    h.update([0]);
    h.update(bytes);
    format!("{domain}-sha256:{:x}", h.finalize())
}
fn space() -> VectorSpace {
    VectorSpace {
        format_version: 1,
        protocol: VECTOR_PROTOCOL.into(),
        provider: "synthetic".into(),
        model: "model".into(),
        profile_version: "operator-v1".into(),
        dimensions: 2,
        endpoint_digest: digest(
            "om-embedding-endpoint-v1",
            b"https://example.invalid/v1/embeddings",
        ),
        text_recipe: VECTOR_TEXT_RECIPE.into(),
    }
}
fn header(s: &MemoryStore, id: &str) -> RecordHeader {
    s.read_record_header(id, None, MAX_RECORD_HEADER_BYTES)
        .unwrap()
        .header
        .unwrap()
}
fn item(s: &MemoryStore, id: &str, values: &[f64]) -> VectorInput {
    VectorInput {
        header: header(s, id),
        input_digest: digest("om-embedding-input-v1", b"\"protected memory caf\xc3\xa9\""),
        values: values.into(),
    }
}
fn range(
    s: &MemoryStore,
    after: Option<&RecordHeader>,
    cut: Option<u64>,
    limit: usize,
) -> Result<RecordHeaderPage, StoreError> {
    s.read_record_headers(after, cut, limit, MAX_INDEX_OUTPUT_BYTES)
}
fn rank(s: &MemoryStore, headers: &[RecordHeader], cut: u64) -> Result<VectorRanking, StoreError> {
    s.rank_vectors(
        &space(),
        &[1.0, 0.0],
        headers,
        cut,
        32,
        MAX_INDEX_OUTPUT_BYTES,
    )
}
#[test]
fn vector_metadata_presence_is_ordered_cut_scoped_and_body_independent() {
    let (d, mut s) = fixture();
    s.append(0, &[observation("a"), observation("b")]).unwrap();
    let a = item(&s, "a", &[1.0, 0.0]);
    let b = header(&s, "b");
    let headers = [b.clone(), a.header.clone()];
    s.put_vectors(&space(), &[a.clone()]).unwrap();
    let read = |s: &MemoryStore, cut| {
        s.read_vector_metadata(&space(), &headers, cut, MAX_INDEX_OUTPUT_BYTES)
    };
    let old = read(&s, Some(1)).unwrap();
    assert_eq!(old.upper_revision, 1);
    assert!(old.entries.iter().all(|e| e.metadata.is_none()));
    let latest = read(&s, None).unwrap();
    assert_eq!(latest.upper_revision, 2);
    assert_eq!(
        latest
            .entries
            .iter()
            .map(|e| e.record_id.as_str())
            .collect::<Vec<_>>(),
        ["b", "a"]
    );
    assert!(latest.entries[0].metadata.is_none());
    let metadata = latest.entries[1].metadata.as_ref().unwrap();
    assert_eq!(metadata.payload_digest, a.header.payload_digest);
    assert_eq!(metadata.input_digest, a.input_digest);
    assert_eq!(metadata.created_revision, 2);
    assert_eq!(
        metadata.byte_digest,
        digest(
            "om-vector-bytes-v1",
            &[1.0_f64.to_le_bytes(), 0.0_f64.to_le_bytes()].concat()
        )
    );
    let mut other = space();
    other.model.push('x');
    assert!(s
        .read_vector_metadata(&other, &headers, None, MAX_INDEX_OUTPUT_BYTES)
        .unwrap()
        .entries
        .iter()
        .all(|e| e.metadata.is_none()));
    // Correct length/type but invalid checksum/numbers remains metadata presence.
    corrupt(&d, "UPDATE vectors SET vector_bytes=zeroblob(16); UPDATE records SET payload='invalid'; UPDATE sources SET binding='invalid'");
    assert_eq!(read(&s, None).unwrap(), latest);
    assert!(rank(&s, &[a.header.clone()], 2).is_err());
    assert!(s.put_vectors(&space(), &[a.clone()]).is_err());
    let n = serde_json::to_vec(&latest).unwrap().len();
    assert_eq!(
        s.read_vector_metadata(&space(), &headers, None, n).unwrap(),
        latest
    );
    assert_eq!(
        s.read_vector_metadata(&space(), &headers, None, n - 1)
            .unwrap_err(),
        large()
    );
    assert_eq!(format!("{:?}", latest), "VectorMetadataPage(<protected>)");
    let scope = s.scope().clone();
    drop(s);
    let ro = MemoryStore::open_managed_read_only(&d.path().join("memory.sqlite"), scope).unwrap();
    let before = std::fs::read(d.path().join("memory.sqlite")).unwrap();
    let c = db(&d);
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert_eq!(read(&ro, None).unwrap(), latest);
    c.execute_batch("ROLLBACK").unwrap();
    assert_eq!(
        std::fs::read(d.path().join("memory.sqlite")).unwrap(),
        before
    );
    MemoryStore::reset_locator(&d.path().join("memory.sqlite"), &locator()).unwrap();
    assert_eq!(read(&ro, None).unwrap().entries, latest.entries);
    MemoryStore::retire_locator(&d.path().join("memory.sqlite"), &locator()).unwrap();
    assert!(read(&ro, None).is_err());
}

#[test]
fn vector_metadata_validates_all_headers_bounds_and_corrupt_metadata() {
    let (d, mut s) = fixture();
    s.append(0, &[observation("a"), observation("b")]).unwrap();
    let a = item(&s, "a", &[1.0, 0.0]);
    let b = header(&s, "b");
    s.put_vectors(&space(), &[a.clone()]).unwrap();
    for (headers, cut, max) in [
        (vec![], None, MAX_INDEX_OUTPUT_BYTES),
        (vec![a.header.clone(); 129], None, MAX_INDEX_OUTPUT_BYTES),
        (vec![a.header.clone(); 2], None, MAX_INDEX_OUTPUT_BYTES),
        (vec![a.header.clone()], Some(0), MAX_INDEX_OUTPUT_BYTES),
        (vec![a.header.clone()], Some(3), MAX_INDEX_OUTPUT_BYTES),
        (vec![a.header.clone()], None, 0),
        (vec![a.header.clone()], None, MAX_INDEX_OUTPUT_BYTES + 1),
    ] {
        assert!(s
            .read_vector_metadata(&space(), &headers, cut, max)
            .is_err());
    }
    let mut foreign = b.clone();
    foreign.scope.session_id.push('x');
    assert!(s
        .read_vector_metadata(&space(), &[foreign], None, MAX_INDEX_OUTPUT_BYTES)
        .is_err());
    corrupt(&d, "UPDATE vectors SET byte_digest='bad'");
    let mut absent = b.clone();
    absent.id = "absent".into();
    assert_eq!(
        s.read_vector_metadata(
            &space(),
            &[a.header.clone(), absent],
            None,
            MAX_INDEX_OUTPUT_BYTES
        )
        .unwrap_err(),
        StoreError::ReadBindingMismatch
    );
    // Preserve after-cut short circuit even for a corrupt later row.
    assert!(s
        .read_vector_metadata(
            &space(),
            &[a.header.clone()],
            Some(1),
            MAX_INDEX_OUTPUT_BYTES
        )
        .unwrap()
        .entries[0]
        .metadata
        .is_none());
    for mutation in [
        "byte_digest='bad'",
        "byte_digest=zeroblob(10000000)",
        "payload_digest='bad'",
        "payload_digest=zeroblob(10000000)",
        "input_digest='bad'",
        "input_digest=zeroblob(10000000)",
        "created_revision=0",
        "created_revision=1",
        "created_revision=99",
        "created_revision=1.5",
        "created_revision=zeroblob(10000000)",
        "vector_bytes='0123456789012345'",
        "vector_bytes=zeroblob(10000000)",
    ] {
        let (d, mut s) = fixture();
        s.append(0, &[observation("a")]).unwrap();
        let a = item(&s, "a", &[1.0, 0.0]);
        s.put_vectors(&space(), &[a.clone()]).unwrap();
        corrupt(&d, &format!("UPDATE vectors SET {mutation}"));
        assert_eq!(
            s.read_vector_metadata(&space(), &[a.header], None, MAX_INDEX_OUTPUT_BYTES)
                .unwrap_err(),
            StoreError::InvalidStoredData,
            "{mutation}"
        );
    }
}

fn counts(d: &TempDir) -> (i64, i64) {
    db(d)
        .query_row(
            "SELECT (SELECT count(*) FROM records),(SELECT count(*) FROM vectors)",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap()
}
fn corrupt(d: &TempDir, sql: &str) {
    db(d)
        .execute_batch(&format!("PRAGMA ignore_check_constraints=ON; {sql}"))
        .unwrap()
}
fn large() -> StoreError {
    StoreError::Validation(ValidationError::RequestTooLarge)
}

#[test]
fn metadata_fixed_cut_reopen_lower_bound_and_body_independence() {
    let (d, mut s) = fixture();
    assert_eq!(
        range(&s, None, None, 64).unwrap(),
        RecordHeaderPage {
            upper_revision: 0,
            headers: vec![],
            has_more: false
        }
    );
    s.append(0, &[observation("a"), observation("b")]).unwrap();
    let first = range(&s, None, None, 1).unwrap();
    assert_eq!(first.upper_revision, 1);
    assert!(first.has_more);
    assert_eq!(first.headers[0].id, "a");
    let anchor = first.headers[0].clone();
    let payload_page = s.list_records(None, 1).unwrap();
    s.append(1, &[observation("newer")]).unwrap();
    let scope = s.scope().clone();
    drop(s);
    let s = MemoryStore::open_managed_read_only(&d.path().join("memory.sqlite"), scope).unwrap();
    assert!(matches!(
        MemoryStore::open_managed(&d.path().join("memory.sqlite"), s.scope().clone())
            .unwrap()
            .list_records(payload_page.next_cursor.as_ref(), 1),
        Err(StoreError::InvalidCursor)
    ));
    corrupt(
        &d,
        "UPDATE records SET payload=hex(zeroblob(600000)); UPDATE sources SET binding='not-json'",
    );
    let before = std::fs::read(d.path().join("memory.sqlite")).unwrap();
    let next = range(&s, Some(&anchor), Some(1), 64).unwrap();
    assert_eq!(
        next.headers
            .iter()
            .map(|h| h.id.as_str())
            .collect::<Vec<_>>(),
        ["b"]
    );
    assert!(!next.has_more);
    assert_eq!(range(&s, None, Some(1), 64).unwrap().headers.len(), 2);
    assert_eq!(range(&s, None, None, 64).unwrap().headers.len(), 3);
    assert_eq!(
        std::fs::read(d.path().join("memory.sqlite")).unwrap(),
        before
    );
    // Caller-supplied valid late anchor is just an explicit lower bound.
    let late = header(&s, "newer");
    assert!(range(&s, Some(&late), Some(2), 64)
        .unwrap()
        .headers
        .is_empty());
}

#[test]
fn metadata_anchor_cut_bounds_and_validated_extra_probe_refuse() {
    let (d, mut s) = fixture();
    s.append(0, &[observation("a"), observation("b")]).unwrap();
    let h = header(&s, "a");
    assert!(range(&s, Some(&h), None, 1).is_err());
    for cut in [0, 2, u64::MAX] {
        assert!(range(&s, Some(&h), Some(cut), 1).is_err());
    }
    let mut bad = h.clone();
    bad.scope.session_id.push('x');
    assert_eq!(
        range(&s, Some(&bad), Some(1), 1).unwrap_err(),
        StoreError::Validation(ValidationError::InvalidScope)
    );
    for field in 0..5 {
        let mut bad = h.clone();
        match field {
            0 => bad.id = "absent".into(),
            1 => bad.payload_digest = digest("om-record-payload-v1", b"other"),
            2 => bad.append_ordinal = 1,
            3 => bad.kind = RecordKind::Reflection,
            _ => {
                bad.admitted_classification = Classification::Uncertain {
                    catalog_id: None,
                    label_ids: vec![],
                    basis: Some(ClassificationBasis::Inherited),
                    explanation: "reason".into(),
                }
            }
        };
        assert!(range(&s, Some(&bad), Some(1), 1).is_err());
    }
    for limit in [0, 65, usize::MAX] {
        assert!(range(&s, None, None, limit).is_err());
    }
    let page = range(&s, None, None, 1).unwrap();
    let n = serde_json::to_vec(&page).unwrap().len();
    assert_eq!(s.read_record_headers(None, None, 1, n).unwrap(), page);
    assert_eq!(
        s.read_record_headers(None, None, 1, n - 1).unwrap_err(),
        large()
    );
    for max in [0, MAX_INDEX_OUTPUT_BYTES + 1, usize::MAX] {
        assert!(s.read_record_headers(None, None, 1, max).is_err());
    }
    corrupt(
        &d,
        "UPDATE records SET admitted_classification='{}' WHERE id='b'",
    );
    assert_eq!(
        range(&s, None, None, 1).unwrap_err(),
        StoreError::InvalidStoredData
    );
    corrupt(&d, "UPDATE records SET created_revision=0 WHERE id='b'");
    assert_eq!(
        range(&s, Some(&h), Some(1), 1).unwrap_err(),
        StoreError::InvalidStoredData
    );
}

#[test]
fn vector_first_valid_wins_unrelated_arrivals_spaces_and_progress_independence() {
    let (d, mut s) = fixture();
    s.append(0, &[observation("a")]).unwrap();
    let a = item(&s, "a", &[1.0, 0.0]);
    let before = s.read_checkpoint().unwrap();
    s.append(1, &[observation("unrelated")]).unwrap();
    assert_eq!(
        s.put_vectors(&space(), &[a.clone()]).unwrap(),
        VectorPutOutcome {
            revision: 3,
            inserted: 1,
            existing: 0
        }
    );
    let stored: (Vec<u8>, String, i64) = db(&d)
        .query_row(
            "SELECT vector_bytes,byte_digest,created_revision FROM vectors",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(
        stored.0,
        [1.0f64.to_le_bytes(), 0.0f64.to_le_bytes()].concat()
    );
    assert_eq!(stored.1, digest("om-vector-bytes-v1", &stored.0));
    assert_eq!(stored.2, 3);
    let bytes = std::fs::read(d.path().join("memory.sqlite")).unwrap();
    let recomputed = VectorInput {
        values: vec![0.0, 1.0],
        ..a.clone()
    };
    assert_eq!(
        s.put_vectors(&space(), &[recomputed]).unwrap(),
        VectorPutOutcome {
            revision: 3,
            inserted: 0,
            existing: 1
        }
    );
    assert_eq!(
        std::fs::read(d.path().join("memory.sqlite")).unwrap(),
        bytes
    );
    assert_eq!(rank(&s, &[a.header.clone()], 3).unwrap().hits[0].score, 1.0);
    assert_eq!(s.read_checkpoint().unwrap(), before);
    let stage_rows: i64 = db(&d)
        .query_row(
            "SELECT count(*) FROM stage_progress WHERE revision!=0",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stage_rows, 0);
    for i in 0..5 {
        let mut other = space();
        match i {
            0 => other.model.push('x'),
            1 => other.profile_version.push('x'),
            2 => {
                other.endpoint_digest = digest("om-embedding-endpoint-v1", b"https://other.invalid")
            }
            3 => other.provider.push('x'),
            _ => other.dimensions = 1,
        };
        let mut input = a.clone();
        input.values = vec![1.0; other.dimensions];
        s.put_vectors(&other, &[input]).unwrap();
    }
    assert_eq!(counts(&d), (2, 6));
    let key = space().canonical().unwrap();
    assert!(!key.contains("example.invalid"));
    assert!(!key.contains("auth"));
    assert_eq!(space().canonical().unwrap(), key);
}

#[test]
fn put_is_atomic_for_entire_batch_and_conflicting_binding_never_replaces() {
    let (d, mut s) = fixture();
    s.append(0, &[observation("a"), observation("b")]).unwrap();
    let a = item(&s, "a", &[1.0, 0.0]);
    let b = item(&s, "b", &[0.0, 1.0]);
    for case in 0..4 {
        let mut bad = b.clone();
        match case {
            0 => bad.header.id = "absent".into(),
            1 => bad.values = vec![0.0, 0.0],
            2 => bad.input_digest = "bad".into(),
            _ => bad.header.payload_digest = digest("om-record-payload-v1", b"other"),
        };
        assert!(s.put_vectors(&space(), &[a.clone(), bad]).is_err());
        assert_eq!(counts(&d).1, 0);
        assert_eq!(s.revision().unwrap(), 1);
    }
    s.put_vectors(&space(), &[b.clone()]).unwrap();
    let mut bad = b.clone();
    bad.input_digest = digest("om-embedding-input-v1", b"changed");
    assert_eq!(
        s.put_vectors(&space(), &[a.clone(), bad]).unwrap_err(),
        StoreError::Validation(ValidationError::VectorBindingConflict)
    );
    assert_eq!(counts(&d).1, 1);
    assert_eq!(s.revision().unwrap(), 2);
    let result = s.put_vectors(&space(), &[a, b]).unwrap();
    assert_eq!(
        result,
        VectorPutOutcome {
            revision: 3,
            inserted: 1,
            existing: 1
        }
    );
    // A real SQLite failure after the first INSERT also rolls the whole write back.
    s.append(3, &[observation("c"), observation("d")]).unwrap();
    db(&d).execute_batch("CREATE TRIGGER reject_d BEFORE INSERT ON vectors WHEN NEW.record_id='d' BEGIN SELECT RAISE(ABORT,'protected'); END;").unwrap();
    let c = item(&s, "c", &[1.0, 0.0]);
    let dd = item(&s, "d", &[1.0, 0.0]);
    assert!(s.put_vectors(&space(), &[c, dd]).is_err());
    assert_eq!(counts(&d).1, 2);
    assert_eq!(s.revision().unwrap(), 4);
}

#[test]
fn exact_cosine_ties_extremes_and_f64_precision() {
    let (_d, mut s) = fixture();
    s.append(
        0,
        &[
            observation("z-first"),
            observation("a-second"),
            observation("orthogonal"),
            observation("orthogonal-positive"),
            observation("opposite"),
            observation("near"),
        ],
    )
    .unwrap();
    let inputs = vec![
        item(&s, "z-first", &[f64::MAX, 0.0]),
        item(&s, "a-second", &[f64::from_bits(1), 0.0]),
        item(&s, "orthogonal", &[-0.0, -f64::MAX]),
        item(&s, "orthogonal-positive", &[0.0, f64::MAX]),
        item(&s, "opposite", &[-f64::MAX, 0.0]),
        item(&s, "near", &[1.0, 1e-5]),
    ];
    s.put_vectors(&space(), &inputs).unwrap();
    let headers = inputs
        .iter()
        .rev()
        .map(|i| i.header.clone())
        .collect::<Vec<_>>();
    let result = rank(&s, &headers, 2).unwrap();
    assert_eq!(
        result
            .hits
            .iter()
            .map(|h| h.header.id.as_str())
            .collect::<Vec<_>>(),
        [
            "z-first",
            "a-second",
            "near",
            "orthogonal",
            "orthogonal-positive",
            "opposite"
        ]
    );
    assert!(result.hits[2].score < 1.0);
    assert_eq!(result.hits[3].score, 0.0);
    assert_eq!(result.hits[4].score, 0.0);
    assert_eq!(result.hits[5].score, -1.0);
    assert!(result.missing_ids.is_empty());
    for query in [[f64::MAX, f64::MAX], [f64::from_bits(1), f64::from_bits(1)]] {
        let r = s
            .rank_vectors(&space(), &query, &headers, 2, 2, MAX_INDEX_OUTPUT_BYTES)
            .unwrap();
        assert!(r
            .hits
            .iter()
            .all(|h| h.score.is_finite() && (-1.0..=1.0).contains(&h.score)));
        assert!((r.hits[1].score - 1.0 / 2.0_f64.sqrt()).abs() < 1e-14);
    }
}

#[test]
fn candidate_only_missing_at_cut_header_prevalidation_and_no_text_reply() {
    let (d, mut s) = fixture();
    s.append(0, &[observation("a"), observation("b"), observation("c")])
        .unwrap();
    let a = item(&s, "a", &[1.0, 0.0]);
    let b = item(&s, "b", &[1.0, 1.0]);
    let c = header(&s, "c");
    s.put_vectors(&space(), &[a.clone(), b.clone()]).unwrap();
    s.append(2, &[observation("later")]).unwrap();
    let later = header(&s, "later");
    let candidates = [a.header.clone(), c.clone()];
    let r = rank(&s, &candidates, 1).unwrap();
    assert!(r.hits.is_empty());
    assert_eq!(r.missing_ids, ["a", "c"]);
    // Corruption of an unselected candidate, bodies and sources is irrelevant.
    corrupt(&d,"UPDATE vectors SET vector_bytes=zeroblob(10000000) WHERE record_id='b'; UPDATE records SET payload='invalid'; UPDATE sources SET binding='invalid'");
    let r = rank(&s, &candidates, 2).unwrap();
    assert_eq!(r.hits.len(), 1);
    assert_eq!(r.missing_ids, ["c"]);
    assert!(rank(&s, &[b.header.clone()], 2).is_err());
    let encoded = serde_json::to_string(&r).unwrap();
    for forbidden in [
        "protected memory",
        "values",
        "vector_bytes",
        "input_digest",
        "corpusComplete",
        "sources",
    ] {
        assert!(!encoded.contains(forbidden));
    }
    let n = encoded.len();
    assert_eq!(
        s.rank_vectors(&space(), &[1.0, 0.0], &candidates, 2, 32, n)
            .unwrap(),
        r
    );
    assert_eq!(
        s.rank_vectors(&space(), &[1.0, 0.0], &candidates, 2, 32, n - 1)
            .unwrap_err(),
        large()
    );
    // Bad later header must refuse before reading the earlier corrupt vector.
    let mut changed = c.clone();
    changed.id = "absent".into();
    assert_eq!(
        rank(&s, &[b.header, changed], 2).unwrap_err(),
        StoreError::ReadBindingMismatch
    );
    let mut changed = c;
    changed.payload_digest = digest("om-record-payload-v1", b"changed");
    assert_eq!(
        rank(&s, &[changed], 2).unwrap_err(),
        StoreError::ReadBindingMismatch
    );
    assert_eq!(
        rank(&s, &[later], 2).unwrap_err(),
        StoreError::ReadBindingMismatch
    );
}

#[test]
fn vector_corruption_and_identity_mismatch_refuse_rank_and_existing_put() {
    for mutation in [
        "vector_bytes=x'00'",
        "vector_bytes=zeroblob(10000000)",
        "vector_bytes='not-blob'",
        "byte_digest='bad'",
        "byte_digest=zeroblob(1000000)",
        "input_digest='bad'",
        "payload_digest='bad'",
        "created_revision=0",
        "created_revision=1",
        "created_revision=99",
        "created_revision=1.5",
        "created_revision=zeroblob(10000000)",
    ] {
        let (d, mut s) = fixture();
        s.append(0, &[observation("a")]).unwrap();
        let a = item(&s, "a", &[1.0, 0.0]);
        s.put_vectors(&space(), &[a.clone()]).unwrap();
        corrupt(&d, &format!("UPDATE vectors SET {mutation}"));
        let before = std::fs::read(d.path().join("memory.sqlite")).unwrap();
        assert!(rank(&s, &[a.header.clone()], 2).is_err(), "{mutation}");
        assert!(s.put_vectors(&space(), &[a]).is_err(), "{mutation}");
        assert_eq!(
            std::fs::read(d.path().join("memory.sqlite")).unwrap(),
            before
        );
    }
    for values in [[f64::NAN, 1.0], [f64::INFINITY, 1.0], [0.0, -0.0]] {
        let (d, mut s) = fixture();
        s.append(0, &[observation("a")]).unwrap();
        let a = item(&s, "a", &[1.0, 0.0]);
        s.put_vectors(&space(), &[a.clone()]).unwrap();
        let bytes: Vec<u8> = values.into_iter().flat_map(f64::to_le_bytes).collect();
        db(&d)
            .execute(
                "UPDATE vectors SET vector_bytes=?1,byte_digest=?2",
                params![bytes, digest("om-vector-bytes-v1", &bytes)],
            )
            .unwrap();
        assert_eq!(
            rank(&s, &[a.header.clone()], 2).unwrap_err(),
            StoreError::InvalidStoredData
        );
        assert_eq!(
            s.put_vectors(&space(), &[a]).unwrap_err(),
            StoreError::InvalidStoredData
        );
    }
}

#[test]
fn strict_numeric_space_batch_candidate_and_output_bounds() {
    let (d, mut s) = fixture();
    s.append(0, &[observation("a")]).unwrap();
    let a = item(&s, "a", &[1.0, 0.0]);
    for values in [
        vec![],
        vec![1.0],
        vec![0.0, 0.0],
        vec![f64::NAN, 1.0],
        vec![1.0, f64::INFINITY],
        vec![1.0; 4097],
    ] {
        let mut bad = a.clone();
        bad.values = values.clone();
        assert!(s.put_vectors(&space(), &[bad]).is_err());
        assert!(s
            .rank_vectors(
                &space(),
                &values,
                &[a.header.clone()],
                1,
                1,
                MAX_INDEX_OUTPUT_BYTES
            )
            .is_err());
    }
    for case in 0..9 {
        let mut sp = space();
        match case {
            0 => sp.format_version = 2,
            1 => sp.protocol = "other".into(),
            2 => sp.text_recipe = "other".into(),
            3 => sp.provider = " ".into(),
            4 => sp.model = "x".repeat(1025),
            5 => sp.profile_version.clear(),
            6 => sp.dimensions = 0,
            7 => sp.dimensions = 4097,
            _ => sp.endpoint_digest = sp.endpoint_digest.to_uppercase(),
        };
        assert!(s.put_vectors(&sp, &[a.clone()]).is_err());
        assert!(s
            .rank_vectors(
                &sp,
                &[1.0, 0.0],
                &[a.header.clone()],
                1,
                1,
                MAX_INDEX_OUTPUT_BYTES
            )
            .is_err());
    }
    for items in [vec![], vec![a.clone(), a.clone()], vec![a.clone(); 17]] {
        assert!(s.put_vectors(&space(), &items).is_err());
    }
    for candidates in [
        vec![],
        vec![a.header.clone(), a.header.clone()],
        vec![a.header.clone(); 129],
    ] {
        assert!(rank(&s, &candidates, 1).is_err());
    }
    for limit in [0, 33, usize::MAX] {
        assert!(s
            .rank_vectors(
                &space(),
                &[1.0, 0.0],
                &[a.header.clone()],
                1,
                limit,
                MAX_INDEX_OUTPUT_BYTES
            )
            .is_err());
    }
    for max in [0, MAX_INDEX_OUTPUT_BYTES + 1, usize::MAX] {
        assert!(s
            .rank_vectors(&space(), &[1.0, 0.0], &[a.header.clone()], 1, 1, max)
            .is_err());
    }
    assert!(rank(&s, &[a.header.clone()], u64::MAX).is_err());
    assert!(rank(&s, &[a.header.clone()], 2).is_err());
    assert_eq!(counts(&d).1, 0);
    assert_eq!(s.revision().unwrap(), 1);
    for debug in [
        format!("{:?}", space()),
        format!("{a:?}"),
        format!("{:?}", range(&s, None, None, 64).unwrap()),
        format!("{:?}", rank(&s, &[a.header], 1).unwrap()),
    ] {
        for secret in [
            "operator-v1",
            "synthetic",
            "protected memory",
            "session",
            "model",
            "om-embedding",
        ] {
            assert!(!debug.contains(secret));
        }
    }
}

#[test]
fn max_dimensions_and_lossless_revisions_are_stored_without_float_coercion() {
    let (d, mut s) = fixture();
    let high = 9_007_199_254_740_993_i64;
    db(&d)
        .execute("UPDATE scopes SET revision=?1", [high])
        .unwrap();
    s.append(high as u64, &[observation("a")]).unwrap();
    let mut sp = space();
    sp.dimensions = 4096;
    let mut a = item(&s, "a", &vec![f64::MAX; 4096]);
    a.values[0] = f64::from_bits(1);
    let result = s.put_vectors(&sp, &[a.clone()]).unwrap();
    assert_eq!(result.revision, high as u64 + 2);
    assert_eq!(header(&s, "a").created_revision, high as u64 + 1);
    let r = s
        .rank_vectors(
            &sp,
            &a.values,
            &[a.header],
            result.revision,
            1,
            MAX_INDEX_OUTPUT_BYTES,
        )
        .unwrap();
    assert!((r.hits[0].score - 1.0).abs() < 1e-12);
}

#[test]
fn reset_retention_retirement_cascade_and_read_only_reserved_writer() {
    let (d, mut s) = fixture();
    s.append(0, &[observation("a")]).unwrap();
    let a = item(&s, "a", &[1.0, 0.0]);
    s.put_vectors(&space(), &[a.clone()]).unwrap();
    capture(&mut s);
    assert_eq!(s.read_checkpoint().unwrap().start, 0);
    let scope = s.scope().clone();
    assert_eq!(
        MemoryStore::reset_locator(&d.path().join("memory.sqlite"), &locator()).unwrap(),
        LocatorReset::Reset
    );
    assert_eq!(s.read_checkpoint().unwrap().start, 3);
    assert_eq!(s.read_checkpoint().unwrap().current, 3);
    assert_eq!(counts(&d).1, 1);
    assert_eq!(rank(&s, &[a.header.clone()], 2).unwrap().hits.len(), 1);
    let mut ro =
        MemoryStore::open_managed_read_only(&d.path().join("memory.sqlite"), scope.clone())
            .unwrap();
    let c = db(&d);
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    let under_writer =
        MemoryStore::open_managed_read_only(&d.path().join("memory.sqlite"), scope.clone())
            .unwrap();
    assert_eq!(
        range(&under_writer, None, None, 64).unwrap().headers.len(),
        1
    );
    assert_eq!(
        rank(&under_writer, &[a.header.clone()], 2)
            .unwrap()
            .hits
            .len(),
        1
    );
    assert_eq!(range(&ro, None, None, 64).unwrap().headers.len(), 1);
    // A validated all-existing put is a true no-op, even on a readonly handle.
    assert_eq!(ro.put_vectors(&space(), &[a.clone()]).unwrap().inserted, 0);
    let mut missing_space = space();
    missing_space.model.push('x');
    assert!(ro.put_vectors(&missing_space, &[a.clone()]).is_err());
    c.execute_batch("ROLLBACK").unwrap();
    assert_eq!(counts(&d).1, 1);
    s.retire().unwrap();
    assert_eq!(counts(&d), (0, 0));
    assert_eq!(
        rank(&ro, &[a.header.clone()], 2).unwrap_err(),
        StoreError::RetiredScope
    );
    assert_eq!(
        range(&ro, None, None, 64).unwrap_err(),
        StoreError::RetiredScope
    );
    assert_eq!(
        s.put_vectors(&space(), &[a]).unwrap_err(),
        StoreError::RetiredScope
    );
    assert!(matches!(
        MemoryStore::open_managed_read_only(&d.path().join("memory.sqlite"), scope),
        Err(StoreError::RetiredScope)
    ));
}

#[test]
fn metadata_work_and_complete_request_encoding_are_bounded() {
    let (_d, mut s) = fixture();
    // Small labels amplify decoded metadata allocation. Individual rows fit;
    // the whole requested page, including its validated probe, must still refuse.
    let mut record = observation("first");
    record.metadata.admitted_classification = Classification::Classified {
        catalog_id: "catalog".into(),
        label_ids: (0..20000).map(|i| format!("{i:x}")).collect(),
        basis: ClassificationBasis::Inherited,
        explanation: None,
    };
    for i in 0..16 {
        record.id = format!("record-{i}");
        let rev = s.revision().unwrap();
        s.append(rev, &[record.clone()]).unwrap();
    }
    assert!(range(&s, None, None, 1).is_ok());
    assert_eq!(range(&s, None, None, 64).unwrap_err(), large());
    let real_items = (0..16)
        .map(|i| item(&s, &format!("record-{i}"), &[1.0, 0.0]))
        .collect::<Vec<_>>();
    assert_eq!(s.put_vectors(&space(), &real_items).unwrap().inserted, 16);
    let real_headers = real_items.into_iter().map(|i| i.header).collect::<Vec<_>>();
    assert!(serde_json::to_vec(&real_headers).unwrap().len() < MAX_INDEX_INPUT_BYTES);
    assert_eq!(
        rank(&s, &real_headers, s.revision().unwrap()).unwrap_err(),
        large()
    );
    assert_eq!(
        s.read_vector_metadata(&space(), &real_headers, None, MAX_INDEX_OUTPUT_BYTES)
            .unwrap_err(),
        large()
    );
    let mut a = item(&s, "record-0", &[1.0, 0.0]);
    a.header.admitted_classification = Classification::Uncertain {
        catalog_id: None,
        label_ids: vec![],
        basis: None,
        explanation: "x".repeat(500_000),
    };
    // Complete input must refuse before any mismatching/synthetic header lookup.
    let candidates = (0..18)
        .map(|i| {
            let mut h = a.header.clone();
            h.id = format!("candidate-{i}");
            h
        })
        .collect::<Vec<_>>();
    assert_eq!(
        rank(&s, &candidates, s.revision().unwrap()).unwrap_err(),
        large()
    );
    let mut sp = space();
    sp.dimensions = 4096;
    assert_eq!(
        s.read_vector_metadata(&space(), &candidates, None, MAX_INDEX_OUTPUT_BYTES)
            .unwrap_err(),
        large()
    );
    let items = (0..16)
        .map(|i| {
            let mut v = a.clone();
            v.header.id = format!("candidate-{i}");
            v.values = vec![f64::MAX; 4096];
            v
        })
        .collect::<Vec<_>>();
    assert_eq!(s.put_vectors(&sp, &items).unwrap_err(), large());
}

#[test]
fn exact_scope_vector_isolation_and_record_foreign_key_cascade() {
    let (d, mut s) = fixture();
    s.append(0, &[observation("same")]).unwrap();
    let a = item(&s, "same", &[1.0, 0.0]);
    s.put_vectors(&space(), &[a.clone()]).unwrap();
    let mut other_locator = locator();
    other_locator.session_id = "other-session".into();
    let mut other =
        MemoryStore::acquire(&d.path().join("memory.sqlite"), &other_locator, None).unwrap();
    other.append(0, &[observation("same")]).unwrap();
    let b = item(&other, "same", &[0.0, 1.0]);
    assert_eq!(
        rank(&other, &[b.header.clone()], 1).unwrap().missing_ids,
        ["same"]
    );
    other.put_vectors(&space(), &[b.clone()]).unwrap();
    assert_eq!(rank(&s, &[a.header.clone()], 2).unwrap().hits[0].score, 1.0);
    assert_eq!(
        rank(&other, &[b.header.clone()], 2).unwrap().hits[0].score,
        0.0
    );
    assert_eq!(
        rank(&other, &[a.header.clone()], 2).unwrap_err(),
        StoreError::Validation(ValidationError::InvalidScope)
    );
    assert_eq!(
        other.put_vectors(&space(), &[a]).unwrap_err(),
        StoreError::Validation(ValidationError::InvalidScope)
    );
    s.retire().unwrap();
    assert_eq!(counts(&d), (1, 1));
    assert_eq!(rank(&other, &[b.header.clone()], 2).unwrap().hits.len(), 1);
    let c = db(&d);
    c.pragma_update(None, "foreign_keys", true).unwrap();
    c.execute("DELETE FROM edges", []).unwrap();
    c.execute("DELETE FROM records", []).unwrap();
    assert_eq!(counts(&d), (0, 0));
}

#[test]
fn maximum_bounded_batches_pages_and_candidate_union_preserve_scores() {
    let (_d, mut s) = fixture();
    let records = (0..128)
        .map(|i| observation(&format!("r-{i:03}")))
        .collect::<Vec<_>>();
    s.append(0, &records[..64]).unwrap();
    s.append(1, &records[64..]).unwrap();
    let items = records
        .iter()
        .enumerate()
        .map(|(i, r)| item(&s, &r.id, &[i as f64, 1.0]))
        .collect::<Vec<_>>();
    for batch in items.chunks(16) {
        assert_eq!(s.put_vectors(&space(), batch).unwrap().inserted, 16);
    }
    let cut = s.revision().unwrap();
    let first = range(&s, None, Some(cut), 64).unwrap();
    assert_eq!(first.headers.len(), 64);
    assert!(first.has_more);
    let second = range(&s, first.headers.last(), Some(cut), 64).unwrap();
    assert_eq!(second.headers.len(), 64);
    assert!(!second.has_more);
    let tops = rank(&s, &first.headers, cut).unwrap();
    let mut union = second.headers.clone();
    union.extend(tops.hits.iter().map(|h| h.header.clone()));
    let incremental = rank(&s, &union, cut).unwrap();
    let all = items.into_iter().map(|i| i.header).collect::<Vec<_>>();
    let metadata = s
        .read_vector_metadata(&space(), &all, None, MAX_INDEX_OUTPUT_BYTES)
        .unwrap();
    assert_eq!(metadata.entries.len(), 128);
    for (entry, header) in metadata.entries.iter().zip(&all) {
        assert_eq!(entry.record_id, header.id);
        assert!(entry.metadata.is_some());
    }
    let exact = rank(&s, &all, cut).unwrap();
    assert_eq!(incremental, exact);
    assert_eq!(exact.hits.len(), 32);
    assert_eq!(exact.hits[0].header.id, "r-127");
    assert_eq!(exact.hits[31].header.id, "r-096");
}

#[test]
fn old_schemas_are_refused_without_mutation_including_schema_nine() {
    assert_eq!(SCHEMA_VERSION, 23);
    assert_eq!(om_core::BINDING_API_VERSION, 36);
    for version in 1..SCHEMA_VERSION {
        let (d, s) = fixture();
        let scope = s.scope().clone();
        drop(s);
        let c = db(&d);
        c.pragma_update(None, "user_version", version).unwrap();
        if version == 9 {
            c.execute_batch("DROP TABLE vectors").unwrap();
        }
        drop(c);
        let before = std::fs::read(d.path().join("memory.sqlite")).unwrap();
        assert!(
            matches!(MemoryStore::open_managed_read_only(&d.path().join("memory.sqlite"),scope.clone()),Err(StoreError::UnsupportedSchema{version:v}) if v==version)
        );
        assert!(
            matches!(MemoryStore::open(&d.path().join("memory.sqlite"),scope),Err(StoreError::UnsupportedSchema{version:v}) if v==version)
        );
        assert_eq!(
            std::fs::read(d.path().join("memory.sqlite")).unwrap(),
            before
        );
        assert_eq!(std::fs::read_dir(d.path()).unwrap().count(), 1);
    }
}
