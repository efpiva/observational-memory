//! Synthetic installed fixture only. No provider, host or external data.
use super::*;
use crate::index::*;
use rusqlite::hooks::{AuthAction, AuthContext, Authorization};

fn space() -> VectorSpace {
    VectorSpace {
        format_version: VECTOR_SPACE_VERSION,
        protocol: VECTOR_PROTOCOL.into(),
        provider: "synthetic".into(),
        model: "synthetic".into(),
        profile_version: "test".into(),
        dimensions: 2,
        endpoint_digest: format!("om-embedding-endpoint-v1-sha256:{}", "a".repeat(64)),
        text_recipe: VECTOR_TEXT_RECIPE.into(),
    }
}
fn page(f: &Fixture) -> OwnerRecordHeaderPage {
    f.historical
        .read_owner_record_headers(&f.expected, None, None, 64, MAX_INDEX_OUTPUT_BYTES)
        .unwrap()
}
fn item(h: &OwnerRecordHeader) -> OwnerVectorInput {
    OwnerVectorInput {
        header: h.clone(),
        input_digest: format!("om-embedding-input-v1-sha256:{}", "b".repeat(64)),
        values: vec![1.0, 0.0],
    }
}
fn mixed() -> (Fixture, MemoryStore) {
    // Install historical a/b and examine them through the common reflector before
    // publishing live c through the positive CAPTURE route required by the writer.
    let mut f = populated();
    clean_examine(&mut f);
    let mut w = writer(&f);
    let InstalledObserverPreparation::Ready(input) = w
        .prepare_installed_observer(&f.expected, MAX_STAGE_INPUT_BYTES)
        .unwrap()
    else {
        panic!("accepted input");
    };
    w.commit_installed_observer(
        &f.expected,
        "live",
        &input,
        &[record("c", vec![input.messages[0].binding.source.clone()])],
    )
    .unwrap();
    (f, w)
}
fn deny_bodies(c: &Connection) {
    c.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
        AuthAction::Read {
            table_name,
            column_name,
        } if (table_name == "records" && column_name == "payload")
            || (table_name == "admission_targets" && column_name == "messages_json")
            || (table_name == "historical_entries" && column_name == "raw_json") =>
        {
            Authorization::Deny
        }
        _ => Authorization::Allow,
    }));
}

#[test]
fn owner_index_mixed_fixed_cuts_reopen_ranking_and_no_maintenance_effects() {
    let (mut f, mut w) = mixed();
    let p = page(&f);
    assert_eq!(
        p.headers.iter().map(|h| h.id.as_str()).collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
    let first = f
        .historical
        .read_owner_record_headers(&f.expected, None, None, 1, MAX_INDEX_OUTPUT_BYTES)
        .unwrap();
    assert!(first.has_more);
    let original = snapshot(&f, f.expected.active_window, None);
    let rendered = render_owner_current_memory(&captured(&f.historical, original.clone())).unwrap();
    let state = source_state(&f, &w);
    let receipt_count = count(&w.connection, "accepted_receipts");
    // A confirmed unpublished failure leaves its source trigger recoverable.
    // Indexing must change neither that maintenance progress nor its frontier.
    let attempt = w
        .begin_owner_maintenance(
            &original,
            RecordKind::Observation,
            "before-index",
            &identity(1),
        )
        .unwrap();
    let failed = w.fail_owner_maintenance(&attempt).unwrap();
    assert_eq!(failed.outcome, MaintenanceOutcome::Failed);
    assert!(failed.batch_id.is_none());
    assert_eq!(
        w.read_owner_maintenance_attempt(
            &f.expected.owner,
            f.expected.active_window,
            RecordKind::Observation,
            &attempt.id,
        )
        .unwrap(),
        Some(failed.clone())
    );
    deny_bodies(&f.historical.connection);
    deny_bodies(&w.connection);
    let outcome = w
        .put_owner_vectors(
            &f.expected,
            &space(),
            &[item(&p.headers[0]), item(&p.headers[1])],
        )
        .unwrap();
    assert_eq!(
        (outcome.inserted, outcome.existing, outcome.revision),
        (2, 0, p.upper_revision + 1)
    );
    let old = f
        .historical
        .read_owner_vector_metadata(
            &f.expected,
            &space(),
            &p.headers,
            p.upper_revision,
            MAX_INDEX_OUTPUT_BYTES,
        )
        .unwrap();
    assert!(old.entries.iter().all(|e| e.metadata.is_none()));
    let old_rank = f
        .historical
        .rank_owner_vectors(
            &f.expected,
            &space(),
            &[1.0, 0.0],
            &p.headers,
            p.upper_revision,
            3,
            MAX_INDEX_OUTPUT_BYTES,
        )
        .unwrap();
    assert!(old_rank.hits.is_empty());
    assert_eq!(old_rank.missing_ids, ["a", "b", "c"]);
    let mut reversed = p.headers.clone();
    reversed.reverse();
    let ranked = f
        .historical
        .rank_owner_vectors(
            &f.expected,
            &space(),
            &[f64::MAX, 0.0],
            &reversed,
            outcome.revision,
            3,
            MAX_INDEX_OUTPUT_BYTES,
        )
        .unwrap();
    assert_eq!(
        ranked
            .hits
            .iter()
            .map(|h| h.header.id.as_str())
            .collect::<Vec<_>>(),
        ["a", "b"]
    );
    assert!(ranked.hits.iter().all(|h| h.score == 1.0));
    assert_eq!(ranked.missing_ids, ["c"]);
    let mut duplicate = item(&p.headers[0]);
    duplicate.values = vec![0.0, 1.0];
    assert_eq!(
        w.put_owner_vectors(&f.expected, &space(), &[duplicate])
            .unwrap(),
        VectorPutOutcome {
            revision: outcome.revision,
            inserted: 0,
            existing: 1
        }
    );
    assert_eq!(source_state(&f, &w), state);
    assert_eq!(count(&w.connection, "accepted_receipts"), receipt_count);
    assert_eq!(
        w.read_owner_maintenance_attempt(
            &f.expected.owner,
            f.expected.active_window,
            RecordKind::Observation,
            &attempt.id,
        )
        .unwrap(),
        Some(failed)
    );
    let after = snapshot(&f, f.expected.active_window, None);
    assert_eq!(after.cut, outcome.revision);
    assert_eq!(after.view_version, original.view_version);
    assert_eq!(after.active, original.active);
    // A fresh ordinary invocation recovers the failed work on the SAME trigger;
    // the vector visibility revision is not a new source frontier.
    let redone = w
        .begin_owner_maintenance(&after, RecordKind::Observation, "after-index", &identity(1))
        .unwrap();
    assert_eq!(redone.trigger_digest, attempt.trigger_digest);
    assert!(redone.revision > attempt.revision);
    assert_eq!(redone.cut, outcome.revision);
    // Reopen proves stateless immutable-header continuation, unlike handle cursors.
    reopen(&mut f);
    let rest = f
        .historical
        .read_owner_record_headers(
            &f.expected,
            first.headers.last(),
            Some(first.upper_revision),
            64,
            MAX_INDEX_OUTPUT_BYTES,
        )
        .unwrap();
    assert!(!rest.has_more);
    assert_eq!(rest.headers, p.headers[1..]);
    let now_rendered = render_owner_current_memory(&captured(&f.historical, after)).unwrap();
    assert_eq!(now_rendered.text, rendered.text);
    assert_eq!(now_rendered.selected_ids, rendered.selected_ids);
    assert_eq!(now_rendered.text_sha256, rendered.text_sha256);
    let new = f
        .historical
        .read_owner_vector_metadata(
            &f.expected,
            &space(),
            &p.headers,
            outcome.revision,
            MAX_INDEX_OUTPUT_BYTES,
        )
        .unwrap();
    assert!(
        new.entries[0].metadata.is_some()
            && new.entries[1].metadata.is_some()
            && new.entries[2].metadata.is_none()
    );
    let bytes = serde_json::to_vec(&rest).unwrap().len();
    assert!(f
        .historical
        .read_owner_record_headers(
            &f.expected,
            first.headers.last(),
            Some(first.upper_revision),
            64,
            bytes
        )
        .is_ok());
    assert!(f
        .historical
        .read_owner_record_headers(
            &f.expected,
            first.headers.last(),
            Some(first.upper_revision),
            64,
            bytes - 1
        )
        .is_err());
}

#[test]
fn owner_index_atomic_conflicts_headers_authority_and_zero_wait() {
    let (mut f, mut w) = mixed();
    let p = page(&f);
    w.put_owner_vectors(&f.expected, &space(), &[item(&p.headers[0])])
        .unwrap();
    let before = page(&f).upper_revision;
    let mut conflict = item(&p.headers[0]);
    conflict.input_digest = format!("om-embedding-input-v1-sha256:{}", "c".repeat(64));
    assert_eq!(
        w.put_owner_vectors(&f.expected, &space(), &[item(&p.headers[1]), conflict]),
        Err(StoreError::Validation(
            ValidationError::VectorBindingConflict
        ))
    );
    assert_eq!(count(&w.connection, "vectors"), 1);
    assert_eq!(page(&f).upper_revision, before);
    assert_eq!(
        w.put_owner_vectors(
            &f.expected,
            &space(),
            &[item(&p.headers[1]), item(&p.headers[1])]
        ),
        Err(StoreError::Validation(ValidationError::DuplicateRecord))
    );
    // Null-generation history has read association, never capture write authority.
    assert_eq!(
        f.historical
            .put_owner_vectors(&f.expected, &space(), &[item(&p.headers[1])]),
        Err(StoreError::ReadBindingMismatch)
    );
    let mut unrouted =
        MemoryStore::acquire(&path(&f.dir), &locator(), Some("unrouted".into())).unwrap();
    assert!(unrouted
        .read_owner_record_headers(&f.expected, None, None, 64, MAX_INDEX_OUTPUT_BYTES)
        .is_ok());
    assert_eq!(
        unrouted.put_owner_vectors(&f.expected, &space(), &[item(&p.headers[1])]),
        Err(StoreError::ReadBindingMismatch)
    );
    let mut foreign = f.expected.clone();
    foreign.owner.session_id.push_str("foreign");
    assert!(w
        .read_owner_record_headers(&foreign, None, None, 64, MAX_INDEX_OUTPUT_BYTES)
        .is_err());
    let mut stale = p.headers[1].clone();
    stale.created_at_ms += 1;
    stale.integrity_digest = owner_record_integrity_digest(&stale).unwrap();
    assert_eq!(
        w.put_owner_vectors(&f.expected, &space(), &[item(&stale)]),
        Err(StoreError::ReadBindingMismatch)
    );
    assert!(w
        .read_owner_record_headers(
            &f.expected,
            Some(&stale),
            Some(before),
            1,
            MAX_INDEX_OUTPUT_BYTES
        )
        .is_err());
    // Deny ANY vector query. A later bad header must fail before even consulting
    // the first candidate's cached metadata/blob.
    w.connection
        .authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
            AuthAction::Read {
                table_name: "vectors",
                ..
            } => Authorization::Deny,
            _ => Authorization::Allow,
        }));
    let invalid = vec![p.headers[0].clone(), stale];
    assert_eq!(
        w.read_owner_vector_metadata(
            &f.expected,
            &space(),
            &invalid,
            before,
            MAX_INDEX_OUTPUT_BYTES
        ),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(
        w.rank_owner_vectors(
            &f.expected,
            &space(),
            &[1.0, 0.0],
            &invalid,
            before,
            2,
            MAX_INDEX_OUTPUT_BYTES
        ),
        Err(StoreError::ReadBindingMismatch)
    );
    w.connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    let c = db(&f.dir);
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    let start = std::time::Instant::now();
    assert!(matches!(
        w.put_owner_vectors(&f.expected, &space(), &[item(&p.headers[1])]),
        Err(StoreError::Storage {
            sqlite_code: Some(5)
        })
    ));
    assert!(start.elapsed() < std::time::Duration::from_millis(200));
    c.execute_batch("ROLLBACK").unwrap();
    assert!(w
        .read_owner_vector_metadata(
            &f.expected,
            &space(),
            &p.headers,
            before + 1,
            MAX_INDEX_OUTPUT_BYTES
        )
        .is_err());
}

#[test]
fn owner_index_benign_arrivals_and_failed_insert_are_atomic() {
    let (mut f, mut w) = mixed();
    let p = page(&f);
    // New common records after preparation do not invalidate immutable headers.
    reflect(&mut f, "later", &["c"]);
    let before = page(&f).upper_revision;
    // An ordinary SQLite failure after the first row insert rolls the entire
    // batch back, including visibility revision, without a recovery protocol.
    w.connection.execute_batch("CREATE TEMP TRIGGER fail_second_vector BEFORE INSERT ON vectors WHEN NEW.record_id='b' BEGIN SELECT RAISE(ABORT,'synthetic failure'); END;").unwrap();
    assert!(w
        .put_owner_vectors(
            &f.expected,
            &space(),
            &[item(&p.headers[0]), item(&p.headers[1])]
        )
        .is_err());
    assert_eq!(count(&w.connection, "vectors"), 0);
    assert_eq!(page(&f).upper_revision, before);
    w.connection
        .execute_batch("DROP TRIGGER fail_second_vector")
        .unwrap();
    let first = w
        .put_owner_vectors(&f.expected, &space(), &[item(&p.headers[1])])
        .unwrap();
    let second = w
        .put_owner_vectors(
            &f.expected,
            &space(),
            &[item(&p.headers[0]), item(&p.headers[2])],
        )
        .unwrap();
    assert_eq!(second.revision, first.revision + 1);
    let ranked = w
        .rank_owner_vectors(
            &f.expected,
            &space(),
            &[1.0, 0.0],
            &p.headers,
            second.revision,
            3,
            MAX_INDEX_OUTPUT_BYTES,
        )
        .unwrap();
    assert_eq!(
        ranked
            .hits
            .iter()
            .map(|h| h.header.id.as_str())
            .collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
    let missing = w
        .rank_owner_vectors(
            &f.expected,
            &space(),
            &[1.0, 0.0],
            &p.headers,
            first.revision,
            3,
            MAX_INDEX_OUTPUT_BYTES,
        )
        .unwrap();
    assert_eq!(missing.missing_ids, ["a", "c"]);
    assert_eq!(missing.hits[0].header.id, "b");
    // Header paging also freezes out that later reflection at the original cut.
    let original = w
        .read_owner_record_headers(
            &f.expected,
            None,
            Some(p.upper_revision),
            64,
            MAX_INDEX_OUTPUT_BYTES,
        )
        .unwrap();
    assert_eq!(original.headers, p.headers);
}

#[test]
fn owner_index_archived_reset_retirement_and_corrupt_vector_validation() {
    let (mut f, mut w) = mixed();
    let p = page(&f);
    let outcome = w
        .put_owner_vectors(&f.expected, &space(), &[item(&p.headers[0])])
        .unwrap();
    let c = db(&f.dir);
    c.execute("UPDATE vectors SET vector_bytes=?1", [vec![0u8; 16]])
        .unwrap();
    // Presence is expressly not numeric/checksum proof, ranking and immutable
    // duplicate validation reuse the legacy corruption checks.
    assert!(w
        .read_owner_vector_metadata(
            &f.expected,
            &space(),
            &p.headers,
            outcome.revision,
            MAX_INDEX_OUTPUT_BYTES
        )
        .unwrap()
        .entries[0]
        .metadata
        .is_some());
    assert!(w
        .rank_owner_vectors(
            &f.expected,
            &space(),
            &[1.0, 0.0],
            &p.headers,
            outcome.revision,
            3,
            MAX_INDEX_OUTPUT_BYTES
        )
        .is_err());
    assert!(w
        .put_owner_vectors(
            &f.expected,
            &space(),
            &[item(&p.headers[1]), item(&p.headers[0])]
        )
        .is_err());
    assert_eq!(count(&w.connection, "vectors"), 1);
    MemoryStore::reset_locator(&path(&f.dir), &locator()).unwrap();
    assert!(w
        .put_owner_vectors(&f.expected, &space(), &[item(&p.headers[1])])
        .is_err());
    assert!(w
        .read_owner_record_headers(&f.expected, None, None, 64, MAX_INDEX_OUTPUT_BYTES)
        .is_err());
    f.expected = w.read_memory_owner_binding().unwrap();
    assert_eq!(page(&f).headers, p.headers); // Archived metadata remains enumerable.
    assert!(snapshot(&f, f.expected.active_window, None)
        .active
        .is_empty());
    w.retire().unwrap();
    assert_eq!(count(&c, "vectors"), 0);
    assert_eq!(count(&c, "records"), 0);
    assert_eq!(count(&c, "pragma_foreign_key_check"), 0);
}
