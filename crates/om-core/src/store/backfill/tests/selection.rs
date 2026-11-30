use super::*;
mod installed;

struct Fixture {
    dir: TempDir,
    historical: MemoryStore,
    expected: MemoryOwnerBinding,
    boundary: BackfillBoundary,
    descriptor: HistoricalImportDescriptor,
    prefix: BackfillPrefixExtent,
    diagnostics: BackfillReadDiagnostics,
    entries: Vec<HistoricalInputEntry>,
}
impl Fixture {
    fn new() -> Self {
        Self::with_setup(&setup())
    }
    fn with_setup(config: &BackfillSetup) -> Self {
        Self::with_first(config, |s| target(s, "first", "[{}]"))
    }
    fn with_first(
        config: &BackfillSetup,
        first: impl FnOnce(&MemoryStore) -> AdmissionTarget,
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut live = acquire(&dir, "live");
        let t = first(&live);
        let expected = live.read_memory_owner_binding().unwrap();
        let boundary = bound(
            live.capture_turn_with_backfill(&t, CAPTURE_FORMAT, "[{}]", &expected, config)
                .unwrap(),
        );
        let expected = live.read_memory_owner_binding().unwrap();
        let historical = MemoryStore::acquire(&path(&dir), &locator(), None).unwrap();
        let entries = ["older-a", "older-b"]
            .into_iter()
            .enumerate()
            .map(|(i, id)| HistoricalInputEntry {
                raw_json: format!("{{\"id\":\"{id}\",\"type\":\"custom\",\"data\":\"synthetic\"}}"),
                native: HistoricalNativeMetadata {
                    entry_id: id.into(),
                    parent_entry_id: (i == 1).then(|| "older-a".into()),
                    timestamp: EvidenceTime::Unknown,
                },
            })
            .collect::<Vec<_>>();
        let framed = entries
            .iter()
            .map(|e| format!("{}\n", e.raw_json))
            .collect::<String>();
        let descriptor = HistoricalImportDescriptor {
            scope: historical.scope().clone(),
            import_id: boundary.import_id.clone(),
            source_format: BACKFILL_SOURCE_FORMAT.into(),
            snapshot_digest: format!("{:x}", Sha256::digest(framed.as_bytes())),
            expected_event_count: entries.len() as u64,
            expected_encoded_bytes: framed.len() as u64,
        };
        let prefix = BackfillPrefixExtent {
            end_ordinal_exclusive: descriptor.expected_event_count,
            boundary_entry_id: boundary.target.admission.anchor.entry_id.clone(),
            prefix_encoded_bytes: descriptor.expected_encoded_bytes,
        };
        let diagnostics = BackfillReadDiagnostics {
            retained_event_count: prefix.end_ordinal_exclusive + 1,
            retained_encoded_bytes: prefix.prefix_encoded_bytes + 64,
        };
        Self {
            dir,
            historical,
            expected,
            boundary,
            descriptor,
            prefix,
            diagnostics,
            entries,
        }
    }
    fn bind(&mut self) -> Result<BackfillImportOutcome> {
        self.historical.bind_backfill_import(
            &self.expected,
            &self.boundary,
            &self.descriptor,
            &self.prefix,
            &self.diagnostics,
        )
    }
    fn lookup(&self) -> Result<Option<BackfillImportBinding>> {
        self.historical.read_backfill_import(&self.expected)
    }
    fn assert_absent(&self) {
        assert_eq!(self.lookup().unwrap(), None);
        assert_eq!(
            count(&self.historical.connection, "backfill_import_bindings"),
            0
        );
        assert_eq!(count(&self.historical.connection, "historical_imports"), 0);
        assert_eq!(count(&self.historical.connection, "historical_progress"), 0);
        assert_eq!(
            self.historical
                .read_backfill_boundary(&self.expected)
                .unwrap(),
            Some(self.boundary.clone())
        );
    }
}
/// Count attempts as well as denying them, so an expected refusal cannot hide
/// an accidental payload lookup behind the SQLite authorization error.
fn deny_bodies(c: &Connection) -> Arc<std::sync::atomic::AtomicUsize> {
    let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = reads.clone();
    c.authorizer(Some(move |ctx: AuthContext<'_>| match ctx.action {
        AuthAction::Read {
            table_name,
            column_name,
        } if (table_name == "admission_targets" && column_name == "messages_json")
            || (table_name == "historical_entries" && column_name == "raw_json")
            || (table_name == "historical_records" && column_name == "payload")
            || (table_name == "records" && column_name == "payload") =>
        {
            counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Authorization::Deny
        }
        _ => Authorization::Allow,
    }));
    reads
}

#[test]
fn stored_historical_header_size_is_utf8_metadata_under_payload_denial() {
    let mut f = Fixture::new();
    f.entries[0].raw_json = "{\"foo\":\"雪\"}".into();
    assert_eq!(f.entries[0].raw_json.len(), 13);
    let framed = f
        .entries
        .iter()
        .map(|e| format!("{}\n", e.raw_json))
        .collect::<String>();
    f.descriptor.snapshot_digest = format!("{:x}", Sha256::digest(framed.as_bytes()));
    f.descriptor.expected_encoded_bytes = framed.len() as u64;
    f.prefix.prefix_encoded_bytes = framed.len() as u64;
    f.diagnostics.retained_encoded_bytes = framed.len() as u64 + 64;
    f.bind().unwrap();
    f.historical
        .append_historical_entries(&f.descriptor, 0, &f.entries)
        .unwrap();
    f.historical.seal_historical_import(&f.descriptor).unwrap();
    let s = &f.historical;
    // hidden=3 distinguishes STORED from VIRTUAL generated columns (hidden=2).
    assert_eq!(s.connection.query_row("SELECT hidden FROM pragma_table_xinfo('historical_entries') WHERE name='raw_json_bytes'", [], |r| r.get::<_, i64>(0)).unwrap(), 3);
    assert!(s
        .connection
        .execute("UPDATE historical_entries SET raw_json_bytes=999", [])
        .is_err());
    let reads = deny_bodies(&s.connection);
    let page = s
        .read_historical_source_headers(&f.descriptor, 0, 16, 13)
        .unwrap();
    assert_eq!(page.next_ordinal, 1);
    assert_eq!(page.headers.len(), 1);
    assert_eq!(page.headers[0].encoded_bytes, 13); // excludes framing LF
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert!(matches!(
        s.read_historical_entries_bound(&f.descriptor, &page.headers, 13),
        Err(StoreError::Storage { .. })
    ));
    assert!(reads.load(std::sync::atomic::Ordering::SeqCst) > 0);
    s.connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    assert_eq!(
        s.read_historical_entries_bound(&f.descriptor, &page.headers, 13)
            .unwrap()
            .entries[0]
            .raw_json,
        f.entries[0].raw_json
    );
    let c = db(&f.dir);
    // SQLite recomputes size on allowed corruption writes. Same-length body
    // damage is not a header change, but actual-body integrity still refuses.
    c.execute(
        "UPDATE historical_entries SET raw_json=?1 WHERE ordinal=0",
        ["x".repeat(13)],
    )
    .unwrap();
    let reads = deny_bodies(&s.connection);
    assert_eq!(
        s.read_historical_source_headers(&f.descriptor, 0, 16, 13)
            .unwrap(),
        page
    );
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    s.connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    assert_eq!(
        s.read_historical_entries_bound(&f.descriptor, &page.headers, 13),
        Err(StoreError::InvalidStoredData)
    );
    c.execute_batch("UPDATE historical_entries SET raw_json='{}' WHERE ordinal=0")
        .unwrap();
    let reads = deny_bodies(&s.connection);
    assert_eq!(
        s.read_historical_entries_bound(&f.descriptor, &page.headers, 13),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    s.connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    // Keep the old nullable/type and range refusal semantics, without adding
    // constraints that would prevent tests from seeding malformed originals.
    for value in [
        rusqlite::types::Value::Blob(vec![b'{', b'}']),
        rusqlite::types::Value::Text("x".into()),
        rusqlite::types::Value::Text("x".repeat(MAX_HISTORICAL_PAGE_BYTES + 1)),
    ] {
        c.execute(
            "UPDATE historical_entries SET raw_json=?1 WHERE ordinal=0",
            [value],
        )
        .unwrap();
        let reads = deny_bodies(&s.connection);
        assert_eq!(
            s.read_historical_source_headers(&f.descriptor, 0, 16, MAX_HISTORICAL_PAGE_BYTES),
            Err(StoreError::InvalidStoredData)
        );
        assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
        s.connection
            .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    }
}

#[test]
fn bind_partial_reopen_and_sealed_reopen_use_only_existing_intake_and_metadata() {
    let mut f = Fixture::new();
    f.assert_absent();
    deny_bodies(&f.historical.connection);
    let first = f.bind().unwrap();
    assert_eq!(first.outcome, HistoricalIntakeOutcome::Stored);
    assert_eq!(first.binding.storage.descriptor, f.descriptor);
    assert_eq!(first.binding.boundary, f.boundary);
    assert_eq!(first.binding.prefix, f.prefix);
    assert_eq!(first.binding.original_read, f.diagnostics);
    assert_eq!(first.binding.storage.stored_event_count, 0);
    assert!(!first.binding.storage.sealed);
    assert_eq!(count(&f.historical.connection, "historical_progress"), 2);
    f.historical = MemoryStore::open_managed(&path(&f.dir), f.descriptor.scope.clone()).unwrap();
    f.historical
        .append_historical_entries(&f.descriptor, 0, &f.entries[..1])
        .unwrap();
    let reader =
        MemoryStore::open_managed_read_only(&path(&f.dir), f.descriptor.scope.clone()).unwrap();
    deny_bodies(&reader.connection);
    let partial = reader.read_backfill_import(&f.expected).unwrap().unwrap();
    assert_eq!(partial.storage.stored_event_count, 1);
    assert_eq!(
        partial.storage.stored_encoded_bytes,
        f.entries[0].raw_json.len() as u64 + 1
    );
    assert!(!partial.storage.sealed);
    let before = std::fs::read(path(&f.dir)).unwrap();
    assert_eq!(
        reader.read_backfill_import(&f.expected).unwrap(),
        Some(partial.clone())
    );
    assert_eq!(std::fs::read(path(&f.dir)).unwrap(), before);
    // Duplicate binding must preserve the real partial state and stage rows.
    let duplicate = f.bind().unwrap();
    assert_eq!(duplicate.outcome, HistoricalIntakeOutcome::Duplicate);
    assert_eq!(duplicate.binding, partial);
    let mut writer = MemoryStore::open_managed(&path(&f.dir), f.descriptor.scope.clone()).unwrap();
    writer
        .append_historical_entries(&f.descriptor, 1, &f.entries[1..])
        .unwrap();
    writer.seal_historical_import(&f.descriptor).unwrap();
    drop(writer);
    let reopened =
        MemoryStore::open_managed_read_only(&path(&f.dir), f.descriptor.scope.clone()).unwrap();
    deny_bodies(&reopened.connection);
    let sealed = reopened.read_backfill_import(&f.expected).unwrap().unwrap();
    assert!(sealed.storage.sealed);
    assert_eq!(
        sealed.storage.stored_event_count,
        f.descriptor.expected_event_count
    );
    assert_eq!(
        sealed.storage.stored_encoded_bytes,
        f.descriptor.expected_encoded_bytes
    );
    assert_eq!(sealed.original_read, f.diagnostics);
    assert_eq!(
        sealed.storage.origin.acceptance,
        HistoricalAcceptance::AcceptanceUnknown
    );
    assert_eq!(count(&f.historical.connection, "historical_progress"), 2);
    assert_eq!(format!("{sealed:?}"), "BackfillImportBinding(<protected>)");
}

#[test]
fn suffix_growth_keeps_original_diagnostics_but_a_different_prefix_conflicts() {
    let mut f = Fixture::new();
    let first = f.bind().unwrap().binding;
    f.diagnostics.retained_event_count += 5;
    f.diagnostics.retained_encoded_bytes += 512;
    let duplicate = f.bind().unwrap();
    assert_eq!(duplicate.outcome, HistoricalIntakeOutcome::Duplicate);
    assert_eq!(duplicate.binding, first);
    assert_ne!(duplicate.binding.original_read, f.diagnostics);
    f.descriptor.snapshot_digest = "a".repeat(64);
    assert_eq!(f.bind(), Err(invalid(ValidationError::SourceConflict)));
    assert_eq!(f.lookup().unwrap(), Some(first));
}

#[test]
fn disconnected_import_after_anchor_even_matching_or_other_generation_is_not_adopted() {
    for other_generation in [false, true] {
        let mut f = Fixture::new();
        let mut detached = if other_generation {
            acquire(&f.dir, "detached")
        } else {
            MemoryStore::open_managed(&path(&f.dir), f.descriptor.scope.clone()).unwrap()
        };
        let d = HistoricalImportDescriptor {
            scope: detached.scope().clone(),
            ..f.descriptor.clone()
        };
        assert_eq!(
            detached.begin_historical_import(&d).unwrap(),
            HistoricalIntakeOutcome::Stored
        );
        let before = std::fs::read(path(&f.dir)).unwrap();
        assert_eq!(
            f.lookup().unwrap(),
            None,
            "an equal ID/descriptor is not an association"
        );
        assert_eq!(f.bind(), Err(invalid(ValidationError::SourceConflict)));
        assert_eq!(std::fs::read(path(&f.dir)).unwrap(), before);
        assert_eq!(count(&detached.connection, "historical_imports"), 1);
        assert_eq!(count(&detached.connection, "historical_progress"), 2);
        assert_eq!(count(&detached.connection, "backfill_import_bindings"), 0);
        assert_eq!(
            detached.begin_historical_import(&d).unwrap(),
            HistoricalIntakeOutcome::Duplicate
        );
    }
}

#[test]
fn source_creation_stage_initialization_and_association_failures_rollback_together() {
    for trigger in [
        "CREATE TRIGGER fail BEFORE INSERT ON historical_imports BEGIN SELECT RAISE(ABORT,'test'); END;",
        "CREATE TRIGGER fail BEFORE INSERT ON historical_progress WHEN NEW.stage='reflector' BEGIN SELECT RAISE(ABORT,'test'); END;",
        "CREATE TRIGGER fail BEFORE INSERT ON backfill_import_bindings BEGIN SELECT RAISE(ABORT,'test'); END;",
        // Corruption of the freshly initialized descriptor must not become the selection.
        "CREATE TRIGGER fail AFTER INSERT ON historical_imports BEGIN UPDATE historical_imports SET descriptor=json_set(descriptor,'$.snapshot_digest',printf('%064d',0)); END;",
    ] {
        let mut f = Fixture::new();
        let c = db(&f.dir);
        c.execute_batch(trigger).unwrap();
        let before = std::fs::read(path(&f.dir)).unwrap();
        let failed = f.bind();
        if trigger.contains("AFTER INSERT") {
            assert_eq!(failed, Err(StoreError::InvalidStoredData));
        } else {
            assert!(matches!(failed, Err(StoreError::Storage { .. })));
        }
        f.assert_absent();
        assert_eq!(std::fs::read(path(&f.dir)).unwrap(), before);
        c.execute_batch("DROP TRIGGER fail").unwrap();
        assert_eq!(f.bind().unwrap().outcome, HistoricalIntakeOutcome::Stored);
    }
    let mut f = Fixture::new();
    let c = db(&f.dir);
    c.execute_batch("BEGIN; SELECT count(*) FROM historical_imports;")
        .unwrap();
    assert_eq!(
        f.bind(),
        Err(StoreError::Storage {
            sqlite_code: Some(5)
        })
    );
    f.assert_absent();
    c.execute_batch("ROLLBACK").unwrap();
    assert_eq!(f.bind().unwrap().outcome, HistoricalIntakeOutcome::Stored);
}

#[test]
fn changed_boundary_owner_generation_scope_and_window_refuse_without_effects() {
    let mut f = Fixture::new();
    let mut wrong_boundary = f.boundary.clone();
    wrong_boundary.target.owner.engine_id = "other-engine".into();
    assert_eq!(
        f.historical.bind_backfill_import(
            &f.expected,
            &wrong_boundary,
            &f.descriptor,
            &f.prefix,
            &f.diagnostics
        ),
        Err(StoreError::ReadBindingMismatch)
    );
    for expected in [
        MemoryOwnerBinding {
            owner: MemoryOwnerIdentity {
                session_id: "foreign".into(),
                ..f.expected.owner.clone()
            },
            ..f.expected.clone()
        },
        MemoryOwnerBinding {
            active_window: MemoryWindowId::try_from(2).unwrap(),
            ..f.expected.clone()
        },
    ] {
        assert_eq!(
            f.historical.bind_backfill_import(
                &expected,
                &f.boundary,
                &f.descriptor,
                &f.prefix,
                &f.diagnostics
            ),
            Err(StoreError::ReadBindingMismatch)
        );
        assert_eq!(
            f.historical.read_backfill_import(&expected),
            Err(StoreError::ReadBindingMismatch)
        );
    }
    let mut live = acquire(&f.dir, "live");
    let generated = HistoricalImportDescriptor {
        scope: live.scope().clone(),
        ..f.descriptor.clone()
    };
    assert!(live
        .bind_backfill_import(
            &f.expected,
            &f.boundary,
            &generated,
            &f.prefix,
            &f.diagnostics
        )
        .is_err());
    assert!(f
        .historical
        .bind_backfill_import(
            &f.expected,
            &f.boundary,
            &generated,
            &f.prefix,
            &f.diagnostics
        )
        .is_err());
    let mut l = locator();
    l.session_id = "foreign".into();
    let mut foreign = MemoryStore::acquire(&path(&f.dir), &l, None).unwrap();
    let foreign_d = HistoricalImportDescriptor {
        scope: foreign.scope().clone(),
        ..f.descriptor.clone()
    };
    assert!(foreign
        .bind_backfill_import(
            &f.expected,
            &f.boundary,
            &foreign_d,
            &f.prefix,
            &f.diagnostics
        )
        .is_err());
    assert!(f
        .historical
        .bind_backfill_import(
            &f.expected,
            &f.boundary,
            &foreign_d,
            &f.prefix,
            &f.diagnostics
        )
        .is_err());
    let mut forged = f.descriptor.scope.clone();
    forged.plugin_scope_epoch = "stale".into();
    assert!(MemoryStore::open_managed(&path(&f.dir), forged).is_err());
    f.assert_absent();
    // No managed boundary: matching caller metadata cannot create one here.
    let foreign_expected = foreign.read_memory_owner_binding().unwrap();
    assert_eq!(
        foreign.bind_backfill_import(
            &foreign_expected,
            &f.boundary,
            &foreign_d,
            &f.prefix,
            &f.diagnostics
        ),
        Err(StoreError::ReadBindingMismatch)
    );
}

#[test]
fn extent_arithmetic_limits_pinned_identity_and_empty_digest_are_validated() {
    let mut f = Fixture::new();
    for diagnostics in [
        BackfillReadDiagnostics {
            retained_event_count: f.prefix.end_ordinal_exclusive,
            ..f.diagnostics.clone()
        },
        BackfillReadDiagnostics {
            retained_event_count: u64::MAX,
            ..f.diagnostics.clone()
        },
        BackfillReadDiagnostics {
            retained_encoded_bytes: u64::MAX,
            ..f.diagnostics.clone()
        },
        BackfillReadDiagnostics {
            retained_encoded_bytes: MAX_BACKFILL_READ_BYTES + 1,
            ..f.diagnostics.clone()
        },
        BackfillReadDiagnostics {
            retained_event_count: MAX_HISTORICAL_EVENTS + 1,
            ..f.diagnostics.clone()
        },
        BackfillReadDiagnostics {
            retained_encoded_bytes: f.prefix.prefix_encoded_bytes,
            ..f.diagnostics.clone()
        },
        BackfillReadDiagnostics {
            retained_encoded_bytes: f.prefix.prefix_encoded_bytes + 2,
            ..f.diagnostics.clone()
        },
        BackfillReadDiagnostics {
            retained_encoded_bytes: f.prefix.prefix_encoded_bytes - 1,
            ..f.diagnostics.clone()
        },
    ] {
        assert!(f
            .historical
            .bind_backfill_import(
                &f.expected,
                &f.boundary,
                &f.descriptor,
                &f.prefix,
                &diagnostics
            )
            .is_err());
        f.assert_absent();
    }
    for descriptor in [
        HistoricalImportDescriptor {
            import_id: "not-reserved".into(),
            ..f.descriptor.clone()
        },
        HistoricalImportDescriptor {
            source_format: "unqualified".into(),
            ..f.descriptor.clone()
        },
        HistoricalImportDescriptor {
            expected_event_count: u64::MAX,
            ..f.descriptor.clone()
        },
        HistoricalImportDescriptor {
            expected_encoded_bytes: 0,
            ..f.descriptor.clone()
        },
    ] {
        assert!(f
            .historical
            .bind_backfill_import(
                &f.expected,
                &f.boundary,
                &descriptor,
                &f.prefix,
                &f.diagnostics
            )
            .is_err());
        f.assert_absent();
    }
    for prefix in [
        BackfillPrefixExtent {
            boundary_entry_id: "terminal-not-admission".into(),
            ..f.prefix.clone()
        },
        BackfillPrefixExtent {
            end_ordinal_exclusive: u64::MAX,
            ..f.prefix.clone()
        },
        BackfillPrefixExtent {
            prefix_encoded_bytes: u64::MAX,
            ..f.prefix.clone()
        },
    ] {
        assert!(f
            .historical
            .bind_backfill_import(
                &f.expected,
                &f.boundary,
                &f.descriptor,
                &prefix,
                &f.diagnostics
            )
            .is_err());
        f.assert_absent();
    }
    assert!(serde_json::from_str::<BackfillReadDiagnostics>(
        r#"{"retained_event_count":-1,"retained_encoded_bytes":10}"#
    )
    .is_err());
    assert!(serde_json::from_str::<BackfillPrefixExtent>(
        r#"{"end_ordinal_exclusive":0,"boundary_entry_id":"x","prefix_encoded_bytes":-1}"#
    )
    .is_err());
    // Exact upper read bounds are accepted as diagnostics, not suffix proof.
    f.diagnostics = BackfillReadDiagnostics {
        retained_event_count: MAX_HISTORICAL_EVENTS,
        retained_encoded_bytes: MAX_BACKFILL_READ_BYTES,
    };
    f.bind().unwrap();
}

#[test]
fn empty_pre_admission_prefix_is_bound_and_sealed_by_existing_store() {
    let mut f = Fixture::new();
    f.descriptor.expected_event_count = 0;
    f.descriptor.expected_encoded_bytes = 0;
    f.prefix.end_ordinal_exclusive = 0;
    f.prefix.prefix_encoded_bytes = 0;
    assert!(
        f.bind().is_err(),
        "nonempty digest cannot identify the empty stream"
    );
    f.assert_absent();
    f.descriptor.snapshot_digest = format!("{:x}", Sha256::digest(b""));
    f.diagnostics = BackfillReadDiagnostics {
        retained_event_count: 1,
        retained_encoded_bytes: 64,
    };
    let binding = f.bind().unwrap().binding;
    assert!(!binding.storage.sealed);
    f.historical.seal_historical_import(&f.descriptor).unwrap();
    assert!(f.lookup().unwrap().unwrap().storage.sealed);
    assert_eq!(count(&f.historical.connection, "historical_entries"), 0);
}

#[test]
fn reset_preserves_archive_but_no_active_read_or_bind_can_reactivate_it() {
    let mut f = Fixture::new();
    f.bind().unwrap();
    MemoryStore::reset_locator(&path(&f.dir), &locator()).unwrap();
    assert_eq!(f.lookup(), Err(StoreError::ReadBindingMismatch));
    assert_eq!(f.bind(), Err(StoreError::ReadBindingMismatch));
    let current = f.historical.read_memory_owner_binding().unwrap();
    assert_eq!(f.historical.read_backfill_import(&current).unwrap(), None);
    assert_eq!(
        f.historical.bind_backfill_import(
            &current,
            &f.boundary,
            &f.descriptor,
            &f.prefix,
            &f.diagnostics
        ),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(
        count(&f.historical.connection, "backfill_import_bindings"),
        1
    );
    assert_eq!(count(&f.historical.connection, "historical_imports"), 1);
    assert_eq!(
        f.historical
            .read_archived_backfill_boundary(&f.expected.owner, f.expected.active_window)
            .unwrap(),
        Some(f.boundary)
    );
    assert_eq!(f.historical.read_memory_owner_binding().unwrap(), current);
}

#[test]
fn exact_retirement_deletes_both_dependencies_atomically_and_preserves_neighbors() {
    for by_handle in [false, true] {
        let mut f = Fixture::new();
        f.bind().unwrap();
        let reader =
            MemoryStore::open_managed_read_only(&path(&f.dir), f.descriptor.scope.clone()).unwrap();
        let mut l = locator();
        l.session_id = "neighbor".into();
        let mut n = MemoryStore::acquire(&path(&f.dir), &l, None).unwrap();
        let boundary = bound(save(&mut n, "neighbor", &setup()));
        let expected = n.read_memory_owner_binding().unwrap();
        let descriptor = HistoricalImportDescriptor {
            scope: n.scope().clone(),
            import_id: boundary.import_id.clone(),
            ..f.descriptor.clone()
        };
        let neighbor = n
            .bind_backfill_import(&expected, &boundary, &descriptor, &f.prefix, &f.diagnostics)
            .unwrap()
            .binding;
        let c = db(&f.dir);
        c.execute_batch("CREATE TRIGGER fail BEFORE DELETE ON historical_imports BEGIN SELECT RAISE(ABORT,'test'); END;").unwrap();
        assert!(f.historical.retire().is_err());
        assert!(f.lookup().unwrap().is_some());
        assert_eq!(count(&c, "backfill_import_bindings"), 2);
        c.execute_batch("DROP TRIGGER fail").unwrap();
        if by_handle {
            f.historical.retire().unwrap();
        } else {
            MemoryStore::retire_locator(&path(&f.dir), &locator()).unwrap();
        }
        assert_eq!(f.lookup(), Err(StoreError::RetiredScope));
        assert_eq!(
            reader.read_backfill_import(&f.expected),
            Err(StoreError::RetiredScope)
        );
        assert_eq!(f.bind(), Err(StoreError::RetiredScope));
        assert_eq!(count(&c, "backfill_import_bindings"), 1);
        assert_eq!(count(&c, "historical_imports"), 1);
        assert_eq!(n.read_backfill_import(&expected).unwrap(), Some(neighbor));
        assert_eq!(
            c.query_row("SELECT count(*) FROM pragma_foreign_key_check", [], |r| r
                .get::<_, i64>(
                0
            ))
            .unwrap(),
            0
        );
    }
}

#[test]
fn constraints_and_integrity_checks_reject_broken_associations_without_body_reads() {
    for mutation in [
        "DROP TRIGGER backfill_import_binding_immutable; UPDATE backfill_import_bindings SET prefix='{}'",
        "DROP TRIGGER backfill_import_binding_immutable; UPDATE backfill_import_bindings SET original_read=json_set(original_read,'$.retained_encoded_bytes',9999)",
        "DROP TRIGGER backfill_import_binding_immutable; UPDATE backfill_import_bindings SET boundary_digest=printf('%064d',0)",
        "DROP TRIGGER backfill_import_binding_immutable; UPDATE backfill_import_bindings SET scope='{}'",
        "DROP TRIGGER backfill_import_descriptor_immutable; UPDATE historical_imports SET descriptor=json_set(descriptor,'$.snapshot_digest',printf('%064d',0))",
        "UPDATE historical_imports SET sealed=1",
        "DELETE FROM historical_imports",
        "DELETE FROM backfill_boundaries",
    ] {
        let mut f = Fixture::new();
        f.bind().unwrap();
        let c = db(&f.dir);
        c.pragma_update(None, "foreign_keys", false).unwrap(); // Corruption fixture only.
        c.execute_batch(mutation).unwrap();
        let before = std::fs::read(path(&f.dir)).unwrap();
        deny_bodies(&f.historical.connection);
        assert!(f.lookup().is_err(), "{mutation}");
        assert!(f.bind().is_err(), "{mutation}");
        assert_eq!(std::fs::read(path(&f.dir)).unwrap(), before);
    }
    let mut f = Fixture::new();
    f.bind().unwrap();
    let c = db(&f.dir);
    c.pragma_update(None, "foreign_keys", true).unwrap();
    for sql in [
        "UPDATE backfill_import_bindings SET prefix='{}'",
        "UPDATE historical_imports SET descriptor='{}'",
        "DELETE FROM historical_imports",
        "DELETE FROM backfill_boundaries",
    ] {
        assert!(c.execute_batch(sql).is_err(), "{sql}");
    }
}
