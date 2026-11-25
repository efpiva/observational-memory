#[path = "fixtures/terminal.rs"]
mod terminal;
use om_core::{records::*, source_json::PathPart, source_prepare::SourceFields, store::*};

#[test]
fn task_1b_fragment_terminal_rematches_stored_plan_and_renders_only_selected_evidence() {
    let (dir, mut s, d, input) = fixture(0);
    // Existing worker installs metadata for all three fragments, but only the
    // first is examined. Looking up the second must not turn it into a witness.
    s.commit_historical_observer_fragment("install", &input, &[])
        .unwrap();
    let index = 1;
    let f = &input.plan.fragments[index];
    let r = TerminalSourceReference {
        scope: s.scope().clone(),
        source: SourceReference {
            entry_id: f.fragment_id.clone(),
            content_digest: f.body_digest.clone(),
            parent_entry_id: None,
            sequence: None,
            timestamp: input.entry.source.timestamp.clone(),
        },
        origin: TerminalSourceOrigin::HistoricalFragment {
            import_id: d.import_id.clone(),
            snapshot_digest: d.snapshot_digest.clone(),
            ordinal: 0,
            manifest_digest: input.plan.manifest_digest.clone(),
            fragment_index: index,
        },
    };
    let selection = SourceFields {
        source_id: input.entry.source.entry_id.clone(),
        captured_json: input.entry.raw_json.clone(),
        object_paths: vec![vec![]],
        value_paths: vec![vec![PathPart::Key("text".into())]],
        excluded_paths: vec![],
    };
    let expected = render_historical_fragment(
        &d,
        &input.entry,
        &selection,
        HISTORICAL_FRAGMENT_SELECTION_PROFILE,
        &[],
        &input.plan,
        index,
    )
    .unwrap()
    .body;
    let owner = s.read_memory_owner_binding().unwrap().owner;
    let before = durable(&dir);
    let h = terminal::exact(&s, &r, &expected);
    terminal::isolation(&s, &h);
    for i in 0..5 {
        let mut bad = h.clone();
        if let TerminalSourceOrigin::HistoricalFragment {
            import_id,
            snapshot_digest,
            ordinal,
            manifest_digest,
            fragment_index,
        } = &mut bad.reference.origin
        {
            match i {
                0 => import_id.push('x'),
                1 => *snapshot_digest = "0".repeat(64),
                2 => *ordinal = 1,
                3 => *manifest_digest = "0".repeat(64),
                _ => *fragment_index = 0,
            }
        }
        if i == 0 || i == 2 {
            assert_eq!(
                s.read_terminal_source_header(&owner, &bad.reference, MAX_TERMINAL_HEADER_BYTES)
                    .unwrap(),
                None
            );
            assert_eq!(
                s.read_terminal_source_bound(&owner, &bad, MAX_BOUND_TERMINAL_BYTES)
                    .unwrap(),
                None
            );
        } else {
            terminal::refuses(&s, &owner, &bad);
        }
    }
    let mut bad = h.clone();
    if let TerminalSourceContainer::HistoricalFragment { plan, .. } = &mut bad.container {
        plan.manifest.fields[0].path = vec![PathPart::Key("other".into())];
    }
    assert_eq!(
        s.read_terminal_source_bound(&owner, &bad, MAX_BOUND_TERMINAL_BYTES),
        Err(StoreError::ReadBindingMismatch)
    );
    let mut event = h.clone();
    event.reference.origin = TerminalSourceOrigin::HistoricalEvent {
        import_id: d.import_id.clone(),
        snapshot_digest: d.snapshot_digest.clone(),
        ordinal: 0,
    };
    terminal::refuses(&s, &owner, &event);
    assert_eq!(durable(&dir), before);
    let path = dir.path().join("memory.sqlite");
    let other = MemoryStore::acquire(&path, &locator(), Some("other-generation".into())).unwrap();
    terminal::refuses(&other, &owner, &h);
    MemoryStore::reset_locator(&path, &locator()).unwrap();
    let ro = MemoryStore::open_managed_read_only(&path, s.scope().clone()).unwrap();
    assert_eq!(terminal::exact(&ro, &r, &expected), h);
    // Corrupt parent bytes without changing its header. Metadata remains usable,
    // while rendering independently verifies the separately authorized parent.
    db(&dir)
        .execute(
            "UPDATE historical_entries SET raw_json=?1 WHERE ordinal=0",
            ["x".repeat(input.entry.raw_json.len())],
        )
        .unwrap();
    let before = durable(&dir);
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
    if let TerminalSourceContainer::HistoricalFragment { plan, .. } = &mut stale.container {
        plan.manifest.fields[0].path = vec![PathPart::Key("other".into())];
    }
    assert_eq!(
        ro.read_terminal_source_bound(&owner, &stale, MAX_BOUND_TERMINAL_BYTES),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(durable(&dir), before);
    // Corrupt stored correspondence is not blessed by the supplied valid plan.
    db(&dir)
        .execute(
            "UPDATE historical_fragments SET body_digest=?1 WHERE fragment_index=1",
            ["0".repeat(64)],
        )
        .unwrap();
    assert_eq!(
        ro.read_terminal_source_header(&owner, &r, MAX_TERMINAL_HEADER_BYTES),
        Err(StoreError::InvalidStoredData)
    );
    assert_eq!(
        ro.read_terminal_source_bound(&owner, &h, MAX_BOUND_TERMINAL_BYTES),
        Err(StoreError::InvalidStoredData)
    );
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

use rusqlite::{types::Value, Connection};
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
fn db(dir: &TempDir) -> Connection {
    Connection::open(dir.path().join("memory.sqlite")).unwrap()
}
fn reopen(dir: &TempDir, scope: ScopeIdentity) -> MemoryStore {
    MemoryStore::open_managed(&dir.path().join("memory.sqlite"), scope).unwrap()
}
fn fixture(
    prefix: usize,
) -> (
    TempDir,
    MemoryStore,
    HistoricalImportDescriptor,
    HistoricalFragmentObserverInput,
) {
    let dir = tempfile::tempdir().unwrap();
    let mut s = MemoryStore::acquire(&dir.path().join("memory.sqlite"), &locator(), None).unwrap();
    let mut entries: Vec<_> = (0..prefix)
        .map(|i| HistoricalInputEntry {
            raw_json: "{\"text\":\"small\"}".into(),
            native: HistoricalNativeMetadata {
                entry_id: format!("small-{i}"),
                parent_entry_id: None,
                timestamp: EvidenceTime::Unknown,
            },
        })
        .collect();
    entries.push(HistoricalInputEntry {
        raw_json: format!("{{\"text\":\"{}\"}}", "x".repeat(140_000)),
        native: HistoricalNativeMetadata {
            entry_id: "large".into(),
            parent_entry_id: Some("prior".into()),
            timestamp: EvidenceTime::UnixMillis(123),
        },
    });
    entries.push(HistoricalInputEntry {
        raw_json: "{\"text\":\"after\"}".into(),
        native: HistoricalNativeMetadata {
            entry_id: "after".into(),
            parent_entry_id: None,
            timestamp: EvidenceTime::Unknown,
        },
    });
    let mut hash = Sha256::new();
    let mut bytes = 0;
    for e in &entries {
        hash.update(e.raw_json.as_bytes());
        hash.update(b"\n");
        bytes += e.raw_json.len() as u64 + 1;
    }
    let d = HistoricalImportDescriptor {
        scope: s.scope().clone(),
        import_id: "import".into(),
        source_format: "test-fragments-v1".into(),
        snapshot_digest: format!("{:x}", hash.finalize()),
        expected_event_count: entries.len() as u64,
        expected_encoded_bytes: bytes,
    };
    s.begin_historical_import(&d).unwrap();
    s.append_historical_entries(&d, 0, &entries).unwrap();
    s.seal_historical_import(&d).unwrap();
    let entry = s
        .read_sealed_historical_entries(&d, prefix as u64, 1, MAX_HISTORICAL_PAGE_BYTES)
        .unwrap()
        .entries
        .remove(0);
    let selection = SourceFields {
        source_id: entry.source.entry_id.clone(),
        captured_json: entry.raw_json.clone(),
        object_paths: vec![vec![]],
        value_paths: vec![vec![PathPart::Key("text".into())]],
        excluded_paths: vec![],
    };
    let plan = plan_historical_fragments(
        &d,
        &entry,
        &selection,
        HISTORICAL_FRAGMENT_SELECTION_PROFILE,
        &[],
    )
    .unwrap();
    assert_eq!(plan.fragments.len(), 3);
    let input = HistoricalFragmentObserverInput {
        descriptor: d.clone(),
        expected_stage_revision: 0,
        entry,
        plan,
        fragment_index: 0,
    };
    (dir, s, d, input)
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
fn observation(id: &str, source: SourceReference) -> MemoryRecord {
    MemoryRecord {
        id: id.into(),
        text: "bounded observation".into(),
        metadata: metadata(),
        derivation: Derivation::Observation {
            sources: vec![source],
        },
    }
}
fn record(input: &HistoricalFragmentObserverInput, id: &str) -> MemoryRecord {
    let f = &input.plan.fragments[input.fragment_index];
    observation(
        id,
        SourceReference {
            entry_id: f.fragment_id.clone(),
            content_digest: f.body_digest.clone(),
            parent_entry_id: None,
            sequence: None,
            timestamp: input.entry.source.timestamp.clone(),
        },
    )
}
fn progress(s: &MemoryStore, d: &HistoricalImportDescriptor) -> HistoricalStageProgress {
    s.read_historical_stage_progress(d, Stage::Observer)
        .unwrap()
}
fn page(
    s: &MemoryStore,
    d: &HistoricalImportDescriptor,
    cut: Option<&HistoricalRecordCut>,
) -> HistoricalRecordPage {
    s.read_historical_record_headers(d, RecordKind::Observation, cut, None, 64)
        .unwrap()
}
fn commit(
    s: &mut MemoryStore,
    input: &mut HistoricalFragmentObserverInput,
    records: &[MemoryRecord],
) -> HistoricalCommitResult {
    let result = s
        .commit_historical_observer_fragment(
            &format!("fragment-{}", input.fragment_index),
            input,
            records,
        )
        .unwrap();
    input.expected_stage_revision = result.stage_revision;
    input.fragment_index += 1;
    result
}
fn whole(
    s: &mut MemoryStore,
    d: &HistoricalImportDescriptor,
    limit: usize,
    id: Option<&str>,
) -> HistoricalCommitResult {
    let input = s
        .prepare_historical_observer(d, limit, MAX_HISTORICAL_PAGE_BYTES)
        .unwrap()
        .unwrap();
    let dispositions: Vec<_> = input
        .entries
        .iter()
        .map(|e| HistoricalEntryDisposition {
            ordinal: e.ordinal,
            disposition: HistoricalDisposition::Examined,
        })
        .collect();
    let records = id
        .map(|id| vec![observation(id, input.entries[0].source.clone())])
        .unwrap_or_default();
    s.commit_historical_observer(
        &format!("whole-{}", input.start_ordinal),
        &input,
        &dispositions,
        &records,
    )
    .unwrap()
}
/// Compare every relevant durable row, including nullable examination and saved last result.
fn durable(dir: &TempDir) -> Vec<Vec<Vec<Value>>> {
    let c = db(dir);
    [
        "historical_fragment_plans",
        "historical_fragments",
        "historical_dispositions",
        "historical_records",
        "historical_progress",
        "historical_imports",
        "historical_entries",
        "scopes",
    ]
    .iter()
    .map(|table| {
        let mut stmt = c
            .prepare(&format!("SELECT * FROM {table} ORDER BY 1,2,3"))
            .unwrap();
        let width = stmt.column_count();
        stmt.query_map([], |r| (0..width).map(|i| r.get::<_, Value>(i)).collect())
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    })
    .collect()
}

#[test]
fn first_middle_final_clean_empty_and_records_are_atomic_reopen_and_complete_once() {
    let (dir, mut s, d, mut input) = fixture(0);
    assert!(s.read_historical_fragment_plan(&d, 0).unwrap().is_none());
    let r0 = record(&input, "f0");
    let first = commit(&mut s, &mut input, &[r0.clone()]);
    assert_eq!(
        first.cursor,
        HistoricalCursor::Observer {
            next_ordinal: 0,
            fragment: Some(HistoricalFragmentCursor {
                manifest_digest: input.plan.manifest_digest.clone(),
                next_fragment: 1
            })
        }
    );
    assert_eq!(
        s.read_historical_fragment_plan(&d, 0).unwrap(),
        Some(input.plan.clone())
    );
    assert!(s
        .read_historical_dispositions(&d, 0, 16)
        .unwrap()
        .is_empty());
    assert!(s
        .prepare_historical_observer(&d, 1, MAX_HISTORICAL_PAGE_BYTES)
        .is_err());
    let partial = page(&s, &d, None);
    assert_eq!(partial.cut.observer_revision, 1);
    assert_eq!(partial.eligible_observer_revision, 0);
    assert_eq!(
        s.read_historical_record_body(&d, &partial.cut, &partial.headers[0])
            .unwrap()
            .record,
        r0
    );
    assert!(s
        .prepare_historical_reflector(&d, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .is_none());
    let scope = s.scope().clone();
    drop(s);
    s = reopen(&dir, scope);
    assert_eq!(progress(&s, &d).last_result, Some(first));
    commit(&mut s, &mut input, &[]);
    assert_eq!(progress(&s, &d).revision, 2);
    assert_eq!(page(&s, &d, None).headers.len(), 1);
    let last_input = input.clone();
    let r2 = record(&input, "f2");
    let last = commit(&mut s, &mut input, &[r2.clone()]);
    assert_eq!(
        last.cursor,
        HistoricalCursor::Observer {
            next_ordinal: 1,
            fragment: None
        }
    );
    assert_eq!(
        s.read_historical_dispositions(&d, 0, 16).unwrap(),
        vec![HistoricalEntryDisposition {
            ordinal: 0,
            disposition: HistoricalDisposition::Examined
        }]
    );
    assert_eq!(page(&s, &d, None).eligible_observer_revision, 3);
    assert_eq!(
        page(&s, &d, Some(&partial.cut)).eligible_observer_revision,
        0
    );
    assert_eq!(
        s.commit_historical_observer_fragment("fragment-2", &last_input, &[r2.clone()])
            .unwrap(),
        last
    );
    let before = durable(&dir);
    let mut changed = r2;
    changed.text.push('!');
    assert!(s
        .commit_historical_observer_fragment("fragment-2", &last_input, &[changed])
        .is_err());
    assert_eq!(durable(&dir), before);
    whole(&mut s, &d, 1, None);
    assert!(s
        .commit_historical_observer_fragment("fragment-2", &last_input, &[])
        .is_err());
    assert_eq!(s.revision().unwrap(), 0);
    let scope = s.scope().clone();
    drop(s);
    s = reopen(&dir, scope);
    assert_eq!(
        progress(&s, &d).cursor,
        HistoricalCursor::Observer {
            next_ordinal: 2,
            fragment: None
        }
    );
}

#[test]
fn stale_whole_input_and_valid_but_repartitioned_plan_cannot_erase_fragment_progress() {
    let (dir, mut s, d, mut input) = fixture(0);
    let stale = s
        .prepare_historical_observer(&d, 1, MAX_HISTORICAL_PAGE_BYTES)
        .unwrap()
        .unwrap();
    commit(&mut s, &mut input, &[]);
    let before = durable(&dir);
    assert!(s
        .commit_historical_observer(
            "competing",
            &stale,
            &[HistoricalEntryDisposition {
                ordinal: 0,
                disposition: HistoricalDisposition::Examined
            }],
            &[]
        )
        .is_err());
    // Different ordered object inspection remains a valid pure plan, but not the installed plan.
    let selection = SourceFields {
        source_id: input.entry.source.entry_id.clone(),
        captured_json: input.entry.raw_json.clone(),
        object_paths: vec![vec![], vec![]],
        value_paths: vec![vec![PathPart::Key("text".into())]],
        excluded_paths: vec![],
    };
    let mut replaced = input.clone();
    replaced.plan = plan_historical_fragments(
        &d,
        &input.entry,
        &selection,
        HISTORICAL_FRAGMENT_SELECTION_PROFILE,
        &[],
    )
    .unwrap();
    assert!(s
        .commit_historical_observer_fragment("replacement", &replaced, &[])
        .is_err());
    let mut stale = input.clone();
    stale.fragment_index = 0;
    assert!(s
        .commit_historical_observer_fragment("rewind", &stale, &[])
        .is_err());
    assert_eq!(durable(&dir), before);
}

#[test]
fn invalid_citations_and_pure_input_changes_leave_first_install_absent() {
    let (dir, mut s, d, input) = fixture(0);
    let before = durable(&dir);
    for mut r in [
        observation("parent", input.entry.source.clone()),
        record(&input, "fragment"),
    ] {
        if r.id == "fragment" {
            if let Derivation::Observation { sources } = &mut r.derivation {
                sources[0].sequence = Some(7);
            }
        }
        assert!(s
            .commit_historical_observer_fragment("bad", &input, &[r])
            .is_err());
    }
    for change in ["index", "body", "context", "manifest", "ordinal"] {
        let mut changed = input.clone();
        match change {
            "index" => changed.fragment_index = 1024,
            "body" => changed.plan.fragments[0].body_digest = "0".repeat(64),
            "context" => changed.plan.manifest.context_field_indices = vec![usize::MAX],
            "manifest" => changed.plan.manifest_digest = "0".repeat(64),
            _ => changed.entry.ordinal = 1,
        }
        assert!(
            s.commit_historical_observer_fragment("bad", &changed, &[])
                .is_err(),
            "{change}"
        );
    }
    assert!(s.read_historical_fragment_plan(&d, 0).unwrap().is_none());
    assert_eq!(durable(&dir), before);
}

fn late_checkpoint_rollback(final_fragment: bool) {
    let (dir, mut s, d, mut input) = fixture(0);
    if final_fragment {
        let r = record(&input, "first");
        commit(&mut s, &mut input, &[r]);
        commit(&mut s, &mut input, &[]);
    }
    let before = durable(&dir);
    let before_progress = progress(&s, &d);
    let scope = s.scope().clone();
    db(&dir).execute_batch("CREATE TRIGGER obstruction BEFORE UPDATE ON historical_progress WHEN NEW.stage='observer' BEGIN SELECT RAISE(IGNORE); END").unwrap();
    let r = record(&input, "failed-record");
    assert_eq!(
        s.commit_historical_observer_fragment("late-failure", &input, &[r]),
        Err(StoreError::InvalidStoredData)
    );
    assert_eq!(durable(&dir), before);
    assert_eq!(progress(&s, &d), before_progress);
    drop(s);
    let mut s = reopen(&dir, scope);
    assert_eq!(durable(&dir), before);
    assert_eq!(progress(&s, &d), before_progress);
    assert_eq!(
        s.read_historical_fragment_plan(&d, 0).unwrap().is_some(),
        final_fragment
    );
    assert!(s
        .read_historical_dispositions(&d, 0, 16)
        .unwrap()
        .is_empty());
    db(&dir).execute_batch("DROP TRIGGER obstruction").unwrap();
    commit(&mut s, &mut input, &[]);
}
#[test]
fn late_observer_checkpoint_failure_rolls_back_first_fragment_install_after_reopen() {
    late_checkpoint_rollback(false);
}
#[test]
fn late_observer_checkpoint_failure_rolls_back_final_fragment_preserving_prior_state_after_reopen()
{
    late_checkpoint_rollback(true);
}

#[test]
fn frozen_completion_cut_and_old_prepared_reflector_defer_partial_records_before_body_reads() {
    let (dir, mut s, d, mut input) = fixture(4);
    for i in 0..4 {
        whole(&mut s, &d, 1, Some(&format!("whole-{i}")));
    }
    input.expected_stage_revision = 4;
    let r = record(&input, "f0");
    commit(&mut s, &mut input, &[r]);
    let r = record(&input, "f1");
    commit(&mut s, &mut input, &[r]);
    let old = page(&s, &d, None);
    assert_eq!(old.cut.observer_revision, 6);
    assert_eq!(old.eligible_observer_revision, 4);
    assert_eq!(old.headers.len(), 6);
    let rp = s
        .prepare_historical_reflector(&d, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .unwrap();
    assert_eq!(rp.upper_observer_revision, 6);
    assert_eq!(rp.observations.len(), 4);
    // Corrupt an ineligible body: preparation must never hydrate it.
    let original: String = db(&dir)
        .query_row(
            "SELECT payload FROM historical_records WHERE id='f0'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    db(&dir).execute("UPDATE historical_records SET payload=replace(payload,'bounded','BROKEN!') WHERE id='f0'",[]).unwrap();
    assert_eq!(
        s.prepare_historical_reflector(&d, 64, MAX_REFLECTOR_INPUT_BYTES)
            .unwrap(),
        Some(rp.clone())
    );
    assert!(s
        .read_historical_record_body(&d, &old.cut, &old.headers[4])
        .is_err());
    db(&dir)
        .execute(
            "UPDATE historical_records SET payload=?1 WHERE id='f0'",
            [original],
        )
        .unwrap();
    let r = record(&input, "f2");
    commit(&mut s, &mut input, &[r]);
    assert_eq!(page(&s, &d, Some(&old.cut)).eligible_observer_revision, 4);
    assert_eq!(page(&s, &d, None).eligible_observer_revision, 7);
    s.commit_historical_reflector("old-prepared", &rp, &[])
        .unwrap();
    let current = page(&s, &d, None);
    assert!(current.headers[..4].iter().all(|h| h.reflected));
    assert!(current.headers[4..].iter().all(|h| !h.reflected));
    let fresh = s
        .prepare_historical_reflector(&d, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .unwrap();
    assert_eq!(fresh.observations.len(), 3);
    assert_eq!(fresh.observations[0].record.id, "f0");
    s.commit_historical_reflector("fresh", &fresh, &[]).unwrap();
    let mut impossible = old.cut.clone();
    impossible.reflector_revision = 2;
    impossible.reflected_after = Some(fresh.observations.last().unwrap().header.coordinate);
    assert!(s
        .read_historical_record_headers(&d, RecordKind::Observation, Some(&impossible), None, 64)
        .is_err());
}

#[test]
fn mixed_whole_batches_exclusions_and_fragment_prefix_own_revisions_without_gaps() {
    let (_dir, mut s, d, mut input) = fixture(4);
    whole(&mut s, &d, 2, Some("batch-two"));
    let p = s
        .prepare_historical_observer(&d, 2, MAX_HISTORICAL_PAGE_BYTES)
        .unwrap()
        .unwrap();
    let dispositions: Vec<_> = p
        .entries
        .iter()
        .map(|e| HistoricalEntryDisposition {
            ordinal: e.ordinal,
            disposition: HistoricalDisposition::Excluded {
                reason: HistoricalExclusion::GeneratedSummary,
            },
        })
        .collect();
    s.commit_historical_observer("excluded", &p, &dispositions, &[])
        .unwrap();
    assert_eq!(page(&s, &d, None).eligible_observer_revision, 2);
    input.expected_stage_revision = 2;
    for _ in 0..3 {
        commit(&mut s, &mut input, &[]);
    }
    whole(&mut s, &d, 1, None);
    assert_eq!(progress(&s, &d).revision, 6);
    assert_eq!(page(&s, &d, None).eligible_observer_revision, 6);
    assert_eq!(s.read_historical_dispositions(&d, 0, 16).unwrap().len(), 6);
}

#[test]
fn fragment_metadata_citations_ignore_corrupt_originals_but_commit_detects_them() {
    let (dir, mut s, d, mut input) = fixture(0);
    let r = record(&input, "partial");
    commit(&mut s, &mut input, &[r.clone()]);
    let before = page(&s, &d, None);
    let plan = s.read_historical_fragment_plan(&d, 0).unwrap();
    db(&dir)
        .execute(
            "UPDATE historical_entries SET raw_json=?1 WHERE ordinal=0",
            ["x".repeat(input.entry.raw_json.len())],
        )
        .unwrap();
    assert_eq!(s.read_historical_fragment_plan(&d, 0).unwrap(), plan);
    assert_eq!(
        s.read_historical_record_body(&d, &before.cut, &before.headers[0])
            .unwrap()
            .record,
        r
    );
    assert_eq!(
        s.commit_historical_observer_fragment("corrupt-source", &input, &[]),
        Err(StoreError::InvalidStoredData)
    );
    assert!(s
        .read_sealed_historical_entries(&d, 0, 1, MAX_HISTORICAL_PAGE_BYTES)
        .is_err());
    db(&dir)
        .execute(
            "UPDATE historical_entries SET raw_json=?1 WHERE ordinal=0",
            [&input.entry.raw_json],
        )
        .unwrap();
    db(&dir)
        .execute(
            "UPDATE historical_fragments SET body_digest=?1 WHERE fragment_index=0",
            ["0".repeat(64)],
        )
        .unwrap();
    assert_eq!(
        s.read_historical_fragment_plan(&d, 0),
        Err(StoreError::InvalidStoredData)
    );
    assert!(s
        .read_historical_record_body(&d, &before.cut, &before.headers[0])
        .is_err());
}

#[test]
fn reset_retains_fragments_and_retirement_removes_them_and_refuses_old_handles() {
    let (dir, mut s, d, mut input) = fixture(0);
    let r = record(&input, "partial");
    commit(&mut s, &mut input, &[r]);
    let before = page(&s, &d, None);
    let p = progress(&s, &d);
    let plan = s.read_historical_fragment_plan(&d, 0).unwrap();
    let old = reopen(&dir, s.scope().clone());
    MemoryStore::reset_locator(&dir.path().join("memory.sqlite"), &locator()).unwrap();
    assert_eq!(progress(&s, &d), p);
    assert_eq!(page(&s, &d, None), before);
    assert_eq!(s.read_historical_fragment_plan(&d, 0).unwrap(), plan);
    s.retire().unwrap();
    assert_eq!(
        old.read_historical_fragment_plan(&d, 0),
        Err(StoreError::RetiredScope)
    );
    assert!(old
        .read_historical_record_body(&d, &before.cut, &before.headers[0])
        .is_err());
    for table in [
        "historical_fragments",
        "historical_fragment_plans",
        "historical_progress",
        "historical_records",
    ] {
        assert_eq!(
            db(&dir)
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                    .get::<_, i64>(0))
                .unwrap(),
            0
        );
    }
}

#[test]
fn corrupt_mixed_revision_ownership_prefix_cursor_and_completion_refuse() {
    for case in [
        "missing",
        "duplicate",
        "order",
        "cursor",
        "digest",
        "early-completion",
        "overlap",
        "union-false-positive",
        "skipped-event",
    ] {
        let (dir, mut s, d, mut input) = fixture(2);
        whole(&mut s, &d, 1, None);
        whole(&mut s, &d, 1, None);
        input.expected_stage_revision = 2;
        commit(&mut s, &mut input, &[]);
        commit(&mut s, &mut input, &[]);
        match case {
            "missing"=>db(&dir).execute_batch("UPDATE historical_fragments SET observer_revision=NULL WHERE fragment_index=0").unwrap(),
            "duplicate"=>db(&dir).execute_batch("UPDATE historical_fragments SET observer_revision=3 WHERE fragment_index=1").unwrap(),
            "order"=>db(&dir).execute_batch("UPDATE historical_fragments SET observer_revision=CASE fragment_index WHEN 0 THEN 4 WHEN 1 THEN 3 ELSE NULL END").unwrap(),
            "cursor"=>{
                let mut p=progress(&s,&d);if let HistoricalCursor::Observer{fragment:Some(ref mut f),..}=p.cursor{f.next_fragment=1;}
                let mut result=p.last_result.clone().unwrap();result.cursor=p.cursor.clone();
                db(&dir).execute("UPDATE historical_progress SET cursor=?1,last_result=?2 WHERE stage='observer'",[serde_json::to_string(&p.cursor).unwrap(),serde_json::to_string(&result).unwrap()]).unwrap();
            },
            "digest"=>{db(&dir).execute("UPDATE historical_fragment_plans SET manifest_digest=?1",["0".repeat(64)]).unwrap();},
            "early-completion"=>db(&dir).execute_batch("INSERT INTO historical_dispositions SELECT scope,import_id,2,4,'examined' FROM historical_imports").unwrap(),
            "overlap"=>db(&dir).execute_batch("UPDATE historical_dispositions SET observer_revision=3 WHERE ordinal=1").unwrap(),
            // Revision union remains {1,2,3,4}, but whole batch owns another event at fragment revision.
            "union-false-positive"=>db(&dir).execute_batch("UPDATE historical_dispositions SET observer_revision=3 WHERE ordinal=1; UPDATE historical_dispositions SET observer_revision=2 WHERE ordinal=0; UPDATE historical_fragments SET observer_revision=1 WHERE fragment_index=0").unwrap(),
            _=>db(&dir).execute_batch("UPDATE historical_dispositions SET observer_revision=CASE ordinal WHEN 0 THEN 2 ELSE 1 END").unwrap(),
        }
        assert_eq!(
            s.read_historical_stage_progress(&d, Stage::Observer),
            Err(StoreError::InvalidStoredData),
            "{case}"
        );
    }
    let (dir, mut s, d, mut input) = fixture(0);
    for _ in 0..3 {
        commit(&mut s, &mut input, &[]);
    }
    db(&dir)
        .execute_batch("UPDATE historical_dispositions SET observer_revision=2")
        .unwrap();
    assert_eq!(
        s.read_historical_stage_progress(&d, Stage::Observer),
        Err(StoreError::InvalidStoredData)
    );
}

#[test]
fn completed_fragment_observations_keep_finite_record_and_byte_pagination() {
    let (_dir, mut s, d, mut input) = fixture(0);
    for f in 0..2 {
        let records: Vec<_> = (0..64)
            .map(|i| record(&input, &format!("f{f}-{i}")))
            .collect();
        commit(&mut s, &mut input, &records);
    }
    assert!(s
        .prepare_historical_reflector(&d, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .is_none());
    commit(&mut s, &mut input, &[]);
    let first = s
        .prepare_historical_reflector(&d, 1, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .unwrap();
    let bytes = serde_json::to_string(&first).unwrap().len() + 16;
    let byte_page = s
        .prepare_historical_reflector(&d, 64, bytes)
        .unwrap()
        .unwrap();
    assert_eq!(byte_page.observations.len(), 1);
    s.commit_historical_reflector("byte-page", &byte_page, &[])
        .unwrap();
    let page = s
        .prepare_historical_reflector(&d, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .unwrap();
    assert_eq!(page.observations.len(), 64);
    assert_eq!(page.observations[0].record.id, "f0-1");
    s.commit_historical_reflector("record-page", &page, &[])
        .unwrap();
    let page = s
        .prepare_historical_reflector(&d, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .unwrap();
    assert_eq!(page.observations.len(), 63);
    s.commit_historical_reflector("last-page", &page, &[])
        .unwrap();
    assert!(s
        .prepare_historical_reflector(&d, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .is_none());
}

#[test]
fn immediate_sqlite_contention_does_not_install_or_retry() {
    let (dir, mut s, d, input) = fixture(0);
    let c = db(&dir);
    c.execute_batch("BEGIN IMMEDIATE").unwrap();
    assert!(s
        .commit_historical_observer_fragment("busy", &input, &[])
        .is_err());
    c.execute_batch("ROLLBACK").unwrap();
    assert!(s.read_historical_fragment_plan(&d, 0).unwrap().is_none());
    assert_eq!(progress(&s, &d).revision, 0);
}

#[test]
fn all_earlier_development_schemas_refuse_without_writes() {
    for version in 1..SCHEMA_VERSION {
        let (dir, s, _, _) = fixture(0);
        let scope = s.scope().clone();
        drop(s);
        db(&dir)
            .pragma_update(None, "user_version", version)
            .unwrap();
        let path = dir.path().join("memory.sqlite");
        let before = std::fs::read(&path).unwrap();
        assert!(
            matches!(MemoryStore::acquire(&path,&locator(),None),Err(StoreError::UnsupportedSchema{version:v}) if v==version)
        );
        assert!(
            matches!(MemoryStore::open_managed(&path,scope.clone()),Err(StoreError::UnsupportedSchema{version:v}) if v==version)
        );
        assert!(
            matches!(MemoryStore::open_managed_read_only(&path,scope),Err(StoreError::UnsupportedSchema{version:v}) if v==version)
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
}
