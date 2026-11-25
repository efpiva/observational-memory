use super::*;
use crate::{source_json::PathPart, source_prepare::SourceFields};
mod reflector;
mod accepted;
mod active_view;

fn install(f: &mut Fixture) {
    f.bind().unwrap();
    f.historical
        .append_historical_entries(&f.descriptor, 0, &f.entries)
        .unwrap();
    f.historical.seal_historical_import(&f.descriptor).unwrap();
}
fn prepare(f: &Fixture, limit: usize) -> HistoricalObserverInput {
    f.historical
        .prepare_installed_historical_observer(
            &f.expected,
            &f.descriptor,
            limit,
            MAX_HISTORICAL_PAGE_BYTES,
        )
        .unwrap()
        .unwrap()
}
fn dispositions(input: &HistoricalObserverInput) -> Vec<InstalledHistoricalEntryDisposition> {
    input
        .entries
        .iter()
        .map(|e| InstalledHistoricalEntryDisposition {
            ordinal: e.ordinal,
            disposition: InstalledHistoricalDisposition::Examined,
        })
        .collect()
}
fn legacy_dispositions(input: &HistoricalObserverInput) -> Vec<HistoricalEntryDisposition> {
    input
        .entries
        .iter()
        .map(|e| HistoricalEntryDisposition {
            ordinal: e.ordinal,
            disposition: HistoricalDisposition::Examined,
        })
        .collect()
}
fn record(id: &str, sources: Vec<SourceReference>) -> MemoryRecord {
    MemoryRecord {
        id: id.into(),
        text: format!("synthetic observation {id}"),
        metadata: RecordMetadata {
            source_time: EvidenceTime::Unknown,
            event_time: EvidenceTime::Unknown,
            importance: Importance::Medium,
            proposed_classification: Classification::NotConfigured,
            admitted_classification: Classification::NotConfigured,
            policy_revision: None,
            explanation: None,
        },
        derivation: Derivation::Observation { sources },
    }
}
fn progress(f: &Fixture) -> HistoricalStageProgress {
    f.historical
        .read_installed_historical_observer_progress(&f.expected, &f.descriptor)
        .unwrap()
}
fn graph_revision(f: &Fixture) -> i64 {
    f.historical
        .connection
        .query_row(
            "SELECT graph_revision FROM memory_owners WHERE locator=?1",
            [NativeSessionLocator::from_scope(&f.descriptor.scope)
                .key()
                .unwrap()],
            |r| r.get(0),
        )
        .unwrap()
}
fn reopen(f: &mut Fixture) {
    f.historical = MemoryStore::open_managed(&path(&f.dir), f.descriptor.scope.clone()).unwrap();
}
fn commit(
    f: &mut Fixture,
    batch: &str,
    input: &HistoricalObserverInput,
    records: &[MemoryRecord],
) -> HistoricalCommitResult {
    f.historical
        .commit_installed_historical_observer(
            &f.expected,
            batch,
            input,
            &dispositions(input),
            records,
        )
        .unwrap()
}

#[test]
fn whole_events_publish_only_common_payloads_with_typed_prefix_lineage_and_independent_progress() {
    let mut f = Fixture::new();
    install(&mut f);
    let checkpoint = f.historical.read_checkpoint().unwrap();
    let input = prepare(&f, 1);
    // Accepted storage changes the source scope revision, not this prepared unit.
    let t = target(&f.historical, "unrelated", "[{}]");
    f.historical
        .capture_turn(&t, CAPTURE_FORMAT, "[{}]")
        .unwrap();
    let records = vec![
        record("one", vec![input.entries[0].source.clone()]),
        record("two", vec![input.entries[0].source.clone()]),
    ];
    let first = commit(&mut f, "first", &input, &records);
    assert_eq!(first.stage_revision, 1);
    assert_eq!(graph_revision(&f), 1);
    assert_eq!(
        f.historical.begin_historical_import(&f.descriptor).unwrap(),
        HistoricalIntakeOutcome::Duplicate
    );
    assert_eq!(count(&f.historical.connection, "historical_records"), 0);
    assert_eq!(
        count(&f.historical.connection, "historical_owner_outputs"),
        2
    );
    assert_eq!(count(&f.historical.connection, "records"), 2);
    for table in [
        "source_bindings",
        "projection_manifests",
        "projection_heads",
    ] {
        assert_eq!(count(&f.historical.connection, table), 0, "{table}");
    }
    let header = f
        .historical
        .read_owner_record_header(&f.expected.owner, "one", None, MAX_OWNER_HEADER_BYTES)
        .unwrap()
        .header
        .unwrap();
    let OwnerRecordEdge::Terminal { reference: r } = &header.lineage[0] else {
        panic!("typed terminal required")
    };
    assert_eq!(r.scope, f.descriptor.scope);
    assert_eq!(r.source, input.entries[0].source);
    assert_eq!(
        r.origin,
        TerminalSourceOrigin::HistoricalEvent {
            import_id: f.descriptor.import_id.clone(),
            snapshot_digest: f.descriptor.snapshot_digest.clone(),
            ordinal: 0
        }
    );
    assert_eq!(header.birth_window, f.expected.active_window);
    assert_eq!(f.historical.read_checkpoint().unwrap(), checkpoint);
    assert_eq!(
        f.historical
            .read_stage_progress(0, Stage::Observer)
            .unwrap()
            .revision,
        0
    );
    assert_eq!(
        f.historical
            .read_stage_progress(0, Stage::Reflector)
            .unwrap()
            .revision,
        0
    );
    assert_eq!(
        f.historical
            .get_capture("unrelated")
            .unwrap()
            .target
            .unwrap()
            .target,
        t
    );
    assert_eq!(commit(&mut f, "first", &input, &records), first);
    let mut changed = records.clone();
    changed[0].text.push('x');
    assert!(f
        .historical
        .commit_installed_historical_observer(
            &f.expected,
            "first",
            &input,
            &dispositions(&input),
            &changed
        )
        .is_err());
    // Legacy routes refuse even an exact duplicate of a committed installed batch.
    assert_eq!(
        f.historical.commit_historical_observer(
            "first",
            &input,
            &legacy_dispositions(&input),
            &records
        ),
        Err(StoreError::ReadBindingMismatch)
    );
    assert!(f
        .historical
        .prepare_historical_observer(&f.descriptor, 1, MAX_HISTORICAL_PAGE_BYTES)
        .is_err());
    assert!(f
        .historical
        .prepare_historical_reflector(&f.descriptor, 1, MAX_REFLECTOR_INPUT_BYTES)
        .is_err());
    reopen(&mut f);
    assert_eq!(progress(&f).last_result, Some(first));
    let next = prepare(&f, 1);
    assert_eq!(next.start_ordinal, 1);
    let empty = commit(&mut f, "empty", &next, &[]);
    assert_eq!(empty.stage_revision, 2);
    assert_eq!(graph_revision(&f), 1);
    assert_eq!(commit(&mut f, "empty", &next, &[]), empty);
    reopen(&mut f);
    assert_eq!(progress(&f).last_result, Some(empty));
    assert_eq!(
        f.historical
            .prepare_installed_historical_observer(
                &f.expected,
                &f.descriptor,
                1,
                MAX_HISTORICAL_PAGE_BYTES
            )
            .unwrap(),
        None
    );
    assert_eq!(f.historical.read_checkpoint().unwrap(), checkpoint);
    assert_eq!(
        f.historical
            .connection
            .query_row(
                "SELECT revision FROM historical_progress WHERE stage='reflector'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
}

#[test]
fn pilot_is_separate_and_installed_route_refuses_even_its_exact_successful_duplicate() {
    let mut f = Fixture::new();
    f.historical.begin_historical_import(&f.descriptor).unwrap();
    f.historical
        .append_historical_entries(&f.descriptor, 0, &f.entries)
        .unwrap();
    f.historical.seal_historical_import(&f.descriptor).unwrap();
    let input = f
        .historical
        .prepare_historical_observer(&f.descriptor, 1, MAX_HISTORICAL_PAGE_BYTES)
        .unwrap()
        .unwrap();
    let records = vec![record("pilot", vec![input.entries[0].source.clone()])];
    assert!(f
        .historical
        .commit_installed_historical_observer(
            &f.expected,
            "pilot",
            &input,
            &dispositions(&input),
            &records
        )
        .is_err());
    let saved = f
        .historical
        .commit_historical_observer("pilot", &input, &legacy_dispositions(&input), &records)
        .unwrap();
    assert_eq!(
        f.historical
            .commit_historical_observer("pilot", &input, &legacy_dispositions(&input), &records)
            .unwrap(),
        saved
    );
    assert!(f
        .historical
        .commit_installed_historical_observer(
            &f.expected,
            "pilot",
            &input,
            &dispositions(&input),
            &records
        )
        .is_err());
    assert!(f
        .historical
        .prepare_installed_historical_observer(
            &f.expected,
            &f.descriptor,
            1,
            MAX_HISTORICAL_PAGE_BYTES
        )
        .is_err());
    assert_eq!(count(&f.historical.connection, "historical_records"), 1);
    assert_eq!(count(&f.historical.connection, "records"), 0);
    assert_eq!(
        count(&f.historical.connection, "historical_owner_outputs"),
        0
    );
    assert!(f
        .historical
        .prepare_historical_reflector(&f.descriptor, 1, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .is_some());
    let (mut f, input) = fragment_fixture_to(false);
    let records = vec![fragment_record(&input, "pilot-fragment")];
    assert!(f
        .historical
        .commit_installed_historical_observer_fragment(&f.expected, "fragment", &input, &records)
        .is_err());
    let saved = f
        .historical
        .commit_historical_observer_fragment("fragment", &input, &records)
        .unwrap();
    assert_eq!(
        f.historical
            .commit_historical_observer_fragment("fragment", &input, &records)
            .unwrap(),
        saved
    );
    assert!(f
        .historical
        .commit_installed_historical_observer_fragment(&f.expected, "fragment", &input, &records)
        .is_err());
    assert_eq!(count(&f.historical.connection, "historical_records"), 1);
    assert_eq!(count(&f.historical.connection, "records"), 0);
}

#[test]
fn missing_or_damaged_installed_origin_or_link_cannot_become_legacy() {
    for mutation in [
        "DELETE FROM backfill_import_bindings",
        "DELETE FROM historical_import_origins",
        "DROP TRIGGER historical_import_origin_immutable; UPDATE historical_import_origins SET destination=0",
        "DROP TRIGGER backfill_import_binding_immutable; UPDATE backfill_import_bindings SET integrity_digest=printf('%064d',0)",
    ] {
        let mut f=Fixture::new(); install(&mut f);
        let input=prepare(&f,1); commit(&mut f,"empty",&input,&[]);
        let c=db(&f.dir); c.pragma_update(None,"foreign_keys",false).unwrap(); c.execute_batch(mutation).unwrap();
        assert!(f.historical.commit_historical_observer("empty",&input,&legacy_dispositions(&input),&[]).is_err(),"{mutation}");
        assert!(f.historical.commit_installed_historical_observer(&f.expected,"empty",&input,&dispositions(&input),&[]).is_err(),"{mutation}");
    }
}

#[test]
fn installed_exclusions_keep_real_reasons_and_require_known_time_below_frozen_cutoff() {
    let mut f = Fixture::new();
    f.entries[0].native.timestamp = EvidenceTime::UnixMillis(-2_000_000);
    install(&mut f);
    let input = prepare(&f, 2);
    let excluded = vec![
        InstalledHistoricalEntryDisposition {
            ordinal: 0,
            disposition: InstalledHistoricalDisposition::Excluded {
                reason: InstalledHistoricalExclusion::BeforeLookback,
            },
        },
        InstalledHistoricalEntryDisposition {
            ordinal: 1,
            disposition: InstalledHistoricalDisposition::Excluded {
                reason: InstalledHistoricalExclusion::GeneratedSummary,
            },
        },
    ];
    let cited_exclusion = vec![record("bad", vec![input.entries[0].source.clone()])];
    assert!(f
        .historical
        .commit_installed_historical_observer(
            &f.expected,
            "excluded",
            &input,
            &excluded,
            &cited_exclusion
        )
        .is_err());
    f.historical
        .commit_installed_historical_observer(&f.expected, "excluded", &input, &excluded, &[])
        .unwrap();
    assert_eq!(graph_revision(&f), 0);
    assert_eq!(
        f.historical
            .read_installed_historical_dispositions(&f.expected, &f.descriptor, 0, 16)
            .unwrap(),
        excluded
    );
    assert_eq!(
        serde_json::from_str::<InstalledHistoricalExclusion>("\"runtime_bookkeeping\"").unwrap(),
        InstalledHistoricalExclusion::RuntimeBookkeeping
    );
    assert!(serde_json::from_str::<HistoricalExclusion>("\"before_lookback\"").is_err());
    for (time, cutoff) in [
        (EvidenceTime::Unknown, Some(-1_234_567)),
        (EvidenceTime::UnixMillis(-1_234_567), Some(-1_234_567)),
        (EvidenceTime::UnixMillis(-1_234_566), Some(-1_234_567)),
        (EvidenceTime::UnixMillis(-2_000_000), None),
    ] {
        let mut f = Fixture::with_setup(&BackfillSetup {
            lookback_cutoff_ms: cutoff,
            ..setup()
        });
        f.entries[0].native.timestamp = time;
        install(&mut f);
        let input = prepare(&f, 1);
        assert!(f
            .historical
            .commit_installed_historical_observer(
                &f.expected,
                "bad-time",
                &input,
                &excluded[..1],
                &[]
            )
            .is_err());
        assert_eq!(progress(&f).revision, 0);
        assert_eq!(graph_revision(&f), 0);
    }
}

fn fragment_fixture() -> (Fixture, HistoricalFragmentObserverInput) {
    fragment_fixture_to(true)
}
fn fragment_fixture_to(installed: bool) -> (Fixture, HistoricalFragmentObserverInput) {
    fragment_fixture_at(installed, 0)
}
fn fragment_fixture_at(
    installed: bool,
    ordinal: usize,
) -> (Fixture, HistoricalFragmentObserverInput) {
    let mut f = Fixture::new();
    f.entries[ordinal].raw_json = format!("{{\"text\":\"{}\"}}", "x".repeat(140_000));
    let framed = f
        .entries
        .iter()
        .map(|e| format!("{}\n", e.raw_json))
        .collect::<String>();
    f.descriptor.snapshot_digest = format!("{:x}", Sha256::digest(framed.as_bytes()));
    f.descriptor.expected_encoded_bytes = framed.len() as u64;
    f.prefix.prefix_encoded_bytes = framed.len() as u64;
    f.diagnostics.retained_encoded_bytes = framed.len() as u64 + 64;
    if installed {
        install(&mut f);
    } else {
        f.historical.begin_historical_import(&f.descriptor).unwrap();
        f.historical
            .append_historical_entries(&f.descriptor, 0, &f.entries)
            .unwrap();
        f.historical.seal_historical_import(&f.descriptor).unwrap();
    }
    if ordinal > 0 {
        assert!(installed);
        let prefix = prepare(&f, ordinal);
        let records = vec![record("prefix", vec![prefix.entries[0].source.clone()])];
        commit(&mut f, "prefix", &prefix, &records);
    }
    let entry = f
        .historical
        .read_sealed_historical_entries(&f.descriptor, ordinal as u64, 1, MAX_HISTORICAL_PAGE_BYTES)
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
        &f.descriptor,
        &entry,
        &selection,
        HISTORICAL_FRAGMENT_SELECTION_PROFILE,
        &[],
    )
    .unwrap();
    assert_eq!(plan.fragments.len(), 3);
    let input = HistoricalFragmentObserverInput {
        descriptor: f.descriptor.clone(),
        expected_stage_revision: if ordinal > 0 { 1 } else { 0 },
        entry,
        plan,
        fragment_index: 0,
    };
    (f, input)
}
fn fragment_record(input: &HistoricalFragmentObserverInput, id: &str) -> MemoryRecord {
    let fragment = &input.plan.fragments[input.fragment_index];
    record(
        id,
        vec![SourceReference {
            entry_id: fragment.fragment_id.clone(),
            content_digest: fragment.body_digest.clone(),
            parent_entry_id: None,
            sequence: None,
            timestamp: input.entry.source.timestamp.clone(),
        }],
    )
}

#[test]
fn fragments_reopen_partial_and_final_completion_with_one_source_cursor_and_no_private_payloads() {
    let (mut f, mut input) = fragment_fixture();
    let checkpoint = f.historical.read_checkpoint().unwrap();
    for index in 0..3 {
        let records = if index == 1 {
            vec![]
        } else {
            vec![fragment_record(&input, &format!("fragment-{index}"))]
        };
        let batch = format!("fragment-{index}");
        let saved = f
            .historical
            .commit_installed_historical_observer_fragment(&f.expected, &batch, &input, &records)
            .unwrap();
        assert_eq!(saved.stage_revision, index as u64 + 1);
        assert_eq!(
            f.historical
                .commit_installed_historical_observer_fragment(
                    &f.expected,
                    &batch,
                    &input,
                    &records
                )
                .unwrap(),
            saved
        );
        assert_eq!(
            f.historical
                .commit_historical_observer_fragment(&batch, &input, &records),
            Err(StoreError::ReadBindingMismatch)
        );
        assert_eq!(count(&f.historical.connection, "historical_records"), 0);
        assert_eq!(
            count(&f.historical.connection, "historical_dispositions"),
            i64::from(index == 2)
        );
        reopen(&mut f);
        assert_eq!(progress(&f).last_result, Some(saved));
        assert_eq!(
            f.historical
                .read_historical_fragment_plan(&f.descriptor, 0)
                .unwrap(),
            Some(input.plan.clone())
        );
        let HistoricalCursor::Observer {
            next_ordinal,
            fragment,
        } = progress(&f).cursor
        else {
            panic!("observer")
        };
        assert_eq!(next_ordinal, u64::from(index == 2));
        if index < 2 {
            assert_eq!(fragment.unwrap().next_fragment, index + 1);
        } else {
            assert_eq!(fragment, None);
        }
        if index < 2 {
            assert!(f
                .historical
                .prepare_installed_historical_observer(
                    &f.expected,
                    &f.descriptor,
                    1,
                    MAX_HISTORICAL_PAGE_BYTES
                )
                .is_err());
        }
        input.expected_stage_revision = index as u64 + 1;
        input.fragment_index += 1;
    }
    assert_eq!(graph_revision(&f), 2); // source rev 3, not graph revision 3.
    assert_eq!(
        count(&f.historical.connection, "historical_owner_outputs"),
        2
    );
    let header = f
        .historical
        .read_owner_record_header(
            &f.expected.owner,
            "fragment-2",
            None,
            MAX_OWNER_HEADER_BYTES,
        )
        .unwrap()
        .header
        .unwrap();
    assert_eq!(header.created_revision, 2);
    let OwnerRecordEdge::Terminal { reference: r } = &header.lineage[0] else {
        panic!("terminal")
    };
    assert_eq!(
        r.origin,
        TerminalSourceOrigin::HistoricalFragment {
            import_id: f.descriptor.import_id.clone(),
            snapshot_digest: f.descriptor.snapshot_digest.clone(),
            ordinal: 0,
            manifest_digest: input.plan.manifest_digest.clone(),
            fragment_index: 2
        }
    );
    assert_eq!(prepare(&f, 1).start_ordinal, 1);
    MemoryStore::reset_locator(&path(&f.dir), &locator()).unwrap();
    assert_eq!(
        f.historical
            .read_historical_fragment_plan(&f.descriptor, 0)
            .unwrap(),
        Some(input.plan.clone())
    );
    input.fragment_index = 2;
    input.expected_stage_revision = 2;
    assert_eq!(
        f.historical.commit_installed_historical_observer_fragment(
            &f.expected,
            "fragment-2",
            &input,
            &[fragment_record(&input, "fragment-2")]
        ),
        Err(StoreError::ReadBindingMismatch)
    );
    assert_eq!(f.historical.read_checkpoint().unwrap(), checkpoint);
    assert_eq!(
        f.historical
            .connection
            .query_row(
                "SELECT revision FROM historical_progress WHERE stage='reflector'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
}

#[test]
fn failed_checkpoint_rolls_back_graph_positions_dispositions_and_fragment_installation() {
    for fragment in [false, true] {
        let (mut f, fragment_input) = fragment_fixture();
        let c = db(&f.dir);
        c.execute_batch("CREATE TRIGGER fail BEFORE UPDATE ON historical_progress BEGIN SELECT RAISE(ABORT,'test'); END;").unwrap();
        let before = std::fs::read(path(&f.dir)).unwrap();
        if fragment {
            let records = vec![fragment_record(&fragment_input, "fragment")];
            assert!(f
                .historical
                .commit_installed_historical_observer_fragment(
                    &f.expected,
                    "fail",
                    &fragment_input,
                    &records
                )
                .is_err());
        } else {
            let input = prepare(&f, 1);
            let records = vec![record("whole", vec![input.entries[0].source.clone()])];
            assert!(f
                .historical
                .commit_installed_historical_observer(
                    &f.expected,
                    "fail",
                    &input,
                    &dispositions(&input),
                    &records
                )
                .is_err());
        }
        assert_eq!(progress(&f).revision, 0);
        assert_eq!(graph_revision(&f), 0);
        for table in [
            "records",
            "sources",
            "terminal_bindings",
            "record_positions",
            "historical_owner_outputs",
            "historical_dispositions",
            "historical_fragment_plans",
            "historical_fragments",
        ] {
            assert_eq!(count(&c, table), 0, "{table}");
        }
        assert_eq!(std::fs::read(path(&f.dir)).unwrap(), before);
    }
}

#[test]
fn wrong_citations_output_order_and_fragment_completion_corruption_refuse() {
    let mut f = Fixture::new();
    install(&mut f);
    let input = prepare(&f, 1);
    let mut bad = input.entries[0].source.clone();
    bad.content_digest = "a".repeat(64);
    assert!(f
        .historical
        .commit_installed_historical_observer(
            &f.expected,
            "bad",
            &input,
            &dispositions(&input),
            &[record("bad", vec![bad])]
        )
        .is_err());
    let outside = f
        .historical
        .read_sealed_historical_entries(&f.descriptor, 1, 1, MAX_HISTORICAL_PAGE_BYTES)
        .unwrap()
        .entries
        .remove(0)
        .source;
    assert!(f
        .historical
        .commit_installed_historical_observer(
            &f.expected,
            "outside",
            &input,
            &dispositions(&input),
            &[record("outside", vec![outside])]
        )
        .is_err());
    let mut reflection = record("not-observation", vec![input.entries[0].source.clone()]);
    reflection.derivation = Derivation::Reflection {
        observation_ids: vec!["missing".into()],
    };
    assert_eq!(
        f.historical.commit_installed_historical_observer(
            &f.expected,
            "wrong-kind",
            &input,
            &dispositions(&input),
            &[reflection]
        ),
        Err(invalid(ValidationError::WrongParentKind))
    );
    let records = vec![
        record("a", vec![input.entries[0].source.clone()]),
        record("b", vec![input.entries[0].source.clone()]),
    ];
    commit(&mut f, "ordered", &input, &records);
    let c = db(&f.dir);
    c.pragma_update(None, "foreign_keys", false).unwrap();
    c.execute_batch("DROP TRIGGER historical_owner_output_immutable; UPDATE historical_owner_outputs SET append_ordinal=10,graph_ordinal=10 WHERE append_ordinal=0;").unwrap();
    assert!(f
        .historical
        .commit_installed_historical_observer(
            &f.expected,
            "ordered",
            &input,
            &dispositions(&input),
            &records
        )
        .is_err());
    let (mut f, input) = fragment_fixture();
    let records = vec![fragment_record(&input, "partial")];
    let whole_instead = vec![record("wrong-source", vec![input.entry.source.clone()])];
    assert!(f
        .historical
        .commit_installed_historical_observer_fragment(
            &f.expected,
            "wrong-source",
            &input,
            &whole_instead
        )
        .is_err());
    let mut later = input.clone();
    later.fragment_index = 1;
    assert!(f
        .historical
        .commit_installed_historical_observer_fragment(
            &f.expected,
            "later",
            &later,
            &[fragment_record(&later, "later")]
        )
        .is_err());
    f.historical
        .commit_installed_historical_observer_fragment(&f.expected, "partial", &input, &records)
        .unwrap();
    db(&f.dir).execute_batch("INSERT INTO historical_dispositions SELECT scope,import_id,0,1,'examined' FROM historical_imports").unwrap();
    assert!(f
        .historical
        .read_installed_historical_observer_progress(&f.expected, &f.descriptor)
        .is_err());
}

#[test]
fn installed_write_is_active_window_only_and_retirement_removes_output_dependencies() {
    let mut f = Fixture::new();
    install(&mut f);
    let input = prepare(&f, 1);
    let records = vec![record("old", vec![input.entries[0].source.clone()])];
    commit(&mut f, "old", &input, &records);
    MemoryStore::reset_locator(&path(&f.dir), &locator()).unwrap();
    assert_eq!(
        f.historical.commit_installed_historical_observer(
            &f.expected,
            "old",
            &input,
            &dispositions(&input),
            &records
        ),
        Err(StoreError::ReadBindingMismatch)
    );
    let current = f.historical.read_memory_owner_binding().unwrap();
    assert!(f
        .historical
        .commit_installed_historical_observer(
            &current,
            "old",
            &input,
            &dispositions(&input),
            &records
        )
        .is_err());
    assert_eq!(
        count(&f.historical.connection, "historical_owner_outputs"),
        1
    );
    let archived = f
        .historical
        .read_owner_record_header(&f.expected.owner, "old", None, MAX_OWNER_HEADER_BYTES)
        .unwrap()
        .header
        .unwrap();
    assert_eq!(archived.birth_window, f.expected.active_window);
    f.historical.retire().unwrap();
    for table in [
        "records",
        "historical_owner_outputs",
        "historical_import_origins",
        "historical_imports",
    ] {
        assert_eq!(count(&f.historical.connection, table), 0, "{table}");
    }
}
