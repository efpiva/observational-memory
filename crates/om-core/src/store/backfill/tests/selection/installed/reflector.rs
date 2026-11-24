use super::*;

fn page(f: &Fixture, limit: usize) -> OwnerReflectorPage {
    f.historical
        .prepare_owner_reflector(&f.expected, limit, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
}
fn reflection(id: &str, parents: &[&str]) -> MemoryRecord {
    MemoryRecord {
        derivation: Derivation::Reflection {
            observation_ids: parents.iter().map(|s| s.to_string()).collect(),
        },
        ..record(id, vec![])
    }
}
fn ids(p: &OwnerReflectorPage) -> Vec<&str> {
    p.headers().iter().map(|h| h.id.as_str()).collect()
}
fn examine(
    f: &mut Fixture,
    id: &str,
    p: &OwnerReflectorPage,
    records: &[MemoryRecord],
) -> OwnerReflectorCommitResult {
    f.historical.commit_owner_reflector(id, p, records).unwrap()
}
fn fragment_commit(
    f: &mut Fixture,
    input: &mut HistoricalFragmentObserverInput,
    records: &[MemoryRecord],
) {
    f.historical
        .commit_installed_historical_observer_fragment(
            &f.expected,
            &format!("fragment-{}", input.fragment_index),
            input,
            records,
        )
        .unwrap();
    input.expected_stage_revision += 1;
    input.fragment_index += 1;
}

#[test]
fn owner_reflector_checkpoint_transport_preserves_private_cut_and_rederives_claims() {
    let (mut f, mut input) = fragment_fixture_at(true, 1);
    let records = vec![fragment_record(&input, "partial")];
    fragment_commit(&mut f, &mut input, &records);
    let original = page(&f, 64);
    let checkpoint = original.checkpoint_transport();
    fragment_commit(&mut f, &mut input, &[]);
    fragment_commit(&mut f, &mut input, &[]);
    let fresh = page(&f, 64);
    assert_eq!(ids(&fresh), vec!["prefix", "partial"]);
    let mut promoted = checkpoint.clone();
    promoted.headers = fresh.headers().to_vec();
    promoted.frontier = fresh.frontier().clone();
    let promoted = OwnerReflectorPage::from_checkpoint_transport(promoted).unwrap();
    let before = std::fs::read(path(&f.dir)).unwrap();
    assert!(f
        .historical
        .commit_owner_reflector("promoted", &promoted, &[])
        .is_err());
    assert_eq!(std::fs::read(path(&f.dir)).unwrap(), before);
    let mut oversized = checkpoint.clone();
    oversized.limit = MAX_REFLECTOR_RECORDS + 1;
    assert!(OwnerReflectorPage::from_checkpoint_transport(oversized).is_err());
    reopen(&mut f);
    let restored = OwnerReflectorPage::from_checkpoint_transport(checkpoint).unwrap();
    let saved = examine(&mut f, "restored", &restored, &[]);
    assert_eq!(ids(&page(&f, 64)), vec!["partial"]);
    assert_eq!(examine(&mut f, "restored", &restored, &[]), saved);
    MemoryStore::reset_locator(&path(&f.dir), &locator()).unwrap();
    assert!(f
        .historical
        .commit_owner_reflector("restored", &restored, &[])
        .is_err());
}

#[test]
fn owner_reflector_reopens_once_with_uncited_witnesses_and_no_source_effects() {
    let mut f = Fixture::new();
    install(&mut f);
    let input = prepare(&f, 1);
    commit(
        &mut f,
        "observed",
        &input,
        &[
            record("a", vec![input.entries[0].source.clone()]),
            record("uncited", vec![input.entries[0].source.clone()]),
        ],
    );
    let source = progress(&f);
    let native = f.historical.read_checkpoint().unwrap();
    reopen(&mut f); // The crash gap after Observer publication.
    let p = page(&f, 64);
    assert_eq!(ids(&p), vec!["a", "uncited"]);
    let body = f
        .historical
        .read_owner_record_bound(
            &p.headers()[0],
            p.upper_graph_revision(),
            MAX_OWNER_BODY_BYTES,
        )
        .unwrap()
        .unwrap();
    assert_eq!(body.record.id, "a");
    let saved = examine(&mut f, "reflect", &p, &[reflection("r", &["a"])]);
    assert_eq!(saved.reflector_revision, 1);
    assert_eq!(saved.graph_revision, 2);
    assert_eq!(
        count(&f.historical.connection, "owner_reflector_examinations"),
        2
    );
    assert_eq!(
        examine(&mut f, "reflect", &p, &[reflection("r", &["a"])]),
        saved
    );
    assert!(f
        .historical
        .commit_owner_reflector("reflect", &p, &[])
        .is_err());
    assert!(f
        .historical
        .commit_owner_reflector("stale", &p, &[])
        .is_err());
    reopen(&mut f);
    assert_eq!(
        examine(&mut f, "reflect", &p, &[reflection("r", &["a"])]),
        saved
    );
    let consolidated = MemoryRecord {
        derivation: Derivation::ConsolidatedObservation {
            observation_ids: vec!["a".into(), "uncited".into()],
        },
        ..record("consolidated", vec![])
    };
    publish(&mut f, &[consolidated], &[vec![]]);
    assert!(page(&f, 64).headers().is_empty());
    assert_eq!(
        f.historical
            .read_owner_reflector_progress(&f.expected)
            .unwrap()
            .last_result,
        Some(saved)
    );
    assert_eq!(progress(&f), source);
    assert_eq!(f.historical.read_checkpoint().unwrap(), native);
    for table in [
        "projection_heads",
        "projection_manifests",
        "membership_events",
        "maintenance_examination",
    ] {
        assert_eq!(count(&f.historical.connection, table), 0);
    }
    let before = std::fs::read(path(&f.dir)).unwrap();
    let none = page(&f, 64);
    assert!(f
        .historical
        .commit_owner_reflector("no-work", &none, &[])
        .is_err());
    assert_eq!(std::fs::read(path(&f.dir)).unwrap(), before);
    // Reopen on another source generation, but the same stored owner/window.
    let generation = acquire(&f.dir, "new-generation");
    assert_eq!(
        generation
            .read_owner_reflector_progress(&f.expected)
            .unwrap()
            .revision,
        1
    );
    assert!(generation
        .prepare_owner_reflector(&f.expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .headers()
        .is_empty());
}

#[test]
fn owner_reflector_fragment_barrier_and_frozen_prefix_survive_clean_empty_completion() {
    let (mut f, mut input) = fragment_fixture_at(true, 1);
    let records = vec![fragment_record(&input, "partial")];
    fragment_commit(&mut f, &mut input, &records);
    let p = page(&f, 64);
    assert_eq!(ids(&p), vec!["prefix"]);
    assert!(matches!(
        p.frontier(),
        OwnerReflectorFrontier::Blocked { .. }
    ));
    let rev = graph_revision(&f);
    fragment_commit(&mut f, &mut input, &[]);
    let middle = page(&f, 64);
    assert_eq!(middle.headers(), p.headers()); // The source cut advanced, eligibility did not.
    assert_eq!(middle.frontier(), p.frontier());
    fragment_commit(&mut f, &mut input, &[]); // Final clean-empty completes the event.
    assert_eq!(graph_revision(&f), rev); // No graph bump can stand in for source completion.
    assert_eq!(ids(&page(&f, 64)), vec!["prefix", "partial"]);
    reopen(&mut f);
    // The older page retains its old blocked frontier and finite eligible prefix.
    let result = examine(&mut f, "prefix-only", &p, &[]);
    assert_eq!(result.graph_revision, rev as u64);
    assert_eq!(
        count(&f.historical.connection, "owner_reflector_examinations"),
        1
    );
    let rest = page(&f, 64);
    assert_eq!(ids(&rest), vec!["partial"]);
    examine(&mut f, "released", &rest, &[]);
    assert!(page(&f, 64).headers().is_empty());
    assert_eq!(graph_revision(&f), rev);
    assert_eq!(
        f.historical
            .read_owner_reflector_progress(&f.expected)
            .unwrap()
            .revision,
        2
    );
}

#[test]
fn owner_reflector_partial_frontier_keeps_final_page_and_actual_bodies_within_budget() {
    let (mut f, mut input) = fragment_fixture_at(true, 1);
    let records = vec![fragment_record(&input, "partial")];
    fragment_commit(&mut f, &mut input, &records);
    let full = page(&f, 64);
    assert_eq!(ids(&full), vec!["prefix"]);
    assert!(matches!(
        full.frontier(),
        OwnerReflectorFrontier::Blocked { .. }
    ));
    // Measure real encoded bodies through their separately bound headers before
    // denying payload access. Production preparation must use metadata only.
    let bodies: Vec<_> = full
        .headers()
        .iter()
        .map(|h| {
            let body = f
                .historical
                .read_owner_record_bound(h, full.upper_graph_revision(), MAX_OWNER_BODY_BYTES)
                .unwrap()
                .unwrap();
            (
                h.id.clone(),
                serde_json::to_vec(&body.record).unwrap().len(),
            )
        })
        .collect();
    let body_bytes: usize = bodies.iter().map(|(_, bytes)| bytes).sum();
    let measured = |frontier: &OwnerReflectorFrontier, limit: usize| {
        let mut value = serde_json::to_value(&full).unwrap();
        value["max_bytes"] = serde_json::json!(limit);
        value["frontier"] = serde_json::to_value(frontier).unwrap();
        serde_json::to_vec(&value).unwrap().len() + body_bytes
    };
    // Include the limit's own decimal encoding, not an approximate magic budget.
    let exact_limit = |frontier: &OwnerReflectorFrontier| {
        let mut limit = MAX_REFLECTOR_INPUT_BYTES;
        loop {
            let next = measured(frontier, limit);
            if next == limit {
                break limit;
            }
            limit = next;
        }
    };
    let blocked_limit = exact_limit(full.frontier());
    let prefix_limit = exact_limit(&OwnerReflectorFrontier::PageLimit);
    let tight = blocked_limit - 1;
    assert!(measured(&OwnerReflectorFrontier::EndOfCut, tight) <= tight);
    assert!(prefix_limit < tight); // The former interim check accepts this prefix.
    f.historical
        .connection
        .authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
            AuthAction::Read {
                table_name,
                column_name,
            } if (["records", "historical_records"].contains(&table_name)
                && column_name == "payload")
                || (table_name == "admission_targets" && column_name == "messages_json") =>
            {
                Authorization::Deny
            }
            _ => Authorization::Allow,
        }));
    for limit in [
        tight,
        prefix_limit - 1,
        prefix_limit,
        blocked_limit,
        blocked_limit + 1,
    ] {
        match f.historical.prepare_owner_reflector(&f.expected, 64, limit) {
            Ok(p) => {
                let actual_bodies: usize = p
                    .headers()
                    .iter()
                    .map(|h| bodies.iter().find(|(id, _)| id == &h.id).unwrap().1)
                    .sum();
                let actual = serde_json::to_vec(&p).unwrap().len() + actual_bodies;
                assert!(
                    actual <= limit,
                    "final page and actual bodies use {actual} bytes with limit {limit}"
                );
                assert_eq!(ids(&p), vec!["prefix"]);
                assert_eq!(
                    p.frontier(),
                    if limit < blocked_limit {
                        &OwnerReflectorFrontier::PageLimit
                    } else {
                        full.frontier()
                    }
                );
            }
            Err(error) => {
                assert_eq!(limit, prefix_limit - 1);
                assert_eq!(error, invalid(ValidationError::RequestTooLarge));
            }
        }
    }
    assert_eq!(
        f.historical
            .read_owner_reflector_progress(&f.expected)
            .unwrap()
            .revision,
        0
    );
    let fitting = f
        .historical
        .prepare_owner_reflector(&f.expected, 64, tight)
        .unwrap();
    examine(&mut f, "tight-prefix", &fitting, &[]);
    let blocked = page(&f, 64);
    assert!(blocked.headers().is_empty());
    assert!(matches!(
        blocked.frontier(),
        OwnerReflectorFrontier::Blocked { .. }
    ));
    let revision = graph_revision(&f);
    fragment_commit(&mut f, &mut input, &[]);
    fragment_commit(&mut f, &mut input, &[]);
    assert_eq!(graph_revision(&f), revision);
    let released = page(&f, 64);
    assert_eq!(ids(&released), vec!["partial"]); // The next original was not skipped.
    let released_body_bytes = serde_json::to_vec(&records[0]).unwrap().len();
    assert!(
        serde_json::to_vec(&released).unwrap().len() + released_body_bytes
            <= MAX_REFLECTOR_INPUT_BYTES
    );
}

#[test]
fn owner_reflector_partial_first_is_blocked_not_exhausted_and_later_work_cannot_pass() {
    let (mut f, mut input) = fragment_fixture();
    let record = fragment_record(&input, "partial");
    fragment_commit(&mut f, &mut input, &[record]);
    // Independent graph growth behind the unfinished original cannot pass it.
    // This graph-only accepted original is intentionally not an eligible source.
    let source = prepare_accepted_original(&mut f, "later");
    publish(
        &mut f,
        &[record_from_terminal("later", &source)],
        &[vec![source]],
    );
    let p = page(&f, 64);
    assert!(p.headers().is_empty());
    assert!(matches!(
        p.frontier(),
        OwnerReflectorFrontier::Blocked { .. }
    ));
    assert!(f
        .historical
        .commit_owner_reflector("blocked", &p, &[])
        .is_err());
    fragment_commit(&mut f, &mut input, &[]);
    fragment_commit(&mut f, &mut input, &[]);
    // Once the barrier is released the unsupported accepted publication refuses
    // rather than being inferred eligible from graph/source presence.
    assert!(f
        .historical
        .prepare_owner_reflector(&f.expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .is_err());
    assert_eq!(
        count(&f.historical.connection, "owner_reflector_examinations"),
        0
    );
}

#[test]
fn owner_reflector_finite_count_and_byte_pages_survive_new_arrivals_and_reject_wrong_citations() {
    let mut f = Fixture::new();
    install(&mut f);
    let input = prepare(&f, 1);
    let observations: Vec<_> = (0..4)
        .map(|i| record(&format!("o{i}"), vec![input.entries[0].source.clone()]))
        .collect();
    commit(&mut f, "first", &input, &observations);
    let p = page(&f, 2);
    assert_eq!(ids(&p), vec!["o0", "o1"]);
    assert_eq!(p.frontier(), &OwnerReflectorFrontier::PageLimit);
    assert!(f
        .historical
        .commit_owner_reflector("outside", &p, &[reflection("bad", &["o2"])])
        .is_err());
    let next = prepare(&f, 1);
    commit(
        &mut f,
        "arrival",
        &next,
        &[record("new", vec![next.entries[0].source.clone()])],
    );
    assert_eq!(examine(&mut f, "finite", &p, &[]).graph_revision, 2);
    let remainder = page(&f, 64);
    assert_eq!(ids(&remainder), vec!["o2", "o3", "new"]);
    // The exact byte budget includes headers and body lengths, without hydration.
    let mut bounded = None;
    for bytes in (1024..16_384).step_by(128) {
        if let Ok(p) = f.historical.prepare_owner_reflector(&f.expected, 64, bytes) {
            if p.headers().len() == 1 {
                bounded = Some(p);
                break;
            }
        }
    }
    let bounded = bounded.expect("finite byte-limited prefix");
    assert_eq!(ids(&bounded), vec!["o2"]);
    examine(&mut f, "bytes", &bounded, &[]);
    let last = page(&f, 64);
    assert_eq!(ids(&last), vec!["o3", "new"]);
    let saved = examine(&mut f, "last", &last, &[]);
    assert_eq!(saved.reflector_revision, 3);
    assert_eq!(saved.graph_revision, 2);
    reopen(&mut f);
    assert_eq!(
        f.historical
            .read_owner_reflector_progress(&f.expected)
            .unwrap()
            .revision,
        3
    );
    assert!(page(&f, 64).headers().is_empty());
}

#[test]
fn owner_reflector_rollback_lifecycle_foreign_owner_and_reset_are_fail_closed() {
    let mut f = Fixture::new();
    install(&mut f);
    let input = prepare(&f, 1);
    commit(
        &mut f,
        "observed",
        &input,
        &[record("a", vec![input.entries[0].source.clone()])],
    );
    let p = page(&f, 64);
    let before = std::fs::read(path(&f.dir)).unwrap();
    db(&f.dir).execute_batch("CREATE TRIGGER fail BEFORE UPDATE ON owner_reflector_progress BEGIN SELECT RAISE(ABORT,'test'); END").unwrap();
    let before_with_trigger = std::fs::read(path(&f.dir)).unwrap();
    assert!(f
        .historical
        .commit_owner_reflector("fail", &p, &[reflection("r", &["a"])])
        .is_err());
    assert_eq!(graph_revision(&f), 1);
    assert_eq!(
        count(&f.historical.connection, "owner_reflector_examinations"),
        0
    );
    assert_eq!(std::fs::read(path(&f.dir)).unwrap(), before_with_trigger);
    db(&f.dir).execute_batch("DROP TRIGGER fail").unwrap();
    assert_ne!(before, before_with_trigger);
    let mut foreign = f.expected.clone();
    foreign.owner.session_id = "foreign".into();
    assert!(f
        .historical
        .prepare_owner_reflector(&foreign, 64, MAX_REFLECTOR_INPUT_BYTES)
        .is_err());
    let mut l = locator();
    l.session_id = "foreign".into();
    let mut other = MemoryStore::acquire(&path(&f.dir), &l, None).unwrap();
    assert!(other.commit_owner_reflector("foreign", &p, &[]).is_err());
    examine(&mut f, "success", &p, &[]);
    assert!(db(&f.dir)
        .execute(
            "UPDATE owner_reflector_examinations SET first_reflector_revision=2",
            []
        )
        .is_err());
    MemoryStore::reset_locator(&path(&f.dir), &locator()).unwrap();
    assert_eq!(
        f.historical.commit_owner_reflector("success", &p, &[]),
        Err(StoreError::ReadBindingMismatch)
    );
    let current = f.historical.read_memory_owner_binding().unwrap();
    assert_eq!(
        f.historical
            .read_owner_reflector_progress(&current)
            .unwrap()
            .revision,
        0
    );
    assert!(f
        .historical
        .prepare_owner_reflector(&current, 64, MAX_REFLECTOR_INPUT_BYTES)
        .unwrap()
        .headers()
        .is_empty());
    f.historical.retire().unwrap();
    assert_eq!(
        f.historical.commit_owner_reflector("success", &p, &[]),
        Err(StoreError::RetiredScope)
    );
    for table in ["owner_reflector_examinations", "records"] {
        assert_eq!(count(&db(&f.dir), table), 0);
    }
    // The independently acquired foreign owner's initial checkpoint survives.
    assert_eq!(count(&db(&f.dir), "owner_reflector_progress"), 1);
    assert_eq!(
        other.read_memory_owner_binding().unwrap().owner.session_id,
        "foreign"
    );
}

#[test]
fn owner_reflector_metadata_preparation_never_reads_terminal_bodies() {
    let mut f = Fixture::new();
    install(&mut f);
    let input = prepare(&f, 1);
    commit(
        &mut f,
        "observed",
        &input,
        &[record("a", vec![input.entries[0].source.clone()])],
    );
    f.historical
        .connection
        .authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
            AuthAction::Read {
                table_name,
                column_name,
            } if (table_name == "admission_targets" && column_name == "messages_json")
                || (table_name == "historical_entries" && column_name == "raw_json")
                || (["records", "historical_records"].contains(&table_name)
                    && column_name == "payload") =>
            {
                Authorization::Deny
            }
            _ => Authorization::Allow,
        }));
    assert_eq!(ids(&page(&f, 64)), vec!["a"]);
    assert_eq!(
        f.historical
            .read_owner_reflector_progress(&f.expected)
            .unwrap()
            .revision,
        0
    );
}

fn prepare_accepted_original(f: &mut Fixture, id: &str) -> TerminalSourceReference {
    let t = target(&f.historical, id, "[{}]");
    f.historical
        .capture_turn(&t, CAPTURE_FORMAT, "[{}]")
        .unwrap();
    // A direct graph-consumer fixture, not permission to use the reserved live
    // Observer route. Keep its independent exact-source grounding exercised.
    let capture = runtime::captured_exact(&f.historical.connection, &f.historical.scope_key,
        &f.historical.scope, id, f.historical.revision().unwrap()).unwrap().unwrap();
    let messages: Vec<&serde_json::value::RawValue> = serde_json::from_str(&capture.messages_json).unwrap();
    let message = progress::accepted_message(&f.historical.scope, &capture, 0, messages[0]).unwrap();
    let b = &message.binding;
    TerminalSourceReference {
        scope: f.historical.scope.clone(),
        source: b.source.clone(),
        origin: TerminalSourceOrigin::Accepted {
            delivery: b.origin.clone(),
        },
    }
}
fn record_from_terminal(id: &str, source: &TerminalSourceReference) -> MemoryRecord {
    record(id, vec![source.source.clone()])
}
fn publish(f: &mut Fixture, records: &[MemoryRecord], lineage: &[Vec<TerminalSourceReference>]) {
    let current = graph_revision(f) as u64;
    let s = &mut f.historical;
    let tx = s
        .connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .unwrap();
    result_graph::insert_owner_records(
        &tx,
        &s.scope,
        &s.scope_key,
        &f.expected.owner,
        f.expected.active_window,
        current,
        records,
        lineage,
    )
    .unwrap();
    tx.commit().unwrap();
}

#[test]
fn owner_reflector_pilot_dangling_and_graph_only_sources_are_not_publication_proof() {
    let mut f = Fixture::new();
    install(&mut f);
    let source = prepare_accepted_original(&mut f, "accepted");
    publish(
        &mut f,
        &[record_from_terminal("graph-only", &source)],
        &[vec![source]],
    );
    assert!(f
        .historical
        .prepare_owner_reflector(&f.expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .is_err());
    assert_eq!(
        count(&f.historical.connection, "owner_reflector_examinations"),
        0
    );
    let mut f = Fixture::new();
    install(&mut f);
    let input = prepare(&f, 1);
    commit(
        &mut f,
        "observed",
        &input,
        &[record("dangling", vec![input.entries[0].source.clone()])],
    );
    db(&f.dir)
        .execute("DELETE FROM historical_owner_outputs", [])
        .unwrap();
    assert!(f
        .historical
        .prepare_owner_reflector(&f.expected, 64, MAX_REFLECTOR_INPUT_BYTES)
        .is_err());
    let (mut f, input) = fragment_fixture_to(false);
    f.historical
        .commit_historical_observer_fragment("pilot", &input, &[fragment_record(&input, "pilot")])
        .unwrap();
    assert!(page(&f, 64).headers().is_empty());
    assert_eq!(
        count(&f.historical.connection, "owner_reflector_examinations"),
        0
    );
}
