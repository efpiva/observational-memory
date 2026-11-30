use super::*;

#[test]
fn receipt_source_is_bounded_metadata_in_examination_order_with_exact_capture_revisions() {
    let d = tempfile::tempdir().unwrap();
    let mut s = acquire(&d, "live");
    let expected = s.read_memory_owner_binding().unwrap();
    let a = turn(&s, "A", "previous", 0, "[{}]");
    s.capture_turn_installed_live(&a, CAPTURE_FORMAT, "[{}]", &expected, &setup())
        .unwrap();
    let c = turn(&s, "C", "B-terminal", 2, "[{}]");
    s.capture_turn(&c, CAPTURE_FORMAT, "[{}]").unwrap();
    let cr = s.revision().unwrap();
    let b = turn(&s, "B", "A-terminal", 1, "[{}]");
    s.capture_turn(&b, CAPTURE_FORMAT, "[{}]").unwrap();
    let br = s.revision().unwrap();
    let mut captures = Vec::new();
    for id in ["A", "C"] {
        let p = next(&s, &expected);
        assert_eq!(p.target.advancement_id, id);
        captures.push(p.captured_revision);
        s.commit_installed_observer(&expected, id, &p, &[]).unwrap();
    }
    assert!(cr < br);
    assert_eq!(s.read_checkpoint().unwrap().current, cr);
    let mut foreign = expected.clone();
    foreign.owner.session_id = "foreign".into();
    assert!(s.read_accepted_receipts(&foreign, 1024 * 1024).is_err());
    let scope = s.scope.clone();
    drop(s);
    let mut s = MemoryStore::open_managed(&path(&d), scope).unwrap();
    let reads = deny_bodies(&s.connection);
    let frozen = s.read_accepted_receipts(&expected, 1024 * 1024).unwrap();
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    assert_eq!(
        frozen
            .receipts
            .iter()
            .map(|r| r.target.advancement_id.as_str())
            .collect::<Vec<_>>(),
        ["A", "C"]
    );
    assert_eq!(
        frozen
            .receipts
            .iter()
            .map(|r| r.captured_revision)
            .collect::<Vec<_>>(),
        captures
    );
    assert!(s.read_accepted_receipts(&expected, 1).is_err());
    s.connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    let p = next(&s, &expected);
    assert_eq!(p.target.advancement_id, "B");
    s.commit_installed_observer(&expected, "B", &p, &[])
        .unwrap();
    let complete = s.read_accepted_receipts(&expected, 1024 * 1024).unwrap();
    assert_eq!(
        complete
            .receipts
            .iter()
            .map(|r| (r.ordinal, r.captured_revision))
            .collect::<Vec<_>>(),
        vec![(1, captures[0]), (2, cr), (3, br)]
    );
    assert_eq!(frozen.receipts.len(), 2);
    s.connection
        .execute_batch("PRAGMA foreign_keys=OFF; DROP TRIGGER accepted_receipt_immutable;")
        .unwrap();
    s.connection
        .execute(
            "UPDATE accepted_receipts SET captured_revision=999 WHERE ordinal=2",
            [],
        )
        .unwrap();
    assert!(s.read_accepted_receipts(&expected, 1024 * 1024).is_err());
}

#[test]
fn receipt_source_refuses_partial_coverage_and_changed_window() {
    let d = tempfile::tempdir().unwrap();
    let mut s = acquire(&d, "live");
    let expected = s.read_memory_owner_binding().unwrap();
    for n in 0..65 {
        let id = format!("turn-{n}");
        let parent = if n == 0 {
            "previous".into()
        } else {
            format!("turn-{}-terminal", n - 1)
        };
        let t = turn(&s, &id, &parent, n, "[{}]");
        s.capture_turn_installed_live(&t, CAPTURE_FORMAT, "[{}]", &expected, &setup())
            .unwrap();
        let input = next(&s, &expected);
        s.commit_installed_observer(&expected, &id, &input, &[])
            .unwrap();
    }
    let reads = deny_bodies(&s.connection);
    assert!(
        s.read_accepted_receipts(&expected, 1024 * 1024).is_err(),
        "65 receipts must not silently return 64"
    );
    assert_eq!(reads.load(std::sync::atomic::Ordering::SeqCst), 0);
    s.connection
        .authorizer(None::<fn(AuthContext<'_>) -> Authorization>);
    MemoryStore::reset_locator(&path(&d), &NativeSessionLocator::from_scope(&s.scope)).unwrap();
    assert!(s.read_accepted_receipts(&expected, 1024 * 1024).is_err());
}
