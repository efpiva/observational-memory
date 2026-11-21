use om_core::{coordinator::*, records::ScopeIdentity};

fn scope(key: &str) -> ScopeIdentity {
    ScopeIdentity {
        host_namespace: "host".into(),
        persistence_domain: "domain".into(),
        agent_id: "agent".into(),
        native_store_id: "store".into(),
        session_key: key.into(),
        session_id: format!("id:{key}"),
        lineage_id: "lineage".into(),
        native_generation: Some("generation".into()),
        plugin_scope_epoch: "epoch".into(),
    }
}
#[test]
fn default_four_and_nondefault_limit_never_drop_capacity_waiting_input() {
    for (limit, mut owner) in [
        (4, Coordinator::default()),
        (6, Coordinator::new(6).unwrap()),
    ] {
        let mut running = Vec::new();
        for i in 0..limit + 1 {
            running.extend(owner.wake(scope(&format!("s{i}"))).unwrap());
        }
        assert_eq!(owner.live_count(), limit);
        assert_eq!(owner.pending_count(), limit + 1);
        assert_eq!(running.len(), limit);
        let next = owner
            .finish(running[0].attempt, TaskExit::CaughtUp)
            .unwrap();
        assert_eq!(next.len(), 1);
        assert_eq!(next[0].scope.session_key, format!("s{limit}"));
        assert_eq!(owner.live_count(), limit);
        assert_eq!(owner.pending_count(), limit);
    }
    assert!(matches!(
        Coordinator::new(0),
        Err(CoordinatorError::InvalidLimit)
    ));
}
#[test]
fn repeated_arrivals_refresh_one_task_and_cleanup_preserves_an_unseen_wake() {
    let mut owner = Coordinator::default();
    let first = owner.wake(scope("a")).unwrap().pop().unwrap();
    for _ in 0..8 {
        assert!(owner.wake(scope("a")).unwrap().is_empty());
    }
    assert_eq!(owner.live_count(), 1);
    assert_eq!(owner.pending_count(), 1);
    let seen = owner.refresh(first.attempt).unwrap();
    assert_eq!(seen.attempt, first.attempt);
    assert!(seen.wake > first.wake);
    // Input after the last stage read/final-save boundary cannot disappear when
    // the adapter subsequently reports its old caught-up result.
    assert!(owner.wake(scope("a")).unwrap().is_empty());
    let replacement = owner.finish(first.attempt, TaskExit::CaughtUp).unwrap();
    assert_eq!(replacement.len(), 1);
    assert_ne!(replacement[0].attempt, first.attempt);
    assert_eq!(
        owner.finish(first.attempt, TaskExit::Failed),
        Err(CoordinatorError::UnknownAttempt)
    );
    assert_eq!(owner.live_count(), 1);
    assert!(owner
        .finish(replacement[0].attempt, TaskExit::CaughtUp)
        .unwrap()
        .is_empty());
    assert_eq!(owner.pending_count(), 0);
}
#[test]
fn failure_keeps_pending_without_an_unchanged_retry_and_external_wake_resumes() {
    let mut owner = Coordinator::new(1).unwrap();
    let a = owner.wake(scope("a")).unwrap().pop().unwrap();
    assert!(owner.wake(scope("b")).unwrap().is_empty());
    let b = owner
        .finish(a.attempt, TaskExit::Failed)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(b.scope.session_key, "b");
    assert!(owner
        .finish(b.attempt, TaskExit::CaughtUp)
        .unwrap()
        .is_empty());
    assert_eq!(owner.pending_count(), 1);
    assert_eq!(owner.live_count(), 0);
    let resumed = owner.wake(scope("a")).unwrap().pop().unwrap();
    assert_ne!(resumed.attempt, a.attempt);
    // A genuinely newer wake during failure cleanup is not suppressed.
    owner.wake(scope("a")).unwrap();
    let newer = owner.finish(resumed.attempt, TaskExit::Failed).unwrap();
    assert_eq!(newer.len(), 1);
    assert!(newer[0].wake > resumed.wake);
}
#[test]
fn saved_boundary_yield_is_fair_and_retains_the_original_pending_scope() {
    let mut owner = Coordinator::new(1).unwrap();
    let a = owner.wake(scope("a")).unwrap().pop().unwrap();
    owner.wake(scope("b")).unwrap();
    let b = owner
        .finish(a.attempt, TaskExit::Yield)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(b.scope.session_key, "b");
    let a_again = owner
        .finish(b.attempt, TaskExit::CaughtUp)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(a_again.scope, a.scope);
    assert_ne!(a_again.attempt, a.attempt);
    let another = owner
        .finish(a_again.attempt, TaskExit::Yield)
        .unwrap()
        .pop()
        .unwrap();
    assert_ne!(another.attempt, a_again.attempt);
}
#[test]
fn different_generations_and_replacement_sessions_share_exclusion_but_not_pending_input() {
    let mut owner = Coordinator::default();
    let a = owner.wake(scope("a")).unwrap().pop().unwrap();
    let mut generation = a.scope.clone();
    generation.native_generation = Some("new-generation".into());
    let mut replacement = generation.clone();
    replacement.session_id = "new-session".into();
    replacement.lineage_id = "new-lineage".into();
    replacement.plugin_scope_epoch = "new-epoch".into();
    assert!(owner.wake(generation.clone()).unwrap().is_empty());
    assert!(owner.wake(replacement.clone()).unwrap().is_empty());
    assert_eq!(owner.pending_count(), 3);
    assert_eq!(owner.live_count(), 1);
    let second = owner
        .finish(a.attempt, TaskExit::CaughtUp)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(second.scope, generation);
    let third = owner
        .finish(second.attempt, TaskExit::CaughtUp)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(third.scope, replacement);
    assert!(owner
        .finish(third.attempt, TaskExit::CaughtUp)
        .unwrap()
        .is_empty());
}
#[test]
fn deletion_and_shutdown_request_cancellation_but_never_release_supervision() {
    let mut owner = Coordinator::new(1).unwrap();
    let a = owner.wake(scope("a")).unwrap().pop().unwrap();
    let mut generation = a.scope.clone();
    generation.native_generation = None;
    owner.wake(generation).unwrap();
    let mut successor = a.scope.clone();
    successor.session_id = "successor".into();
    owner.wake(successor.clone()).unwrap();
    assert_eq!(owner.revoke(&a.scope).unwrap(), vec![a.attempt]);
    assert_eq!(owner.pending_count(), 1);
    assert_eq!(owner.live_count(), 1);
    assert_eq!(
        owner.refresh(a.attempt),
        Err(CoordinatorError::UnknownAttempt)
    );
    // Only the adapter's eventual local-effects-closed exit frees that slot.
    let next = owner
        .finish(a.attempt, TaskExit::Failed)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(next.scope, successor);
    assert_eq!(owner.close(), vec![next.attempt]);
    assert_eq!(owner.live_count(), 1);
    assert_eq!(owner.pending_count(), 0);
    assert_eq!(owner.wake(scope("b")), Err(CoordinatorError::Closed));
    assert_eq!(owner.refresh(next.attempt), Err(CoordinatorError::Closed));
    assert!(owner
        .finish(next.attempt, TaskExit::Failed)
        .unwrap()
        .is_empty());
    assert_eq!(owner.live_count(), 0);
    assert!(owner.close().is_empty());
}
#[test]
fn logical_key_isolation_and_scope_refusal_have_no_implicit_authority_or_side_effects() {
    let mut owner = Coordinator::new(8).unwrap();
    let base = scope("SECRET_SESSION");
    let first = owner.wake(base.clone()).unwrap().pop().unwrap();
    assert!(!format!("{first:?}").contains("SECRET_SESSION"));
    let mut variants = Vec::new();
    let mut s = base.clone();
    s.host_namespace = "other".into();
    variants.push(s);
    let mut s = base.clone();
    s.persistence_domain = "other".into();
    variants.push(s);
    let mut s = base.clone();
    s.agent_id = "other".into();
    variants.push(s);
    let mut s = base.clone();
    s.native_store_id = "other".into();
    variants.push(s);
    let mut s = base.clone();
    s.session_key = "other".into();
    variants.push(s);
    for s in variants {
        assert_eq!(owner.wake(s).unwrap().len(), 1);
    }
    let mut invalid = base;
    invalid.host_namespace.clear();
    let before = (owner.live_count(), owner.pending_count());
    assert_eq!(
        owner.wake(invalid.clone()),
        Err(CoordinatorError::InvalidScope)
    );
    assert_eq!(owner.revoke(&invalid), Err(CoordinatorError::InvalidScope));
    assert_eq!(
        owner.finish(u64::MAX, TaskExit::Failed),
        Err(CoordinatorError::UnknownAttempt)
    );
    assert_eq!((owner.live_count(), owner.pending_count()), before);
    // Process restart intentionally restores no volatile worker state. A later
    // caller must reread saved store progress and wake, not replay conversation.
    drop(owner);
    let mut restarted = Coordinator::default();
    assert_eq!(restarted.live_count(), 0);
    assert_eq!(restarted.wake(scope("SECRET_SESSION")).unwrap().len(), 1);
}
