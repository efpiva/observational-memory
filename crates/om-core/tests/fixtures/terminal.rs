//! Shared assertions for the existing disposable accepted/history/fragment fixtures.
use om_core::{records::*, store::*};

pub fn exact(
    s: &MemoryStore,
    r: &TerminalSourceReference,
    expected_body: &str,
) -> TerminalSourceHeader {
    let owner = s.read_memory_owner_binding().unwrap().owner;
    let h = s
        .read_terminal_source_header(&owner, r, MAX_TERMINAL_HEADER_BYTES)
        .unwrap()
        .unwrap();
    assert_eq!(h.reference, *r);
    let b = s
        .read_terminal_source_bound(&owner, &h, MAX_BOUND_TERMINAL_BYTES)
        .unwrap()
        .unwrap();
    assert_eq!(b.header, h);
    assert_eq!(b.body, expected_body);
    let n = serde_json::to_vec(&Some(&h)).unwrap().len();
    assert_eq!(
        s.read_terminal_source_header(&owner, r, n).unwrap(),
        Some(h.clone())
    );
    assert_eq!(
        s.read_terminal_source_header(&owner, r, n - 1).unwrap_err(),
        StoreError::Validation(ValidationError::RequestTooLarge)
    );
    let n = serde_json::to_vec(&b).unwrap().len();
    assert_eq!(
        s.read_terminal_source_bound(&owner, &h, n).unwrap(),
        Some(b.clone())
    );
    assert_eq!(
        s.read_terminal_source_bound(&owner, &h, n - 1).unwrap_err(),
        StoreError::Validation(ValidationError::RequestTooLarge)
    );
    for n in [0, MAX_TERMINAL_HEADER_BYTES + 1, usize::MAX] {
        assert!(s.read_terminal_source_header(&owner, r, n).is_err());
    }
    for n in [0, MAX_BOUND_TERMINAL_BYTES + 1, usize::MAX] {
        assert!(s.read_terminal_source_bound(&owner, &h, n).is_err());
    }
    assert!(!format!("{r:?}{h:?}{b:?}{:?}", r.origin).contains(&r.source.entry_id));
    h
}
pub fn refuses(s: &MemoryStore, owner: &MemoryOwnerIdentity, h: &TerminalSourceHeader) {
    assert!(s
        .read_terminal_source_header(owner, &h.reference, MAX_TERMINAL_HEADER_BYTES)
        .is_err());
    assert!(s
        .read_terminal_source_bound(owner, h, MAX_BOUND_TERMINAL_BYTES)
        .is_err());
}
pub fn isolation(s: &MemoryStore, h: &TerminalSourceHeader) {
    let owner = s.read_memory_owner_binding().unwrap().owner;
    let mut other = owner.clone();
    other.session_id.push_str("-other");
    refuses(s, &other, h);
    for field in [
        "host_namespace",
        "persistence_domain",
        "agent_id",
        "native_store_id",
        "session_key",
        "session_id",
        "lineage_id",
        "native_generation",
        "plugin_scope_epoch",
    ] {
        let mut changed = h.clone();
        let mut value = serde_json::to_value(&changed.reference.scope).unwrap();
        value[field] = "changed".into();
        changed.reference.scope = serde_json::from_value(value).unwrap();
        refuses(s, &owner, &changed);
    }
    for change in 0..4 {
        let mut changed = h.clone();
        match change {
            0 => changed.reference.source.content_digest = "0".repeat(64),
            1 => changed.reference.source.timestamp = EvidenceTime::UnixMillis(999999),
            2 => changed.reference.source.sequence = Some(0),
            _ => changed.reference.source.parent_entry_id = Some("not-a-parent".into()),
        }
        refuses(s, &owner, &changed);
    }
    // Strict serde shape, including cross-kind fields and negative coordinates.
    let value = serde_json::to_value(&h.reference).unwrap();
    assert_eq!(
        serde_json::from_value::<TerminalSourceReference>(value.clone()).unwrap(),
        h.reference
    );
    for path in ["top", "scope", "source", "origin"] {
        let mut changed = value.clone();
        let object = match path {
            "top" => changed.as_object_mut().unwrap(),
            _ => changed[path].as_object_mut().unwrap(),
        };
        object.insert("unexpected".into(), true.into());
        assert!(serde_json::from_value::<TerminalSourceReference>(changed).is_err());
    }
    let mut changed = value.clone();
    changed["scope"]
        .as_object_mut()
        .unwrap()
        .remove("native_generation");
    assert!(serde_json::from_value::<TerminalSourceReference>(changed).is_err());
    for i in 0..5 {
        let mut bad = h.clone();
        match &mut bad.reference.origin {
            TerminalSourceOrigin::Accepted {
                delivery:
                    AcceptedOrigin::AcceptedDelivery {
                        captured_revision,
                        message_index,
                        advancement_id,
                        message_digest,
                    },
            } => match i {
                0 => *captured_revision = 0,
                1 => *captured_revision = u64::MAX,
                2 => *message_index = MAX_CAPTURE_MESSAGES as u64,
                3 => advancement_id.clear(),
                _ => message_digest.clear(),
            },
            TerminalSourceOrigin::HistoricalEvent {
                ordinal,
                import_id,
                snapshot_digest,
            }
            | TerminalSourceOrigin::HistoricalFragment {
                ordinal,
                import_id,
                snapshot_digest,
                ..
            } => match i {
                0 => *ordinal = MAX_HISTORICAL_EVENTS,
                1 => *ordinal = u64::MAX,
                2 => import_id.clear(),
                3 => snapshot_digest.clear(),
                _ => snapshot_digest.make_ascii_uppercase(),
            },
        }
        refuses(s, &owner, &bad);
    }
    let mut bad = h.clone();
    bad.reference.source.entry_id = "x".repeat(MAX_TERMINAL_REFERENCE_BYTES + 1);
    refuses(s, &owner, &bad);
    if let TerminalSourceOrigin::HistoricalFragment { .. } = h.reference.origin {
        for index in [1024, usize::MAX] {
            let mut bad = h.clone();
            if let TerminalSourceOrigin::HistoricalFragment { fragment_index, .. } =
                &mut bad.reference.origin
            {
                *fragment_index = index;
            }
            refuses(s, &owner, &bad);
        }
    }
    let mut changed = value.clone();
    changed["origin"]["kind"] = "unknown".into();
    assert!(serde_json::from_value::<TerminalSourceReference>(changed).is_err());
    let mut changed = value;
    changed["origin"]["fragment_index"] = (-1).into();
    assert!(serde_json::from_value::<TerminalSourceReference>(changed).is_err());
}
