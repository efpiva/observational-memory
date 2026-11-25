//! Owner metadata, not read authority or maintenance publication capability.
use super::*;
use crate::membership::*;

/// Lossless source chronology. Owner windows, source ordinals and graph revisions
/// are independent domains. Historical item zero and fragment zero are real.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OwnerSourceSegment {
    History,
    Accepted,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnerSourcePosition {
    pub window: MemoryWindowId,
    pub segment: OwnerSourceSegment,
    pub item: u64,
    pub message: u64,
    pub fragment: Option<usize>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnerSourceBounds {
    pub start: OwnerSourcePosition,
    pub end: OwnerSourcePosition,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PositionedOwnerRecord {
    pub header: OwnerRecordHeader,
    pub bounds: OwnerSourceBounds,
    pub origin: CreationOrigin,
    pub position_digest: String,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnerRecordMembership {
    pub record: PositionedOwnerRecord,
    pub state: MembershipState,
    pub event: Option<MembershipEvent>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnerActiveMemorySnapshot {
    pub owner: MemoryOwnerIdentity,
    pub window: MemoryWindowId,
    pub cut: u64,
    pub view_version: u64,
    pub active: Vec<PositionedOwnerRecord>,
}
/// Persisted structural attempt descriptor. Not worker or policy authority.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OwnerMaintenanceAttempt {
    pub owner: MemoryOwnerIdentity,
    pub window: MemoryWindowId,
    pub kind: RecordKind,
    pub id: String,
    pub revision: u64,
    pub trigger_digest: String,
    pub snapshot_digest: String,
    pub view_version: u64,
    pub cut: u64,
}
pub type OwnerMaintenanceBatch = MaintenanceBatch<OwnerMaintenanceAttempt>;
protected_debug!(
    PositionedOwnerRecord,
    OwnerRecordMembership,
    OwnerActiveMemorySnapshot,
    OwnerMaintenanceAttempt,
    OwnerMaintenanceBatch
);

fn position_digest(p: &PositionedOwnerRecord) -> Result<String> {
    let mut unsigned = p.clone();
    unsigned.position_digest.clear();
    encoded_size(&unsigned, MAX_OWNER_HEADER_BYTES)?;
    Ok(progress::hash_fields(
        b"om-owner-position-v1",
        &[encode(&unsigned)?.as_bytes()],
    ))
}
pub(crate) fn validate_position(p: &PositionedOwnerRecord) -> Result<()> {
    if digest(&p.header)? != p.header.integrity_digest
        || position_digest(p)? != p.position_digest
        || p.bounds.start > p.bounds.end
        || p.bounds.end.window > p.header.birth_window
        || !matches!(
            (p.origin, p.header.kind),
            (CreationOrigin::Observer, RecordKind::Observation)
                | (CreationOrigin::Reflector, RecordKind::Reflection)
                | (CreationOrigin::Maintenance, _)
        )
    {
        return Err(StoreError::InvalidStoredData);
    }
    let lineage_valid = match p.origin {
        CreationOrigin::Observer => {
            p.bounds.start.window == p.header.birth_window
                && p.bounds.end.window == p.header.birth_window
                && !p.header.lineage.is_empty()
                && p.header
                    .lineage
                    .iter()
                    .all(|e| matches!(e, OwnerRecordEdge::Terminal { .. }))
        }
        CreationOrigin::Reflector | CreationOrigin::Maintenance => {
            let parent_kind = if p.origin == CreationOrigin::Reflector {
                RecordKind::Observation
            } else {
                p.header.kind
            };
            p.header.lineage.len() >= if p.origin == CreationOrigin::Maintenance { 2 } else { 1 }
                && p.header.lineage.iter().all(|e| matches!(e, OwnerRecordEdge::Memory { record_kind, created_revision, append_ordinal, .. } if *record_kind == parent_kind && *created_revision > 0 && *created_revision < p.header.created_revision && *append_ordinal < MAX_APPEND_RECORDS))
        }
    };
    if !lineage_valid {
        return Err(StoreError::InvalidStoredData);
    }
    for pos in [p.bounds.start, p.bounds.end] {
        let valid = match pos.segment {
            OwnerSourceSegment::History => {
                pos.item < MAX_HISTORICAL_EVENTS
                    && pos.message == 0
                    && pos.fragment.is_none_or(|f| f < history::MAX_FRAGMENTS)
            }
            OwnerSourceSegment::Accepted => {
                pos.item > 0
                    && pos.item <= progress::installed::MAX_ORDERED_DELIVERIES as u64
                    && pos.message < MAX_CAPTURE_MESSAGES as u64
                    && pos.fragment.is_none()
            }
        };
        if !valid {
            return Err(StoreError::InvalidStoredData);
        }
    }
    Ok(())
}
fn read_position(
    c: &Connection,
    key: &str,
    h: OwnerRecordHeader,
    work: &mut exact_read::Work,
) -> Result<PositionedOwnerRecord> {
    let (window,encoded,origin,hash,locator):(u64,String,String,String,String)=c.query_row("SELECT processing_start,CASE WHEN typeof(bounds)='text' AND length(CAST(bounds AS BLOB))<=1024 THEN bounds END,CASE WHEN typeof(origin)='text' AND length(CAST(origin AS BLOB))<=16 THEN origin END,CASE WHEN typeof(owner_integrity)='text' AND length(CAST(owner_integrity AS BLOB))=64 THEN owner_integrity END,CASE WHEN typeof(owner_locator)='text' AND length(CAST(owner_locator AS BLOB))<=16384 THEN owner_locator END FROM record_positions WHERE scope=?1 AND id=?2",params![key,h.id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?)))?;
    work.charge(encoded.len() * 2 + locator.len() + 128)?;
    if namespace(&locator) != key || window != h.birth_window.get() {
        return Err(StoreError::InvalidStoredData);
    }
    let p = PositionedOwnerRecord {
        header: h,
        bounds: decode(&encoded)?,
        origin: match origin.as_str() {
            "observer" => CreationOrigin::Observer,
            "reflector" => CreationOrigin::Reflector,
            "maintenance" => CreationOrigin::Maintenance,
            _ => return Err(StoreError::InvalidStoredData),
        },
        position_digest: hash,
    };
    validate_position(&p)?;
    Ok(p)
}
/// Only called inside a producing stage's effect transaction, after typed source
/// verification or exact earlier memory parent binding. Never public transport.
pub(in crate::store) fn bind_position(
    c: &rusqlite::Transaction<'_>,
    key: &str,
    h: OwnerRecordHeader,
    bounds: OwnerSourceBounds,
    origin: CreationOrigin,
) -> Result<()> {
    let locator: String = c.query_row(
        "SELECT owner_locator FROM record_namespaces WHERE identity=?1 AND kind=1",
        [key],
        |r| r.get(0),
    )?;
    let mut p = PositionedOwnerRecord {
        header: h,
        bounds,
        origin,
        position_digest: String::new(),
    };
    p.position_digest = position_digest(&p)?;
    validate_position(&p)?;
    if c.execute("INSERT INTO record_positions(scope,id,processing_start,bounds,origin,owner_locator,owner_integrity) VALUES (?1,?2,?3,?4,?5,?6,?7)",params![key,p.header.id,p.header.birth_window.get() as i64,encode(&p.bounds)?,match origin {CreationOrigin::Observer=>"observer",CreationOrigin::Reflector=>"reflector",CreationOrigin::Maintenance=>"maintenance"},locator,p.position_digest])?!=1 { return Err(StoreError::InvalidStoredData); }
    Ok(())
}
pub(in crate::store) fn inherit_positions(
    c: &rusqlite::Transaction<'_>,
    graph: &str,
    owner: &MemoryOwnerIdentity,
    current: u64,
    records: &[MemoryRecord],
) -> Result<()> {
    let mut work = exact_read::Work::with_limit(graph, MAX_MEMBERSHIP_WORK_BYTES)?;
    let mut cache = HashMap::new();
    for record in records {
        let h = load_header(c, graph, owner, &record.id, current, &mut work)?
            .ok_or(StoreError::InvalidStoredData)?;
        let mut start = None;
        let mut end = None;
        for edge in &h.lineage {
            let OwnerRecordEdge::Memory {
                id,
                created_revision,
                append_ordinal,
                ..
            } = edge
            else {
                return Err(StoreError::InvalidStoredData);
            };
            if !cache.contains_key(id) {
                let parent = load_header(c, graph, owner, id, current, &mut work)?
                    .ok_or(StoreError::InvalidStoredData)?;
                cache.insert(id.clone(), read_position(c, graph, parent, &mut work)?);
            }
            let p = &cache[id];
            if p.header.created_revision != *created_revision
                || p.header.append_ordinal != *append_ordinal
                || *created_revision >= h.created_revision
            {
                return Err(StoreError::InvalidStoredData);
            }
            start = Some(start.map_or(p.bounds.start, |s: OwnerSourcePosition| {
                s.min(p.bounds.start)
            }));
            end = Some(end.map_or(p.bounds.end, |e: OwnerSourcePosition| e.max(p.bounds.end)));
        }
        bind_position(
            c,
            graph,
            h,
            OwnerSourceBounds {
                start: start.ok_or(StoreError::InvalidStoredData)?,
                end: end.ok_or(StoreError::InvalidStoredData)?,
            },
            match record.derivation {
                Derivation::Reflection { .. } => CreationOrigin::Reflector,
                Derivation::ConsolidatedObservation { .. }
                | Derivation::ConsolidatedReflection { .. } => CreationOrigin::Maintenance,
                _ => return Err(StoreError::InvalidStoredData),
            },
        )?;
    }
    Ok(())
}
pub(crate) fn owner_snapshot_digest(s: &OwnerActiveMemorySnapshot) -> Result<String> {
    encoded_size(s, MAX_MEMBERSHIP_BYTES)?;
    Ok(progress::hash_fields(
        b"om-owner-active-snapshot-v1",
        &[encode(s)?.as_bytes()],
    ))
}
fn check_window(c: &Connection, locator: &str, window: MemoryWindowId) -> Result<()> {
    let valid: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM memory_windows WHERE locator=?1 AND id=?2)",
        params![locator, window.get() as i64],
        |r| r.get(0),
    )?;
    if !valid {
        return Err(StoreError::ReadBindingMismatch);
    }
    Ok(())
}
pub(in crate::store) fn positioned(
    c: &Connection,
    graph: &str,
    owner: &MemoryOwnerIdentity,
    id: &str,
    current: u64,
    work: &mut exact_read::Work,
) -> Result<PositionedOwnerRecord> {
    let h =
        load_header(c, graph, owner, id, current, work)?.ok_or(StoreError::InvalidStoredData)?;
    read_position(c, graph, h, work)
}
#[allow(clippy::too_many_arguments)]
pub(in crate::store) fn membership(
    c: &Connection,
    graph: &str,
    owner: &MemoryOwnerIdentity,
    window: MemoryWindowId,
    cut: u64,
    current: u64,
    p: PositionedOwnerRecord,
    work: &mut exact_read::Work,
) -> Result<OwnerRecordMembership> {
    let (state, event) = super::super::membership::membership_at(
        c,
        graph,
        window.get(),
        cut,
        &p.header.id,
        p.header.kind,
        p.header.created_revision,
        p.header.birth_window.get(),
        work,
        |c, key, window, id, w| {
            super::super::membership::read_owner_batch(c, key, owner, window, id, current, w)
        },
    )?;
    Ok(OwnerRecordMembership {
        record: p,
        state,
        event,
    })
}
pub(in crate::store) fn snapshot(
    c: &Connection,
    locator: &str,
    graph: &str,
    owner: &MemoryOwnerIdentity,
    window: MemoryWindowId,
    cut: u64,
    current: u64,
    work: &mut exact_read::Work,
) -> Result<OwnerActiveMemorySnapshot> {
    check_window(c, locator, window)?;
    exact_read::checked_cut(Some(cut), current)?;
    let mut active = Vec::new();
    for id in super::super::membership::owner_candidates(c, graph, cut, work)? {
        let p = positioned(c, graph, owner, &id, current, work)?;
        let m = membership(c, graph, owner, window, cut, current, p, work)?;
        if m.state == MembershipState::Active {
            if active.len() == MAX_ACTIVE_RECORDS {
                return Err(invalid(ValidationError::RequestTooLarge));
            }
            active.push(m.record);
        }
    }
    let result = OwnerActiveMemorySnapshot {
        owner: owner.clone(),
        window,
        cut,
        view_version: super::super::membership::view_version(c, graph, window.get(), cut)?,
        active,
    };
    encoded_size(&result, MAX_MEMBERSHIP_BYTES)?;
    Ok(result)
}

impl MemoryStore {
    /// Complete protected metadata at an exact retained window and graph cut.
    /// Active inclusion does not establish Reflector/removal eligibility.
    pub fn read_owner_active_memory_snapshot(
        &self,
        owner: &MemoryOwnerIdentity,
        window: MemoryWindowId,
        upper: Option<u64>,
    ) -> Result<OwnerActiveMemorySnapshot> {
        self.require_managed()?;
        let tx = self.connection.unchecked_transaction()?;
        let (_, locator, graph, current) = context(&tx, &self.scope, &self.scope_key, owner)?;
        let cut = exact_read::checked_cut(upper, current)?;
        let mut work = exact_read::Work::with_limit(&graph, MAX_MEMBERSHIP_WORK_BYTES)?;
        let result = snapshot(
            &tx, &locator, &graph, owner, window, cut, current, &mut work,
        )?;
        tx.commit()?;
        Ok(result)
    }
    pub fn read_owner_memberships(
        &self,
        owner: &MemoryOwnerIdentity,
        window: MemoryWindowId,
        cut: u64,
        headers: &[OwnerRecordHeader],
    ) -> Result<Vec<OwnerRecordMembership>> {
        self.require_managed()?;
        if headers.len() > MAX_MEMBERSHIP_INPUTS {
            return Err(invalid(ValidationError::RequestTooLarge));
        }
        encoded_size(&headers, MAX_MEMBERSHIP_BYTES)?;
        let tx = self.connection.unchecked_transaction()?;
        let (_, locator, graph, current) = context(&tx, &self.scope, &self.scope_key, owner)?;
        check_window(&tx, &locator, window)?;
        exact_read::checked_cut(Some(cut), current)?;
        let mut work = exact_read::Work::with_limit(&graph, MAX_MEMBERSHIP_WORK_BYTES)?;
        let mut result = Vec::new();
        for h in headers {
            if h.owner != *owner || !valid_id(&h.id) {
                return Err(StoreError::ReadBindingMismatch);
            }
            let p = positioned(&tx, &graph, owner, &h.id, current, &mut work)?;
            if p.header != *h {
                return Err(StoreError::ReadBindingMismatch);
            }
            result.push(membership(
                &tx, &graph, owner, window, cut, current, p, &mut work,
            )?);
        }
        encoded_size(&result, MAX_MEMBERSHIP_BYTES)?;
        tx.commit()?;
        Ok(result)
    }
}
