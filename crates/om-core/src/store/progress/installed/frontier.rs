//! Indexed capture metadata. All writes share the capture/examination transaction.
use super::*;

// SQLite INTEGER cannot represent all native u64 coordinates. Fixed-width hex
// retains exact ordering, including checked-successor overflow at u64::MAX.
pub(super) fn coordinate(n: Option<u64>) -> Option<String> {
    n.map(|n| format!("{n:016x}"))
}

pub(super) fn conflicted(c: &Connection, key: &str) -> Result<bool> {
    Ok(c.query_row(
        "SELECT EXISTS(SELECT 1 FROM delivery_order WHERE scope=?1 AND conflict=1)",
        [key],
        |r| r.get(0),
    )?)
}

fn reused(c: &Connection, key: &str, column: &str, value: &str) -> Result<bool> {
    Ok(c.query_row(
        &format!("SELECT EXISTS(SELECT 1 FROM delivery_order WHERE scope=?1 AND {column}=?2)"),
        params![key, value],
        |r| r.get(0),
    )?)
}

fn overlap(
    c: &Connection,
    key: &str,
    axis: &str,
    start: Option<u64>,
    end: Option<u64>,
) -> Result<bool> {
    let (Some(start), Some(end)) = (coordinate(start), coordinate(end)) else {
        return Ok(false);
    };
    // Until the first conflict, complete ranges on each axis are disjoint.
    // Therefore only the rightmost range starting at/before this end can
    // overlap. Once a conflict is retained, no further order is authorized.
    let prior_end: Option<String> = c.query_row(
        &format!("SELECT {axis}_end FROM delivery_order WHERE scope=?1 AND {axis}_start IS NOT NULL AND {axis}_end IS NOT NULL AND {axis}_start<=?2 ORDER BY {axis}_start DESC LIMIT 1"),
        params![key, end], |r| r.get(0),
    ).optional()?;
    Ok(prior_end.is_some_and(|end| end >= start))
}

pub(in crate::store) fn record_delivery(
    c: &Connection,
    key: &str,
    revision: u64,
    t: &AdmissionTarget,
) -> Result<()> {
    let a = &t.admission.anchor;
    let z = &t.terminal;
    let conflict = conflicted(c, key)?
        || a.entry_id == z.entry_id
        || reused(c, key, "anchor", &a.entry_id)?
        || reused(c, key, "terminal", &a.entry_id)?
        || reused(c, key, "anchor", &z.entry_id)?
        || reused(c, key, "terminal", &z.entry_id)?
        || a.effective_parent_id
            .as_deref()
            .map(|p| reused(c, key, "parent", p))
            .transpose()?
            .unwrap_or(false)
        || overlap(c, key, "sequence", a.sequence, z.sequence)?
        || overlap(c, key, "position", a.message_position, z.message_position)?;
    if c.execute(
        "INSERT INTO delivery_order(scope,owner_locator,captured_revision,anchor,terminal,parent,sequence_start,sequence_end,position_start,position_end,pending,conflict) VALUES (?1,(SELECT managed_locator FROM scopes WHERE identity=?1),?2,?3,?4,?5,?6,?7,?8,?9,1,?10)",
        params![key,revision as i64,a.entry_id,z.entry_id,a.effective_parent_id,coordinate(a.sequence),coordinate(z.sequence),coordinate(a.message_position),coordinate(z.message_position),conflict],
    )? != 1 {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(())
}

pub(super) fn target(
    c: &Connection,
    key: &str,
    rev: u64,
    scope: &ScopeIdentity,
) -> Result<AdmissionTarget> {
    let (id, encoded, format): (String, String, String) = c.query_row(
        "SELECT CASE WHEN typeof(advancement_id)='text' AND length(CAST(advancement_id AS BLOB))<=1024 THEN advancement_id END,CASE WHEN typeof(payload)='text' AND length(CAST(payload AS BLOB))<=32768 THEN payload END,CASE WHEN typeof(capture_format)='text' AND length(CAST(capture_format AS BLOB))<=64 THEN capture_format END FROM admission_targets WHERE scope=?1 AND recorded_revision=?2",
        params![key,rev as i64], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)),
    )?;
    let t: AdmissionTarget = decode(&encoded)?;
    crate::admission::validate(&t, scope).map_err(|_| StoreError::InvalidStoredData)?;
    let a = &t.admission.anchor;
    let z = &t.terminal;
    let indexed: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM delivery_order WHERE scope=?1 AND captured_revision=?2 AND anchor=?3 AND terminal=?4 AND parent IS ?5 AND sequence_start IS ?6 AND sequence_end IS ?7 AND position_start IS ?8 AND position_end IS ?9)",
        params![key,rev as i64,a.entry_id,z.entry_id,a.effective_parent_id,coordinate(a.sequence),coordinate(z.sequence),coordinate(a.message_position),coordinate(z.message_position)], |r|r.get(0),
    )?;
    if !indexed
        || id != t.advancement_id
        || format != CAPTURE_FORMAT
        || rev == 0
        || rev > revision(c, key)?
    {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(t)
}

pub(super) fn pending_not_after(
    c: &Connection,
    key: &str,
    selected: u64,
    t: &AdmissionTarget,
) -> Result<bool> {
    for (axis, end) in [
        ("sequence", t.terminal.sequence),
        ("position", t.terminal.message_position),
    ] {
        // NULL sorts first. Two rows suffice because only the selected capture
        // is excluded. No pending or committed prefix needs to be enumerated.
        let mut stmt = c.prepare(&format!("SELECT captured_revision,{axis}_start FROM delivery_order WHERE scope=?1 AND pending=1 ORDER BY {axis}_start LIMIT 2"))?;
        let mut rows = stmt.query([key])?;
        while let Some(row) = rows.next()? {
            if row.get::<_, u64>(0)? == selected {
                continue;
            }
            let start: Option<String> = row.get(1)?;
            if !matches!((coordinate(end), start), (Some(end), Some(start)) if end < start) {
                return Ok(true);
            }
        }
    }
    Ok(false)
}
