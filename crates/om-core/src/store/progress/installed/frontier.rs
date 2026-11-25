//! Indexed capture metadata. All writes share the capture/examination transaction.
use super::*;

pub(in crate::store) fn record_delivery(
    c: &Connection,
    key: &str,
    revision: u64,
    t: &AdmissionTarget,
) -> Result<()> {
    // Schema-23 endpoint columns remain for compatibility, not cross-turn
    // ordering policy. Optional coordinates stay NULL and conflict is neutral.
    if c.execute(
        "INSERT INTO delivery_order(scope,owner_locator,captured_revision,anchor,terminal,pending,conflict) VALUES (?1,(SELECT managed_locator FROM scopes WHERE identity=?1),?2,?3,?4,1,0)",
        params![key,revision as i64,t.admission.anchor.entry_id,t.terminal.entry_id],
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
    let mut stmt = c.prepare(
        "SELECT advancement_id,recorded_revision,CASE WHEN typeof(payload)='text' AND length(CAST(payload AS BLOB))<=32768 THEN payload END,CASE WHEN typeof(capture_format)='text' AND length(CAST(capture_format AS BLOB))<=64 THEN capture_format END FROM admission_targets WHERE scope=?1 AND recorded_revision=?2",
    )?;
    let mut rows = stmt.query(params![key, rev as i64])?;
    let row = rows.next()?.ok_or(StoreError::InvalidStoredData)?;
    let recorded = read_admission_row(row, scope, revision(c, key)?)?;
    if recorded.recorded_revision != rev || row.get::<_, String>(3)? != CAPTURE_FORMAT {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(recorded.target)
}
