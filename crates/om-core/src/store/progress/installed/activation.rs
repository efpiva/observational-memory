//! Positive startup route. No missing-row adoption of legacy examination.
use super::*;

pub(in crate::store) struct LiveRequest<'a> {
    pub expected: &'a MemoryOwnerBinding,
    pub setup: &'a BackfillSetup,
}
#[derive(Clone)]
pub(in crate::store) struct Activation {
    pub owner: MemoryOwnerIdentity,
    pub window: MemoryWindowId,
    pub capture_scope: ScopeIdentity,
    pub target: AdmissionTarget,
    pub recorded_revision: u64,
    pub history: bool,
}
pub(in crate::store) struct Route {
    pub boundary: Activation,
    pub history: Option<BackfillImportBinding>,
}

pub(in crate::store) fn bind_history(
    c: &Connection,
    key: &str,
    b: &BackfillBoundary,
) -> Result<()> {
    bind(
        c,
        key,
        &b.capture_scope,
        &MemoryOwnerBinding {
            owner: b.owner.clone(),
            active_window: b.window,
        },
        &b.target,
        b.recorded_revision,
        &b.setup,
        true,
    )
}
#[allow(clippy::too_many_arguments)]
fn bind(
    c: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    expected: &MemoryOwnerBinding,
    target: &AdmissionTarget,
    revision: u64,
    setup: &BackfillSetup,
    history: bool,
) -> Result<()> {
    c.execute("INSERT INTO accepted_activations(locator,window,scope,advancement_id,captured_revision,mode,setup) VALUES (?1,?2,?3,?4,?5,?6,?7)",params![NativeSessionLocator::from_scope(scope).key()?,expected.active_window.get() as i64,key,target.advancement_id,revision as i64,if history {"history"} else {"live"},encode(setup)?])?;
    let bound = destination(c, key, 0)?.ok_or(StoreError::InvalidStoredData)?;
    if bound.target != *target || bound.recorded_revision != revision || bound.history != history {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(())
}
pub(in crate::store) fn bind_live(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    target: &AdmissionTarget,
    revision: u64,
    newly_recorded: bool,
    request: &LiveRequest<'_>,
) -> Result<()> {
    let actual = owner::read_binding(c, scope, key)?;
    if actual != *request.expected || actual.active_window != MemoryWindowId::INITIAL {
        return Err(StoreError::ReadBindingMismatch);
    }
    if let Some(b) = destination(c, key, 0)? {
        if b.history {
            return Err(StoreError::ReadBindingMismatch);
        }
        // Saved startup configuration wins. Do not replace mode/anchor on duplicate
        // or later captures, even when the caller's valid proposal changes.
        return Ok(());
    }
    let locator = NativeSessionLocator::from_scope(scope).key()?;
    let reserved: bool = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM accepted_activations WHERE locator=?1)",
        [&locator],
        |r| r.get(0),
    )?;
    if reserved || !newly_recorded || backfill::examined(c, &locator)? {
        return Err(StoreError::ReadBindingMismatch);
    }
    bind(
        c,
        key,
        scope,
        &actual,
        target,
        revision,
        request.setup,
        false,
    )
}

impl MemoryStore {
    /// Fresh initial live-only opt-in. The first actual capture and immutable
    /// activation are one transaction. No historical import or native-history claim.
    pub fn capture_turn_installed_live(
        &mut self,
        target: &AdmissionTarget,
        capture_format: &str,
        messages_json: &str,
        expected: &MemoryOwnerBinding,
        setup: &BackfillSetup,
    ) -> Result<AdmissionOutcome> {
        self.capture_turn_inner(
            target,
            capture_format,
            messages_json,
            None,
            Some(LiveRequest { expected, setup }),
            &mut None,
        )
        .map(|(capture, _)| capture)
    }
}

pub(in crate::store) fn destination(
    c: &Connection,
    key: &str,
    window: u64,
) -> Result<Option<Activation>> {
    if window != 0 {
        return Ok(None);
    }
    let scope: ScopeIdentity = decode(key)?;
    let expected = owner::read_binding(c, &scope, key)?;
    let locator = NativeSessionLocator::from_scope(&scope).key()?;
    let row: Option<(String, String, u64, String, String, String)> = c.query_row("SELECT CASE WHEN typeof(b.scope)='text' AND length(CAST(b.scope AS BLOB))<=16384 THEN b.scope END,CASE WHEN typeof(b.advancement_id)='text' AND length(CAST(b.advancement_id AS BLOB))<=1024 THEN b.advancement_id END,b.captured_revision,CASE WHEN typeof(b.mode)='text' AND length(CAST(b.mode AS BLOB))<=7 THEN b.mode END,CASE WHEN typeof(setup)='text' AND length(CAST(setup AS BLOB))<=4096 THEN setup END,CASE WHEN typeof(a.payload)='text' AND length(CAST(a.payload AS BLOB))<=32768 THEN a.payload END FROM accepted_activations b LEFT JOIN admission_targets a ON a.scope=b.scope AND a.advancement_id=b.advancement_id AND a.recorded_revision=b.captured_revision WHERE b.locator=?1 AND b.window=1",[&locator],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?))).optional()?;
    let Some((source, id, revision, mode, setup, payload)) = row else {
        return Ok(None);
    };
    if source != key {
        return Ok(None);
    }
    decode::<BackfillSetup>(&setup)?
        .validate()
        .map_err(|_| StoreError::InvalidStoredData)?;
    let target: AdmissionTarget = decode(&payload)?;
    crate::admission::validate(&target, &scope).map_err(|_| StoreError::InvalidStoredData)?;
    if id != target.advancement_id
        || revision == 0
        || revision > admission_revision(c, key)?
        || !matches!(mode.as_str(), "history" | "live")
    {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(Some(Activation {
        owner: expected.owner,
        window: MemoryWindowId::INITIAL,
        capture_scope: scope,
        target,
        recorded_revision: revision,
        history: mode == "history",
    }))
}

pub(in crate::store) fn route(
    c: &Connection,
    scope: &ScopeIdentity,
    key: &str,
    expected: &MemoryOwnerBinding,
    window: u64,
) -> Result<Route> {
    if owner::read_binding(c, scope, key)? != *expected
        || expected.active_window != MemoryWindowId::INITIAL
    {
        return Err(StoreError::ReadBindingMismatch);
    }
    let b = destination(c, key, window)?.ok_or(StoreError::ReadBindingMismatch)?;
    if b.capture_scope != *scope || b.owner != expected.owner || b.window != expected.active_window
    {
        return Err(StoreError::ReadBindingMismatch);
    }
    let history = if b.history {
        let saved = backfill::read(
            c,
            &NativeSessionLocator::from_scope(scope).key()?,
            &expected.owner,
            expected.active_window,
        )?
        .ok_or(StoreError::InvalidStoredData)?;
        if saved.capture_scope != b.capture_scope
            || saved.target != b.target
            || saved.recorded_revision != b.recorded_revision
        {
            return Err(StoreError::InvalidStoredData);
        }
        let link = backfill::owner_link(c, scope, key, expected)?;
        if let Some(link) = &link {
            if link.boundary.target != b.target
                || link.boundary.recorded_revision != b.recorded_revision
            {
                return Err(StoreError::InvalidStoredData);
            }
        }
        // Missing intake attachment is pending only before any examination.
        if link.is_none() {
            let examined: bool = c.query_row(
                "SELECT EXISTS(SELECT 1 FROM accepted_receipts WHERE scope=?1)",
                [key],
                |r| r.get(0),
            )?;
            if examined {
                return Err(StoreError::InvalidStoredData);
            }
        }
        link
    } else {
        None
    };
    Ok(Route {
        boundary: b,
        history,
    })
}
