//! Immutable per-delivery examination results. No source or record body copies.
use super::*;

/// Complete bounded examination prefix at one scope cut. Metadata only.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AcceptedReceiptSource {
    pub processing_start: u64,
    pub scope_cut: u64,
    pub receipts: Vec<AcceptedReceiptMetadata>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct AcceptedReceiptMetadata {
    pub ordinal: u64,
    pub captured_revision: u64,
    pub committed_revision: u64,
    pub target: AdmissionTarget,
}
impl MemoryStore {
    /// Existing immutable receipts, never arrival order or protected payloads.
    /// Refuse oversized prefixes rather than claiming partial coverage.
    pub fn read_accepted_receipts(
        &self,
        expected: &MemoryOwnerBinding,
        max_bytes: usize,
    ) -> Result<AcceptedReceiptSource> {
        self.require_managed()?;
        input_bytes(max_bytes, 1024 * 1024)?;
        let tx = self.connection.unchecked_transaction()?;
        route(&tx, &self.scope, &self.scope_key, expected, 0)?;
        let progress = read_progress(&tx, &self.scope_key, 0, Stage::Observer)?;
        if progress.revision > 64 {
            return Err(invalid(ValidationError::RequestTooLarge));
        }
        let mut out = AcceptedReceiptSource {
            processing_start: 0,
            scope_cut: revision(&tx, &self.scope_key)?,
            receipts: Vec::new(),
        };
        let mut previous = 0;
        for ordinal in 1..=progress.revision {
            let receipt = read_receipt(&tx, &self.scope_key, ordinal)?;
            validate_outputs(&tx, &self.scope_key, &receipt.result, ordinal)?;
            if receipt.result.scope_revision <= previous {
                return Err(StoreError::InvalidStoredData);
            }
            previous = receipt.result.scope_revision;
            out.receipts.push(AcceptedReceiptMetadata {
                ordinal,
                captured_revision: receipt.captured_revision,
                committed_revision: previous,
                target: receipt.target,
            });
            bounded_encoding(&out, max_bytes)?;
        }
        bounded_encoding(&out, max_bytes)?;
        tx.commit()?;
        Ok(out)
    }
}

pub(in crate::store) struct Receipt {
    pub captured_revision: u64,
    pub target: AdmissionTarget,
    pub result: StageCommitResult,
    pub batch_id: String,
    pub batch_digest: String,
}

pub(in crate::store) fn read_receipt(c: &Connection, key: &str, ordinal: u64) -> Result<Receipt> {
    let b = destination(c, key, 0)?.ok_or(StoreError::InvalidStoredData)?;
    let row: (String, u64, String, String, String, String, String, u64, Option<u64>) = c.query_row(
        "SELECT CASE WHEN typeof(advancement_id)='text' AND length(CAST(advancement_id AS BLOB))<=1024 THEN advancement_id END,captured_revision,CASE WHEN typeof(delivery_digest)='text' AND length(CAST(delivery_digest AS BLOB))=64 THEN delivery_digest END,CASE WHEN typeof(batch_id)='text' AND length(CAST(batch_id AS BLOB))<=1024 THEN batch_id END,CASE WHEN typeof(batch_digest)='text' AND length(CAST(batch_digest AS BLOB))=64 THEN batch_digest END,CASE WHEN typeof(result)='text' AND length(CAST(result AS BLOB))<=131072 THEN result END,CASE WHEN typeof(owner_locator)='text' AND length(CAST(owner_locator AS BLOB))<=16384 THEN owner_locator END,window,predecessor FROM accepted_receipts WHERE scope=?1 AND ordinal=?2",
        params![key,ordinal as i64], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?,r.get(6)?,r.get(7)?,r.get(8)?)),
    ).optional()?.ok_or(StoreError::InvalidStoredData)?;
    let (id, captured, digest, batch_id, batch_digest, encoded, locator, window, predecessor) = row;
    let (payload, rev, format): (String, u64, String) = c.query_row("SELECT CASE WHEN typeof(payload)='text' AND length(CAST(payload AS BLOB))<=32768 THEN payload END,recorded_revision,capture_format FROM admission_targets WHERE scope=?1 AND advancement_id=?2",params![key,id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
    let target: AdmissionTarget = decode(&payload)?;
    crate::admission::validate(&target, &b.capture_scope)
        .map_err(|_| StoreError::InvalidStoredData)?;
    let result: StageCommitResult = decode(&encoded)?;
    if ordinal == 0
        || predecessor != (ordinal > 1).then(|| ordinal - 1)
        || locator != NativeSessionLocator::from_scope(&b.capture_scope).key()?
        || window != b.window.get()
        || captured == 0
        || captured != rev
        || format != CAPTURE_FORMAT
        || id != target.advancement_id
        || target.delivered_messages_digest.value != digest
        || !valid_id(&batch_id)
        || !valid_digest(&batch_digest)
        || result.stage_revision != ordinal
        || result.scope_revision <= captured
        || result.scope_revision > revision(c, key)?
        || result.cursor
            != (StageCursor::Observer {
                captured_revision: captured,
            })
        || result.record_ids.len() > MAX_APPEND_RECORDS
        || result.record_ids.iter().any(|id| !valid_id(id))
        || result.record_ids.iter().collect::<HashSet<_>>().len() != result.record_ids.len()
        || (ordinal == 1 && (captured != b.recorded_revision || target != b.target))
    {
        return Err(StoreError::InvalidStoredData);
    }
    Ok(Receipt {
        captured_revision: captured,
        target,
        result,
        batch_id,
        batch_digest,
    })
}

pub(in crate::store) fn reconcile_receipt(
    c: &Connection,
    key: &str,
    batch: &str,
    digest: &str,
) -> Result<Option<StageCommitResult>> {
    let ordinal: Option<u64> = c
        .query_row(
            "SELECT ordinal FROM accepted_receipts WHERE scope=?1 AND batch_id=?2",
            params![key, batch],
            |r| r.get(0),
        )
        .optional()?;
    let Some(ordinal) = ordinal else {
        return Ok(None);
    };
    let saved = read_receipt(c, key, ordinal)?;
    if saved.batch_digest != digest {
        return Err(invalid(ValidationError::AdmissionConflict));
    }
    validate_outputs(c, key, &saved.result, ordinal)?;
    Ok(Some(saved.result))
}

pub(in crate::store) fn save_receipt(
    c: &Connection,
    key: &str,
    route: &Route,
    batch: &str,
    digest: &str,
    input: &ObserverInput,
    result: &StageCommitResult,
) -> Result<()> {
    let ordinal = result.stage_revision;
    if c.execute("INSERT INTO accepted_receipts(scope,owner_locator,window,ordinal,predecessor,advancement_id,captured_revision,delivery_digest,batch_id,batch_digest,result) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11)",params![key,NativeSessionLocator::from_scope(&route.boundary.capture_scope).key()?,route.boundary.window.get() as i64,ordinal as i64,(ordinal>1).then(||(ordinal-1) as i64),input.target.advancement_id,input.captured_revision as i64,input.target.delivered_messages_digest.value,batch,digest,encode(result)?])? != 1 {
        return Err(StoreError::InvalidStoredData);
    }
    if c.execute(
        "UPDATE delivery_order SET pending=0 WHERE scope=?1 AND captured_revision=?2 AND pending=1",
        params![key, input.captured_revision as i64],
    )? != 1
    {
        return Err(StoreError::InvalidStoredData);
    }
    let saved = read_receipt(c, key, ordinal)?;
    if saved.result != *result || saved.batch_id != batch || saved.batch_digest != digest {
        return Err(StoreError::InvalidStoredData);
    }
    validate_outputs(c, key, result, ordinal)
}

/// The arrival frontier stops before the first captured hole. Revision gaps
/// caused by store-only work do not count as deliveries.
pub(in crate::store) fn arrival_frontier(c: &Connection, key: &str) -> Result<u64> {
    c.query_row("SELECT coalesce((SELECT captured_revision FROM delivery_order WHERE scope=?1 AND pending=0 AND captured_revision<coalesce((SELECT captured_revision FROM delivery_order WHERE scope=?1 AND pending=1 ORDER BY captured_revision LIMIT 1),9223372036854775807) ORDER BY captured_revision DESC LIMIT 1),0)",[key],|r|r.get(0)).map_err(Into::into)
}

pub(in crate::store) fn source_ordinal(c: &Connection, key: &str, revision: u64) -> Result<u64> {
    c.query_row(
        "SELECT ordinal FROM accepted_receipts WHERE scope=?1 AND captured_revision=?2",
        params![key, revision as i64],
        |r| r.get(0),
    )
    .optional()?
    .ok_or(StoreError::InvalidStoredData)
}
