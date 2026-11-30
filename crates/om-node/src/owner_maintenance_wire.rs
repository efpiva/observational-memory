//! Protected structural persistence only. Comparison is not policy permission.
use crate::{
    admission_read::ScopeWire,
    installed_intake_wire::OwnerIn,
    installed_stage_wire::Header,
    membership_store_wire::{IdentityIn, Kind},
    owner_memory_wire::{self as wire, Attempt, Proposal, Snapshot},
    runtime_store::{scope_value, stage_code as code},
    source_json::Bounded,
    stage_store_wire::Decimal,
};
use om_core::{records::MemoryWindowId, store::*};
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::Path;
type Result<T> = std::result::Result<T, &'static str>;
fn window(v: Decimal) -> Result<MemoryWindowId> {
    MemoryWindowId::try_from(v.0).map_err(|_| "INVALID_REQUEST")
}
#[derive(Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Command {
    ReadOwnerMemberships {
        scope: ScopeWire,
        owner: OwnerIn,
        window: Decimal,
        cut: Decimal,
        headers: Bounded<Header, 128>,
    },
    BeginOwnerMaintenance {
        scope: ScopeWire,
        snapshot: Snapshot,
        kind: Kind,
        #[serde(rename = "attemptId")]
        attempt_id: String,
        identity: IdentityIn,
    },
    ReadOwnerMaintenanceAttempt {
        scope: ScopeWire,
        owner: OwnerIn,
        window: Decimal,
        kind: Kind,
        #[serde(rename = "attemptId")]
        attempt_id: String,
    },
    FailOwnerMaintenance {
        scope: ScopeWire,
        attempt: Attempt,
    },
    PublishOwnerMaintenance {
        scope: ScopeWire,
        proposal: Proposal,
        #[serde(rename = "expectedComparedDigest")]
        expected_compared_digest: String,
    },
    ReadOwnerMaintenanceBatch {
        scope: ScopeWire,
        owner: OwnerIn,
        window: Decimal,
        #[serde(rename = "batchId")]
        batch_id: String,
        #[serde(rename = "expectedDigest")]
        expected_digest: String,
    },
}
fn progress(p: &OwnerMaintenanceProgress) -> Value {
    json!({"attempt":wire::attempt(&p.attempt),"outcome":p.outcome,"batchId":p.batch_id})
}
fn batch(b: &OwnerMaintenanceBatch) -> Value {
    json!({"batchId":b.batch_id,"digest":b.digest,"attempt":wire::attempt(&b.attempt),"beforeVersion":Decimal(b.before_version),"afterVersion":Decimal(b.after_version),"committedRevision":Decimal(b.committed_revision),"addedIds":b.added_ids,"changes":b.changes.iter().map(|c|json!({"recordId":c.record_id,"action":c.action})).collect::<Vec<_>>(),"outcome":b.outcome})
}
pub(crate) fn execute(path: &Path, command: Command) -> Result<String> {
    let (operation, scope, result) = match command {
        Command::ReadOwnerMemberships {
            scope,
            owner,
            window: w,
            cut,
            headers,
        } => {
            let owner = owner.core();
            let headers = headers
                .0
                .into_iter()
                .map(Header::core)
                .collect::<Result<Vec<_>>>()?;
            if headers.iter().any(|h| h.owner != owner) {
                return Err("INVALID_REQUEST");
            }
            let store = MemoryStore::open_managed_read_only(path, scope.into()).map_err(code)?;
            let result = store
                .read_owner_memberships(&owner, window(w)?, cut.0, &headers)
                .map_err(code)?;
            (
                "read_owner_memberships",
                scope_value(store.scope()),
                json!(result.iter().map(wire::membership).collect::<Vec<_>>()),
            )
        }
        Command::BeginOwnerMaintenance {
            scope,
            snapshot,
            kind,
            attempt_id,
            identity,
        } => {
            let snapshot = snapshot.core()?;
            let mut store = MemoryStore::open_managed(path, scope.into()).map_err(code)?;
            let result = store
                .begin_owner_maintenance(&snapshot, kind.into(), &attempt_id, &identity.into())
                .map_err(code)?;
            (
                "begin_owner_maintenance",
                scope_value(store.scope()),
                wire::attempt(&result),
            )
        }
        Command::ReadOwnerMaintenanceAttempt {
            scope,
            owner,
            window: w,
            kind,
            attempt_id,
        } => {
            let store = MemoryStore::open_managed_read_only(path, scope.into()).map_err(code)?;
            let result = store
                .read_owner_maintenance_attempt(&owner.core(), window(w)?, kind.into(), &attempt_id)
                .map_err(code)?;
            (
                "read_owner_maintenance_attempt",
                scope_value(store.scope()),
                result.as_ref().map(progress).unwrap_or(Value::Null),
            )
        }
        Command::FailOwnerMaintenance { scope, attempt } => {
            let attempt = attempt.core()?;
            let mut store = MemoryStore::open_managed(path, scope.into()).map_err(code)?;
            let result = store.fail_owner_maintenance(&attempt).map_err(code)?;
            (
                "fail_owner_maintenance",
                scope_value(store.scope()),
                progress(&result),
            )
        }
        Command::PublishOwnerMaintenance {
            scope,
            proposal,
            expected_compared_digest,
        } => {
            let proposal = proposal.core()?;
            let mut store = MemoryStore::open_managed(path, scope.into()).map_err(code)?;
            let result = store
                .publish_owner_maintenance(&proposal, &expected_compared_digest)
                .map_err(code)?;
            (
                "publish_owner_maintenance",
                scope_value(store.scope()),
                batch(&result),
            )
        }
        Command::ReadOwnerMaintenanceBatch {
            scope,
            owner,
            window: w,
            batch_id,
            expected_digest,
        } => {
            let store = MemoryStore::open_managed_read_only(path, scope.into()).map_err(code)?;
            let result = store
                .read_owner_maintenance_batch(
                    &owner.core(),
                    window(w)?,
                    &batch_id,
                    &expected_digest,
                )
                .map_err(code)?;
            (
                "read_owner_maintenance_batch",
                scope_value(store.scope()),
                result.as_ref().map(batch).unwrap_or(Value::Null),
            )
        }
    };
    crate::runtime_store::reply(
        json!({"wireVersion":3,"status":"ok","operation":operation,"scope":scope,"result":result}),
    )
}
