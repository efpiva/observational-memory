//! Installed intake metadata bridge. No acquisition or authorization.
use crate::{
    admission_read::{recorded, ScopeWire},
    historical_store_wire::DescriptorIn,
    runtime_store::{scope_value, stage_code, Target},
    stage_store_wire::Decimal,
};
use om_core::{
    admission::{AdmissionOutcome, RecordedAdmissionTarget},
    records::*,
    store::*,
};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};
use std::path::Path;
type Result<T> = std::result::Result<T, &'static str>;
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct OwnerIn {
    host_namespace: String,
    persistence_domain: String,
    agent_id: String,
    native_store_id: String,
    session_key: String,
    session_id: String,
    lineage_id: String,
    plugin_scope_epoch: String,
}
impl OwnerIn {
    pub(crate) fn core(self) -> MemoryOwnerIdentity {
        MemoryOwnerIdentity {
            host_namespace: self.host_namespace,
            persistence_domain: self.persistence_domain,
            agent_id: self.agent_id,
            native_store_id: self.native_store_id,
            session_key: self.session_key,
            session_id: self.session_id,
            lineage_id: self.lineage_id,
            plugin_scope_epoch: self.plugin_scope_epoch,
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct BindingIn {
    owner: OwnerIn,
    active_window: Decimal,
}
impl BindingIn {
    pub(crate) fn core(self) -> Result<MemoryOwnerBinding> {
        Ok(MemoryOwnerBinding {
            owner: self.owner.core(),
            active_window: MemoryWindowId::try_from(self.active_window.0)
                .map_err(|_| "INVALID_REQUEST")?,
        })
    }
}
fn signed<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Option<i64>, D::Error> {
    let s = Option::<String>::deserialize(d)?;
    s.map(|s| {
        let n = s.parse::<i64>().map_err(serde::de::Error::custom)?;
        if n.to_string() != s {
            return Err(serde::de::Error::custom("decimal"));
        }
        Ok(n)
    })
    .transpose()
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SetupIn {
    setup_id: String,
    profile_id: String,
    config_id: String,
    source_format: String,
    #[serde(deserialize_with = "signed")]
    lookback_cutoff_ms: Option<i64>,
}
impl SetupIn {
    fn core(self) -> BackfillSetup {
        BackfillSetup {
            setup_id: self.setup_id,
            profile_id: self.profile_id,
            config_id: self.config_id,
            source_format: self.source_format,
            lookback_cutoff_ms: self.lookback_cutoff_ms,
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct BoundaryIn {
    owner: OwnerIn,
    window: Decimal,
    capture_scope: ScopeWire,
    recorded_revision: Decimal,
    target: Target,
    capture_format: String,
    setup: SetupIn,
    import_id: String,
}
impl BoundaryIn {
    fn core(self) -> Result<BackfillBoundary> {
        Ok(BackfillBoundary {
            owner: self.owner.core(),
            window: MemoryWindowId::try_from(self.window.0).map_err(|_| "INVALID_REQUEST")?,
            capture_scope: self.capture_scope.into(),
            recorded_revision: self.recorded_revision.0,
            target: self.target.core()?,
            capture_format: self.capture_format,
            setup: self.setup.core(),
            import_id: self.import_id,
        })
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct PrefixIn {
    end_ordinal_exclusive: Decimal,
    boundary_entry_id: String,
    prefix_encoded_bytes: Decimal,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct DiagnosticsIn {
    retained_event_count: Decimal,
    retained_encoded_bytes: Decimal,
}
#[derive(Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Command {
    ReadMemoryOwnerBinding {
        scope: ScopeWire,
    },
    CaptureTurnWithBackfill {
        scope: ScopeWire,
        expected: BindingIn,
        target: Target,
        #[serde(rename = "captureFormat")]
        capture_format: String,
        #[serde(rename = "messagesJson")]
        messages_json: String,
        setup: SetupIn,
    },
    CaptureTurnInstalledLive {
        scope: ScopeWire,
        expected: BindingIn,
        target: Target,
        #[serde(rename = "captureFormat")]
        capture_format: String,
        #[serde(rename = "messagesJson")]
        messages_json: String,
        setup: SetupIn,
    },
    ReadBackfillBoundary {
        scope: ScopeWire,
        expected: BindingIn,
    },
    ReadBackfillImport {
        scope: ScopeWire,
        expected: BindingIn,
    },
    BindBackfillImport {
        scope: ScopeWire,
        expected: BindingIn,
        boundary: BoundaryIn,
        descriptor: DescriptorIn,
        prefix: PrefixIn,
        #[serde(rename = "originalRead")]
        original_read: DiagnosticsIn,
    },
}
pub(crate) fn owner(o: &MemoryOwnerIdentity) -> Value {
    json!({"hostNamespace":o.host_namespace,"persistenceDomain":o.persistence_domain,"agentId":o.agent_id,"nativeStoreId":o.native_store_id,"sessionKey":o.session_key,"sessionId":o.session_id,"lineageId":o.lineage_id,"pluginScopeEpoch":o.plugin_scope_epoch})
}
fn setup(s: &BackfillSetup) -> Value {
    json!({"setupId":s.setup_id,"profileId":s.profile_id,"configId":s.config_id,"sourceFormat":s.source_format,"lookbackCutoffMs":s.lookback_cutoff_ms.map(|n|n.to_string())})
}
fn boundary(b: &BackfillBoundary) -> Value {
    let t = recorded(RecordedAdmissionTarget {
        recorded_revision: b.recorded_revision,
        target: b.target.clone(),
    });
    json!({"owner":owner(&b.owner),"window":b.window.get().to_string(),"captureScope":scope_value(&b.capture_scope),"recordedRevision":b.recorded_revision.to_string(),"target":t["target"],"captureFormat":b.capture_format,"setup":setup(&b.setup),"importId":b.import_id})
}
fn binding(b: &BackfillImportBinding) -> Value {
    json!({"boundary":boundary(&b.boundary),"prefix":{"endOrdinalExclusive":b.prefix.end_ordinal_exclusive.to_string(),"boundaryEntryId":b.prefix.boundary_entry_id,"prefixEncodedBytes":b.prefix.prefix_encoded_bytes.to_string()},"originalRead":{"retainedEventCount":b.original_read.retained_event_count.to_string(),"retainedEncodedBytes":b.original_read.retained_encoded_bytes.to_string()},"storage":crate::historical_store_wire::status(&b.storage)})
}
fn capture(c: AdmissionOutcome, id: &str) -> Value {
    match c {
        AdmissionOutcome::Recorded { recorded_revision } => {
            json!({"advancementId":id,"outcome":"committed","recordedRevision":recorded_revision.to_string()})
        }
        AdmissionOutcome::Duplicate { recorded_revision } => {
            json!({"advancementId":id,"outcome":"duplicate","recordedRevision":recorded_revision.to_string()})
        }
    }
}
pub(crate) fn execute(path: &Path, c: Command) -> Result<String> {
    let (op, s, v) = match c {
        Command::ReadMemoryOwnerBinding { scope } => {
            let s = MemoryStore::open_managed_read_only(path, scope.into()).map_err(stage_code)?;
            let b = s.read_memory_owner_binding().map_err(stage_code)?;
            (
                "read_memory_owner_binding",
                scope_value(s.scope()),
                json!({"owner":owner(&b.owner),"activeWindow":b.active_window.get().to_string()}),
            )
        }
        Command::ReadBackfillBoundary { scope, expected } => {
            let e = expected.core()?;
            let s = MemoryStore::open_managed_read_only(path, scope.into()).map_err(stage_code)?;
            let b = s.read_backfill_boundary(&e).map_err(stage_code)?;
            (
                "read_backfill_boundary",
                scope_value(s.scope()),
                b.as_ref().map(boundary).unwrap_or(Value::Null),
            )
        }
        Command::ReadBackfillImport { scope, expected } => {
            let e = expected.core()?;
            let s = MemoryStore::open_managed_read_only(path, scope.into()).map_err(stage_code)?;
            let b = s.read_backfill_import(&e).map_err(stage_code)?;
            (
                "read_backfill_import",
                scope_value(s.scope()),
                b.as_ref().map(binding).unwrap_or(Value::Null),
            )
        }
        Command::BindBackfillImport {
            scope,
            expected,
            boundary: b,
            descriptor: d,
            prefix: p,
            original_read: r,
        } => {
            let scope: ScopeIdentity = scope.into();
            let e = expected.core()?;
            let b = b.core()?;
            let d = d.core(&scope)?;
            let p = BackfillPrefixExtent {
                end_ordinal_exclusive: p.end_ordinal_exclusive.0,
                boundary_entry_id: p.boundary_entry_id,
                prefix_encoded_bytes: p.prefix_encoded_bytes.0,
            };
            let r = BackfillReadDiagnostics {
                retained_event_count: r.retained_event_count.0,
                retained_encoded_bytes: r.retained_encoded_bytes.0,
            };
            let mut s = MemoryStore::open_managed(path, scope).map_err(stage_code)?;
            let v = s
                .bind_backfill_import(&e, &b, &d, &p, &r)
                .map_err(stage_code)?;
            (
                "bind_backfill_import",
                scope_value(s.scope()),
                json!({"outcome":match v.outcome {HistoricalIntakeOutcome::Stored=>"stored",HistoricalIntakeOutcome::Duplicate=>"duplicate"},"binding":binding(&v.binding)}),
            )
        }
        Command::CaptureTurnWithBackfill {
            scope,
            expected,
            target,
            capture_format,
            messages_json,
            setup: s,
        } => {
            let e = expected.core()?;
            let t = target.core()?;
            let s = s.core();
            let mut store = MemoryStore::open_managed(path, scope.into()).map_err(stage_code)?;
            let v = store
                .capture_turn_with_backfill(&t, &capture_format, &messages_json, &e, &s)
                .map_err(stage_code)?;
            let setup = match v.setup {
                BackfillSetupOutcome::Bound {
                    boundary: b,
                    proposed_setup_matches: m,
                } => json!({"status":"bound","boundary":boundary(&b),"proposedSetupMatches":m}),
                BackfillSetupOutcome::Unavailable(r) => {
                    json!({"status":"unavailable","reason":match r {BackfillUnavailable::PostResetWindow=>"post_reset_window",BackfillUnavailable::PriorExaminationOrResults=>"prior_examination_or_results",BackfillUnavailable::UnboundDuplicate=>"unbound_duplicate",BackfillUnavailable::ImportIdentityCollision=>"import_identity_collision"}})
                }
            };
            (
                "capture_turn_with_backfill",
                scope_value(store.scope()),
                json!({"capture":capture(v.capture,&t.advancement_id),"setup":setup}),
            )
        }
        Command::CaptureTurnInstalledLive {
            scope,
            expected,
            target,
            capture_format,
            messages_json,
            setup: s,
        } => {
            let e = expected.core()?;
            let t = target.core()?;
            let s = s.core();
            let mut store = MemoryStore::open_managed(path, scope.into()).map_err(stage_code)?;
            let v = store
                .capture_turn_installed_live(&t, &capture_format, &messages_json, &e, &s)
                .map_err(stage_code)?;
            (
                "capture_turn_installed_live",
                scope_value(store.scope()),
                capture(v, &t.advancement_id),
            )
        }
    };
    crate::runtime_store::reply(
        json!({"wireVersion":3,"status":"ok","operation":op,"scope":s,"result":v}),
    )
}
