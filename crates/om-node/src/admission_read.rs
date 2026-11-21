//! Development-only protected exact read. No retained store or authority claim.
use napi::{
    bindgen_prelude::AsyncTask, Env, Error, JsString, JsUnknown, Result, Status, Task, ValueType,
};
use napi_derive::napi;
use om_core::{
    admission::*,
    records::ScopeIdentity,
    store::{read_existing_admission, StoreError},
};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};
use std::path::Path;

const MAX_REQUEST: usize = 32 * 1024;
const MAX_REPLY: usize = 64 * 1024;
fn fixed(code: &'static str) -> Error {
    Error::new(Status::GenericFailure, code)
}
fn nullable<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Option<String>, D::Error> {
    Option::<String>::deserialize(d)
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ScopeWire {
    host_namespace: String,
    persistence_domain: String,
    agent_id: String,
    native_store_id: String,
    session_key: String,
    session_id: String,
    lineage_id: String,
    #[serde(deserialize_with = "nullable")]
    native_generation: Option<String>,
    plugin_scope_epoch: String,
}
impl From<ScopeWire> for ScopeIdentity {
    fn from(s: ScopeWire) -> Self {
        Self {
            host_namespace: s.host_namespace,
            persistence_domain: s.persistence_domain,
            agent_id: s.agent_id,
            native_store_id: s.native_store_id,
            session_key: s.session_key,
            session_id: s.session_id,
            lineage_id: s.lineage_id,
            native_generation: s.native_generation,
            plugin_scope_epoch: s.plugin_scope_epoch,
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    wire_version: u32,
    database_path: String,
    scope: ScopeWire,
    advancement_id: String,
}

fn anchor(a: AdmissionAnchor) -> Value {
    json!({
        "agentId": a.agent_id, "nativeStoreId": a.native_store_id,
        "sessionKey": a.session_key, "sessionId": a.session_id,
        "nativeGeneration": a.native_generation, "entryId": a.entry_id,
        "sequence": a.sequence.map(|v| v.to_string()),
        "effectiveParentId": a.effective_parent_id,
        "messagePosition": a.message_position.map(|v| v.to_string()),
        "idempotencyKey": a.idempotency_key,
    })
}
pub(crate) fn recorded(r: RecordedAdmissionTarget) -> Value {
    let t = r.target;
    json!({"recordedRevision": r.recorded_revision.to_string(), "target": {
        "advancementId": t.advancement_id,
        "owner": {"engineId": t.owner.engine_id, "pluginId": t.owner.plugin_id},
        "admission": {"anchor": anchor(t.admission.anchor), "logicalTurnId": t.admission.logical_turn_id, "role": t.admission.role},
        "terminal": anchor(t.terminal), "deliveredMessagesDigest": t.delivered_messages_digest,
    }})
}
fn store_code(error: StoreError) -> &'static str {
    match error {
        StoreError::Validation(_) => "INVALID_REQUEST",
        StoreError::UnsupportedSchema { .. } => "UNSUPPORTED_SCHEMA",
        StoreError::ScopeNotFound => "SCOPE_NOT_FOUND",
        StoreError::UnrelatedDatabase => "UNRELATED_DATABASE",
        StoreError::InvalidStoredData => "INVALID_STORED_DATA",
        StoreError::Storage { .. } => "STORAGE_FAILURE",
        _ => "NATIVE_FAILURE",
    }
}
fn read(input: &str) -> std::result::Result<String, &'static str> {
    let request: Request = serde_json::from_str(input).map_err(|_| "INVALID_REQUEST")?;
    if request.wire_version != 1 {
        return Err("INCOMPATIBLE_WIRE");
    }
    if request.database_path.len() > 4096 {
        return Err("INVALID_REQUEST");
    }
    let lookup = read_existing_admission(
        Path::new(&request.database_path),
        &request.scope.into(),
        &request.advancement_id,
    )
    .map_err(store_code)?;
    let reply = serde_json::to_string(&json!({"wireVersion": 1, "status": "ok",
        "revision": lookup.revision.to_string(), "target": lookup.target.map(recorded)}))
    .map_err(|_| "NATIVE_FAILURE")?;
    if reply.len() > MAX_REPLY {
        return Err("NATIVE_FAILURE");
    }
    Ok(reply)
}

pub struct AdmissionReadTask {
    input: String,
}
impl Task for AdmissionReadTask {
    type Output = String;
    type JsValue = String;
    fn compute(&mut self) -> Result<String> {
        // Parsing, core validation, SQLite and encoding all stay off the JS thread.
        let result =
            std::panic::catch_unwind(|| read(&self.input)).unwrap_or(Err("NATIVE_FAILURE"));
        Ok(result.unwrap_or_else(|code| {
            format!("{{\"wireVersion\":1,\"status\":\"error\",\"code\":\"{code}\"}}")
        }))
    }
    fn resolve(&mut self, _env: Env, output: String) -> Result<String> {
        Ok(output)
    }
}

#[napi]
pub fn read_admission(request_json: JsUnknown) -> Result<AsyncTask<AdmissionReadTask>> {
    if request_json
        .get_type()
        .map_err(|_| fixed("NATIVE_FAILURE"))?
        != ValueType::String
    {
        return Err(fixed("INVALID_REQUEST"));
    }
    // SAFETY: exact string type checked above. No coercion or caller callbacks.
    let value: JsString = unsafe { request_json.cast() };
    if value.utf16_len().map_err(|_| fixed("NATIVE_FAILURE"))? > MAX_REQUEST
        || value.utf8_len().map_err(|_| fixed("NATIVE_FAILURE"))? > MAX_REQUEST
    {
        return Err(fixed("INVALID_REQUEST"));
    }
    let input = value
        .into_utf16()
        .map_err(|_| fixed("NATIVE_FAILURE"))?
        .as_str()
        .map_err(|_| fixed("INVALID_REQUEST"))?;
    if input.len() > MAX_REQUEST {
        return Err(fixed("INVALID_REQUEST"));
    }
    Ok(AsyncTask::new(AdmissionReadTask { input }))
}
