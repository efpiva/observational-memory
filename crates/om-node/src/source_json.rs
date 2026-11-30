//! Pure JSON work, bounded independently of admission reads and recording.
use napi::{
    bindgen_prelude::AsyncTask, Env, Error, JsString, JsUnknown, Result, Status, Task, ValueType,
};
use napi_derive::napi;
use om_core::source_json::{inspect_json, PathPart};
use om_core::source_prepare::{prepare_source_fields, SourceFields};
use serde::{
    de::{self, SeqAccess, Visitor},
    Deserialize, Deserializer,
};
use std::fmt;
const WIRE_BYTES: usize = 5 * 1024 * 1024;
fn fixed(code: &'static str) -> Error {
    Error::new(Status::GenericFailure, code)
}
pub(crate) struct Bounded<T, const N: usize>(pub(crate) Vec<T>);
impl<'de, T: Deserialize<'de>, const N: usize> Deserialize<'de> for Bounded<T, N> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct Items<T, const N: usize>(std::marker::PhantomData<T>);
        impl<'de, T: Deserialize<'de>, const N: usize> Visitor<'de> for Items<T, N> {
            type Value = Bounded<T, N>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("bounded array")
            }
            fn visit_seq<S: SeqAccess<'de>>(
                self,
                mut seq: S,
            ) -> std::result::Result<Self::Value, S::Error> {
                let mut values = Vec::new();
                while let Some(value) = seq.next_element()? {
                    if values.len() == N {
                        return Err(de::Error::custom("LIMIT"));
                    }
                    values.push(value);
                }
                Ok(Bounded(values))
            }
        }
        d.deserialize_seq(Items::<T, N>(std::marker::PhantomData))
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    wire_version: u32,
    captured_json: String,
    object_paths: Bounded<Bounded<PathPart, 16>, 512>,
    value_paths: Bounded<Bounded<PathPart, 16>, 512>,
}
fn inspect(input: &str) -> std::result::Result<String, &'static str> {
    if input.len() > WIRE_BYTES {
        return Err("CANNOT_FIT");
    }
    let r: Request = serde_json::from_str(input).map_err(|_| "INVALID_REQUEST")?;
    if r.wire_version != 1 {
        return Err("INCOMPATIBLE_WIRE");
    }
    let objects: Vec<_> = r.object_paths.0.into_iter().map(|p| p.0).collect();
    let paths: Vec<_> = r.value_paths.0.into_iter().map(|p| p.0).collect();
    let values = inspect_json(&r.captured_json, &objects, &paths).map_err(|e| e.code())?;
    let reply = serde_json::to_string(
        &serde_json::json!({"wireVersion":1,"status":"ok","values":values.values}),
    )
    .map_err(|_| "NATIVE_FAILURE")?;
    if reply.len() > WIRE_BYTES {
        return Err("CANNOT_FIT");
    }
    Ok(reply)
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct PrepareSource {
    source_id: String,
    captured_json: String,
    object_paths: Bounded<Bounded<PathPart, 16>, 512>,
    value_paths: Bounded<Bounded<PathPart, 16>, 512>,
    excluded_paths: Bounded<Bounded<PathPart, 16>, 512>,
}
impl PrepareSource {
    pub(crate) fn into_core(self) -> SourceFields {
        SourceFields {
            source_id: self.source_id,
            captured_json: self.captured_json,
            object_paths: self.object_paths.0.into_iter().map(|p| p.0).collect(),
            value_paths: self.value_paths.0.into_iter().map(|p| p.0).collect(),
            excluded_paths: self.excluded_paths.0.into_iter().map(|p| p.0).collect(),
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct PrepareRequest {
    wire_version: u32,
    sources: Bounded<PrepareSource, 16>,
    max_output_bytes: usize,
}
fn prepare(input: &str) -> std::result::Result<String, &'static str> {
    if input.len() > WIRE_BYTES {
        return Err("CANNOT_FIT");
    }
    let r: PrepareRequest = serde_json::from_str(input).map_err(|_| "INVALID_REQUEST")?;
    if r.wire_version != 1 {
        return Err("INCOMPATIBLE_WIRE");
    }
    let sources: Vec<_> = r
        .sources
        .0
        .into_iter()
        .map(PrepareSource::into_core)
        .collect();
    let result = prepare_source_fields(&sources, r.max_output_bytes).map_err(|e| e.code())?;
    let reply = serde_json::to_string(&serde_json::json!({"wireVersion":1,"status":"ok","body":result.body,"bodyBytes":result.body_bytes,"excluded":result.excluded})).map_err(|_| "NATIVE_FAILURE")?;
    if reply.len() > WIRE_BYTES {
        return Err("CANNOT_FIT");
    }
    Ok(reply)
}
#[derive(Clone, Copy)]
enum Kind {
    Inspect,
    Prepare,
    Stage,
    MemoryView,
    HistoricalFragment,
}
pub struct JsonTask {
    input: String,
    kind: Kind,
}
impl Task for JsonTask {
    type Output = String;
    type JsValue = String;
    fn compute(&mut self) -> Result<String> {
        let result = std::panic::catch_unwind(|| match self.kind {
            Kind::Inspect => inspect(&self.input),
            Kind::Prepare => prepare(&self.input),
            Kind::Stage => crate::stage_candidate::prepare(&self.input),
            Kind::MemoryView => crate::memory_view::prepare(&self.input),
            Kind::HistoricalFragment => crate::historical_fragment_wire::execute(&self.input),
        })
        .unwrap_or(Err("NATIVE_FAILURE"));
        Ok(result.unwrap_or_else(|code| {
            format!("{{\"wireVersion\":1,\"status\":\"error\",\"code\":\"{code}\"}}")
        }))
    }
    fn resolve(&mut self, _env: Env, output: String) -> Result<String> {
        Ok(output)
    }
}
#[napi(js_name = "inspectJson")]
pub fn inspect_json_wire(request_json: JsUnknown) -> Result<AsyncTask<JsonTask>> {
    task(request_json, Kind::Inspect)
}
#[napi(js_name = "prepareSourceFields")]
pub fn prepare_source_fields_wire(request_json: JsUnknown) -> Result<AsyncTask<JsonTask>> {
    task(request_json, Kind::Prepare)
}
#[napi(js_name = "prepareStageCandidate")]
pub fn prepare_stage_candidate_wire(request_json: JsUnknown) -> Result<AsyncTask<JsonTask>> {
    task(request_json, Kind::Stage)
}
#[napi(js_name = "prepareMemoryView")]
pub fn prepare_memory_view_wire(request_json: JsUnknown) -> Result<AsyncTask<JsonTask>> {
    task(request_json, Kind::MemoryView)
}
#[napi(js_name = "historicalFragmentCommand")]
pub fn historical_fragment_command(request_json: JsUnknown) -> Result<AsyncTask<JsonTask>> {
    task(request_json, Kind::HistoricalFragment)
}
fn task(request_json: JsUnknown, kind: Kind) -> Result<AsyncTask<JsonTask>> {
    let limit = match kind {
        Kind::Stage => om_core::stage_candidate::MAX_WIRE_BYTES,
        Kind::MemoryView => crate::memory_view::WIRE_BYTES,
        Kind::HistoricalFragment => crate::historical_fragment_wire::REQUEST_BYTES,
        _ => WIRE_BYTES,
    };
    let input = bounded_input(request_json, limit)?;
    Ok(AsyncTask::new(JsonTask { input, kind }))
}
pub(crate) fn bounded_input(request_json: JsUnknown, limit: usize) -> Result<String> {
    if request_json
        .get_type()
        .map_err(|_| fixed("NATIVE_FAILURE"))?
        != ValueType::String
    {
        return Err(fixed("INVALID_REQUEST"));
    }
    // SAFETY: checked exact string type, without coercion.
    let value: JsString = unsafe { request_json.cast() };
    if value.utf16_len().map_err(|_| fixed("NATIVE_FAILURE"))? > limit
        || value.utf8_len().map_err(|_| fixed("NATIVE_FAILURE"))? > limit
    {
        return Err(fixed("CANNOT_FIT"));
    }
    let input = value
        .into_utf16()
        .map_err(|_| fixed("NATIVE_FAILURE"))?
        .as_str()
        .map_err(|_| fixed("INVALID_REQUEST"))?;
    if input.len() > limit {
        return Err(fixed("CANNOT_FIT"));
    }
    Ok(input)
}
