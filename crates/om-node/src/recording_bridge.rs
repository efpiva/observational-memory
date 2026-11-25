//! Invocation-local ownership. No registry, replay, worker queue or host cancellation.
use crate::recording_wire as wire;
use napi::{
    bindgen_prelude::AsyncTask, Env, Error, JsObject, JsString, JsUnknown, Result, Status, Task,
    ValueType,
};
use napi_derive::napi;
use om_core::recording::{TerminalStatus, MAX_ENCODED_BYTES};
use wire::OwnedRecorder;

fn fixed(code: &'static str) -> Error {
    Error::new(Status::GenericFailure, code)
}
fn input(value: JsUnknown) -> Result<String> {
    if value.get_type().map_err(|_| fixed("NATIVE_FAILURE"))? != ValueType::String {
        return Err(fixed("INVALID_REQUEST"));
    }
    // SAFETY: exact string type checked, without coercion or caller callbacks.
    let value: JsString = unsafe { value.cast() };
    if value.utf16_len().map_err(|_| fixed("NATIVE_FAILURE"))? > MAX_ENCODED_BYTES
        || value.utf8_len().map_err(|_| fixed("NATIVE_FAILURE"))? > MAX_ENCODED_BYTES
    {
        return Err(fixed("TOO_LARGE"));
    }
    let result = value
        .into_utf16()
        .map_err(|_| fixed("NATIVE_FAILURE"))?
        .as_str()
        .map_err(|_| fixed("INVALID_REQUEST"))?;
    if result.len() > MAX_ENCODED_BYTES {
        return Err(fixed("TOO_LARGE"));
    }
    Ok(result)
}
/// Non-default-constructible napi class. Each holder owns its value until transfer.
#[napi]
pub struct NativeRecorder {
    recorder: Option<OwnedRecorder>,
}
#[napi]
impl NativeRecorder {
    /// Drops only locally retained state, never state already moved into a task.
    #[napi]
    pub fn abandon(&mut self) {
        self.recorder.take();
    }
    #[napi]
    pub fn preflight(&mut self, value: JsUnknown) -> Result<AsyncTask<RecorderTask>> {
        // Transport refusal is read-only. Check consumption before input validation.
        if self.recorder.is_none() {
            return Err(fixed("CLOSED"));
        }
        let input = match input(value) {
            Ok(input) => input,
            Err(error) => {
                if error.reason == "NATIVE_FAILURE" {
                    self.recorder.take();
                }
                return Err(error);
            }
        };
        Ok(AsyncTask::new(RecorderTask {
            recorder: self.recorder.take(),
            input,
            operation: Operation::Preflight,
        }))
    }
    #[napi]
    pub fn submit(&mut self, value: JsUnknown) -> Result<AsyncTask<RecorderTask>> {
        // Taking before conversion discards old proposals on early transport failure.
        let recorder = self.recorder.take().ok_or_else(|| fixed("CLOSED"))?;
        let input = input(value)?;
        Ok(AsyncTask::new(RecorderTask {
            recorder: Some(recorder),
            input,
            operation: Operation::Submit,
        }))
    }
    #[napi]
    pub fn register_full_reads(&mut self, value: JsUnknown) -> Result<AsyncTask<RecorderTask>> {
        let recorder = self.recorder.take().ok_or_else(|| fixed("CLOSED"))?;
        let input = if matches!(&recorder, OwnedRecorder::OwnerMaintenance(_)) {
            crate::source_json::bounded_input(value, crate::installed_maintenance_wire::INPUT_BYTES)
                .map_err(|e| {
                    if e.reason == "CANNOT_FIT" {
                        fixed("TOO_LARGE")
                    } else {
                        e
                    }
                })?
        } else {
            input(value)?
        };
        Ok(AsyncTask::new(RecorderTask {
            recorder: Some(recorder),
            input,
            operation: Operation::RegisterFullReads,
        }))
    }
    #[napi]
    pub fn finish(&mut self, value: JsUnknown) -> Result<AsyncTask<RecorderTask>> {
        let recorder = self.recorder.take().ok_or_else(|| fixed("CLOSED"))?;
        let terminal = wire::terminal(&input(value)?).map_err(fixed)?;
        Ok(AsyncTask::new(RecorderTask {
            recorder: Some(recorder),
            input: String::new(),
            operation: Operation::Finish(terminal),
        }))
    }
}
enum Operation {
    RegisterFullReads,
    Preflight,
    Submit,
    Finish(TerminalStatus),
}
pub struct RecorderTask {
    recorder: Option<OwnedRecorder>,
    input: String,
    operation: Operation,
}
pub struct Continuation {
    reply: String,
    recorder: Option<OwnedRecorder>,
}
impl Task for RecorderTask {
    type Output = Continuation;
    type JsValue = JsObject;
    fn compute(&mut self) -> Result<Continuation> {
        let mut recorder = self
            .recorder
            .take()
            .ok_or_else(|| fixed("NATIVE_FAILURE"))?;
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match self.operation {
            Operation::RegisterFullReads => {
                let reply = match &mut recorder {
                    OwnedRecorder::Maintenance(r) => {
                        crate::maintenance_recording_wire::register(r, &self.input)
                            .map_err(fixed)?
                    }
                    OwnedRecorder::OwnerMaintenance(r) => {
                        crate::installed_maintenance_wire::register(r, &self.input)
                            .map_err(fixed)?
                    }
                    OwnedRecorder::Extraction(_) | OwnedRecorder::OwnerReflector(_) => {
                        return Err(fixed("INVALID_REQUEST"))
                    }
                };
                Ok(Continuation {
                    reply,
                    recorder: Some(recorder),
                })
            }
            Operation::Preflight => Ok(Continuation {
                reply: wire::preflight(&recorder, &self.input),
                recorder: Some(recorder),
            }),
            Operation::Submit => Ok(Continuation {
                reply: wire::submit(&mut recorder, &self.input),
                recorder: Some(recorder),
            }),
            Operation::Finish(terminal) => Ok(Continuation {
                reply: wire::finish(recorder, terminal)
                    .unwrap_or_else(|code| wire::error(code, None)),
                recorder: None,
            }),
        }))
        .map_err(|_| fixed("NATIVE_FAILURE"))?
    }
    fn resolve(&mut self, env: Env, output: Continuation) -> Result<JsObject> {
        // Only wrapping and bounded transport conversion run on the JS thread.
        let mut envelope = env.create_object().map_err(|_| fixed("NATIVE_FAILURE"))?;
        envelope
            .set_named_property("reply", output.reply)
            .map_err(|_| fixed("NATIVE_FAILURE"))?;
        match output.recorder {
            Some(recorder) => {
                let holder = NativeRecorder {
                    recorder: Some(recorder),
                }
                .into_instance(env)
                .map_err(|_| fixed("NATIVE_FAILURE"))?;
                envelope
                    .set_named_property("recorder", holder.as_object(env))
                    .map_err(|_| fixed("NATIVE_FAILURE"))?;
            }
            None => envelope
                .set_named_property("recorder", env.get_null()?)
                .map_err(|_| fixed("NATIVE_FAILURE"))?,
        }
        Ok(envelope)
    }
    fn reject(&mut self, _env: Env, error: Error) -> Result<JsObject> {
        Err(fixed(match error.reason.as_str() {
            "INVALID_REQUEST" => "INVALID_REQUEST",
            "INCOMPATIBLE_WIRE" => "INCOMPATIBLE_WIRE",
            "TOO_LARGE" => "TOO_LARGE",
            _ => "NATIVE_FAILURE",
        }))
    }
}
pub struct InstalledReflectorTask {
    input: String,
}
impl Task for InstalledReflectorTask {
    type Output = (
        String,
        om_core::recording::owner_reflector::OwnerReflectorRecorder,
    );
    type JsValue = JsObject;
    fn compute(&mut self) -> Result<Self::Output> {
        std::panic::catch_unwind(|| crate::stage_candidate::prepare_owner(&self.input))
            .unwrap_or(Err("NATIVE_FAILURE"))
            .map_err(fixed)
    }
    fn resolve(&mut self, env: Env, (reply, recorder): Self::Output) -> Result<JsObject> {
        let mut envelope = env.create_object().map_err(|_| fixed("NATIVE_FAILURE"))?;
        envelope
            .set_named_property("reply", reply)
            .map_err(|_| fixed("NATIVE_FAILURE"))?;
        // Move the exact constructor-owned recorder. Never reconstruct it from JSON.
        let holder = NativeRecorder {
            recorder: Some(OwnedRecorder::OwnerReflector(recorder)),
        }
        .into_instance(env)
        .map_err(|_| fixed("NATIVE_FAILURE"))?;
        envelope
            .set_named_property("recorder", holder.as_object(env))
            .map_err(|_| fixed("NATIVE_FAILURE"))?;
        Ok(envelope)
    }
    fn reject(&mut self, _env: Env, error: Error) -> Result<JsObject> {
        Err(error)
    }
}
#[napi(js_name = "prepareInstalledReflectorCandidate")]
pub fn prepare_installed_reflector(value: JsUnknown) -> Result<AsyncTask<InstalledReflectorTask>> {
    Ok(AsyncTask::new(InstalledReflectorTask {
        input: crate::source_json::bounded_input(value, om_core::stage_candidate::MAX_WIRE_BYTES)?,
    }))
}
pub struct CreateRecorderTask {
    input: String,
}
impl Task for CreateRecorderTask {
    type Output = OwnedRecorder;
    type JsValue = JsObject;
    fn compute(&mut self) -> Result<OwnedRecorder> {
        std::panic::catch_unwind(|| wire::create(&self.input))
            .unwrap_or(Err("NATIVE_FAILURE"))
            .map_err(fixed)
    }
    fn resolve(&mut self, env: Env, recorder: OwnedRecorder) -> Result<JsObject> {
        NativeRecorder {
            recorder: Some(recorder),
        }
        .into_instance(env)
        .map(|instance| instance.as_object(env))
        .map_err(|_| fixed("NATIVE_FAILURE"))
    }
    fn reject(&mut self, _env: Env, error: Error) -> Result<JsObject> {
        // compute emits fixed errors only. No raw parser/native text is forwarded.
        Err(error)
    }
}
#[napi]
pub fn create_recorder(value: JsUnknown) -> Result<AsyncTask<CreateRecorderTask>> {
    Ok(AsyncTask::new(CreateRecorderTask {
        input: input(value)?,
    }))
}

pub struct InstalledMaintenanceTask {
    input: String,
}
impl Task for InstalledMaintenanceTask {
    type Output = (
        String,
        om_core::recording::owner_maintenance::OwnerMaintenanceRecorder,
    );
    type JsValue = JsObject;
    fn compute(&mut self) -> Result<Self::Output> {
        std::panic::catch_unwind(|| crate::installed_maintenance_wire::prepare(&self.input))
            .unwrap_or(Err("NATIVE_FAILURE"))
            .map_err(fixed)
    }
    fn resolve(&mut self, env: Env, (reply, recorder): Self::Output) -> Result<JsObject> {
        let mut envelope = env.create_object().map_err(|_| fixed("NATIVE_FAILURE"))?;
        envelope
            .set_named_property("reply", reply)
            .map_err(|_| fixed("NATIVE_FAILURE"))?;
        let holder = NativeRecorder {
            recorder: Some(OwnedRecorder::OwnerMaintenance(recorder)),
        }
        .into_instance(env)
        .map_err(|_| fixed("NATIVE_FAILURE"))?;
        envelope
            .set_named_property("recorder", holder.as_object(env))
            .map_err(|_| fixed("NATIVE_FAILURE"))?;
        Ok(envelope)
    }
    fn reject(&mut self, _env: Env, error: Error) -> Result<JsObject> {
        Err(error)
    }
}
#[napi(js_name = "prepareInstalledMaintenanceCandidate")]
pub fn prepare_installed_maintenance(
    value: JsUnknown,
) -> Result<AsyncTask<InstalledMaintenanceTask>> {
    Ok(AsyncTask::new(InstalledMaintenanceTask {
        input: crate::source_json::bounded_input(
            value,
            crate::installed_maintenance_wire::INPUT_BYTES,
        )?,
    }))
}
