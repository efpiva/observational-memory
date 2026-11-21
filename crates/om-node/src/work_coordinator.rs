//! Synchronous event-loop-owned metadata only. No asynchronous/shared state.
use crate::{admission_read::ScopeWire, runtime_store::scope_value};
use napi::{Error, JsString, JsUnknown, Result, Status, ValueType};
use napi_derive::napi;
use om_core::coordinator::{Coordinator, CoordinatorError, Dispatch, TaskExit};
use serde::Deserialize;
use serde_json::{json, Value};

const MAX_REQUEST: usize = 32 * 1024;
const MAX_REPLY: usize = 12 * 1024 * 1024;
const MAX_SAFE: u64 = 9_007_199_254_740_991;
fn fixed(code: &'static str) -> Error {
    Error::new(Status::GenericFailure, code)
}
fn input(value: JsUnknown) -> Result<String> {
    if value.get_type().map_err(|_| fixed("NATIVE_FAILURE"))? != ValueType::String {
        return Err(fixed("INVALID_REQUEST"));
    }
    // SAFETY: checked exact string type, without coercion or caller callbacks.
    let value: JsString = unsafe { value.cast() };
    if value.utf16_len().map_err(|_| fixed("NATIVE_FAILURE"))? > MAX_REQUEST
        || value.utf8_len().map_err(|_| fixed("NATIVE_FAILURE"))? > MAX_REQUEST
    {
        return Err(fixed("INVALID_REQUEST"));
    }
    let text = value
        .into_utf16()
        .map_err(|_| fixed("NATIVE_FAILURE"))?
        .as_str()
        .map_err(|_| fixed("INVALID_REQUEST"))?;
    if text.len() > MAX_REQUEST {
        return Err(fixed("INVALID_REQUEST"));
    }
    Ok(text)
}
fn decimal(value: &str) -> std::result::Result<u64, &'static str> {
    let n: u64 = value.parse().map_err(|_| "INVALID_REQUEST")?;
    if n == 0 || n.to_string() != value {
        return Err("INVALID_REQUEST");
    }
    Ok(n)
}
fn code(error: CoordinatorError) -> &'static str {
    match error {
        CoordinatorError::InvalidLimit => "INVALID_LIMIT",
        CoordinatorError::InvalidScope => "INVALID_SCOPE",
        CoordinatorError::Closed => "CLOSED",
        CoordinatorError::UnknownAttempt => "UNKNOWN_ATTEMPT",
        CoordinatorError::CounterExhausted => "COUNTER_EXHAUSTED",
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Create {
    wire_version: u32,
    max_workers: String,
}
#[derive(Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    Wake {
        #[serde(rename = "wireVersion")]
        wire_version: u32,
        scope: ScopeWire,
    },
    Refresh {
        #[serde(rename = "wireVersion")]
        wire_version: u32,
        attempt: String,
    },
    Finish {
        #[serde(rename = "wireVersion")]
        wire_version: u32,
        attempt: String,
        outcome: Outcome,
    },
    Revoke {
        #[serde(rename = "wireVersion")]
        wire_version: u32,
        scope: ScopeWire,
    },
    Close {
        #[serde(rename = "wireVersion")]
        wire_version: u32,
    },
}
#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum Outcome {
    CaughtUp,
    Yield,
    Failed,
}
impl Command {
    fn identity(&self) -> (u32, &'static str) {
        match self {
            Self::Wake { wire_version, .. } => (*wire_version, "wake"),
            Self::Refresh { wire_version, .. } => (*wire_version, "refresh"),
            Self::Finish { wire_version, .. } => (*wire_version, "finish"),
            Self::Revoke { wire_version, .. } => (*wire_version, "revoke"),
            Self::Close { wire_version } => (*wire_version, "close"),
        }
    }
}
fn dispatch(d: Dispatch) -> Value {
    json!({"attempt":d.attempt.to_string(),"wake":d.wake.to_string(),"scope":scope_value(&d.scope)})
}
/// A plain value owned by the Node event loop. Never transferred into a task.
#[napi]
pub struct NativeWorkCoordinator {
    coordinator: Coordinator,
}
impl NativeWorkCoordinator {
    fn execute(&mut self, text: &str) -> std::result::Result<String, &'static str> {
        let command: Command = serde_json::from_str(text).map_err(|_| "INVALID_REQUEST")?;
        let (version, operation) = command.identity();
        if version != 1 {
            return Err("INCOMPATIBLE_WIRE");
        }
        let (field, result) = match command {
            Command::Wake { scope, .. } => (
                "dispatches",
                Value::Array(
                    self.coordinator
                        .wake(scope.into())
                        .map_err(code)?
                        .into_iter()
                        .map(dispatch)
                        .collect(),
                ),
            ),
            Command::Refresh { attempt, .. } => (
                "dispatch",
                dispatch(self.coordinator.refresh(decimal(&attempt)?).map_err(code)?),
            ),
            Command::Finish {
                attempt, outcome, ..
            } => {
                let exit = match outcome {
                    Outcome::CaughtUp => TaskExit::CaughtUp,
                    Outcome::Yield => TaskExit::Yield,
                    Outcome::Failed => TaskExit::Failed,
                };
                (
                    "dispatches",
                    Value::Array(
                        self.coordinator
                            .finish(decimal(&attempt)?, exit)
                            .map_err(code)?
                            .into_iter()
                            .map(dispatch)
                            .collect(),
                    ),
                )
            }
            Command::Revoke { scope, .. } => (
                "attempts",
                json!(self
                    .coordinator
                    .revoke(&scope.into())
                    .map_err(code)?
                    .into_iter()
                    .map(|n| n.to_string())
                    .collect::<Vec<_>>()),
            ),
            Command::Close { .. } => (
                "attempts",
                json!(self
                    .coordinator
                    .close()
                    .into_iter()
                    .map(|n| n.to_string())
                    .collect::<Vec<_>>()),
            ),
        };
        let live = u64::try_from(self.coordinator.live_count()).map_err(|_| "NATIVE_FAILURE")?;
        let pending =
            u64::try_from(self.coordinator.pending_count()).map_err(|_| "NATIVE_FAILURE")?;
        if live > MAX_SAFE || pending > MAX_SAFE {
            return Err("NATIVE_FAILURE");
        }
        let mut reply = json!({"wireVersion":1,"status":"ok","operation":operation,"liveCount":live,"pendingCount":pending});
        reply[field] = result;
        let reply = serde_json::to_string(&reply).map_err(|_| "NATIVE_FAILURE")?;
        // A transport failure does not roll back a transition or discard pending evidence.
        if reply.len() > MAX_REPLY {
            return Err("TOO_LARGE");
        }
        Ok(reply)
    }
}
#[napi]
impl NativeWorkCoordinator {
    #[napi]
    pub fn command(&mut self, value: JsUnknown) -> Result<String> {
        let text = input(value)?;
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.execute(&text)))
            .unwrap_or(Err("NATIVE_FAILURE"))
            .map_err(fixed)
    }
}
#[napi]
pub fn create_work_coordinator(value: JsUnknown) -> Result<NativeWorkCoordinator> {
    let text = input(value)?;
    let request: Create = serde_json::from_str(&text).map_err(|_| fixed("INVALID_REQUEST"))?;
    if request.wire_version != 1 {
        return Err(fixed("INCOMPATIBLE_WIRE"));
    }
    let max = decimal(&request.max_workers).map_err(|_| fixed("INVALID_LIMIT"))?;
    if max > MAX_SAFE {
        return Err(fixed("INVALID_LIMIT"));
    }
    let max = usize::try_from(max).map_err(|_| fixed("INVALID_LIMIT"))?;
    Ok(NativeWorkCoordinator {
        coordinator: Coordinator::new(max).map_err(|e| fixed(code(e)))?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn strict_commands_and_stale_finish() {
        let mut owner = NativeWorkCoordinator {
            coordinator: Coordinator::default(),
        };
        for request in [
            r#"{"wireVersion":1,"operation":"close","extra":0}"#,
            r#"{"wireVersion":1,"operation":"refresh","attempt":"01"}"#,
            r#"{"wireVersion":1,"operation":"finish","attempt":"1","outcome":null}"#,
        ] {
            assert_eq!(owner.execute(request), Err("INVALID_REQUEST"));
        }
        assert_eq!(
            owner.execute(r#"{"wireVersion":2,"operation":"close"}"#),
            Err("INCOMPATIBLE_WIRE")
        );
        assert_eq!(
            owner.execute(
                r#"{"wireVersion":1,"operation":"finish","attempt":"1","outcome":"caught_up"}"#
            ),
            Err("UNKNOWN_ATTEMPT")
        );
        let reply: Value = serde_json::from_str(
            &owner
                .execute(r#"{"wireVersion":1,"operation":"close"}"#)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            reply,
            json!({"wireVersion":1,"status":"ok","operation":"close","liveCount":0,"pendingCount":0,"attempts":[]})
        );
    }
}
