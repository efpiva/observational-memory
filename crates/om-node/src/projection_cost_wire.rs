//! Pure cost transport only, through the existing async memory-view task.
use crate::{admission_read::ScopeWire, projection_store_wire::SourceIn, source_json::Bounded};
use om_core::projection_cost::*;
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum TextIn {
    Text { text: String },
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum AssistantIn {
    Text {
        text: String,
    },
    ToolCall {
        name: String,
        #[serde(rename = "argumentsJson")]
        arguments_json: String,
    },
}
#[derive(Deserialize)]
#[serde(tag = "role", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum MessageIn {
    User {
        content: Bounded<TextIn, 128>,
    },
    Assistant {
        content: Bounded<AssistantIn, 128>,
    },
    ToolResult {
        name: String,
        content: Bounded<TextIn, 128>,
    },
}
fn texts(input: Bounded<TextIn, 128>) -> Vec<TextBlock> {
    input
        .0
        .into_iter()
        .map(|TextIn::Text { text }| TextBlock::Text { text })
        .collect()
}
impl From<MessageIn> for PromptContentMessage {
    fn from(m: MessageIn) -> Self {
        match m {
            MessageIn::User { content } => Self::User {
                content: texts(content),
            },
            MessageIn::ToolResult { name, content } => Self::ToolResult {
                name,
                content: texts(content),
            },
            MessageIn::Assistant { content } => Self::Assistant {
                content: content
                    .0
                    .into_iter()
                    .map(|b| match b {
                        AssistantIn::Text { text } => AssistantBlock::Text { text },
                        AssistantIn::ToolCall {
                            name,
                            arguments_json,
                        } => AssistantBlock::ToolCall {
                            name,
                            arguments_json,
                        },
                    })
                    .collect(),
            },
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SelectionIn {
    source: SourceIn,
    carrier_text: String,
}
impl From<SelectionIn> for ProjectionCostSelection {
    fn from(s: SelectionIn) -> Self {
        Self {
            source: s.source.into(),
            carrier_text: s.carrier_text,
        }
    }
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum BaselineIn {
    Raw {
        reason: RawBaselineReason,
    },
    Reusable {
        scope: ScopeWire,
        selection: SelectionIn,
    },
}
pub(crate) fn prepare(
    wire_version: u32,
    scope: ScopeWire,
    next: SelectionIn,
    baseline: BaselineIn,
    originals: Bounded<MessageIn, 128>,
    submitted: &str,
) -> Result<String, &'static str> {
    if wire_version != 1 {
        return Err("INCOMPATIBLE_WIRE");
    }
    let input = ProjectionCostInput {
        scope: scope.into(),
        next: next.into(),
        baseline: match baseline {
            BaselineIn::Raw { reason } => ProjectionCostBaseline::Raw { reason },
            BaselineIn::Reusable { scope, selection } => ProjectionCostBaseline::Reusable {
                scope: scope.into(),
                selection: selection.into(),
            },
        },
        originals: originals.0.into_iter().map(Into::into).collect(),
    };
    let r = compare_projection_cost(&input).map_err(|e| match e {
        ProjectionCostError::LimitExceeded => "CANNOT_FIT",
        ProjectionCostError::InvalidInput | ProjectionCostError::IncompatibleBaseline => {
            "INVALID_REQUEST"
        }
    })?;
    let mut hash = Sha256::new();
    hash.update(b"om-projection-cost-request-v1\0");
    hash.update(submitted.as_bytes());
    let reply = json!({"wireVersion":1,"status":"projection_compared","requestSha256":format!("{:x}", hash.finalize()),"result":{
        "formatVersion":r.format_version,"estimatorVersion":r.estimator_version,"baselineKind":r.baseline_kind,
        "previousSelectedTurnCount":r.previous_selected_turn_count,"previousSelectedMessageCount":r.previous_selected_message_count,
        "nextSelectedTurnCount":r.next_selected_turn_count,"nextSelectedMessageCount":r.next_selected_message_count,
        "newlyCoveredMessageCount":r.newly_covered_message_count,"changedIdentity":r.changed_identity,
        "before":{"encodedBytes":r.before.encoded_bytes,"estimatedTokens":r.before.estimated_tokens},
        "after":{"encodedBytes":r.after.encoded_bytes,"estimatedTokens":r.after.estimated_tokens},"decision":r.decision
    }});
    let reply = serde_json::to_string(&reply).map_err(|_| "NATIVE_FAILURE")?;
    if reply.len() > crate::memory_view::WIRE_BYTES {
        return Err("CANNOT_FIT");
    }
    Ok(reply)
}
