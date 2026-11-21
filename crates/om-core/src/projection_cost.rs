//! Pure prospective pressure comparison, not source, policy or publication authority.
//!
//! The versioned JSONL representation has no preamble: one compact JSON message
//! followed by one LF, in supplied source order. Both originals and the complete
//! carrier use the same role/block serializer. The carrier is represented as one
//! user text message, not constructed as an actual native AgentMessage.
//! UTF8 byte totals are rounded up /4 once per side, not per message or block.
//! This is neither a tokenizer nor a whole-context/provider-fit proof and must
//! not be reported as native CompactResult.tokensAfter.
use crate::{
    memory_render::MEMORY_ESTIMATOR_VERSION,
    projection::*,
    records::ScopeIdentity,
    store::{encoded_size, scope_key, source_shape, valid_id},
};
use serde::{Deserialize, Serialize};
use std::fmt;

pub const PROJECTION_COST_FORMAT_VERSION: &str = "om-projection-cost-jsonl-v1";
pub const MAX_PROJECTION_COST_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_PROJECTION_COST_BLOCKS: usize = 128;

// Use serde's closed remote derive without echoing protected unknown field names,
// variant values or malformed content in public decoding errors. Define each
// shape once, including fixed field order. Decoding is not bound validation;
// callers must still compare the borrowed owned input before using any costs.
macro_rules! protected_input {
    ($remote:literal, $(#[$attr:meta])* $kind:ident $name:ident { $($body:tt)* }) => {
        #[derive(Clone, PartialEq, Eq, Serialize)]
        $(#[$attr])*
        pub $kind $name { $($body)* }
        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
                #[derive(Clone, Deserialize)]
                #[serde(remote = $remote)]
                $(#[$attr])*
                $kind Wire { $($body)* }
                Wire::deserialize(deserializer)
                    .map_err(|_| serde::de::Error::custom("InvalidInput"))
            }
        }
    };
}
protected_input!(
    "TextBlock",
    #[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
    enum TextBlock {
        Text { text: String },
    }
);
protected_input!(
    "AssistantBlock",
    #[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
    enum AssistantBlock {
        Text {
            text: String,
        },
        /// Already serialized opaque argument text; native correspondence is external.
        ToolCall {
            name: String,
            arguments_json: String,
        },
    }
);
protected_input!(
    "PromptContentMessage",
    #[serde(tag = "role", rename_all = "snake_case", deny_unknown_fields)]
    enum PromptContentMessage {
        User {
            content: Vec<TextBlock>,
        },
        Assistant {
            content: Vec<AssistantBlock>,
        },
        ToolResult {
            name: String,
            content: Vec<TextBlock>,
        },
    }
);
protected_input!(
    "ProjectionCostSelection",
    #[serde(deny_unknown_fields)]
    struct ProjectionCostSelection {
        pub source: ProjectionSourceBinding,
        /// Complete framing and plugin guidance, not just memory note bodies.
        pub carrier_text: String,
    }
);
protected_input!(
    "RawBaselineReason",
    #[derive(Copy, Debug)]
    #[serde(rename_all = "snake_case")]
    enum RawBaselineReason {
        Absent,
        KnownUnusable,
    }
);
protected_input!(
    "ProjectionCostBaseline",
    #[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
    enum ProjectionCostBaseline {
        /// An external authority/currentness assertion, not proved by comparison.
        Raw { reason: RawBaselineReason },
        Reusable {
            scope: ScopeIdentity,
            selection: ProjectionCostSelection,
        },
    }
);
protected_input!(
    "ProjectionCostInput",
    #[serde(deny_unknown_fields)]
    struct ProjectionCostInput {
        pub scope: ScopeIdentity,
        pub next: ProjectionCostSelection,
        pub baseline: ProjectionCostBaseline,
        /// Exactly one typed message per NEXT selected native entry, in source order.
        /// Content-to-native correspondence is the version-pinned adapter's obligation.
        pub originals: Vec<PromptContentMessage>,
    }
);
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectionCostBaselineKind {
    RawAbsent,
    RawKnownUnusable,
    Reusable,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectionCostDecision {
    Reduced,
    NoProgress,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct ProjectionCostSide {
    pub encoded_bytes: usize,
    pub estimated_tokens: usize,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct ProjectionCostComparison {
    pub format_version: &'static str,
    pub estimator_version: &'static str,
    pub baseline_kind: ProjectionCostBaselineKind,
    pub previous_selected_turn_count: usize,
    pub previous_selected_message_count: usize,
    pub next_selected_turn_count: usize,
    pub next_selected_message_count: usize,
    pub newly_covered_message_count: usize,
    /// Reusable only: exact selected descriptors or complete carrier changed.
    /// Cursor strings and unselected tail descriptors cannot make this true.
    pub changed_identity: Option<bool>,
    pub before: ProjectionCostSide,
    pub after: ProjectionCostSide,
    pub decision: ProjectionCostDecision,
}
macro_rules! protected_debug { ($($t:ty),+) => { $(impl fmt::Debug for $t {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(concat!(stringify!($t), "(<protected>)"))
    }
})+ }; }
protected_debug!(
    TextBlock,
    AssistantBlock,
    PromptContentMessage,
    ProjectionCostSelection,
    ProjectionCostBaseline,
    ProjectionCostInput
);

/// Fixed content-free refusals, never partial costs or a raw-baseline fallback.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProjectionCostError {
    InvalidInput,
    LimitExceeded,
    IncompatibleBaseline,
}
impl fmt::Display for ProjectionCostError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for ProjectionCostError {}
type Result<T> = std::result::Result<T, ProjectionCostError>;

fn charge(total: &mut usize, bytes: usize) -> Result<()> {
    *total = total
        .checked_add(bytes)
        .filter(|n| *n <= MAX_PROJECTION_COST_BYTES)
        .ok_or(ProjectionCostError::LimitExceeded)?;
    Ok(())
}
fn tool_name(name: &str) -> Result<()> {
    if !valid_id(name) {
        return Err(ProjectionCostError::InvalidInput);
    }
    Ok(())
}
fn text_blocks(blocks: &[TextBlock], total: &mut usize) -> Result<()> {
    if blocks.len() > MAX_PROJECTION_COST_BLOCKS {
        return Err(ProjectionCostError::LimitExceeded);
    }
    for TextBlock::Text { text } in blocks {
        charge(total, text.len())?;
    }
    Ok(())
}
fn preflight(input: &ProjectionCostInput) -> Result<()> {
    if input.originals.len() > MAX_PROJECTION_ENTRIES {
        return Err(ProjectionCostError::LimitExceeded);
    }
    let mut total = 0;
    let mut carrier = |s: &ProjectionCostSelection| {
        if s.carrier_text.is_empty() {
            return Err(ProjectionCostError::InvalidInput);
        }
        charge(&mut total, s.carrier_text.len())
    };
    carrier(&input.next)?;
    if let ProjectionCostBaseline::Reusable { selection, .. } = &input.baseline {
        carrier(selection)?;
    }
    for message in &input.originals {
        match message {
            PromptContentMessage::User { content } => text_blocks(content, &mut total)?,
            PromptContentMessage::ToolResult { name, content } => {
                tool_name(name)?;
                charge(&mut total, name.len())?;
                text_blocks(content, &mut total)?;
            }
            PromptContentMessage::Assistant { content } => {
                if content.len() > MAX_PROJECTION_COST_BLOCKS {
                    return Err(ProjectionCostError::LimitExceeded);
                }
                for block in content {
                    match block {
                        AssistantBlock::Text { text } => charge(&mut total, text.len())?,
                        AssistantBlock::ToolCall {
                            name,
                            arguments_json,
                        } => {
                            tool_name(name)?;
                            charge(&mut total, name.len())?;
                            charge(&mut total, arguments_json.len())?;
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

// One borrowed canonical serializer for originals AND carriers. Only bounded
// block references are allocated; no rendered strings or protected text copies.
#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum Block<'a> {
    Text {
        text: &'a str,
    },
    ToolCall {
        name: &'a str,
        arguments_json: &'a str,
    },
}
#[derive(Serialize)]
#[serde(tag = "role", rename_all = "snake_case")]
enum Message<'a> {
    User {
        content: Vec<Block<'a>>,
    },
    Assistant {
        content: Vec<Block<'a>>,
    },
    ToolResult {
        name: &'a str,
        content: Vec<Block<'a>>,
    },
}
fn blocks(content: &[TextBlock]) -> Vec<Block<'_>> {
    content
        .iter()
        .map(|TextBlock::Text { text }| Block::Text { text })
        .collect()
}
impl<'a> From<&'a PromptContentMessage> for Message<'a> {
    fn from(message: &'a PromptContentMessage) -> Self {
        match message {
            PromptContentMessage::User { content } => Self::User {
                content: blocks(content),
            },
            PromptContentMessage::ToolResult { name, content } => Self::ToolResult {
                name,
                content: blocks(content),
            },
            PromptContentMessage::Assistant { content } => Self::Assistant {
                content: content
                    .iter()
                    .map(|b| match b {
                        AssistantBlock::Text { text } => Block::Text { text },
                        AssistantBlock::ToolCall {
                            name,
                            arguments_json,
                        } => Block::ToolCall {
                            name,
                            arguments_json,
                        },
                    })
                    .collect(),
            },
        }
    }
}
fn carrier(text: &str) -> Message<'_> {
    Message::User {
        content: vec![Block::Text { text }],
    }
}
fn count_message(total: &mut usize, message: &Message<'_>) -> Result<()> {
    let bytes = encoded_size(message, MAX_PROJECTION_COST_BYTES - *total)
        .map_err(|_| ProjectionCostError::LimitExceeded)?;
    charge(total, bytes)?;
    charge(total, 1) // Include the JSONL line terminator even on the last message.
}
fn side(bytes: usize) -> ProjectionCostSide {
    ProjectionCostSide {
        encoded_bytes: bytes,
        estimated_tokens: bytes.div_ceil(4),
    }
}

/// Compare supplied costs only. Reusability, native correspondence, current
/// policy/window, complete guidance and actual later projection use are external
/// obligations. Unknown/failed baseline reads must never be represented as raw.
/// No store access, model calls, synchronization, retries or publication effects.
pub fn compare_projection_cost(input: &ProjectionCostInput) -> Result<ProjectionCostComparison> {
    preflight(input)?;
    scope_key(&input.scope).map_err(|_| ProjectionCostError::InvalidInput)?;
    source_shape(&input.next.source).map_err(|_| ProjectionCostError::InvalidInput)?;
    if let ProjectionCostBaseline::Reusable { scope, selection } = &input.baseline {
        scope_key(scope).map_err(|_| ProjectionCostError::InvalidInput)?;
        source_shape(&selection.source).map_err(|_| ProjectionCostError::InvalidInput)?;
    }
    // Bound the COMPLETE supplied envelope, including originals already covered
    // by S1 and all metadata, before canonical message conversion/serialization.
    encoded_size(input, MAX_PROJECTION_COST_BYTES)
        .map_err(|_| ProjectionCostError::LimitExceeded)?;
    let next = &input.next.source;
    if input.originals.len() != next.selected_prefix_message_count {
        return Err(ProjectionCostError::InvalidInput);
    }
    let (baseline_kind, previous_turns, previous_messages, changed_identity) = match &input.baseline
    {
        ProjectionCostBaseline::Raw { reason } => (
            match reason {
                RawBaselineReason::Absent => ProjectionCostBaselineKind::RawAbsent,
                RawBaselineReason::KnownUnusable => ProjectionCostBaselineKind::RawKnownUnusable,
            },
            0,
            0,
            None,
        ),
        ProjectionCostBaseline::Reusable { scope, selection } => {
            let previous = &selection.source;
            if scope != &input.scope
                || previous.reader_profile != next.reader_profile
                || previous.reader_start != next.reader_start
                || previous.expected_owner != next.expected_owner
                || previous.selected_turn_count > next.selected_turn_count
                || previous.turns[..previous.selected_turn_count]
                    != next.turns[..previous.selected_turn_count]
            {
                return Err(ProjectionCostError::IncompatibleBaseline);
            }
            (
                ProjectionCostBaselineKind::Reusable,
                previous.selected_turn_count,
                previous.selected_prefix_message_count,
                Some(
                    previous.selected_turn_count != next.selected_turn_count
                        || selection.carrier_text != input.next.carrier_text,
                ),
            )
        }
    };
    let mut before = 0;
    if let ProjectionCostBaseline::Reusable { selection, .. } = &input.baseline {
        count_message(&mut before, &carrier(&selection.carrier_text))?;
    }
    for original in &input.originals[previous_messages..] {
        count_message(&mut before, &Message::from(original))?;
    }
    let mut after = 0;
    count_message(&mut after, &carrier(&input.next.carrier_text))?;
    let before = side(before);
    let after = side(after);
    Ok(ProjectionCostComparison {
        format_version: PROJECTION_COST_FORMAT_VERSION,
        estimator_version: MEMORY_ESTIMATOR_VERSION,
        baseline_kind,
        previous_selected_turn_count: previous_turns,
        previous_selected_message_count: previous_messages,
        next_selected_turn_count: next.selected_turn_count,
        next_selected_message_count: next.selected_prefix_message_count,
        newly_covered_message_count: next.selected_prefix_message_count - previous_messages,
        changed_identity,
        before,
        after,
        decision: if changed_identity != Some(false)
            && after.estimated_tokens < before.estimated_tokens
        {
            ProjectionCostDecision::Reduced
        } else {
            ProjectionCostDecision::NoProgress
        },
    })
}
