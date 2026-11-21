//! Protected committed-memory selection metadata. Adapter assertions are not
//! native coverage, cursor validity, current policy or exposure authority.
use crate::{admission::*, store::*};
use serde::{Deserialize, Serialize};
use std::fmt;

pub const MAX_PROJECTION_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_PROJECTION_SOURCE_BYTES: usize = 1024 * 1024;
pub const MAX_PROJECTION_TURNS: usize = 64;
pub const MAX_PROJECTION_ENTRIES: usize = 128;
pub const MAX_SELECTED_CURSOR_BYTES: usize = 16 * 1024;
pub const PROJECTION_ORDERING_VERSION: &str = "source-end-creation-v1";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReaderStartMode {
    Transcript,
    ResetWindow,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionSourceEntry {
    pub entry_id: String,
    pub effective_parent_id: Option<String>,
    /// Visible complete-message ordinal, not a native sequence or capture position.
    pub visible_ordinal: u64,
    pub complete_message_sha256: String,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionCapturedTurn {
    pub advancement_id: String,
    pub recorded_revision: u64,
    pub delivered_messages_digest: DeliveredMessageDigest,
    pub entries: Vec<ProjectionSourceEntry>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionSourceBinding {
    /// Adapter-defined versioned profile. The core cannot qualify its semantics.
    pub reader_profile: String,
    pub reader_start: ReaderStartMode,
    pub selected_terminal_cursor: String,
    pub selected_terminal_entry_id: String,
    pub selected_prefix_message_count: usize,
    pub expected_owner: AdmissionOwner,
    pub turns: Vec<ProjectionCapturedTurn>,
    pub selected_turn_count: usize,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionHead {
    pub selection_id: String,
    pub digest: String,
    pub revision: u64,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionRendering {
    pub selected_ids: Vec<String>,
    pub renderer_version: String,
    pub estimator_version: String,
    pub ordering_version: String,
    pub text_sha256: String,
    pub emitted_bytes: usize,
    pub estimated_tokens: usize,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SaveProjection {
    pub selection_id: String,
    pub expected_predecessor: Option<ProjectionHead>,
    pub state: ProjectionState,
    pub bodies: Vec<BoundRecord>,
    pub source: ProjectionSourceBinding,
    pub policy_binding: String,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionManifest {
    pub selection_id: String,
    pub selection_revision: u64,
    pub predecessor: Option<ProjectionHead>,
    pub request_digest: String,
    pub state: ProjectionState,
    pub source: ProjectionSourceBinding,
    pub policy_binding: String,
    pub rendering: ProjectionRendering,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SavedProjection {
    pub head: ProjectionHead,
    pub manifest: ProjectionManifest,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SelectedProjection {
    pub processing_start: u64,
    pub selected: Option<SavedProjection>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProjectionSaveReceipt {
    pub head: ProjectionHead,
    pub duplicate: bool,
    pub still_selected: bool,
}
macro_rules! protected_debug { ($($t:ty),+) => { $(impl fmt::Debug for $t {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(concat!(stringify!($t), "(<protected>)"))
    }
})+ }; }
protected_debug!(
    ProjectionSourceEntry,
    ProjectionCapturedTurn,
    ProjectionSourceBinding,
    ProjectionHead,
    ProjectionRendering,
    SaveProjection,
    ProjectionManifest,
    SavedProjection,
    SelectedProjection,
    ProjectionSaveReceipt
);
