//! Protected internal target descriptors, not native acknowledgment or runnable work.
//! Descriptor-only APIs retain caller digest claims. Managed captured-input APIs
//! verify these claims against the exact saved body before returning success.

use crate::{
    records::ScopeIdentity,
    store::{valid_id, StoreError, ValidationError},
};
use serde::{Deserialize, Serialize};
use std::fmt;

pub const MAX_ADMISSION_ENCODED_BYTES: usize = 32 * 1024;
pub const MAX_ADMISSION_PAGE_ITEMS: usize = 64;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionOwner {
    pub engine_id: String,
    pub plugin_id: Option<String>,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionAnchor {
    pub agent_id: String,
    pub native_store_id: String,
    pub session_key: String,
    pub session_id: String,
    pub native_generation: Option<String>,
    pub entry_id: String,
    pub sequence: Option<u64>,
    pub effective_parent_id: Option<String>,
    pub message_position: Option<u64>,
    pub idempotency_key: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum AdmissionRole {
    #[serde(rename = "user")]
    User,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserAdmission {
    pub anchor: AdmissionAnchor,
    pub logical_turn_id: String,
    pub role: AdmissionRole,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum DeliveredMessageDigestScheme {
    #[serde(rename = "delivered-messages-json-v1-sha256")]
    DeliveredMessagesJsonV1Sha256,
}

/// Claimed SHA-256 of UTF-8 `om-delivered-messages-json-v1\0` followed by the
/// exact owned delivered-message JSON bytes. Managed capture verifies this claim;
/// the historical descriptor-only API cannot verify a body it does not receive.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeliveredMessageDigest {
    pub scheme: DeliveredMessageDigestScheme,
    pub value: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionTarget {
    pub advancement_id: String,
    pub owner: AdmissionOwner,
    pub admission: UserAdmission,
    pub terminal: AdmissionAnchor,
    pub delivered_messages_digest: DeliveredMessageDigest,
}

// Metadata is protected evidence, not content-free diagnostics.
macro_rules! protected_debug {
    ($($name:ty),+ $(,)?) => {$(
        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(concat!(stringify!($name), "(<protected>)"))
            }
        }
    )+};
}
protected_debug!(
    AdmissionOwner,
    AdmissionAnchor,
    UserAdmission,
    DeliveredMessageDigest,
    AdmissionTarget
);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecordedAdmissionTarget {
    pub target: AdmissionTarget,
    pub recorded_revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdmissionOutcome {
    Recorded { recorded_revision: u64 },
    Duplicate { recorded_revision: u64 },
}

/// Revision and target are read in one SQLite snapshot. Not source coverage.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdmissionLookup {
    pub revision: u64,
    pub target: Option<RecordedAdmissionTarget>,
}

/// Finite complete page or error, never a partial success after invalid evidence.
/// The final target's recorded_revision is the exclusive continuation value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdmissionPage {
    pub revision: u64,
    pub targets: Vec<RecordedAdmissionTarget>,
    pub has_more: bool,
}

pub(crate) fn validate(target: &AdmissionTarget, scope: &ScopeIdentity) -> Result<(), StoreError> {
    let optional_id = |id: &Option<String>| id.as_deref().map(valid_id).unwrap_or(true);
    let anchor_valid = |anchor: &AdmissionAnchor| {
        [
            &anchor.agent_id,
            &anchor.native_store_id,
            &anchor.session_key,
            &anchor.session_id,
            &anchor.entry_id,
        ]
        .into_iter()
        .all(|id| valid_id(id))
            && optional_id(&anchor.native_generation)
            && optional_id(&anchor.effective_parent_id)
            && optional_id(&anchor.idempotency_key)
            && anchor.agent_id == scope.agent_id
            && anchor.native_store_id == scope.native_store_id
            && anchor.session_key == scope.session_key
            && anchor.session_id == scope.session_id
            && anchor.native_generation == scope.native_generation
    };
    let ordered = |start: Option<u64>, end: Option<u64>| !matches!((start, end), (Some(start), Some(end)) if start > end);
    if !valid_id(&target.advancement_id)
        || !valid_id(&target.owner.engine_id)
        || !optional_id(&target.owner.plugin_id)
        || !valid_id(&target.admission.logical_turn_id)
        || !anchor_valid(&target.admission.anchor)
        || !anchor_valid(&target.terminal)
        || !ordered(target.admission.anchor.sequence, target.terminal.sequence)
        || !ordered(
            target.admission.anchor.message_position,
            target.terminal.message_position,
        )
        || target.delivered_messages_digest.value.len() != 64
        || !target
            .delivered_messages_digest
            .value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(StoreError::Validation(ValidationError::InvalidAdmission));
    }
    Ok(())
}
