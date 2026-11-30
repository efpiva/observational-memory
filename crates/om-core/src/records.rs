//! Immutable evidence types. Structural validity is not policy admission.

use serde::{Deserialize, Serialize};

/// Exact isolation identity. `None` is distinct from any native generation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScopeIdentity {
    pub host_namespace: String,
    pub persistence_domain: String,
    pub agent_id: String,
    pub native_store_id: String,
    pub session_key: String,
    pub session_id: String,
    pub lineage_id: String,
    pub native_generation: Option<String>,
    pub plugin_scope_epoch: String,
}

/// Generation-independent managed-session metadata, not an access credential.
/// Stores resolve this identity from their durable managed association.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryOwnerIdentity {
    pub host_namespace: String,
    pub persistence_domain: String,
    pub agent_id: String,
    pub native_store_id: String,
    pub session_key: String,
    pub session_id: String,
    pub lineage_id: String,
    pub plugin_scope_epoch: String,
}

/// Positive owner-local window coordinate. No source-position or time meaning.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct MemoryWindowId(u64);

impl MemoryWindowId {
    pub const INITIAL: Self = Self(1);

    pub fn get(self) -> u64 {
        self.0
    }
}
impl TryFrom<u64> for MemoryWindowId {
    type Error = &'static str;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        if value == 0 || value > i64::MAX as u64 {
            return Err("invalid memory window");
        }
        Ok(Self(value))
    }
}
impl From<MemoryWindowId> for u64 {
    fn from(value: MemoryWindowId) -> Self {
        value.0
    }
}

/// Milliseconds since the Unix epoch, or explicitly unknown. No time is inferred.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EvidenceTime {
    Unknown,
    UnixMillis(i64),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Importance {
    Critical,
    High,
    Medium,
    Low,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClassificationBasis {
    Inherited,
    Inferred,
    Mixed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Classification {
    Classified {
        catalog_id: String,
        label_ids: Vec<String>,
        basis: ClassificationBasis,
        explanation: Option<String>,
    },
    Uncertain {
        catalog_id: Option<String>,
        label_ids: Vec<String>,
        basis: Option<ClassificationBasis>,
        explanation: String,
    },
    NotConfigured,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecordMetadata {
    pub source_time: EvidenceTime,
    pub event_time: EvidenceTime,
    pub importance: Importance,
    pub proposed_classification: Classification,
    pub admitted_classification: Classification,
    pub policy_revision: Option<String>,
    pub explanation: Option<String>,
}

/// Reference metadata only. Original conversation content is not stored here.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceReference {
    pub entry_id: String,
    pub content_digest: String,
    pub parent_entry_id: Option<String>,
    pub sequence: Option<u64>,
    pub timestamp: EvidenceTime,
}

/// One derivation family per record. Memory parents must predate the append.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Derivation {
    Observation { sources: Vec<SourceReference> },
    ConsolidatedObservation { observation_ids: Vec<String> },
    Reflection { observation_ids: Vec<String> },
    ConsolidatedReflection { reflection_ids: Vec<String> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordKind {
    Observation,
    Reflection,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryRecord {
    pub id: String,
    pub text: String,
    pub metadata: RecordMetadata,
    pub derivation: Derivation,
}

impl MemoryRecord {
    pub fn kind(&self) -> RecordKind {
        match self.derivation {
            Derivation::Observation { .. } | Derivation::ConsolidatedObservation { .. } => {
                RecordKind::Observation
            }
            Derivation::Reflection { .. } | Derivation::ConsolidatedReflection { .. } => {
                RecordKind::Reflection
            }
        }
    }
}
