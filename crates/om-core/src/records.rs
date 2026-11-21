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
