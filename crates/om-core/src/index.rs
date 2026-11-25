//! Host-neutral vector identities and exact candidate ranking. No policy,
//! membership, model invocation or complete-corpus claim lives here.
use crate::store::{valid_id, RecordHeader, StoreError, ValidationError};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fmt;

pub const VECTOR_SPACE_VERSION: u32 = 1;
pub const VECTOR_PROTOCOL: &str = "openai-compatible";
pub const VECTOR_TEXT_RECIPE: &str = "raw-text-json-string-v1";
pub const MAX_VECTOR_DIMENSIONS: usize = 4096;
pub const MAX_VECTOR_PUT_ITEMS: usize = 16;
pub const MAX_VECTOR_CANDIDATES: usize = 128;
pub const MAX_VECTOR_RESULTS: usize = 32;
pub const MAX_INDEX_INPUT_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_INDEX_OUTPUT_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_HEADER_RANGE_WORK_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_VECTOR_RANK_WORK_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_VECTOR_SPACE_BYTES: usize = 16 * 1024;
pub(crate) const VECTOR_DIGEST_DOMAIN: &str = "om-vector-bytes-v1";
pub(crate) const INPUT_DIGEST_DOMAIN: &str = "om-embedding-input-v1";

/// Canonical space contains no endpoint URL, credential, purpose or query text.
/// Operator profile_version is not an authenticated provider version assertion.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VectorSpace {
    pub format_version: u32,
    pub protocol: String,
    pub provider: String,
    pub model: String,
    pub profile_version: String,
    pub dimensions: usize,
    pub endpoint_digest: String,
    pub text_recipe: String,
}
impl VectorSpace {
    pub fn validate(&self) -> Result<(), StoreError> {
        if self.format_version != VECTOR_SPACE_VERSION
            || self.protocol != VECTOR_PROTOCOL
            || self.text_recipe != VECTOR_TEXT_RECIPE
            || !valid_id(&self.provider)
            || !valid_id(&self.model)
            || !valid_id(&self.profile_version)
            || !(1..=MAX_VECTOR_DIMENSIONS).contains(&self.dimensions)
            || !valid_digest(&self.endpoint_digest, "om-embedding-endpoint-v1")
        {
            return Err(StoreError::Validation(ValidationError::InvalidVectorSpace));
        }
        Ok(())
    }
    /// Struct field order and JSON escaping form the versioned unambiguous key.
    pub fn canonical(&self) -> Result<String, StoreError> {
        self.validate()?;
        let key = serde_json::to_string(self).map_err(|_| StoreError::Encoding)?;
        if key.len() > MAX_VECTOR_SPACE_BYTES {
            return Err(too_large());
        }
        Ok(key)
    }
}

#[derive(Clone, PartialEq, Serialize)]
pub struct VectorInput {
    pub header: RecordHeader,
    pub input_digest: String,
    pub values: Vec<f64>,
}
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct VectorPutOutcome {
    pub revision: u64,
    pub inserted: usize,
    pub existing: usize,
}
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct RecordHeaderPage {
    pub upper_revision: u64,
    pub headers: Vec<RecordHeader>,
    pub has_more: bool,
}
#[derive(Clone, PartialEq, Serialize)]
pub struct RankedVector {
    pub header: RecordHeader,
    pub score: f64,
}
#[derive(Clone, PartialEq, Serialize)]
pub struct VectorRanking {
    pub upper_revision: u64,
    pub hits: Vec<RankedVector>,
    pub missing_ids: Vec<String>,
}
/// Owner-graph inputs retain exact owner headers, including terminal lineage.
#[derive(Clone, PartialEq, Serialize)]
pub struct OwnerVectorInput {
    pub header: crate::store::OwnerRecordHeader,
    pub input_digest: String,
    pub values: Vec<f64>,
}
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct OwnerRecordHeaderPage {
    pub upper_revision: u64,
    pub headers: Vec<crate::store::OwnerRecordHeader>,
    pub has_more: bool,
}
#[derive(Clone, PartialEq, Serialize)]
pub struct RankedOwnerVector {
    pub header: crate::store::OwnerRecordHeader,
    pub score: f64,
}
#[derive(Clone, PartialEq, Serialize)]
pub struct OwnerVectorRanking {
    pub upper_revision: u64,
    pub hits: Vec<RankedOwnerVector>,
    pub missing_ids: Vec<String>,
}
/// Committed metadata only, not checksum, numeric, policy or readiness proof.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct VectorMetadata {
    pub payload_digest: String,
    pub input_digest: String,
    pub byte_digest: String,
    pub created_revision: u64,
}
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct VectorMetadataEntry {
    pub record_id: String,
    pub metadata: Option<VectorMetadata>,
}
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct VectorMetadataPage {
    pub upper_revision: u64,
    pub entries: Vec<VectorMetadataEntry>,
}
macro_rules! protected_debug {
    ($($name:ty),+) => {$(impl fmt::Debug for $name {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(concat!(stringify!($name), "(<protected>)"))
        }
    })+};
}
protected_debug!(
    OwnerVectorInput,
    OwnerRecordHeaderPage,
    RankedOwnerVector,
    OwnerVectorRanking,
    VectorSpace,
    VectorInput,
    VectorPutOutcome,
    RecordHeaderPage,
    RankedVector,
    VectorRanking,
    VectorMetadata,
    VectorMetadataEntry,
    VectorMetadataPage
);

pub(crate) fn too_large() -> StoreError {
    StoreError::Validation(ValidationError::RequestTooLarge)
}
pub(crate) fn invalid_vector() -> StoreError {
    StoreError::Validation(ValidationError::InvalidVector)
}
pub(crate) fn valid_digest(value: &str, domain: &str) -> bool {
    value
        .strip_prefix(domain)
        .and_then(|v| v.strip_prefix("-sha256:"))
        .is_some_and(|hex| {
            hex.len() == 64
                && hex
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        })
}
pub(crate) fn byte_digest(bytes: &[u8]) -> String {
    let mut hash = Sha256::new();
    hash.update(VECTOR_DIGEST_DOMAIN.as_bytes());
    hash.update([0]);
    hash.update(bytes);
    format!("{VECTOR_DIGEST_DOMAIN}-sha256:{:x}", hash.finalize())
}

/// Returns the maximum absolute component and scaled L2 norm. All sums are
/// bounded by dimensions; no finite component is squared before scaling.
pub(crate) fn scaled_norm(values: &[f64], dimensions: usize) -> Result<(f64, f64), StoreError> {
    if values.len() != dimensions || !(1..=MAX_VECTOR_DIMENSIONS).contains(&dimensions) {
        return Err(invalid_vector());
    }
    let mut scale = 0.0_f64;
    for &value in values {
        if !value.is_finite() {
            return Err(invalid_vector());
        }
        scale = scale.max(value.abs());
    }
    if scale == 0.0 {
        return Err(invalid_vector());
    }
    let sum: f64 = values.iter().map(|value| (value / scale).powi(2)).sum();
    Ok((scale, sum.sqrt()))
}
pub(crate) fn cosine(query: &[f64], values: &[f64]) -> Result<f64, StoreError> {
    let (qs, qn) = scaled_norm(query, query.len())?;
    let (vs, vn) = scaled_norm(values, query.len())?;
    let dot: f64 = query
        .iter()
        .zip(values)
        .map(|(q, v)| (q / qs / qn) * (v / vs / vn))
        .sum();
    if !dot.is_finite() {
        return Err(invalid_vector());
    }
    // Signed zero is the same score, so it must not override coordinate ties.
    Ok(if dot == 0.0 {
        0.0
    } else {
        dot.clamp(-1.0, 1.0)
    })
}
