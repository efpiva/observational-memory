//! Complete-or-failure internal ancestry. This traverses protected data without
//! policy evaluation. Never expose it by filtering denied intermediates afterward.

use crate::{
    records::*,
    store::{kind_code, memory_parents, valid_id, validate_record},
};
use rusqlite::{params, types::ValueRef, Row, Transaction};
use serde::Serialize;
use std::{collections::HashMap, fmt, io, mem::size_of};

pub const MAX_ANCESTRY_RECORDS: usize = 64;
pub const MAX_ANCESTRY_EDGES: usize = 1024;
pub const MAX_ANCESTRY_SOURCE_REFERENCES: usize = 1024;
pub const MAX_ANCESTRY_DEPTH: usize = 32;
pub const MAX_ANCESTRY_PENDING: usize = 512;
pub const MAX_ANCESTRY_DECODED_BYTES: usize = 2 * 1024 * 1024;
pub const MAX_ANCESTRY_ENCODED_BYTES: usize = 2 * 1024 * 1024;

/// Development work/byte limits, not token estimates. Callers may only lower them.
/// Root depth is zero; each memory edge and terminal source edge adds one.
/// Pending items are active iterative DFS frames, independently of visited nodes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AncestryLimits {
    pub records: usize,
    pub edges: usize,
    pub source_references: usize,
    pub depth: usize,
    pub pending: usize,
    pub decoded_bytes: usize,
    pub encoded_bytes: usize,
}
impl Default for AncestryLimits {
    fn default() -> Self {
        Self {
            records: MAX_ANCESTRY_RECORDS,
            edges: MAX_ANCESTRY_EDGES,
            source_references: MAX_ANCESTRY_SOURCE_REFERENCES,
            depth: MAX_ANCESTRY_DEPTH,
            pending: MAX_ANCESTRY_PENDING,
            decoded_bytes: MAX_ANCESTRY_DECODED_BYTES,
            encoded_bytes: MAX_ANCESTRY_ENCODED_BYTES,
        }
    }
}
impl AncestryLimits {
    pub(crate) fn validate(self) -> Result<()> {
        let max = Self::default();
        if self.records > max.records
            || self.edges > max.edges
            || self.source_references > max.source_references
            || self.depth > max.depth
            || self.pending > max.pending
            || self.decoded_bytes > max.decoded_bytes
            || self.encoded_bytes > max.encoded_bytes
        {
            return Err(AncestryError::CannotFit(Limit::RequestCeiling));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Limit {
    RequestCeiling,
    Records,
    Edges,
    SourceReferences,
    Depth,
    Pending,
    DecodedBytes,
    EncodedBytes,
}

/// Sanitized failures contain neither IDs nor collected evidence. No partial result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AncestryError {
    NotFound,
    MissingAncestor,
    CorruptGraph,
    CannotFit(Limit),
    Storage { sqlite_code: Option<i32> },
}
impl fmt::Display for AncestryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for AncestryError {}
impl From<rusqlite::Error> for AncestryError {
    fn from(error: rusqlite::Error) -> Self {
        Self::Storage {
            sqlite_code: error.sqlite_error().map(|error| error.extended_code),
        }
    }
}
type Result<T> = std::result::Result<T, AncestryError>;

#[derive(Clone, PartialEq, Eq, Serialize)]
pub enum EdgeTarget {
    Memory(String),
    Source(String),
}
impl fmt::Debug for EdgeTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Memory(_) => "Memory(<protected>)",
            Self::Source(_) => "Source(<protected>)",
        })
    }
}
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct ImmediateEdge {
    pub child_id: String,
    pub ordinal: usize,
    pub target: EdgeTarget,
}
impl fmt::Debug for ImmediateEdge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ImmediateEdge")
            .field("ordinal", &self.ordinal)
            .finish_non_exhaustive()
    }
}

/// Protected data, not an authorization token. Records are DFS preorder; edges
/// are grouped by that record order and then ordinal. Sources use first-seen order.
#[derive(PartialEq, Eq, Serialize)]
pub struct AncestryBundle {
    pub revision: u64,
    pub records: Vec<MemoryRecord>,
    pub edges: Vec<ImmediateEdge>,
    pub sources: Vec<SourceReference>,
}
impl fmt::Debug for AncestryBundle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AncestryBundle")
            .field("revision", &self.revision)
            .field("record_count", &self.records.len())
            .field("edge_count", &self.edges.len())
            .field("source_count", &self.sources.len())
            .finish()
    }
}

#[derive(Clone, Copy)]
enum Visit {
    Active,
    Complete { height: usize, kind: RecordKind },
}
struct Frame {
    record: usize,
    next_parent: usize,
    depth: usize,
    height: usize,
}
struct ReadState {
    limits: AncestryLimits,
    decoded_bytes: usize,
    source_references: usize,
    source_indices: HashMap<String, usize>,
    bundle: AncestryBundle,
}
impl ReadState {
    fn charge(&mut self, bytes: usize) -> Result<()> {
        self.decoded_bytes = self
            .decoded_bytes
            .checked_add(bytes)
            .filter(|total| *total <= self.limits.decoded_bytes)
            .ok_or(AncestryError::CannotFit(Limit::DecodedBytes))?;
        Ok(())
    }

    fn load_record(
        &mut self,
        tx: &Transaction<'_>,
        scope: &str,
        id: &str,
        root: bool,
        expected_kind: Option<RecordKind>,
    ) -> Result<usize> {
        if self.bundle.records.len() >= self.limits.records {
            return Err(AncestryError::CannotFit(Limit::Records));
        }
        let mut statement =
            tx.prepare("SELECT id,kind,payload FROM records WHERE scope=?1 AND id=?2")?;
        let mut rows = statement.query(params![scope, id])?;
        let row = rows.next()?.ok_or(if root {
            AncestryError::NotFound
        } else {
            AncestryError::MissingAncestor
        })?;
        let row_id = text(row, 0)?;
        let row_kind = integer(row, 1)?;
        let payload = text(row, 2)?;
        // Charge the complete stored payload, IDs, and row/record overhead before
        // deserialization. JSON bytes include all metadata and escaped strings.
        self.charge(payload.len())?;
        self.charge(row_id.len() + size_of::<MemoryRecord>() + 2 * size_of::<i64>())?;
        let record: MemoryRecord =
            serde_json::from_str(payload).map_err(|_| AncestryError::CorruptGraph)?;
        // Account for decoded vector elements beyond the record's inline layout.
        self.charge(record_vector_overhead(&record))?;
        validate_record(&record).map_err(|_| AncestryError::CorruptGraph)?;
        if row_id != id
            || record.id != id
            || row_kind != kind_code(record.kind())
            || expected_kind.is_some_and(|kind| kind != record.kind())
        {
            return Err(AncestryError::CorruptGraph);
        }
        self.load_edges(tx, scope, &record)?;
        let index = self.bundle.records.len();
        self.bundle.records.push(record);
        Ok(index)
    }

    fn load_edges(
        &mut self,
        tx: &Transaction<'_>,
        scope: &str,
        record: &MemoryRecord,
    ) -> Result<()> {
        let mut statement = tx.prepare(
            "SELECT ordinal,source_id,parent_id FROM edges WHERE scope=?1 AND child=?2 ORDER BY ordinal",
        )?;
        let mut rows = statement.query(params![scope, record.id])?;
        let expected_count = match &record.derivation {
            Derivation::Observation { sources } => sources.len(),
            derivation => memory_parents(derivation)
                .ok_or(AncestryError::CorruptGraph)?
                .0
                .len(),
        };
        let mut ordinal = 0;
        while let Some(row) = rows.next()? {
            if self.bundle.edges.len() >= self.limits.edges {
                return Err(AncestryError::CannotFit(Limit::Edges));
            }
            if ordinal >= expected_count || integer(row, 0)? != ordinal as i64 {
                return Err(AncestryError::CorruptGraph);
            }
            let source = optional_text(row, 1)?;
            let parent = optional_text(row, 2)?;
            self.charge(
                size_of::<ImmediateEdge>()
                    + size_of::<i64>()
                    + record.id.len()
                    + source.map_or(0, str::len)
                    + parent.map_or(0, str::len),
            )?;
            let target = match &record.derivation {
                Derivation::Observation { sources } => {
                    let expected = &sources[ordinal];
                    if source != Some(expected.entry_id.as_str()) || parent.is_some() {
                        return Err(AncestryError::CorruptGraph);
                    }
                    self.load_source(tx, scope, expected)?;
                    EdgeTarget::Source(expected.entry_id.clone())
                }
                derivation => {
                    let (parents, _) =
                        memory_parents(derivation).ok_or(AncestryError::CorruptGraph)?;
                    if parent != Some(parents[ordinal].as_str()) || source.is_some() {
                        return Err(AncestryError::CorruptGraph);
                    }
                    EdgeTarget::Memory(parents[ordinal].clone())
                }
            };
            self.bundle.edges.push(ImmediateEdge {
                child_id: record.id.clone(),
                ordinal,
                target,
            });
            ordinal += 1;
        }
        if ordinal != expected_count {
            return Err(AncestryError::CorruptGraph);
        }
        Ok(())
    }

    fn load_source(
        &mut self,
        tx: &Transaction<'_>,
        scope: &str,
        expected: &SourceReference,
    ) -> Result<()> {
        if self.source_references >= self.limits.source_references {
            return Err(AncestryError::CannotFit(Limit::SourceReferences));
        }
        self.source_references += 1;
        let mut statement =
            tx.prepare("SELECT id,binding FROM sources WHERE scope=?1 AND id=?2")?;
        let mut rows = statement.query(params![scope, expected.entry_id])?;
        let row = rows.next()?.ok_or(AncestryError::MissingAncestor)?;
        let id = text(row, 0)?;
        let binding = text(row, 1)?;
        self.charge(binding.len())?;
        self.charge(id.len() + size_of::<SourceReference>())?;
        let actual: SourceReference =
            serde_json::from_str(binding).map_err(|_| AncestryError::CorruptGraph)?;
        if id != expected.entry_id || actual != *expected {
            return Err(AncestryError::CorruptGraph);
        }
        if let Some(index) = self.source_indices.get(id) {
            if self.bundle.sources[*index] != actual {
                return Err(AncestryError::CorruptGraph);
            }
        } else {
            self.charge(id.len() + 2 * size_of::<(String, usize)>())?;
            self.source_indices
                .insert(id.to_owned(), self.bundle.sources.len());
            self.bundle.sources.push(actual);
        }
        // Native parent_entry_id is metadata, never a traversal instruction.
        Ok(())
    }
}

pub(crate) fn read(
    tx: &Transaction<'_>,
    scope: &str,
    root_id: &str,
    limits: AncestryLimits,
) -> Result<AncestryBundle> {
    if !valid_id(root_id) {
        return Err(AncestryError::NotFound);
    }
    // The first SELECT establishes the snapshot for all subsequent row reads.
    let revision = {
        let mut statement = tx.prepare("SELECT revision FROM scopes WHERE identity=?1")?;
        let mut rows = statement.query([scope])?;
        let row = rows.next()?.ok_or(AncestryError::CorruptGraph)?;
        u64::try_from(integer(row, 0)?).map_err(|_| AncestryError::CorruptGraph)?
    };
    let mut state = ReadState {
        limits,
        decoded_bytes: size_of::<AncestryBundle>(),
        source_references: 0,
        source_indices: HashMap::new(),
        bundle: AncestryBundle {
            revision,
            records: Vec::new(),
            edges: Vec::new(),
            sources: Vec::new(),
        },
    };
    state.charge(
        root_id.len() + size_of::<u64>() + size_of::<Frame>() + 2 * size_of::<(String, Visit)>(),
    )?;
    if limits.pending == 0 {
        return Err(AncestryError::CannotFit(Limit::Pending));
    }
    let index = state.load_record(tx, scope, root_id, true, None)?;
    let mut visits = HashMap::new();
    visits.insert(root_id.to_owned(), Visit::Active);
    let mut stack = vec![Frame {
        record: index,
        next_parent: 0,
        depth: 0,
        height: 0,
    }];
    while let Some(frame) = stack.last_mut() {
        let record = &state.bundle.records[frame.record];
        let Some((parents, expected_kind)) = memory_parents(&record.derivation) else {
            // Every validated observation has at least one terminal source edge.
            if frame.depth + 1 > limits.depth {
                return Err(AncestryError::CannotFit(Limit::Depth));
            }
            visits.insert(
                record.id.clone(),
                Visit::Complete {
                    height: 1,
                    kind: record.kind(),
                },
            );
            stack.pop();
            continue;
        };
        if frame.next_parent == parents.len() {
            visits.insert(
                record.id.clone(),
                Visit::Complete {
                    height: frame.height,
                    kind: record.kind(),
                },
            );
            stack.pop();
            continue;
        }
        let parent = &parents[frame.next_parent];
        // Do not advance until the parent is complete; its cached height proves
        // the longest suffix, including when a shared node was visited earlier.
        match visits.get(parent).copied() {
            Some(Visit::Active) => return Err(AncestryError::CorruptGraph),
            Some(Visit::Complete { height, kind }) => {
                if kind != expected_kind {
                    return Err(AncestryError::CorruptGraph);
                }
                if frame.depth + 1 + height > limits.depth {
                    return Err(AncestryError::CannotFit(Limit::Depth));
                }
                frame.height = frame.height.max(1 + height);
                frame.next_parent += 1;
            }
            None => {
                let depth = frame.depth + 1;
                if depth > limits.depth {
                    return Err(AncestryError::CannotFit(Limit::Depth));
                }
                if stack.len() >= limits.pending {
                    return Err(AncestryError::CannotFit(Limit::Pending));
                }
                let parent = parent.clone();
                state
                    .charge(parent.len() + size_of::<Frame>() + 2 * size_of::<(String, Visit)>())?;
                let index = state.load_record(tx, scope, &parent, false, Some(expected_kind))?;
                visits.insert(parent, Visit::Active);
                stack.push(Frame {
                    record: index,
                    next_parent: 0,
                    depth,
                    height: 0,
                });
            }
        }
    }
    // Streaming serialization counts the exact returned encoding without building
    // another potentially large buffer. Failure drops the entire private bundle.
    let mut counter = EncodedCounter {
        remaining: limits.encoded_bytes,
    };
    serde_json::to_writer(&mut counter, &state.bundle)
        .map_err(|_| AncestryError::CannotFit(Limit::EncodedBytes))?;
    Ok(state.bundle)
}

fn text<'a>(row: &'a Row<'_>, index: usize) -> Result<&'a str> {
    row.get_ref(index)?
        .as_str()
        .map_err(|_| AncestryError::CorruptGraph)
}
fn optional_text<'a>(row: &'a Row<'_>, index: usize) -> Result<Option<&'a str>> {
    match row.get_ref(index)? {
        ValueRef::Null => Ok(None),
        value => value
            .as_str()
            .map(Some)
            .map_err(|_| AncestryError::CorruptGraph),
    }
}
fn integer(row: &Row<'_>, index: usize) -> Result<i64> {
    row.get_ref(index)?
        .as_i64()
        .map_err(|_| AncestryError::CorruptGraph)
}
fn record_vector_overhead(record: &MemoryRecord) -> usize {
    fn labels(value: &Classification) -> usize {
        match value {
            Classification::Classified { label_ids, .. }
            | Classification::Uncertain { label_ids, .. } => {
                label_ids.capacity() * size_of::<String>()
            }
            Classification::NotConfigured => 0,
        }
    }
    let parents = match &record.derivation {
        Derivation::Observation { sources } => sources.capacity() * size_of::<SourceReference>(),
        Derivation::ConsolidatedObservation { observation_ids }
        | Derivation::Reflection { observation_ids } => {
            observation_ids.capacity() * size_of::<String>()
        }
        Derivation::ConsolidatedReflection { reflection_ids } => {
            reflection_ids.capacity() * size_of::<String>()
        }
    };
    parents
        + labels(&record.metadata.proposed_classification)
        + labels(&record.metadata.admitted_classification)
}
struct EncodedCounter {
    remaining: usize,
}
impl io::Write for EncodedCounter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.remaining {
            return Err(io::Error::other("encoded ancestry limit"));
        }
        self.remaining -= bytes.len();
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
