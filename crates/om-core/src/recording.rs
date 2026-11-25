//! Unadmitted drafts only, not source authenticity, ancestry, coverage or authority.
//! Synchronous: future adapters must invoke this off the Node event loop.

use crate::{
    records::*,
    store::{scope_key, valid_id, validate_classification},
};
use serde::{Deserialize, Serialize};
use std::{collections::HashSet, fmt, io};

pub const MAX_REFERENCES: usize = 128;
pub const MAX_ENCODED_BYTES: usize = 512 * 1024;
pub const MAX_DRAFTS: usize = 64;
pub const MAX_TEXT_BYTES: usize = 64 * 1024;
pub const MAX_EXPLANATION_BYTES: usize = 8 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum Stage {
    Observer,
    Reflector,
}

/// Borrowed caller assertions. Construction does not consult or authenticate a store.
#[derive(Serialize)]
pub enum ReferenceInput<'a> {
    Source {
        scope: &'a ScopeIdentity,
        source: &'a SourceReference,
    },
    Memory {
        scope: &'a ScopeIdentity,
        id: &'a str,
        kind: RecordKind,
    },
}

#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct MemoryReference {
    scope: ScopeIdentity,
    id: String,
    kind: RecordKind,
}
impl MemoryReference {
    pub fn scope(&self) -> &ScopeIdentity {
        &self.scope
    }
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn kind(&self) -> RecordKind {
        self.kind
    }
}

#[derive(Serialize)]
pub struct DraftContent {
    text: String,
    importance: Importance,
    proposed_classification: Classification,
}
impl DraftContent {
    pub fn text(&self) -> &str {
        &self.text
    }
    pub fn importance(&self) -> &Importance {
        &self.importance
    }
    pub fn proposed_classification(&self) -> &Classification {
        &self.proposed_classification
    }
}
#[derive(Serialize)]
pub enum UnadmittedDraft {
    Observer {
        content: DraftContent,
        sources: Vec<SourceReference>,
    },
    Reflector {
        content: DraftContent,
        observations: Vec<MemoryReference>,
    },
}
impl UnadmittedDraft {
    pub fn content(&self) -> &DraftContent {
        match self {
            Self::Observer { content, .. } | Self::Reflector { content, .. } => content,
        }
    }
}
/// Protected construction, no conversion into persisted/admitted records.
#[derive(Serialize)]
pub struct UnadmittedDraftBatch {
    scope: ScopeIdentity,
    stage: Stage,
    drafts: Vec<UnadmittedDraft>,
}
impl UnadmittedDraftBatch {
    pub fn scope(&self) -> &ScopeIdentity {
        &self.scope
    }
    pub fn stage(&self) -> Stage {
        self.stage
    }
    pub fn drafts(&self) -> &[UnadmittedDraft] {
        &self.drafts
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordingError {
    InvalidScope,
    ForeignScope { index: usize },
    InvalidReference { index: usize },
    DuplicateReference { index: usize },
    TooLarge,
    InvalidJson,
    InvalidDraft { index: usize },
    InvalidClassification { index: usize },
    InvalidCitation { index: usize },
    UnknownCitation { index: usize },
    WrongKind { index: usize },
    DuplicateCitation { index: usize },
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SubmissionStatus {
    Complete { count: usize },
    Incomplete,
    CannotFit,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TerminalStatus {
    Clean,
    Failure,
    Cancelled,
    Length,
    Nonterminal,
}
#[derive(Debug)]
pub enum FinishOutcome {
    Draft(UnadmittedDraftBatch),
    NoSubmission,
    Rejected,
    Incomplete,
    CannotFit,
    Withheld(TerminalStatus),
}
enum Slot<T> {
    NoSubmission,
    Rejected,
    Incomplete,
    CannotFit,
    Draft(T),
}
pub struct DraftRecorder {
    scope: ScopeIdentity,
    stage: Stage,
    sources: Vec<SourceReference>,
    memories: Vec<MemoryReference>,
    slot: Slot<UnadmittedDraftBatch>,
}

// Deliberately do not derive Debug for any content-bearing object, including borrowed inputs.
macro_rules! redacted_debug {
    ($($t:ty),* $(,)?) => { $(impl fmt::Debug for $t {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(concat!(stringify!($t), " { protected }")) }
    })* };
}
redacted_debug!(
    ReferenceInput<'_>,
    MemoryReference,
    DraftContent,
    UnadmittedDraft,
    UnadmittedDraftBatch,
    DraftRecorder
);

pub mod maintenance;
pub mod owner_maintenance;
pub mod owner_reflector;

type Result<T> = std::result::Result<T, RecordingError>;

// Bounded serialization measures escaped UTF-8 output without allocating that output.
struct Counter(usize);
impl io::Write for Counter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_add(bytes.len())
            .filter(|n| *n <= MAX_ENCODED_BYTES)
            .ok_or_else(|| io::Error::other("encoded bound"))?;
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
fn bounded(value: &impl Serialize) -> Result<()> {
    serde_json::to_writer(Counter(0), value).map_err(|_| RecordingError::TooLarge)
}

impl DraftRecorder {
    pub fn new(
        scope: &ScopeIdentity,
        stage: Stage,
        references: &[ReferenceInput<'_>],
    ) -> Result<Self> {
        scope_key(scope).map_err(|_| RecordingError::InvalidScope)?;
        if references.len() > MAX_REFERENCES {
            return Err(RecordingError::TooLarge);
        }
        bounded(&(scope, stage, references))?;
        let mut source_ids = HashSet::new();
        let mut memory_ids = HashSet::new();
        for (index, reference) in references.iter().enumerate() {
            let (reference_scope, id, ids) = match reference {
                ReferenceInput::Source { scope, source } => {
                    if !valid_id(&source.content_digest)
                        || !source
                            .parent_entry_id
                            .as_deref()
                            .map(valid_id)
                            .unwrap_or(true)
                    {
                        return Err(RecordingError::InvalidReference { index });
                    }
                    (*scope, source.entry_id.as_str(), &mut source_ids)
                }
                ReferenceInput::Memory { scope, id, .. } => (*scope, *id, &mut memory_ids),
            };
            if reference_scope != scope {
                return Err(RecordingError::ForeignScope { index });
            }
            if !valid_id(id) {
                return Err(RecordingError::InvalidReference { index });
            }
            if !ids.insert(id) {
                return Err(RecordingError::DuplicateReference { index });
            }
        }
        let mut recorder = Self {
            scope: scope.clone(),
            stage,
            sources: Vec::new(),
            memories: Vec::new(),
            slot: Slot::NoSubmission,
        };
        for reference in references {
            match reference {
                ReferenceInput::Source { source, .. } => recorder.sources.push((*source).clone()),
                ReferenceInput::Memory { scope, id, kind } => {
                    recorder.memories.push(MemoryReference {
                        scope: (*scope).clone(),
                        id: (*id).into(),
                        kind: *kind,
                    })
                }
            }
        }
        Ok(recorder)
    }

    /// Optional read-only structural check, never a delivery or consumption receipt.
    pub fn preflight(&self, ids: &[&str]) -> Result<()> {
        self.resolve(ids).map(|_| ())
    }

    fn resolve<'a>(&'a self, ids: &[&str]) -> Result<ResolvedReferences<'a>> {
        if ids.len() > MAX_REFERENCES {
            return Err(RecordingError::TooLarge);
        }
        let mut seen = HashSet::new();
        let mut sources = Vec::new();
        let mut observations = Vec::new();
        for (index, id) in ids.iter().enumerate() {
            check_citation_id(&mut seen, id, index)?;
            match self.stage {
                Stage::Observer => sources.push(
                    self.sources
                        .iter()
                        .find(|r| r.entry_id == *id)
                        .ok_or(RecordingError::UnknownCitation { index })?,
                ),
                Stage::Reflector => {
                    let reference = self
                        .memories
                        .iter()
                        .find(|r| r.id == *id)
                        .ok_or(RecordingError::UnknownCitation { index })?;
                    if reference.kind != RecordKind::Observation {
                        return Err(RecordingError::WrongKind { index });
                    }
                    observations.push(reference);
                }
            }
        }
        Ok(match self.stage {
            Stage::Observer => ResolvedReferences::Observer { sources },
            Stage::Reflector => ResolvedReferences::Reflector { observations },
        })
    }

    pub fn submit(&mut self, json: &str) -> Result<SubmissionStatus> {
        self.slot = Slot::Rejected;
        let submission = prepare_submission(json, self.stage, |ids| self.resolve(ids))?;
        let scope = &self.scope;
        let stage = self.stage;
        let mut slot = Slot::Rejected;
        let result = slot.replace(submission, |resolved| {
            // Same serialized shape as the owned batch; references serialize identically
            // to owned values. Do this before cloning repeated captured metadata.
            bounded(&BatchView {
                scope,
                stage,
                drafts: &resolved,
            })?;
            let drafts = resolved
                .into_iter()
                .map(|r| match r.references {
                    ResolvedReferences::Observer { sources } => UnadmittedDraft::Observer {
                        content: r.content,
                        sources: sources.into_iter().cloned().collect(),
                    },
                    ResolvedReferences::Reflector { observations } => UnadmittedDraft::Reflector {
                        content: r.content,
                        observations: observations.into_iter().cloned().collect(),
                    },
                })
                .collect::<Vec<_>>();
            Ok(UnadmittedDraftBatch {
                scope: scope.clone(),
                stage,
                drafts,
            })
        });
        self.slot = slot;
        result
    }

    pub fn finish(self, terminal: TerminalStatus) -> FinishOutcome {
        if terminal != TerminalStatus::Clean {
            return FinishOutcome::Withheld(terminal);
        }
        match self.slot {
            Slot::NoSubmission => FinishOutcome::NoSubmission,
            Slot::Rejected => FinishOutcome::Rejected,
            Slot::Incomplete => FinishOutcome::Incomplete,
            Slot::CannotFit => FinishOutcome::CannotFit,
            Slot::Draft(batch) => FinishOutcome::Draft(batch),
        }
    }
}

fn check_citation_id<'a>(seen: &mut HashSet<&'a str>, id: &'a str, index: usize) -> Result<()> {
    if !valid_id(id) {
        return Err(RecordingError::InvalidCitation { index });
    }
    if !seen.insert(id) {
        return Err(RecordingError::DuplicateCitation { index });
    }
    Ok(())
}

// Both citation bindings use exactly the same proposal language, validation and
// replacement state machine. Only resolution and bounded batch construction vary.
impl<T> Slot<T> {
    fn replace<R>(
        &mut self,
        submission: Submission<ValidatedDraft<R>>,
        build: impl FnOnce(Vec<ValidatedDraft<R>>) -> Result<T>,
    ) -> Result<SubmissionStatus> {
        let (slot, status) = match submission {
            Submission::Incomplete {} => (Self::Incomplete, SubmissionStatus::Incomplete),
            Submission::CannotFit {} => (Self::CannotFit, SubmissionStatus::CannotFit),
            Submission::Complete { records } => {
                let count = records.len();
                (
                    Self::Draft(build(records)?),
                    SubmissionStatus::Complete { count },
                )
            }
        };
        *self = slot;
        Ok(status)
    }
}
fn prepare_submission<R>(
    json: &str,
    stage: Stage,
    resolve: impl Fn(&[&str]) -> Result<R>,
) -> Result<Submission<ValidatedDraft<R>>> {
    if json.len() > MAX_ENCODED_BYTES {
        return Err(RecordingError::TooLarge);
    }
    let submission = match stage {
        Stage::Observer => serde_json::from_str::<Submission<ObserverWire>>(json)
            .map(|s| s.map(ObserverWire::into_parts)),
        Stage::Reflector => serde_json::from_str::<Submission<ReflectorWire>>(json)
            .map(|s| s.map(ReflectorWire::into_parts)),
    }
    .map_err(|_| RecordingError::InvalidJson)?;
    let records = match submission {
        Submission::Incomplete {} => return Ok(Submission::Incomplete {}),
        Submission::CannotFit {} => return Ok(Submission::CannotFit {}),
        Submission::Complete { records } => records,
    };
    if records.len() > MAX_DRAFTS {
        return Err(RecordingError::TooLarge);
    }
    let mut text_bytes = 0usize;
    let mut resolved = Vec::new();
    for (index, (text, importance, classification, ids)) in records.into_iter().enumerate() {
        text_bytes += text.len();
        if text_bytes > MAX_TEXT_BYTES {
            return Err(RecordingError::TooLarge);
        }
        if text.trim().is_empty() || ids.is_empty() {
            return Err(RecordingError::InvalidDraft { index });
        }
        let proposed_classification = classification.into_classification(index)?;
        let references = resolve(&ids.iter().map(String::as_str).collect::<Vec<_>>())?;
        resolved.push(ValidatedDraft {
            content: DraftContent {
                text,
                importance: importance.into(),
                proposed_classification,
            },
            references,
        });
    }
    Ok(Submission::Complete { records: resolved })
}

#[derive(Serialize)]
enum ResolvedReferences<'a> {
    Observer {
        sources: Vec<&'a SourceReference>,
    },
    Reflector {
        observations: Vec<&'a MemoryReference>,
    },
}
// Custom serialization preserves the exact owned enum/object layout without cloning.
struct ValidatedDraft<R> {
    content: DraftContent,
    references: R,
}
type ResolvedDraft<'a> = ValidatedDraft<ResolvedReferences<'a>>;
impl Serialize for ResolvedDraft<'_> {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        enum View<'a> {
            Observer {
                content: &'a DraftContent,
                sources: &'a [&'a SourceReference],
            },
            Reflector {
                content: &'a DraftContent,
                observations: &'a [&'a MemoryReference],
            },
        }
        match &self.references {
            ResolvedReferences::Observer { sources } => View::Observer {
                content: &self.content,
                sources,
            }
            .serialize(serializer),
            ResolvedReferences::Reflector { observations } => View::Reflector {
                content: &self.content,
                observations,
            }
            .serialize(serializer),
        }
    }
}
#[derive(Serialize)]
struct BatchView<'a> {
    scope: &'a ScopeIdentity,
    stage: Stage,
    drafts: &'a [ResolvedDraft<'a>],
}

#[derive(Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
enum Submission<T> {
    Complete { records: Vec<T> },
    Incomplete {},
    CannotFit {},
}
impl<T> Submission<T> {
    fn map<U>(self, f: impl FnMut(T) -> U) -> Submission<U> {
        match self {
            Self::Complete { records } => Submission::Complete {
                records: records.into_iter().map(f).collect(),
            },
            Self::Incomplete {} => Submission::Incomplete {},
            Self::CannotFit {} => Submission::CannotFit {},
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum WireImportance {
    Critical,
    High,
    Medium,
    Low,
}
impl From<WireImportance> for Importance {
    fn from(value: WireImportance) -> Self {
        match value {
            WireImportance::Critical => Self::Critical,
            WireImportance::High => Self::High,
            WireImportance::Medium => Self::Medium,
            WireImportance::Low => Self::Low,
        }
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum WireBasis {
    Inherited,
    Inferred,
    Mixed,
}
impl From<WireBasis> for ClassificationBasis {
    fn from(value: WireBasis) -> Self {
        match value {
            WireBasis::Inherited => Self::Inherited,
            WireBasis::Inferred => Self::Inferred,
            WireBasis::Mixed => Self::Mixed,
        }
    }
}
// A non-Option wrapper makes nullable fields REQUIRED in derived struct parsing.
struct Nullable<T>(Option<T>);
impl<'de, T: Deserialize<'de>> Deserialize<'de> for Nullable<T> {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        Option::<T>::deserialize(d).map(Self)
    }
}
fn required_nullable<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> std::result::Result<Nullable<T>, D::Error> {
    Nullable::deserialize(d)
}
#[derive(Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
enum WireClassification {
    NotConfigured {},
    Classified {
        #[serde(rename = "catalogId")]
        catalog_id: String,
        #[serde(rename = "labelIds")]
        label_ids: Vec<String>,
        basis: WireBasis,
        #[serde(deserialize_with = "required_nullable")]
        explanation: Nullable<String>,
    },
    Uncertain {
        #[serde(rename = "catalogId", deserialize_with = "required_nullable")]
        catalog_id: Nullable<String>,
        #[serde(rename = "labelIds")]
        label_ids: Vec<String>,
        #[serde(deserialize_with = "required_nullable")]
        basis: Nullable<WireBasis>,
        explanation: String,
    },
}
impl WireClassification {
    fn into_classification(self, index: usize) -> Result<Classification> {
        let value = match self {
            Self::NotConfigured {} => Classification::NotConfigured,
            Self::Classified {
                catalog_id,
                label_ids,
                basis,
                explanation,
            } => Classification::Classified {
                catalog_id,
                label_ids,
                basis: basis.into(),
                explanation: explanation.0,
            },
            Self::Uncertain {
                catalog_id,
                label_ids,
                basis,
                explanation,
            } => Classification::Uncertain {
                catalog_id: catalog_id.0,
                label_ids,
                basis: basis.0.map(Into::into),
                explanation,
            },
        };
        let (labels, explanation) = match &value {
            Classification::NotConfigured => (0, None),
            Classification::Classified {
                label_ids,
                explanation,
                ..
            } => (label_ids.len(), explanation.as_deref()),
            Classification::Uncertain {
                label_ids,
                explanation,
                ..
            } => (label_ids.len(), Some(explanation.as_str())),
        };
        if labels > MAX_REFERENCES
            || explanation.is_some_and(|s| s.len() > MAX_EXPLANATION_BYTES)
            || validate_classification(&value).is_err()
        {
            return Err(RecordingError::InvalidClassification { index });
        }
        Ok(value)
    }
}
type Parts = (String, WireImportance, WireClassification, Vec<String>);
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ObserverWire {
    text: String,
    importance: WireImportance,
    proposed_classification: WireClassification,
    source_entry_ids: Vec<String>,
}
impl ObserverWire {
    fn into_parts(self) -> Parts {
        (
            self.text,
            self.importance,
            self.proposed_classification,
            self.source_entry_ids,
        )
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ReflectorWire {
    text: String,
    importance: WireImportance,
    proposed_classification: WireClassification,
    supporting_observation_ids: Vec<String>,
}
impl ReflectorWire {
    fn into_parts(self) -> Parts {
        (
            self.text,
            self.importance,
            self.proposed_classification,
            self.supporting_observation_ids,
        )
    }
}
