//! Frozen owner/page citations, never source generations or admitted results.
use super::*;
use crate::store::MemoryOwnerBinding;

/// The digest commits the complete canonical page and this ordered ID table.
/// Each draft cites table offsets, not repeated headers, bodies or ancestry.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct OwnerReflectorBinding {
    version: u32,
    owner: MemoryOwnerBinding,
    page_digest: String,
    observation_ids: Vec<String>,
}
impl OwnerReflectorBinding {
    pub(crate) fn new(
        owner: MemoryOwnerBinding,
        page_digest: String,
        observation_ids: Vec<String>,
    ) -> Result<Self> {
        owner
            .owner
            .validate()
            .map_err(|_| RecordingError::InvalidScope)?;
        if observation_ids.is_empty() || observation_ids.len() > MAX_REFERENCES {
            return Err(RecordingError::InvalidReference { index: 0 });
        }
        let binding = Self {
            version: 1,
            owner,
            page_digest,
            observation_ids,
        };
        bounded(&binding)?;
        let mut seen = HashSet::new();
        for (index, id) in binding.observation_ids.iter().enumerate() {
            if !valid_id(id) {
                return Err(RecordingError::InvalidReference { index });
            }
            if !seen.insert(id) {
                return Err(RecordingError::DuplicateReference { index });
            }
        }
        Ok(binding)
    }
    pub fn owner(&self) -> &MemoryOwnerBinding {
        &self.owner
    }
    pub fn page_digest(&self) -> &str {
        &self.page_digest
    }
    pub fn observation_ids(&self) -> &[String] {
        &self.observation_ids
    }
}
#[derive(Serialize)]
pub struct OwnerReflectorDraft {
    content: DraftContent,
    observation_indices: Vec<usize>,
}
impl OwnerReflectorDraft {
    pub fn content(&self) -> &DraftContent {
        &self.content
    }
    pub fn observation_indices(&self) -> &[usize] {
        &self.observation_indices
    }
}
#[derive(Serialize)]
pub struct UnadmittedOwnerReflectorBatch {
    binding: OwnerReflectorBinding,
    drafts: Vec<OwnerReflectorDraft>,
}
impl UnadmittedOwnerReflectorBatch {
    pub fn binding(&self) -> &OwnerReflectorBinding {
        &self.binding
    }
    pub fn drafts(&self) -> &[OwnerReflectorDraft] {
        &self.drafts
    }
}
#[derive(Debug)]
pub enum OwnerReflectorFinishOutcome {
    Draft(UnadmittedOwnerReflectorBatch),
    NoSubmission,
    Rejected,
    Incomplete,
    CannotFit,
    Withheld(TerminalStatus),
}
pub struct OwnerReflectorRecorder {
    binding: OwnerReflectorBinding,
    slot: Slot<UnadmittedOwnerReflectorBatch>,
}
redacted_debug!(
    OwnerReflectorBinding,
    OwnerReflectorDraft,
    UnadmittedOwnerReflectorBatch,
    OwnerReflectorRecorder
);
impl OwnerReflectorRecorder {
    pub(crate) fn new(binding: OwnerReflectorBinding) -> Self {
        Self {
            binding,
            slot: Slot::NoSubmission,
        }
    }
    pub fn binding(&self) -> &OwnerReflectorBinding {
        &self.binding
    }
    pub fn preflight(&self, ids: &[&str]) -> Result<()> {
        resolve(&self.binding, ids).map(|_| ())
    }
    pub fn submit(&mut self, json: &str) -> Result<SubmissionStatus> {
        self.slot = Slot::Rejected;
        let binding = &self.binding;
        let submission = prepare_submission(json, Stage::Reflector, |ids| resolve(binding, ids))?;
        self.slot.replace(submission, |records| {
            let drafts = records
                .into_iter()
                .map(|r| OwnerReflectorDraft {
                    content: r.content,
                    observation_indices: r.references,
                })
                .collect::<Vec<_>>();
            // Measure the exact expanded output before cloning captured bindings.
            #[derive(Serialize)]
            struct View<'a> {
                binding: &'a OwnerReflectorBinding,
                drafts: &'a [OwnerReflectorDraft],
            }
            bounded(&View {
                binding,
                drafts: &drafts,
            })?;
            Ok(UnadmittedOwnerReflectorBatch {
                binding: binding.clone(),
                drafts,
            })
        })
    }
    /// No replacement binding can be supplied at finish.
    pub fn finish(self, terminal: TerminalStatus) -> OwnerReflectorFinishOutcome {
        if terminal != TerminalStatus::Clean {
            return OwnerReflectorFinishOutcome::Withheld(terminal);
        }
        match self.slot {
            Slot::NoSubmission => OwnerReflectorFinishOutcome::NoSubmission,
            Slot::Rejected => OwnerReflectorFinishOutcome::Rejected,
            Slot::Incomplete => OwnerReflectorFinishOutcome::Incomplete,
            Slot::CannotFit => OwnerReflectorFinishOutcome::CannotFit,
            Slot::Draft(batch) => OwnerReflectorFinishOutcome::Draft(batch),
        }
    }
}
fn resolve(binding: &OwnerReflectorBinding, ids: &[&str]) -> Result<Vec<usize>> {
    if ids.len() > MAX_REFERENCES {
        return Err(RecordingError::TooLarge);
    }
    let mut seen = HashSet::new();
    ids.iter()
        .enumerate()
        .map(|(index, id)| {
            check_citation_id(&mut seen, id, index)?;
            binding
                .observation_ids
                .iter()
                .position(|known| known == id)
                .ok_or(RecordingError::UnknownCitation { index })
        })
        .collect()
}
