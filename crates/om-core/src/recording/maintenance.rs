//! Unadmitted maintenance drafts. Full reads are trusted-caller assertions, not read proof.
//! No store, policy, identity allocation or publication authority is supplied here.

use super::*;
use crate::membership::{MembershipState, RemovalReason};

pub const MAX_RATIONALE_BYTES: usize = 4096;

/// Supplied only by the caller's controlled full-read path, never by model JSON.
#[derive(Serialize)]
pub struct FullReadInput<'a> {
    pub scope: &'a ScopeIdentity,
    pub id: &'a str,
    pub kind: RecordKind,
    pub state: &'a MembershipState,
}

#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct FullReadReference {
    memory: MemoryReference,
    state: MembershipState,
}
impl FullReadReference {
    pub fn scope(&self) -> &ScopeIdentity {
        self.memory.scope()
    }
    pub fn id(&self) -> &str {
        self.memory.id()
    }
    pub fn kind(&self) -> RecordKind {
        self.memory.kind()
    }
    pub fn state(&self) -> &MembershipState {
        &self.state
    }
}

#[derive(Serialize)]
pub struct MaintenanceAddition {
    local_key: String,
    content: DraftContent,
    parents: Vec<FullReadReference>,
}
impl MaintenanceAddition {
    pub fn local_key(&self) -> &str {
        &self.local_key
    }
    pub fn content(&self) -> &DraftContent {
        &self.content
    }
    pub fn parents(&self) -> &[FullReadReference] {
        &self.parents
    }
}

#[derive(Serialize)]
pub enum Replacement {
    Existing { reference: FullReadReference },
    Addition { local_key: String },
}
#[derive(Serialize)]
pub enum DraftAction {
    Remove {
        reason: RemovalReason,
        rationale: String,
        replacements: Vec<Replacement>,
    },
    Restore {
        rationale: String,
    },
}
#[derive(Serialize)]
pub struct MaintenanceChange {
    target: FullReadReference,
    action: DraftAction,
}
impl MaintenanceChange {
    pub fn target(&self) -> &FullReadReference {
        &self.target
    }
    pub fn action(&self) -> &DraftAction {
        &self.action
    }
}

/// Protected construction, with no conversion into admitted records or proposals.
#[derive(Serialize)]
pub struct MaintenanceDraftBatch {
    scope: ScopeIdentity,
    kind: RecordKind,
    additions: Vec<MaintenanceAddition>,
    changes: Vec<MaintenanceChange>,
}
impl MaintenanceDraftBatch {
    pub fn scope(&self) -> &ScopeIdentity {
        &self.scope
    }
    pub fn kind(&self) -> RecordKind {
        self.kind
    }
    pub fn additions(&self) -> &[MaintenanceAddition] {
        &self.additions
    }
    pub fn changes(&self) -> &[MaintenanceChange] {
        &self.changes
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MaintenanceSubmissionStatus {
    Complete { additions: usize, changes: usize },
    Incomplete,
    CannotFit,
}
#[derive(Debug)]
pub enum MaintenanceFinishOutcome {
    Draft(MaintenanceDraftBatch),
    NoSubmission,
    Rejected,
    Incomplete,
    CannotFit,
    Withheld(TerminalStatus),
}
enum MaintenanceSlot {
    NoSubmission,
    Rejected,
    Incomplete,
    CannotFit,
    Draft(MaintenanceDraftBatch),
}
pub struct MaintenanceDraftRecorder {
    scope: ScopeIdentity,
    kind: RecordKind,
    references: Vec<FullReadReference>,
    slot: MaintenanceSlot,
}
redacted_debug!(
    FullReadInput<'_>,
    FullReadReference,
    MaintenanceAddition,
    Replacement,
    DraftAction,
    MaintenanceChange,
    MaintenanceDraftBatch,
    MaintenanceDraftRecorder
);

pub(super) trait MaintenanceReference {
    fn id(&self) -> &str;
    fn state(&self) -> &MembershipState;
}
impl MaintenanceReference for FullReadReference {
    fn id(&self) -> &str {
        self.id()
    }
    fn state(&self) -> &MembershipState {
        self.state()
    }
}

impl MaintenanceDraftRecorder {
    pub fn new(
        scope: &ScopeIdentity,
        kind: RecordKind,
        full_reads: &[FullReadInput<'_>],
    ) -> Result<Self> {
        scope_key(scope).map_err(|_| RecordingError::InvalidScope)?;
        let mut recorder = Self {
            scope: scope.clone(),
            kind,
            references: Vec::new(),
            slot: MaintenanceSlot::NoSubmission,
        };
        recorder.register_full_reads(full_reads)?;
        Ok(recorder)
    }

    /// Atomic registration, not a delivered-input ledger or evidence of examination.
    pub fn register_full_reads(&mut self, full_reads: &[FullReadInput<'_>]) -> Result<()> {
        let result = self.check_registration(full_reads);
        let new_reads = match result {
            Ok(new_reads) => new_reads,
            Err(error) => {
                self.slot = MaintenanceSlot::Rejected;
                return Err(error);
            }
        };
        self.references
            .extend(new_reads.into_iter().map(|r| FullReadReference {
                memory: MemoryReference {
                    scope: r.scope.clone(),
                    id: r.id.into(),
                    kind: r.kind,
                },
                state: r.state.clone(),
            }));
        Ok(())
    }

    fn check_registration<'a, 'b>(
        &self,
        full_reads: &'a [FullReadInput<'b>],
    ) -> Result<Vec<&'a FullReadInput<'b>>> {
        if full_reads.len() > MAX_REFERENCES {
            return Err(RecordingError::TooLarge);
        }
        let mut seen = HashSet::new();
        let mut new_reads = Vec::new();
        for (index, r) in full_reads.iter().enumerate() {
            if r.scope != &self.scope {
                return Err(RecordingError::ForeignScope { index });
            }
            if r.kind != self.kind {
                return Err(RecordingError::WrongKind { index });
            }
            if !valid_id(r.id) || matches!(r.state, MembershipState::NotYetInWindow) {
                return Err(RecordingError::InvalidReference { index });
            }
            if !seen.insert(r.id) {
                return Err(RecordingError::DuplicateReference { index });
            }
            if let Some(prior) = self.references.iter().find(|prior| prior.id() == r.id) {
                if prior.state() != r.state {
                    return Err(RecordingError::InvalidReference { index });
                }
            } else {
                new_reads.push(r);
            }
        }
        if self.references.len() + new_reads.len() > MAX_REFERENCES {
            return Err(RecordingError::TooLarge);
        }
        // Use the exact owned-reference shape, before cloning any new scoped assertions.
        let mut prospective = self
            .references
            .iter()
            .map(ReferenceView::from)
            .collect::<Vec<_>>();
        prospective.extend(new_reads.iter().map(|r| ReferenceView {
            memory: MemoryView {
                scope: r.scope,
                id: r.id,
                kind: r.kind,
            },
            state: r.state,
        }));
        bounded(&(&self.scope, self.kind, prospective))?;
        Ok(new_reads)
    }

    /// Read-only, ordered resolution; does not constrain later submissions or consume reads.
    pub fn preflight(&self, ids: &[&str]) -> Result<()> {
        self.resolve(ids).map(|_| ())
    }

    fn resolve(&self, ids: &[&str]) -> Result<Vec<&FullReadReference>> {
        resolve(&self.references, ids)
    }

    pub fn submit(&mut self, json: &str) -> Result<MaintenanceSubmissionStatus> {
        self.slot = MaintenanceSlot::Rejected;
        let prepared = prepare_maintenance_submission(json, &self.references)?;
        let resolved = match prepared {
            PreparedMaintenance::Incomplete => {
                self.slot = MaintenanceSlot::Incomplete;
                return Ok(MaintenanceSubmissionStatus::Incomplete);
            }
            PreparedMaintenance::CannotFit => {
                self.slot = MaintenanceSlot::CannotFit;
                return Ok(MaintenanceSubmissionStatus::CannotFit);
            }
            PreparedMaintenance::Complete(resolved) => resolved,
        };
        let ResolvedMaintenance {
            additions: resolved_additions,
            changes: resolved_changes,
        } = resolved;
        bounded(&MaintenanceBatchView {
            scope: &self.scope,
            kind: self.kind,
            additions: &resolved_additions,
            changes: &resolved_changes,
        })?;
        // Only bounded, fully resolved proposals may clone repeated captured references.
        let additions = resolved_additions
            .into_iter()
            .map(|a| MaintenanceAddition {
                local_key: a.local_key,
                content: a.content,
                parents: a.parents.into_iter().cloned().collect(),
            })
            .collect::<Vec<_>>();
        let changes = resolved_changes
            .into_iter()
            .map(|c| MaintenanceChange {
                target: c.target.clone(),
                action: match c.action {
                    ActionView::Restore { rationale } => DraftAction::Restore { rationale },
                    ActionView::Remove {
                        reason,
                        rationale,
                        replacements,
                    } => DraftAction::Remove {
                        reason,
                        rationale,
                        replacements: replacements
                            .into_iter()
                            .map(|r| match r {
                                ReplacementView::Existing { reference } => Replacement::Existing {
                                    reference: reference.clone(),
                                },
                                ReplacementView::Addition { local_key } => {
                                    Replacement::Addition { local_key }
                                }
                            })
                            .collect(),
                    },
                },
            })
            .collect::<Vec<_>>();
        let status = MaintenanceSubmissionStatus::Complete {
            additions: additions.len(),
            changes: changes.len(),
        };
        self.slot = MaintenanceSlot::Draft(MaintenanceDraftBatch {
            scope: self.scope.clone(),
            kind: self.kind,
            additions,
            changes,
        });
        Ok(status)
    }

    pub fn finish(self, terminal: TerminalStatus) -> MaintenanceFinishOutcome {
        if terminal != TerminalStatus::Clean {
            return MaintenanceFinishOutcome::Withheld(terminal);
        }
        match self.slot {
            MaintenanceSlot::NoSubmission => MaintenanceFinishOutcome::NoSubmission,
            MaintenanceSlot::Rejected => MaintenanceFinishOutcome::Rejected,
            MaintenanceSlot::Incomplete => MaintenanceFinishOutcome::Incomplete,
            MaintenanceSlot::CannotFit => MaintenanceFinishOutcome::CannotFit,
            MaintenanceSlot::Draft(batch) => MaintenanceFinishOutcome::Draft(batch),
        }
    }
}

fn valid_rationale(rationale: &str) -> bool {
    !rationale.trim().is_empty() && rationale.len() <= MAX_RATIONALE_BYTES
}

#[derive(Serialize)]
struct MemoryView<'a> {
    scope: &'a ScopeIdentity,
    id: &'a str,
    kind: RecordKind,
}
#[derive(Serialize)]
struct ReferenceView<'a> {
    memory: MemoryView<'a>,
    state: &'a MembershipState,
}
impl<'a> From<&'a FullReadReference> for ReferenceView<'a> {
    fn from(r: &'a FullReadReference) -> Self {
        Self {
            memory: MemoryView {
                scope: r.scope(),
                id: r.id(),
                kind: r.kind(),
            },
            state: r.state(),
        }
    }
}
#[derive(Serialize)]
pub(super) struct AdditionView<'a, R> {
    pub local_key: String,
    pub content: DraftContent,
    pub parents: Vec<&'a R>,
}
#[derive(Serialize)]
pub(super) enum ReplacementView<'a, R> {
    Existing { reference: &'a R },
    Addition { local_key: String },
}
#[derive(Serialize)]
pub(super) enum ActionView<'a, R> {
    Remove {
        reason: RemovalReason,
        rationale: String,
        replacements: Vec<ReplacementView<'a, R>>,
    },
    Restore {
        rationale: String,
    },
}
#[derive(Serialize)]
pub(super) struct ChangeView<'a, R> {
    pub target: &'a R,
    pub action: ActionView<'a, R>,
}
#[derive(Serialize)]
struct MaintenanceBatchView<'a> {
    scope: &'a ScopeIdentity,
    kind: RecordKind,
    additions: &'a [AdditionView<'a, FullReadReference>],
    changes: &'a [ChangeView<'a, FullReadReference>],
}

#[derive(Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case", deny_unknown_fields)]
enum MaintenanceWire {
    Complete {
        additions: Vec<AdditionWire>,
        changes: Vec<ChangeWire>,
    },
    Incomplete {},
    CannotFit {},
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AdditionWire {
    local_key: String,
    text: String,
    importance: WireImportance,
    proposed_classification: WireClassification,
    parent_ids: Vec<String>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ChangeWire {
    record_id: String,
    action: ActionWire,
}
#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum ActionWire {
    Remove {
        reason: RemovalReason,
        rationale: String,
        replacements: Vec<ReplacementWire>,
    },
    Restore {
        rationale: String,
    },
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum ReplacementWire {
    Existing {
        id: String,
    },
    Addition {
        #[serde(rename = "localKey")]
        local_key: String,
    },
}

// One strict model grammar and structural resolver for legacy scopes and installed owners.
#[derive(Serialize)]
pub(super) struct ResolvedMaintenance<'a, R> {
    pub additions: Vec<AdditionView<'a, R>>,
    pub changes: Vec<ChangeView<'a, R>>,
}
pub(super) enum PreparedMaintenance<'a, R> {
    Complete(ResolvedMaintenance<'a, R>),
    Incomplete,
    CannotFit,
}
fn resolve_one<'a, R: MaintenanceReference>(
    references: &'a [R],
    id: &str,
    index: usize,
) -> Result<&'a R> {
    if !valid_id(id) {
        return Err(RecordingError::InvalidCitation { index });
    }
    references
        .iter()
        .find(|r| r.id() == id)
        .ok_or(RecordingError::UnknownCitation { index })
}
pub(super) fn resolve<'a, R: MaintenanceReference>(
    references: &'a [R],
    ids: &[&str],
) -> Result<Vec<&'a R>> {
    if ids.len() > MAX_REFERENCES {
        return Err(RecordingError::TooLarge);
    }
    let mut seen = HashSet::new();
    ids.iter()
        .enumerate()
        .map(|(index, id)| {
            let reference = resolve_one(references, id, index)?;
            if !seen.insert(*id) {
                return Err(RecordingError::DuplicateCitation { index });
            }
            Ok(reference)
        })
        .collect()
}
pub(super) fn prepare_maintenance_submission<'a, R: MaintenanceReference>(
    json: &str,
    references: &'a [R],
) -> Result<PreparedMaintenance<'a, R>> {
    if json.len() > MAX_ENCODED_BYTES {
        return Err(RecordingError::TooLarge);
    }
    let submission =
        serde_json::from_str::<MaintenanceWire>(json).map_err(|_| RecordingError::InvalidJson)?;
    let (additions, changes) = match submission {
        MaintenanceWire::Incomplete {} => {
            return Ok(PreparedMaintenance::Incomplete);
        }
        MaintenanceWire::CannotFit {} => {
            return Ok(PreparedMaintenance::CannotFit);
        }
        MaintenanceWire::Complete { additions, changes } => (additions, changes),
    };
    if additions.len() > MAX_DRAFTS || changes.len() > MAX_DRAFTS {
        return Err(RecordingError::TooLarge);
    }
    let mut keys = HashSet::new();
    let mut text_bytes = 0usize;
    let mut resolved_additions = Vec::new();
    for (index, addition) in additions.into_iter().enumerate() {
        text_bytes += addition.text.len();
        if text_bytes > MAX_TEXT_BYTES {
            return Err(RecordingError::TooLarge);
        }
        if !valid_id(&addition.local_key)
            || !keys.insert(addition.local_key.clone())
            || addition.text.trim().is_empty()
            || addition.parent_ids.len() < 2
        {
            return Err(RecordingError::InvalidDraft { index });
        }
        let classification = addition
            .proposed_classification
            .into_classification(index)?;
        let parents = resolve(
            references,
            &addition
                .parent_ids
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>(),
        )?;
        resolved_additions.push(AdditionView {
            local_key: addition.local_key,
            content: DraftContent {
                text: addition.text,
                importance: addition.importance.into(),
                proposed_classification: classification,
            },
            parents,
        });
    }
    let mut targets = HashSet::new();
    let mut resolved_changes = Vec::new();
    for (index, change) in changes.into_iter().enumerate() {
        let target = resolve_one(references, &change.record_id, index)?;
        if !targets.insert(change.record_id) {
            return Err(RecordingError::InvalidDraft { index });
        }
        let action = match change.action {
            ActionWire::Remove {
                reason,
                rationale,
                replacements,
            } => {
                if *target.state() != MembershipState::Active
                    || !valid_rationale(&rationale)
                    || (reason != RemovalReason::LowValue && replacements.is_empty())
                {
                    return Err(RecordingError::InvalidDraft { index });
                }
                if replacements.len() > MAX_REFERENCES {
                    return Err(RecordingError::TooLarge);
                }
                let mut seen = HashSet::new();
                let mut resolved = Vec::new();
                for (replacement_index, replacement) in replacements.into_iter().enumerate() {
                    let (is_existing, id) = match &replacement {
                        ReplacementWire::Existing { id } => (true, id.as_str()),
                        ReplacementWire::Addition { local_key } => (false, local_key.as_str()),
                    };
                    if !seen.insert((is_existing, id.to_owned())) {
                        return Err(RecordingError::DuplicateCitation {
                            index: replacement_index,
                        });
                    }
                    resolved.push(match replacement {
                        ReplacementWire::Existing { id } => {
                            let reference = resolve_one(references, &id, replacement_index)?;
                            if reference.id() == target.id() {
                                return Err(RecordingError::InvalidDraft { index });
                            }
                            ReplacementView::Existing { reference }
                        }
                        ReplacementWire::Addition { local_key } => {
                            if !keys.contains(&local_key) {
                                return Err(RecordingError::UnknownCitation {
                                    index: replacement_index,
                                });
                            }
                            ReplacementView::Addition { local_key }
                        }
                    });
                }
                ActionView::Remove {
                    reason,
                    rationale,
                    replacements: resolved,
                }
            }
            ActionWire::Restore { rationale } => {
                if !matches!(
                    target.state(),
                    MembershipState::Removed | MembershipState::ArchivedByReset
                ) || !valid_rationale(&rationale)
                {
                    return Err(RecordingError::InvalidDraft { index });
                }
                ActionView::Restore { rationale }
            }
        };
        resolved_changes.push(ChangeView { target, action });
    }
    Ok(PreparedMaintenance::Complete(ResolvedMaintenance {
        additions: resolved_additions,
        changes: resolved_changes,
    }))
}
