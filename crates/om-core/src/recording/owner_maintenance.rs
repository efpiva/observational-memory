//! Invocation-owned exact-read assertions for installed owner maintenance.
//! No database, durable examination, disclosure or publication authority.
use super::{maintenance::*, *};
use crate::{
    membership::{MembershipState, RemovalReason},
    memory_render::{
        owner::validate_owner_full_read, CapturedOwnerMemoryIdentity, MemoryRenderError,
        MAX_MEMORY_RENDER_BYTES,
    },
    store::{BoundOwnerRecord, OwnerRecordMembership, PositionedOwnerRecord},
};

#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct OwnerMaintenanceBinding {
    identity: CapturedOwnerMemoryIdentity,
    kind: RecordKind,
}
impl OwnerMaintenanceBinding {
    pub fn identity(&self) -> &CapturedOwnerMemoryIdentity {
        &self.identity
    }
    pub fn kind(&self) -> RecordKind {
        self.kind
    }
}
/// Compact exact immutable header/position/body commitment plus membership at this cut.
/// Resolve it through the adapter's controlled exact-read table, not a source scope.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct OwnerFullReadReference {
    id: String,
    kind: RecordKind,
    birth_window: MemoryWindowId,
    created_revision: u64,
    append_ordinal: usize,
    integrity_digest: String,
    position_digest: String,
    // Active membership is already committed by the complete snapshot. Inactive
    // reads additionally commit the verified event, so repeated reads cannot
    // substitute a different removal at the same frozen identity.
    membership_event_digest: Option<String>,
    state: MembershipState,
}
impl OwnerFullReadReference {
    fn from_position(p: &PositionedOwnerRecord, state: MembershipState) -> Self {
        Self {
            id: p.header.id.clone(),
            kind: p.header.kind,
            birth_window: p.header.birth_window,
            created_revision: p.header.created_revision,
            append_ordinal: p.header.append_ordinal,
            integrity_digest: p.header.integrity_digest.clone(),
            position_digest: p.position_digest.clone(),
            membership_event_digest: None,
            state,
        }
    }
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn kind(&self) -> RecordKind {
        self.kind
    }
    pub fn state(&self) -> &MembershipState {
        &self.state
    }
    pub fn birth_window(&self) -> MemoryWindowId {
        self.birth_window
    }
    pub fn created_revision(&self) -> u64 {
        self.created_revision
    }
    pub fn append_ordinal(&self) -> usize {
        self.append_ordinal
    }
    pub fn integrity_digest(&self) -> &str {
        &self.integrity_digest
    }
    pub fn position_digest(&self) -> &str {
        &self.position_digest
    }
    pub fn membership_event_digest(&self) -> Option<&str> {
        self.membership_event_digest.as_deref()
    }
    fn coordinate(&self) -> (u64, usize) {
        (self.created_revision, self.append_ordinal)
    }
}
impl MaintenanceReference for OwnerFullReadReference {
    fn id(&self) -> &str {
        self.id()
    }
    fn state(&self) -> &MembershipState {
        self.state()
    }
}
/// Trusted full-body path only. Search hits and orientation cannot construct a
/// registered reference without the exact positioned membership and bound body.
pub struct OwnerFullReadInput<'a> {
    pub identity: &'a CapturedOwnerMemoryIdentity,
    pub membership: &'a OwnerRecordMembership,
    pub body: &'a BoundOwnerRecord,
}
#[derive(Serialize)]
pub struct OwnerMaintenanceAddition {
    local_key: String,
    content: DraftContent,
    parents: Vec<OwnerFullReadReference>,
}
impl OwnerMaintenanceAddition {
    pub fn local_key(&self) -> &str {
        &self.local_key
    }
    pub fn content(&self) -> &DraftContent {
        &self.content
    }
    pub fn parents(&self) -> &[OwnerFullReadReference] {
        &self.parents
    }
}

#[derive(Serialize)]
pub enum OwnerReplacement {
    Existing { reference: OwnerFullReadReference },
    Addition { local_key: String },
}
#[derive(Serialize)]
pub enum OwnerDraftAction {
    Remove {
        reason: RemovalReason,
        rationale: String,
        replacements: Vec<OwnerReplacement>,
    },
    Restore {
        rationale: String,
    },
}
#[derive(Serialize)]
pub struct OwnerMaintenanceChange {
    target: OwnerFullReadReference,
    action: OwnerDraftAction,
}
impl OwnerMaintenanceChange {
    pub fn target(&self) -> &OwnerFullReadReference {
        &self.target
    }
    pub fn action(&self) -> &OwnerDraftAction {
        &self.action
    }
}

#[derive(Serialize)]
pub struct UnadmittedOwnerMaintenanceBatch {
    binding: OwnerMaintenanceBinding,
    additions: Vec<OwnerMaintenanceAddition>,
    changes: Vec<OwnerMaintenanceChange>,
}
impl UnadmittedOwnerMaintenanceBatch {
    pub fn binding(&self) -> &OwnerMaintenanceBinding {
        &self.binding
    }
    pub fn additions(&self) -> &[OwnerMaintenanceAddition] {
        &self.additions
    }
    pub fn changes(&self) -> &[OwnerMaintenanceChange] {
        &self.changes
    }
}
#[derive(Debug)]
pub enum OwnerMaintenanceFinishOutcome {
    Draft(UnadmittedOwnerMaintenanceBatch),
    NoSubmission,
    Rejected,
    Incomplete,
    CannotFit,
    Withheld(TerminalStatus),
}
pub struct OwnerMaintenanceRecorder {
    binding: OwnerMaintenanceBinding,
    // All active immutable commitments, including noncitable orientation/omitted
    // records. Never retain their bodies or lineage graphs, or promote them to reads.
    active: Vec<OwnerFullReadReference>,
    references: Vec<OwnerFullReadReference>,
    slot: Slot<UnadmittedOwnerMaintenanceBatch>,
}
redacted_debug!(
    OwnerMaintenanceBinding,
    OwnerFullReadReference,
    OwnerFullReadInput<'_>,
    UnadmittedOwnerMaintenanceBatch,
    OwnerMaintenanceRecorder,
    OwnerMaintenanceAddition,
    OwnerReplacement,
    OwnerDraftAction,
    OwnerMaintenanceChange
);
impl OwnerMaintenanceRecorder {
    /// Candidate construction has already verified the complete owner input.
    pub(crate) fn new(
        identity: CapturedOwnerMemoryIdentity,
        kind: RecordKind,
        active: &[PositionedOwnerRecord],
        selected_ids: &[&str],
    ) -> Result<Self> {
        let binding = OwnerMaintenanceBinding { identity, kind };
        bounded(&binding)?;
        let active = active
            .iter()
            .map(|p| OwnerFullReadReference::from_position(p, MembershipState::Active))
            .collect::<Vec<_>>();
        let mut references = Vec::new();
        for (index, id) in selected_ids.iter().enumerate() {
            let r = active
                .iter()
                .find(|r| r.id() == *id && r.kind() == kind)
                .ok_or(RecordingError::InvalidReference { index })?;
            references.push(r);
        }
        if references.len() > MAX_REFERENCES {
            return Err(RecordingError::TooLarge);
        }
        bounded(&(&binding, &references))?;
        let references = references.into_iter().cloned().collect();
        Ok(Self {
            binding,
            active,
            references,
            slot: Slot::NoSubmission,
        })
    }
    pub fn binding(&self) -> &OwnerMaintenanceBinding {
        &self.binding
    }
    pub fn references(&self) -> &[OwnerFullReadReference] {
        &self.references
    }
    /// Atomic, invocation-local registration of exact reads. The supplied identity
    /// is fixed by the trusted adapter, never selected by model tool arguments.
    pub fn register_full_reads(&mut self, reads: &[OwnerFullReadInput<'_>]) -> Result<()> {
        let result = self.check_registration(reads);
        match result {
            Ok(new) => {
                self.references.extend(new);
                Ok(())
            }
            Err(e) => {
                self.slot = Slot::Rejected;
                Err(e)
            }
        }
    }
    fn check_registration(
        &self,
        reads: &[OwnerFullReadInput<'_>],
    ) -> Result<Vec<OwnerFullReadReference>> {
        if reads.len() > MAX_REFERENCES {
            return Err(RecordingError::TooLarge);
        }
        // Bound before body verification or any header/position cloning.
        for r in reads {
            if r.body.record.text.len() > crate::store::MAX_APPEND_TEXT_BYTES {
                return Err(RecordingError::TooLarge);
            }
        }
        let view = reads
            .iter()
            .map(|r| (r.identity, r.membership, r.body))
            .collect::<Vec<_>>();
        crate::store::encoded_size(&view, MAX_MEMORY_RENDER_BYTES)
            .map_err(|_| RecordingError::TooLarge)?;
        let mut seen = HashSet::new();
        let mut new: Vec<OwnerFullReadReference> = Vec::new();
        for (index, r) in reads.iter().enumerate() {
            if r.identity != &self.binding.identity {
                return Err(RecordingError::ForeignScope { index });
            }
            if r.membership.record.header.kind != self.binding.kind {
                return Err(RecordingError::WrongKind { index });
            }
            validate_owner_full_read(r.identity, r.membership, r.body).map_err(|e| match e {
                MemoryRenderError::LimitExceeded => RecordingError::TooLarge,
                _ => RecordingError::InvalidReference { index },
            })?;
            if r.body.record.metadata.proposed_classification != Classification::NotConfigured
                || r.body.record.metadata.admitted_classification != Classification::NotConfigured
            {
                return Err(RecordingError::InvalidReference { index });
            }
            let mut reference = OwnerFullReadReference::from_position(
                &r.membership.record,
                r.membership.state.clone(),
            );
            if reference.state != MembershipState::Active {
                use sha2::{Digest, Sha256};
                // The aggregate read bound and canonical membership validator ran
                // before encoding the event. Never retain its rationale/lineage.
                let event = serde_json::to_vec(&r.membership.event)
                    .map_err(|_| RecordingError::InvalidReference { index })?;
                reference.membership_event_digest = Some(format!(
                    "{:x}",
                    Sha256::new()
                        .chain_update(b"om-owner-maintenance-read-event-v1\0")
                        .chain_update(event)
                        .finalize()
                ));
            }
            if !seen.insert(reference.id.clone()) {
                return Err(RecordingError::DuplicateReference { index });
            }
            if let Some(active) = self.active.iter().find(|a| a.id == reference.id) {
                if active != &reference {
                    return Err(RecordingError::InvalidReference { index });
                }
            } else if reference.state == MembershipState::Active {
                return Err(RecordingError::InvalidReference { index });
            }
            if self
                .active
                .iter()
                .chain(&self.references)
                .chain(&new)
                .any(|a| a.coordinate() == reference.coordinate() && a.id != reference.id)
            {
                return Err(RecordingError::InvalidReference { index });
            }
            if let Some(prior) = self.references.iter().find(|a| a.id == reference.id) {
                if prior != &reference {
                    return Err(RecordingError::InvalidReference { index });
                }
            } else {
                new.push(reference);
            }
        }
        if self.references.len() + new.len() > MAX_REFERENCES {
            return Err(RecordingError::TooLarge);
        }
        let prospective = self.references.iter().chain(&new).collect::<Vec<_>>();
        bounded(&(&self.binding, prospective))?;
        Ok(new)
    }
    pub fn preflight(&self, ids: &[&str]) -> Result<()> {
        resolve(&self.references, ids).map(|_| ())
    }
    pub fn submit(&mut self, json: &str) -> Result<MaintenanceSubmissionStatus> {
        self.slot = Slot::Rejected;
        let resolved = match prepare_maintenance_submission(json, &self.references)? {
            PreparedMaintenance::Incomplete => {
                self.slot = Slot::Incomplete;
                return Ok(MaintenanceSubmissionStatus::Incomplete);
            }
            PreparedMaintenance::CannotFit => {
                self.slot = Slot::CannotFit;
                return Ok(MaintenanceSubmissionStatus::CannotFit);
            }
            PreparedMaintenance::Complete(resolved) => resolved,
        };
        #[derive(Serialize)]
        struct View<'a, R> {
            binding: &'a OwnerMaintenanceBinding,
            #[serde(flatten)]
            resolved: &'a ResolvedMaintenance<'a, R>,
        }
        // The exact expanded output is measured before cloning repeated references.
        bounded(&View {
            binding: &self.binding,
            resolved: &resolved,
        })?;
        // Only bounded, fully resolved proposals may clone repeated captured references.
        let additions = resolved
            .additions
            .into_iter()
            .map(|a| OwnerMaintenanceAddition {
                local_key: a.local_key,
                content: a.content,
                parents: a.parents.into_iter().cloned().collect(),
            })
            .collect::<Vec<_>>();
        let changes = resolved
            .changes
            .into_iter()
            .map(|c| OwnerMaintenanceChange {
                target: c.target.clone(),
                action: match c.action {
                    ActionView::Restore { rationale } => OwnerDraftAction::Restore { rationale },
                    ActionView::Remove {
                        reason,
                        rationale,
                        replacements,
                    } => OwnerDraftAction::Remove {
                        reason,
                        rationale,
                        replacements: replacements
                            .into_iter()
                            .map(|r| match r {
                                ReplacementView::Existing { reference } => {
                                    OwnerReplacement::Existing {
                                        reference: reference.clone(),
                                    }
                                }
                                ReplacementView::Addition { local_key } => {
                                    OwnerReplacement::Addition { local_key }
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
        self.slot = Slot::Draft(UnadmittedOwnerMaintenanceBatch {
            binding: self.binding.clone(),
            additions,
            changes,
        });
        Ok(status)
    }
    pub fn finish(self, terminal: TerminalStatus) -> OwnerMaintenanceFinishOutcome {
        if terminal != TerminalStatus::Clean {
            return OwnerMaintenanceFinishOutcome::Withheld(terminal);
        }
        match self.slot {
            Slot::NoSubmission => OwnerMaintenanceFinishOutcome::NoSubmission,
            Slot::Rejected => OwnerMaintenanceFinishOutcome::Rejected,
            Slot::Incomplete => OwnerMaintenanceFinishOutcome::Incomplete,
            Slot::CannotFit => OwnerMaintenanceFinishOutcome::CannotFit,
            Slot::Draft(batch) => OwnerMaintenanceFinishOutcome::Draft(batch),
        }
    }
}
