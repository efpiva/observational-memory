//! Bounded operator metadata from one read snapshot. Never a body or work grant.
use super::*;
use crate::{membership::*, projection::*};

pub const MAX_INSPECTION_BYTES: usize = 64 * 1024;
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct InspectionStage {
    pub revision: u64,
    pub cursor: StageCursor,
    /// None means unexamined; Some(0) is a confirmed clean-empty result.
    pub last_record_count: Option<usize>,
}
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct InspectionMaintenance {
    pub id: String,
    pub revision: u64,
    pub trigger_digest: String,
    pub outcome: MaintenanceOutcome,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct InspectionSelection {
    pub head: ProjectionHead,
    pub checkpoint: ProcessingCheckpoint,
    pub renderer_version: String,
    pub estimator_version: String,
    pub ordering_version: String,
    pub emitted_bytes: usize,
    pub estimated_tokens: usize,
}
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct Inspection {
    pub scope: ScopeIdentity,
    pub revision: u64,
    pub checkpoint: ProcessingCheckpoint,
    pub captured_revision: u64,
    pub observer: InspectionStage,
    pub reflector: InspectionStage,
    pub active_observations: usize,
    pub active_reflections: usize,
    pub observation_maintenance: Option<InspectionMaintenance>,
    pub reflection_maintenance: Option<InspectionMaintenance>,
    pub selected: Option<InspectionSelection>,
}
fn stage(p: StageProgress) -> InspectionStage {
    InspectionStage {
        revision: p.revision,
        cursor: p.cursor,
        last_record_count: p.last_result.map(|r| r.record_ids.len()),
    }
}
impl MemoryStore {
    pub fn read_inspection(&self) -> Result<Inspection> {
        self.require_managed()?;
        let tx = self.connection.unchecked_transaction()?;
        runtime::check_scope(&tx, &self.scope, true)?;
        let revision = revision(&tx, &self.scope_key)?;
        let checkpoint = runtime::read_checkpoint(&tx, &self.scope_key)?;
        let observer =
            progress::read_progress(&tx, &self.scope_key, checkpoint.start, Stage::Observer)?;
        let reflector =
            progress::read_progress(&tx, &self.scope_key, checkpoint.start, Stage::Reflector)?;
        if observer.cursor
            != (StageCursor::Observer {
                captured_revision: checkpoint.current,
            })
        {
            return Err(StoreError::InvalidStoredData);
        }
        // Scalar metadata only: no admission payload or captured messages are selected.
        let captured_revision: u64 = tx.query_row("SELECT coalesce(max(recorded_revision),0) FROM admission_targets WHERE scope=?1 AND capture_format IS NOT NULL AND messages_json IS NOT NULL", [&self.scope_key], |r| r.get(0))?;
        if captured_revision > revision
            || checkpoint.current > captured_revision.max(checkpoint.start)
        {
            return Err(StoreError::InvalidStoredData);
        }
        let mut work = exact_read::Work::with_limit(&self.scope_key, MAX_MEMBERSHIP_WORK_BYTES)?;
        let snapshot = membership::snapshot(
            &tx,
            &self.scope_key,
            &self.scope,
            checkpoint.start,
            revision,
            &mut work,
        )?;
        let mut maintenance = |kind| -> Result<Option<InspectionMaintenance>> {
            Ok(membership::latest_progress(
                &tx,
                &self.scope_key,
                checkpoint.start,
                kind,
                &mut work,
            )?
            .map(|p| InspectionMaintenance {
                id: p.attempt.id,
                revision: p.attempt.revision,
                trigger_digest: p.attempt.trigger_digest,
                outcome: p.outcome,
            }))
        };
        let observation_maintenance = maintenance(RecordKind::Observation)?;
        let reflection_maintenance = maintenance(RecordKind::Reflection)?;
        let selected = projection::selected(&tx, &self.scope_key, &self.scope, checkpoint.start)?
            .map(|s| {
                let m = s.manifest;
                InspectionSelection {
                    head: s.head,
                    checkpoint: m.state.checkpoint,
                    renderer_version: m.rendering.renderer_version,
                    estimator_version: m.rendering.estimator_version,
                    ordering_version: m.rendering.ordering_version,
                    emitted_bytes: m.rendering.emitted_bytes,
                    estimated_tokens: m.rendering.estimated_tokens,
                }
            });
        let result = Inspection {
            scope: self.scope.clone(),
            revision,
            checkpoint,
            captured_revision,
            observer: stage(observer),
            reflector: stage(reflector),
            active_observations: snapshot
                .active
                .iter()
                .filter(|r| r.header.kind == RecordKind::Observation)
                .count(),
            active_reflections: snapshot
                .active
                .iter()
                .filter(|r| r.header.kind == RecordKind::Reflection)
                .count(),
            observation_maintenance,
            reflection_maintenance,
            selected,
        };
        encoded_size(&result, MAX_INSPECTION_BYTES)?;
        tx.commit()?;
        Ok(result)
    }
}
