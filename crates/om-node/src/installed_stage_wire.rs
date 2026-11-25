//! Installed checkpoints only. Every operation is protected persistence, not authority.
use crate::{
    admission_read::ScopeWire,
    historical_store_wire::{self as historical, DescriptorIn},
    installed_intake_wire::{owner, BindingIn, OwnerIn},
    recording_wire::{source_out, SourceIn},
    runtime_store::{scope_value, stage_code},
    source_json::Bounded,
    stage_store_wire::{self as stage, Decimal, RecordIn},
};
use om_core::{records::*, store::*};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};
use std::path::Path;
type Result<T> = std::result::Result<T, &'static str>;
fn nullable<'de, D: Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> std::result::Result<Option<T>, D::Error> {
    Option::<T>::deserialize(d)
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Coordinate {
    revision: Decimal,
    ordinal: Decimal,
}
impl Coordinate {
    fn core(self) -> Result<CreationCoordinate> {
        Ok(CreationCoordinate {
            revision: self.revision.0,
            ordinal: usize::try_from(self.ordinal.0).map_err(|_| "INVALID_REQUEST")?,
        })
    }
}
fn coordinate(c: &CreationCoordinate) -> Value {
    json!({"revision":Decimal(c.revision),"ordinal":c.ordinal.to_string()})
}
#[derive(Deserialize)]
#[serde(rename_all = "lowercase")]
enum Kind {
    Observation,
    Reflection,
}
impl From<Kind> for RecordKind {
    fn from(k: Kind) -> Self {
        match k {
            Kind::Observation => Self::Observation,
            Kind::Reflection => Self::Reflection,
        }
    }
}
fn kind(k: RecordKind) -> &'static str {
    match k {
        RecordKind::Observation => "observation",
        RecordKind::Reflection => "reflection",
    }
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Origin {
    Accepted {
        delivery: stage::BindingIn,
    },
    #[serde(rename_all = "camelCase")]
    HistoricalEvent {
        import_id: String,
        snapshot_digest: String,
        ordinal: Decimal,
    },
    #[serde(rename_all = "camelCase")]
    HistoricalFragment {
        import_id: String,
        snapshot_digest: String,
        ordinal: Decimal,
        manifest_digest: String,
        fragment_index: Decimal,
    },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Terminal {
    scope: ScopeWire,
    source: SourceIn,
    origin: Origin,
}
impl Terminal {
    fn core(self) -> Result<TerminalSourceReference> {
        let source = self.source.into_core()?;
        let origin = match self.origin {
            Origin::Accepted { delivery } => {
                let b = delivery.core()?;
                if b.source != source {
                    return Err("INVALID_REQUEST");
                }
                TerminalSourceOrigin::Accepted { delivery: b.origin }
            }
            Origin::HistoricalEvent {
                import_id,
                snapshot_digest,
                ordinal,
            } => TerminalSourceOrigin::HistoricalEvent {
                import_id,
                snapshot_digest,
                ordinal: ordinal.0,
            },
            Origin::HistoricalFragment {
                import_id,
                snapshot_digest,
                ordinal,
                manifest_digest,
                fragment_index,
            } => TerminalSourceOrigin::HistoricalFragment {
                import_id,
                snapshot_digest,
                ordinal: ordinal.0,
                manifest_digest,
                fragment_index: usize::try_from(fragment_index.0).map_err(|_| "INVALID_REQUEST")?,
            },
        };
        Ok(TerminalSourceReference {
            scope: self.scope.into(),
            source,
            origin,
        })
    }
}
fn terminal(r: &TerminalSourceReference) -> Value {
    let origin = match &r.origin {
        TerminalSourceOrigin::Accepted { delivery } => {
            json!({"kind":"accepted","delivery":stage::binding(&AcceptedSourceBinding{source:r.source.clone(),origin:delivery.clone()})})
        }
        TerminalSourceOrigin::HistoricalEvent {
            import_id,
            snapshot_digest,
            ordinal,
        } => {
            json!({"kind":"historical_event","importId":import_id,"snapshotDigest":snapshot_digest,"ordinal":Decimal(*ordinal)})
        }
        TerminalSourceOrigin::HistoricalFragment {
            import_id,
            snapshot_digest,
            ordinal,
            manifest_digest,
            fragment_index,
        } => {
            json!({"kind":"historical_fragment","importId":import_id,"snapshotDigest":snapshot_digest,"ordinal":Decimal(*ordinal),"manifestDigest":manifest_digest,"fragmentIndex":fragment_index.to_string()})
        }
    };
    json!({"scope":scope_value(&r.scope),"source":source_out(&r.source),"origin":origin})
}
// The exact container codec reuses the established source/descriptor/plan lanes.
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum ContainerIn {
    Accepted {
        header: crate::runtime_store::SourceHeaderIn,
    },
    HistoricalEvent {
        descriptor: DescriptorIn,
        header: historical::SourceHeaderIn,
    },
    HistoricalFragment {
        descriptor: DescriptorIn,
        plan: crate::historical_fragment_wire::PlanIn,
    },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TerminalHeaderIn {
    reference: Terminal,
    container: ContainerIn,
}
impl TerminalHeaderIn {
    fn core(self) -> Result<TerminalSourceHeader> {
        let reference = self.reference.core()?;
        let container = match self.container {
            ContainerIn::Accepted { header } => TerminalSourceContainer::Accepted {
                header: header.core()?,
            },
            ContainerIn::HistoricalEvent { descriptor, header } => {
                TerminalSourceContainer::HistoricalEvent {
                    descriptor: descriptor.core(&reference.scope)?,
                    header: header.core()?,
                }
            }
            ContainerIn::HistoricalFragment { descriptor, plan } => {
                TerminalSourceContainer::HistoricalFragment {
                    descriptor: descriptor.core(&reference.scope)?,
                    plan: plan.core(&reference.scope)?,
                }
            }
        };
        Ok(TerminalSourceHeader {
            reference,
            container,
        })
    }
}
fn terminal_header(h: &TerminalSourceHeader) -> Value {
    let container = match &h.container {
        TerminalSourceContainer::Accepted { header } => {
            json!({"kind":"accepted","header":crate::runtime_store::source_header_value(header)})
        }
        TerminalSourceContainer::HistoricalEvent { descriptor, header } => {
            json!({"kind":"historical_event","descriptor":historical::descriptor(descriptor),"header":historical::source_header(header)})
        }
        TerminalSourceContainer::HistoricalFragment { descriptor, plan } => {
            json!({"kind":"historical_fragment","descriptor":historical::descriptor(descriptor),"plan":crate::historical_fragment_wire::plan(plan)})
        }
    };
    json!({"reference":terminal(&h.reference),"container":container})
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Edge {
    Terminal {
        reference: Terminal,
    },
    #[serde(rename_all = "camelCase")]
    Memory {
        id: String,
        record_kind: Kind,
        created_revision: Decimal,
        append_ordinal: Decimal,
    },
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Header {
    owner: OwnerIn,
    birth_window: Decimal,
    created_at_ms: String,
    id: String,
    kind: Kind,
    created_revision: Decimal,
    append_ordinal: Decimal,
    admitted_classification: stage::ClassificationIn,
    payload_digest: String,
    lineage: Bounded<Edge, 4096>,
    integrity_digest: String,
}
impl Header {
    pub(crate) fn core(self) -> Result<OwnerRecordHeader> {
        let time = self
            .created_at_ms
            .parse::<i64>()
            .map_err(|_| "INVALID_REQUEST")?;
        if time.to_string() != self.created_at_ms {
            return Err("INVALID_REQUEST");
        }
        Ok(OwnerRecordHeader {
            owner: self.owner.core(),
            birth_window: MemoryWindowId::try_from(self.birth_window.0)
                .map_err(|_| "INVALID_REQUEST")?,
            created_at_ms: time,
            id: self.id,
            kind: self.kind.into(),
            created_revision: self.created_revision.0,
            append_ordinal: usize::try_from(self.append_ordinal.0)
                .map_err(|_| "INVALID_REQUEST")?,
            admitted_classification: self.admitted_classification.into(),
            payload_digest: self.payload_digest,
            lineage: self
                .lineage
                .0
                .into_iter()
                .map(|e| {
                    Ok(match e {
                        Edge::Terminal { reference } => OwnerRecordEdge::Terminal {
                            reference: reference.core()?,
                        },
                        Edge::Memory {
                            id,
                            record_kind,
                            created_revision,
                            append_ordinal,
                        } => OwnerRecordEdge::Memory {
                            id,
                            record_kind: record_kind.into(),
                            created_revision: created_revision.0,
                            append_ordinal: usize::try_from(append_ordinal.0)
                                .map_err(|_| "INVALID_REQUEST")?,
                        },
                    })
                })
                .collect::<Result<_>>()?,
            integrity_digest: self.integrity_digest,
        })
    }
}
pub(crate) fn header(h: &OwnerRecordHeader) -> Value {
    json!({"owner":owner(&h.owner),"birthWindow":Decimal(h.birth_window.get()),"createdAtMs":h.created_at_ms.to_string(),"id":h.id,"kind":kind(h.kind),"createdRevision":Decimal(h.created_revision),"appendOrdinal":h.append_ordinal.to_string(),"admittedClassification":crate::recording_wire::classification_out(&h.admitted_classification),"payloadDigest":h.payload_digest,"lineage":h.lineage.iter().map(|e|match e{OwnerRecordEdge::Terminal{reference}=>json!({"kind":"terminal","reference":terminal(reference)}),OwnerRecordEdge::Memory{id,record_kind,created_revision,append_ordinal}=>json!({"kind":"memory","id":id,"recordKind":kind(*record_kind),"createdRevision":Decimal(*created_revision),"appendOrdinal":append_ordinal.to_string()})}).collect::<Vec<_>>(),"integrityDigest":h.integrity_digest})
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Cut {
    descriptor: DescriptorIn,
    observer_revision: Decimal,
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Frontier {
    EndOfCut,
    PageLimit,
    Blocked { at: Coordinate },
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct Page {
    binding: BindingIn,
    expected_revision: Decimal,
    #[serde(deserialize_with = "nullable")]
    after: Option<Coordinate>,
    upper_graph_revision: Decimal,
    #[serde(deserialize_with = "nullable")]
    source_cut: Option<Cut>,
    limit: u32,
    max_bytes: u32,
    headers: Bounded<Header, 64>,
    frontier: Frontier,
}
impl Page {
    fn core(self, scope: &ScopeIdentity) -> Result<OwnerReflectorPage> {
        self.core_with(|d| {
            d.core(&ScopeIdentity {
                native_generation: None,
                ..scope.clone()
            })
        })
    }
    pub(crate) fn core_owner(self, owner: &MemoryOwnerIdentity) -> Result<OwnerReflectorPage> {
        self.core_with(|d| d.core_owner(owner))
    }
    fn core_with(
        self,
        descriptor: impl FnOnce(DescriptorIn) -> Result<HistoricalImportDescriptor>,
    ) -> Result<OwnerReflectorPage> {
        let binding = self.binding.core()?;
        let source_cut = self
            .source_cut
            .map(|c| Ok((descriptor(c.descriptor)?, c.observer_revision.0)))
            .transpose()?;
        OwnerReflectorPage::from_checkpoint_transport(OwnerReflectorCheckpoint {
            binding,
            expected_revision: self.expected_revision.0,
            after: self.after.map(Coordinate::core).transpose()?,
            upper_graph_revision: self.upper_graph_revision.0,
            source_cut,
            limit: self.limit as usize,
            max_bytes: self.max_bytes as usize,
            headers: self
                .headers
                .0
                .into_iter()
                .map(Header::core)
                .collect::<Result<_>>()?,
            frontier: match self.frontier {
                Frontier::EndOfCut => OwnerReflectorFrontier::EndOfCut,
                Frontier::PageLimit => OwnerReflectorFrontier::PageLimit,
                Frontier::Blocked { at } => OwnerReflectorFrontier::Blocked { at: at.core()? },
            },
        })
        .map_err(stage_code)
    }
}
fn page(p: &OwnerReflectorPage) -> Value {
    let c = p.checkpoint_transport();
    json!({"binding":{"owner":owner(&c.binding.owner),"activeWindow":Decimal(c.binding.active_window.get())},"expectedRevision":Decimal(c.expected_revision),"after":c.after.as_ref().map(coordinate),"upperGraphRevision":Decimal(c.upper_graph_revision),"sourceCut":c.source_cut.as_ref().map(|(d,r)|json!({"descriptor":historical::descriptor(d),"observerRevision":Decimal(*r)})),"limit":c.limit,"maxBytes":c.max_bytes,"headers":c.headers.iter().map(header).collect::<Vec<_>>(),"frontier":match &c.frontier{OwnerReflectorFrontier::EndOfCut=>json!({"kind":"end_of_cut"}),OwnerReflectorFrontier::PageLimit=>json!({"kind":"page_limit"}),OwnerReflectorFrontier::Blocked{at}=>json!({"kind":"blocked","at":coordinate(at)})}})
}
fn result(r: &OwnerReflectorCommitResult) -> Value {
    json!({"reflectorRevision":Decimal(r.reflector_revision),"graphRevision":Decimal(r.graph_revision),"after":coordinate(&r.after),"recordIds":r.record_ids})
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ObserverBindingIn {
    owner: BindingIn,
    scope: ScopeWire,
    processing_start: Decimal,
    expected_stage_revision: Decimal,
    after_revision: Decimal,
    captured_revision: Decimal,
    target: crate::runtime_store::Target,
    capture_format: String,
}
impl ObserverBindingIn {
    fn core(self) -> Result<InstalledObserverBinding> {
        Ok(InstalledObserverBinding {
            owner: self.owner.core()?,
            scope: self.scope.into(),
            processing_start: self.processing_start.0,
            expected_stage_revision: self.expected_stage_revision.0,
            after_revision: self.after_revision.0,
            captured_revision: self.captured_revision.0,
            target: self.target.core()?,
            capture_format: self.capture_format,
        })
    }
}
fn observer_binding(b: InstalledObserverBinding) -> Value {
    let target = crate::admission_read::recorded(om_core::admission::RecordedAdmissionTarget {
        target: b.target,
        recorded_revision: b.captured_revision,
    });
    json!({"owner":{"owner":owner(&b.owner.owner),"activeWindow":Decimal(b.owner.active_window.get())},
        "scope":scope_value(&b.scope),"processingStart":Decimal(b.processing_start),
        "expectedStageRevision":Decimal(b.expected_stage_revision),"afterRevision":Decimal(b.after_revision),
        "capturedRevision":Decimal(b.captured_revision),"target":target["target"],"captureFormat":b.capture_format})
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Disposition {
    ordinal: Decimal,
    disposition: InstalledHistoricalDisposition,
}
#[derive(Deserialize)]
#[serde(
    tag = "operation",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub(crate) enum Command {
    ReadAcceptedReceipts {
        scope: ScopeWire,
        expected: BindingIn,
        max_bytes: u32,
    },
    ReadInstalledHistoricalObserverProgress {
        scope: ScopeWire,
        expected: BindingIn,
        descriptor: DescriptorIn,
    },
    ReadInstalledHistoricalDispositions {
        scope: ScopeWire,
        expected: BindingIn,
        descriptor: DescriptorIn,
        start_ordinal: Decimal,
        limit: u32,
    },
    CommitInstalledHistoricalObserver {
        scope: ScopeWire,
        expected: BindingIn,
        batch_id: String,
        input: historical::ObserverIn,
        dispositions: Bounded<Disposition, 16>,
        records: Bounded<RecordIn, 64>,
    },
    CommitInstalledHistoricalObserverFragment {
        scope: ScopeWire,
        expected: BindingIn,
        batch_id: String,
        input: crate::historical_fragment_wire::ObserverIn,
        records: Bounded<RecordIn, 64>,
    },
    SelectInstalledObserver {
        scope: ScopeWire,
        expected: BindingIn,
    },
    PrepareInstalledObserverBound {
        scope: ScopeWire,
        binding: ObserverBindingIn,
        max_bytes: u32,
    },
    PrepareInstalledObserver {
        scope: ScopeWire,
        expected: BindingIn,
        max_bytes: u32,
    },
    ReadInstalledObserverProgress {
        scope: ScopeWire,
        expected: BindingIn,
    },
    CommitInstalledObserver {
        scope: ScopeWire,
        expected: BindingIn,
        batch_id: String,
        input: stage::ObserverIn,
        records: Bounded<RecordIn, 64>,
    },
    ReadOwnerReflectorProgress {
        scope: ScopeWire,
        expected: BindingIn,
    },
    PrepareOwnerReflector {
        scope: ScopeWire,
        expected: BindingIn,
        limit: u32,
        max_bytes: u32,
    },
    CommitOwnerReflector {
        scope: ScopeWire,
        batch_id: String,
        input: Page,
        records: Bounded<RecordIn, 64>,
    },
    ReadOwnerActiveMemorySnapshot {
        scope: ScopeWire,
        owner: OwnerIn,
        window: Decimal,
        #[serde(deserialize_with = "nullable")]
        upper_revision: Option<Decimal>,
    },
    ReadOwnerRecordHeader {
        scope: ScopeWire,
        owner: OwnerIn,
        record_id: String,
        upper_revision: Decimal,
        max_bytes: u32,
    },
    ReadTerminalSourceHeader {
        scope: ScopeWire,
        owner: OwnerIn,
        reference: Terminal,
        max_bytes: u32,
    },
    ReadTerminalSourceBound {
        scope: ScopeWire,
        owner: OwnerIn,
        header: TerminalHeaderIn,
        max_bytes: u32,
    },
    ReadOwnerRecordBound {
        scope: ScopeWire,
        header: Header,
        upper_revision: Decimal,
        max_bytes: u32,
    },
}
fn records(r: Bounded<RecordIn, 64>) -> Result<Vec<MemoryRecord>> {
    r.0.into_iter().map(RecordIn::core).collect()
}
pub(crate) fn execute(path: &Path, c: Command) -> Result<String> {
    macro_rules! read {
        ($s:expr) => {
            MemoryStore::open_managed_read_only(path, $s.into()).map_err(stage_code)?
        };
    }
    macro_rules! write {
        ($s:expr) => {
            MemoryStore::open_managed(path, $s.into()).map_err(stage_code)?
        };
    }
    let (op, s, v) = match c {
        Command::ReadInstalledHistoricalObserverProgress {
            scope,
            expected,
            descriptor,
        } => {
            let s = read!(scope);
            let e = expected.core()?;
            let d = descriptor.core(s.scope())?;
            let v = s
                .read_installed_historical_observer_progress(&e, &d)
                .map_err(stage_code)?;
            (
                "read_installed_historical_observer_progress",
                scope_value(s.scope()),
                historical::progress(&v),
            )
        }
        Command::ReadInstalledHistoricalDispositions {
            scope,
            expected,
            descriptor,
            start_ordinal,
            limit,
        } => {
            let s = read!(scope);
            let e = expected.core()?;
            let d = descriptor.core(s.scope())?;
            let v = s
                .read_installed_historical_dispositions(&e, &d, start_ordinal.0, limit as usize)
                .map_err(stage_code)?;
            (
                "read_installed_historical_dispositions",
                scope_value(s.scope()),
                json!(v
                    .iter()
                    .map(|d| json!({"ordinal":Decimal(d.ordinal),"disposition":d.disposition}))
                    .collect::<Vec<_>>()),
            )
        }
        Command::CommitInstalledHistoricalObserver {
            scope,
            expected,
            batch_id,
            input,
            dispositions,
            records: r,
        } => {
            let scope: ScopeIdentity = scope.into();
            let e = expected.core()?;
            let i = input.core(&scope)?;
            let d = dispositions
                .0
                .into_iter()
                .map(|d| InstalledHistoricalEntryDisposition {
                    ordinal: d.ordinal.0,
                    disposition: d.disposition,
                })
                .collect::<Vec<_>>();
            let r = records(r)?;
            let mut s = write!(scope);
            let v = s
                .commit_installed_historical_observer(&e, &batch_id, &i, &d, &r)
                .map_err(stage_code)?;
            (
                "commit_installed_historical_observer",
                scope_value(s.scope()),
                historical::result(&v),
            )
        }
        Command::CommitInstalledHistoricalObserverFragment {
            scope,
            expected,
            batch_id,
            input,
            records: r,
        } => {
            let scope: ScopeIdentity = scope.into();
            let e = expected.core()?;
            let i = input.core(&scope)?;
            let r = records(r)?;
            let mut s = write!(scope);
            let v = s
                .commit_installed_historical_observer_fragment(&e, &batch_id, &i, &r)
                .map_err(stage_code)?;
            (
                "commit_installed_historical_observer_fragment",
                scope_value(s.scope()),
                historical::result(&v),
            )
        }
        Command::ReadAcceptedReceipts {
            scope,
            expected,
            max_bytes,
        } => {
            let s = read!(scope);
            let source = s
                .read_accepted_receipts(&expected.core()?, max_bytes as usize)
                .map_err(stage_code)?;
            let receipts: Vec<_> = source.receipts.into_iter().map(|r| {
                let target = crate::admission_read::recorded(om_core::admission::RecordedAdmissionTarget {
                    target: r.target, recorded_revision: r.captured_revision,
                });
                json!({"ordinal":Decimal(r.ordinal),"capturedRevision":Decimal(r.captured_revision),
                    "committedRevision":Decimal(r.committed_revision),"target":target["target"]})
            }).collect();
            (
                "read_accepted_receipts",
                scope_value(s.scope()),
                json!({"processingStart":Decimal(source.processing_start),
                "scopeCut":Decimal(source.scope_cut),"receipts":receipts}),
            )
        }
        Command::SelectInstalledObserver { scope, expected } => {
            let s = read!(scope);
            let v = s
                .select_installed_observer(&expected.core()?)
                .map_err(stage_code)?;
            let v = match v {
                InstalledObserverSelection::Ready(b) => {
                    json!({"status":"ready","binding":observer_binding(b)})
                }
                InstalledObserverSelection::PendingHistory => json!({"status":"pending_history"}),
                InstalledObserverSelection::PendingReflector => {
                    json!({"status":"pending_reflector"})
                }
                InstalledObserverSelection::UnsupportedPendingDelivery => {
                    json!({"status":"unsupported_pending_delivery"})
                }
                InstalledObserverSelection::Drained => json!({"status":"drained"}),
            };
            ("select_installed_observer", scope_value(s.scope()), v)
        }
        Command::PrepareInstalledObserverBound {
            scope,
            binding,
            max_bytes,
        } => {
            let s = read!(scope);
            let v = s
                .prepare_installed_observer_bound(&binding.core()?, max_bytes as usize)
                .map_err(stage_code)?;
            (
                "prepare_installed_observer_bound",
                scope_value(s.scope()),
                stage::observer(&v),
            )
        }
        Command::PrepareInstalledObserver {
            scope,
            expected,
            max_bytes,
        } => {
            let s = read!(scope);
            let e = expected.core()?;
            let v = s
                .prepare_installed_observer(&e, max_bytes as usize)
                .map_err(stage_code)?;
            let v = match v {
                InstalledObserverPreparation::Ready(i) => {
                    json!({"status":"ready","input":stage::observer(&i)})
                }
                InstalledObserverPreparation::PendingHistory => json!({"status":"pending_history"}),
                InstalledObserverPreparation::PendingReflector => {
                    json!({"status":"pending_reflector"})
                }
                InstalledObserverPreparation::UnsupportedPendingDelivery => {
                    json!({"status":"unsupported_pending_delivery"})
                }
                InstalledObserverPreparation::Drained => json!({"status":"drained"}),
            };
            ("prepare_installed_observer", scope_value(s.scope()), v)
        }
        Command::ReadInstalledObserverProgress { scope, expected } => {
            let s = read!(scope);
            let e = expected.core()?;
            if s.read_memory_owner_binding().map_err(stage_code)? != e {
                return Err("READ_BINDING_MISMATCH");
            }
            let p = s
                .read_stage_progress(0, Stage::Observer)
                .map_err(stage_code)?;
            (
                "read_installed_observer_progress",
                scope_value(s.scope()),
                stage::progress(&p),
            )
        }
        Command::CommitInstalledObserver {
            scope,
            expected,
            batch_id,
            input,
            records: r,
        } => {
            let scope: ScopeIdentity = scope.into();
            let e = expected.core()?;
            let i = input.core()?;
            if i.scope != scope {
                return Err("INVALID_REQUEST");
            }
            let r = records(r)?;
            let mut s = write!(scope);
            let v = s
                .commit_installed_observer(&e, &batch_id, &i, &r)
                .map_err(stage_code)?;
            (
                "commit_installed_observer",
                scope_value(s.scope()),
                stage::result(&v),
            )
        }
        Command::ReadOwnerReflectorProgress { scope, expected } => {
            let s = read!(scope);
            let e = expected.core()?;
            let p = s.read_owner_reflector_progress(&e).map_err(stage_code)?;
            (
                "read_owner_reflector_progress",
                scope_value(s.scope()),
                json!({"revision":Decimal(p.revision),"after":p.after.as_ref().map(coordinate),"lastBatchId":p.last_batch_id,"lastBatchDigest":p.last_batch_digest,"lastResult":p.last_result.as_ref().map(result)}),
            )
        }
        Command::PrepareOwnerReflector {
            scope,
            expected,
            limit,
            max_bytes,
        } => {
            let s = read!(scope);
            let e = expected.core()?;
            let p = s
                .prepare_owner_reflector(&e, limit as usize, max_bytes as usize)
                .map_err(stage_code)?;
            ("prepare_owner_reflector", scope_value(s.scope()), page(&p))
        }
        Command::CommitOwnerReflector {
            scope,
            batch_id,
            input,
            records: r,
        } => {
            let scope: ScopeIdentity = scope.into();
            let p = input.core(&scope)?;
            let r = records(r)?;
            let mut s = write!(scope);
            let v = s
                .commit_owner_reflector(&batch_id, &p, &r)
                .map_err(stage_code)?;
            ("commit_owner_reflector", scope_value(s.scope()), result(&v))
        }
        Command::ReadOwnerActiveMemorySnapshot {
            scope,
            owner,
            window,
            upper_revision,
        } => {
            let s = read!(scope);
            let owner = owner.core();
            let window = MemoryWindowId::try_from(window.0).map_err(|_| "INVALID_REQUEST")?;
            let v = s
                .read_owner_active_memory_snapshot(&owner, window, upper_revision.map(|v| v.0))
                .map_err(stage_code)?;
            (
                "read_owner_active_memory_snapshot",
                scope_value(s.scope()),
                crate::owner_memory_wire::snapshot(&v),
            )
        }
        Command::ReadOwnerRecordHeader {
            scope,
            owner: o,
            record_id,
            upper_revision,
            max_bytes,
        } => {
            let s = read!(scope);
            let v = s
                .read_owner_record_header(
                    &o.core(),
                    &record_id,
                    Some(upper_revision.0),
                    max_bytes as usize,
                )
                .map_err(stage_code)?;
            (
                "read_owner_record_header",
                scope_value(s.scope()),
                json!({"upperRevision":Decimal(v.upper_revision),"header":v.header.as_ref().map(header)}),
            )
        }
        Command::ReadTerminalSourceHeader {
            scope,
            owner,
            reference,
            max_bytes,
        } => {
            let s = read!(scope);
            let v = s
                .read_terminal_source_header(&owner.core(), &reference.core()?, max_bytes as usize)
                .map_err(stage_code)?;
            (
                "read_terminal_source_header",
                scope_value(s.scope()),
                v.as_ref().map(terminal_header).unwrap_or(Value::Null),
            )
        }
        Command::ReadTerminalSourceBound {
            scope,
            owner,
            header,
            max_bytes,
        } => {
            let s = read!(scope);
            let v = s
                .read_terminal_source_bound(&owner.core(), &header.core()?, max_bytes as usize)
                .map_err(stage_code)?;
            (
                "read_terminal_source_bound",
                scope_value(s.scope()),
                v.as_ref()
                    .map(|v| json!({"header":terminal_header(&v.header),"body":v.body}))
                    .unwrap_or(Value::Null),
            )
        }
        Command::ReadOwnerRecordBound {
            scope,
            header: h,
            upper_revision,
            max_bytes,
        } => {
            let h = h.core()?;
            let s = read!(scope);
            let v = s
                .read_owner_record_bound(&h, upper_revision.0, max_bytes as usize)
                .map_err(stage_code)?;
            (
                "read_owner_record_bound",
                scope_value(s.scope()),
                v.as_ref()
                    .map(|v| json!({"header":header(&v.header),"record":stage::record(&v.record)}))
                    .unwrap_or(Value::Null),
            )
        }
    };
    crate::runtime_store::reply(
        json!({"wireVersion":3,"status":"ok","operation":op,"scope":s,"result":v}),
    )
}
