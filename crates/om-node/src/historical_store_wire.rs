//! Isolated historical persistence transport. No acquisition, interpretation or workflow.
use crate::{
    admission_read::ScopeWire,
    recording_wire::{source_out, SourceIn, TimeIn},
    runtime_store::{scope_value, stage_code},
    source_json::Bounded,
    stage_store_wire::{record, Decimal, RecordIn},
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
fn raw<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<String, D::Error> {
    struct Raw;
    impl<'de> serde::de::Visitor<'de> for Raw {
        type Value = String;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("bounded original JSON string")
        }
        fn visit_str<E: serde::de::Error>(self, s: &str) -> std::result::Result<String, E> {
            if s.len() > MAX_HISTORICAL_PAGE_BYTES {
                return Err(E::custom("raw bound"));
            }
            Ok(s.to_owned())
        }
        fn visit_string<E: serde::de::Error>(self, s: String) -> std::result::Result<String, E> {
            if s.len() > MAX_HISTORICAL_PAGE_BYTES {
                return Err(E::custom("raw bound"));
            }
            Ok(s)
        }
    }
    d.deserialize_string(Raw)
}
fn size(n: Decimal) -> Result<usize> {
    usize::try_from(n.0).map_err(|_| "INVALID_REQUEST")
}
fn kind_in<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<RecordKind, D::Error> {
    #[derive(Deserialize)]
    #[serde(rename_all = "lowercase")]
    enum Kind {
        Observation,
        Reflection,
    }
    Ok(match Kind::deserialize(d)? {
        Kind::Observation => RecordKind::Observation,
        Kind::Reflection => RecordKind::Reflection,
    })
}
fn kind(k: RecordKind) -> &'static str {
    match k {
        RecordKind::Observation => "observation",
        RecordKind::Reflection => "reflection",
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct DescriptorIn {
    scope: ScopeWire,
    import_id: String,
    source_format: String,
    snapshot_digest: String,
    expected_event_count: Decimal,
    expected_encoded_bytes: Decimal,
}
impl DescriptorIn {
    pub(crate) fn core_owner(
        self,
        owner: &MemoryOwnerIdentity,
    ) -> Result<HistoricalImportDescriptor> {
        let descriptor = self.decode();
        let scope = &descriptor.scope;
        if scope.native_generation.is_some()
            || scope.host_namespace != owner.host_namespace
            || scope.persistence_domain != owner.persistence_domain
            || scope.agent_id != owner.agent_id
            || scope.native_store_id != owner.native_store_id
            || scope.session_key != owner.session_key
            || scope.session_id != owner.session_id
            || scope.lineage_id != owner.lineage_id
            || scope.plugin_scope_epoch != owner.plugin_scope_epoch
        {
            return Err("INVALID_REQUEST");
        }
        Ok(descriptor)
    }
    pub(crate) fn core(self, outer: &ScopeIdentity) -> Result<HistoricalImportDescriptor> {
        let descriptor = self.decode();
        if descriptor.scope != *outer {
            return Err("INVALID_REQUEST");
        }
        Ok(descriptor)
    }
    fn decode(self) -> HistoricalImportDescriptor {
        HistoricalImportDescriptor {
            scope: self.scope.into(),
            import_id: self.import_id,
            source_format: self.source_format,
            snapshot_digest: self.snapshot_digest,
            expected_event_count: self.expected_event_count.0,
            expected_encoded_bytes: self.expected_encoded_bytes.0,
        }
    }
}
pub(crate) fn descriptor(d: &HistoricalImportDescriptor) -> Value {
    json!({"scope":scope_value(&d.scope),"importId":d.import_id,"sourceFormat":d.source_format,"snapshotDigest":d.snapshot_digest,"expectedEventCount":Decimal(d.expected_event_count),"expectedEncodedBytes":Decimal(d.expected_encoded_bytes)})
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct NativeIn {
    entry_id: String,
    #[serde(deserialize_with = "nullable")]
    parent_entry_id: Option<String>,
    timestamp: TimeIn,
}
impl NativeIn {
    fn core(self) -> Result<HistoricalNativeMetadata> {
        Ok(HistoricalNativeMetadata {
            entry_id: self.entry_id,
            parent_entry_id: self.parent_entry_id,
            timestamp: self.timestamp.into_core()?,
        })
    }
}
fn native(n: &HistoricalNativeMetadata) -> Value {
    let time = match n.timestamp {
        EvidenceTime::Unknown => json!({"kind":"unknown"}),
        EvidenceTime::UnixMillis(v) => json!({"kind":"unix_millis","value":v.to_string()}),
    };
    json!({"entryId":n.entry_id,"parentEntryId":n.parent_entry_id,"timestamp":time})
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct InputEntryIn {
    #[serde(deserialize_with = "raw")]
    raw_json: String,
    native: NativeIn,
}
impl InputEntryIn {
    fn core(self) -> Result<HistoricalInputEntry> {
        Ok(HistoricalInputEntry {
            raw_json: self.raw_json,
            native: self.native.core()?,
        })
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct EntryIn {
    ordinal: Decimal,
    #[serde(deserialize_with = "raw")]
    raw_json: String,
    native: NativeIn,
    source: SourceIn,
    origin: HistoricalOrigin,
}
impl EntryIn {
    pub(crate) fn core(self) -> Result<HistoricalEntry> {
        Ok(HistoricalEntry {
            ordinal: self.ordinal.0,
            raw_json: self.raw_json,
            native: self.native.core()?,
            source: self.source.into_core()?,
            origin: self.origin,
        })
    }
}
fn entry(e: &HistoricalEntry) -> Value {
    json!({"ordinal":Decimal(e.ordinal),"rawJson":e.raw_json,"native":native(&e.native),"source":source_out(&e.source),"origin":e.origin})
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct SourceHeaderIn {
    ordinal: Decimal,
    native: NativeIn,
    source: SourceIn,
    origin: HistoricalOrigin,
    encoded_bytes: Decimal,
}
impl SourceHeaderIn {
    pub(crate) fn core(self) -> Result<HistoricalSourceHeader> {
        Ok(HistoricalSourceHeader {
            ordinal: self.ordinal.0,
            native: self.native.core()?,
            source: self.source.into_core()?,
            origin: self.origin,
            encoded_bytes: size(self.encoded_bytes)?,
        })
    }
}
pub(crate) fn source_header(h: &HistoricalSourceHeader) -> Value {
    json!({"ordinal":Decimal(h.ordinal),"native":native(&h.native),"source":source_out(&h.source),"origin":h.origin,"encodedBytes":h.encoded_bytes.to_string()})
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct CoordinateIn {
    stage_revision: Decimal,
    append_ordinal: Decimal,
}
impl CoordinateIn {
    fn core(self) -> Result<HistoricalCoordinate> {
        Ok(HistoricalCoordinate {
            stage_revision: self.stage_revision.0,
            append_ordinal: size(self.append_ordinal)?,
        })
    }
}
fn coordinate(c: &HistoricalCoordinate) -> Value {
    json!({"stageRevision":Decimal(c.stage_revision),"appendOrdinal":c.append_ordinal.to_string()})
}
fn cursor(c: &HistoricalCursor) -> Value {
    match c {
        HistoricalCursor::Observer {
            next_ordinal,
            fragment,
        } => {
            json!({"stage":"observer","nextOrdinal":Decimal(*next_ordinal),"fragment":fragment.as_ref().map(|f| json!({"manifestDigest":f.manifest_digest,"nextFragment":f.next_fragment.to_string()}))})
        }
        HistoricalCursor::Reflector { after } => {
            json!({"stage":"reflector","after":after.as_ref().map(coordinate)})
        }
    }
}
pub(crate) fn result(r: &HistoricalCommitResult) -> Value {
    json!({"stageRevision":Decimal(r.stage_revision),"cursor":cursor(&r.cursor),"recordIds":r.record_ids})
}
pub(crate) fn progress(p: &HistoricalStageProgress) -> Value {
    json!({"stage":p.stage,"revision":Decimal(p.revision),"cursor":cursor(&p.cursor),"lastBatchId":p.last_batch_id,"lastBatchDigest":p.last_batch_digest,"lastResult":p.last_result.as_ref().map(result)})
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct CutIn {
    observer_revision: Decimal,
    reflector_revision: Decimal,
    #[serde(deserialize_with = "nullable")]
    reflected_after: Option<CoordinateIn>,
}
impl CutIn {
    fn core(self) -> Result<HistoricalRecordCut> {
        Ok(HistoricalRecordCut {
            observer_revision: self.observer_revision.0,
            reflector_revision: self.reflector_revision.0,
            reflected_after: self.reflected_after.map(CoordinateIn::core).transpose()?,
        })
    }
}
fn cut(c: &HistoricalRecordCut) -> Value {
    json!({"observerRevision":Decimal(c.observer_revision),"reflectorRevision":Decimal(c.reflector_revision),"reflectedAfter":c.reflected_after.as_ref().map(coordinate)})
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SpanIn {
    start_ordinal: Decimal,
    end_ordinal: Decimal,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct HeaderIn {
    id: String,
    #[serde(deserialize_with = "kind_in")]
    kind: RecordKind,
    coordinate: CoordinateIn,
    span: SpanIn,
    payload_digest: String,
    encoded_bytes: Decimal,
    origin: HistoricalOrigin,
    reflected: bool,
}
impl HeaderIn {
    fn core(self) -> Result<HistoricalRecordHeader> {
        Ok(HistoricalRecordHeader {
            id: self.id,
            kind: self.kind,
            coordinate: self.coordinate.core()?,
            span: HistoricalSpan {
                start_ordinal: self.span.start_ordinal.0,
                end_ordinal: self.span.end_ordinal.0,
            },
            payload_digest: self.payload_digest,
            encoded_bytes: size(self.encoded_bytes)?,
            origin: self.origin,
            reflected: self.reflected,
        })
    }
}
fn header(h: &HistoricalRecordHeader) -> Value {
    json!({"id":h.id,"kind":kind(h.kind),"coordinate":coordinate(&h.coordinate),"span":{"startOrdinal":Decimal(h.span.start_ordinal),"endOrdinal":Decimal(h.span.end_ordinal)},"payloadDigest":h.payload_digest,"encodedBytes":h.encoded_bytes.to_string(),"origin":h.origin,"reflected":h.reflected})
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoricalRecordIn {
    header: HeaderIn,
    record: RecordIn,
}
impl HistoricalRecordIn {
    fn core(self) -> Result<HistoricalRecord> {
        Ok(HistoricalRecord {
            header: self.header.core()?,
            record: self.record.core()?,
        })
    }
}
fn historical_record(r: &HistoricalRecord) -> Value {
    json!({"header":header(&r.header),"record":record(&r.record)})
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ObserverIn {
    descriptor: DescriptorIn,
    expected_stage_revision: Decimal,
    start_ordinal: Decimal,
    end_ordinal: Decimal,
    entries: Bounded<EntryIn, 16>,
    limit: u32,
    max_bytes: u32,
}
impl ObserverIn {
    pub(crate) fn core(self, s: &ScopeIdentity) -> Result<HistoricalObserverInput> {
        Ok(HistoricalObserverInput {
            descriptor: self.descriptor.core(s)?,
            expected_stage_revision: self.expected_stage_revision.0,
            start_ordinal: self.start_ordinal.0,
            end_ordinal: self.end_ordinal.0,
            entries: self
                .entries
                .0
                .into_iter()
                .map(EntryIn::core)
                .collect::<Result<_>>()?,
            limit: self.limit as usize,
            max_bytes: self.max_bytes as usize,
        })
    }
}
fn observer(i: &HistoricalObserverInput) -> Value {
    json!({"descriptor":descriptor(&i.descriptor),"expectedStageRevision":Decimal(i.expected_stage_revision),"startOrdinal":Decimal(i.start_ordinal),"endOrdinal":Decimal(i.end_ordinal),"entries":i.entries.iter().map(entry).collect::<Vec<_>>(),"limit":i.limit,"maxBytes":i.max_bytes})
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ReflectorIn {
    descriptor: DescriptorIn,
    expected_stage_revision: Decimal,
    #[serde(deserialize_with = "nullable")]
    after: Option<CoordinateIn>,
    upper_observer_revision: Decimal,
    limit: u32,
    max_bytes: u32,
    observations: Bounded<HistoricalRecordIn, 64>,
}
impl ReflectorIn {
    fn core(self, s: &ScopeIdentity) -> Result<HistoricalReflectorInput> {
        Ok(HistoricalReflectorInput {
            descriptor: self.descriptor.core(s)?,
            expected_stage_revision: self.expected_stage_revision.0,
            after: self.after.map(CoordinateIn::core).transpose()?,
            upper_observer_revision: self.upper_observer_revision.0,
            limit: self.limit as usize,
            max_bytes: self.max_bytes as usize,
            observations: self
                .observations
                .0
                .into_iter()
                .map(HistoricalRecordIn::core)
                .collect::<Result<_>>()?,
        })
    }
}
fn reflector(i: &HistoricalReflectorInput) -> Value {
    json!({"descriptor":descriptor(&i.descriptor),"expectedStageRevision":Decimal(i.expected_stage_revision),"after":i.after.as_ref().map(coordinate),"upperObserverRevision":Decimal(i.upper_observer_revision),"limit":i.limit,"maxBytes":i.max_bytes,"observations":i.observations.iter().map(historical_record).collect::<Vec<_>>()})
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DispositionIn {
    ordinal: Decimal,
    disposition: HistoricalDisposition,
}
impl From<DispositionIn> for HistoricalEntryDisposition {
    fn from(d: DispositionIn) -> Self {
        Self {
            ordinal: d.ordinal.0,
            disposition: d.disposition,
        }
    }
}
fn disposition(d: &HistoricalEntryDisposition) -> Value {
    json!({"ordinal":Decimal(d.ordinal),"disposition":d.disposition})
}
#[derive(Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Command {
    BeginHistoricalImport {
        scope: ScopeWire,
        descriptor: DescriptorIn,
    },
    ReadHistoricalImportStatus {
        scope: ScopeWire,
        #[serde(rename = "importId")]
        import_id: String,
    },
    AppendHistoricalEntries {
        scope: ScopeWire,
        descriptor: DescriptorIn,
        #[serde(rename = "startOrdinal")]
        start_ordinal: Decimal,
        entries: Bounded<InputEntryIn, 16>,
    },
    SealHistoricalImport {
        scope: ScopeWire,
        descriptor: DescriptorIn,
    },
    ReadSealedHistoricalEntries {
        scope: ScopeWire,
        descriptor: DescriptorIn,
        #[serde(rename = "startOrdinal")]
        start_ordinal: Decimal,
        limit: u32,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    ReadHistoricalSourceHeaders {
        scope: ScopeWire,
        descriptor: DescriptorIn,
        #[serde(rename = "startOrdinal")]
        start_ordinal: Decimal,
        limit: u32,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    ReadHistoricalEntriesBound {
        scope: ScopeWire,
        descriptor: DescriptorIn,
        headers: Bounded<SourceHeaderIn, 16>,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    ReadHistoricalStageProgress {
        scope: ScopeWire,
        descriptor: DescriptorIn,
        stage: Stage,
    },
    PrepareHistoricalObserver {
        scope: ScopeWire,
        descriptor: DescriptorIn,
        limit: u32,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    PrepareHistoricalReflector {
        scope: ScopeWire,
        descriptor: DescriptorIn,
        limit: u32,
        #[serde(rename = "maxBytes")]
        max_bytes: u32,
    },
    CommitHistoricalObserver {
        scope: ScopeWire,
        #[serde(rename = "batchId")]
        batch_id: String,
        input: ObserverIn,
        dispositions: Bounded<DispositionIn, 16>,
        records: Bounded<RecordIn, 64>,
    },
    CommitHistoricalReflector {
        scope: ScopeWire,
        #[serde(rename = "batchId")]
        batch_id: String,
        input: ReflectorIn,
        records: Bounded<RecordIn, 64>,
    },
    ReadHistoricalRecordHeaders {
        scope: ScopeWire,
        descriptor: DescriptorIn,
        #[serde(deserialize_with = "kind_in")]
        kind: RecordKind,
        #[serde(deserialize_with = "nullable")]
        cut: Option<CutIn>,
        #[serde(deserialize_with = "nullable")]
        after: Option<CoordinateIn>,
        limit: u32,
    },
    ReadHistoricalRecordBody {
        scope: ScopeWire,
        descriptor: DescriptorIn,
        cut: CutIn,
        header: HeaderIn,
    },
    ReadHistoricalFragmentPlan {
        scope: ScopeWire,
        descriptor: DescriptorIn,
        ordinal: Decimal,
    },
    CommitHistoricalObserverFragment {
        scope: ScopeWire,
        #[serde(rename = "batchId")]
        batch_id: String,
        input: crate::historical_fragment_wire::ObserverIn,
        records: Bounded<RecordIn, 64>,
    },
    ReadHistoricalDispositions {
        scope: ScopeWire,
        descriptor: DescriptorIn,
        #[serde(rename = "startOrdinal")]
        start_ordinal: Decimal,
        limit: u32,
    },
}
pub(crate) fn status(v: &HistoricalImportStatus) -> Value {
    json!({"descriptor":descriptor(&v.descriptor),"origin":v.origin,"storedEventCount":Decimal(v.stored_event_count),"storedEncodedBytes":Decimal(v.stored_encoded_bytes),"sealed":v.sealed})
}
fn outcome(o: HistoricalIntakeOutcome) -> Value {
    json!({"outcome":match o { HistoricalIntakeOutcome::Stored => "stored", HistoricalIntakeOutcome::Duplicate => "duplicate" }})
}
pub(crate) fn execute(path: &Path, c: Command) -> Result<String> {
    // Convert and scope-bind all nested inputs before acquiring any database handle.
    macro_rules! open {
        ($scope:expr, $d:expr, $mode:ident) => {{
            let scope: ScopeIdentity = $scope.into();
            let d = $d.core(&scope)?;
            let store = MemoryStore::$mode(path, scope).map_err(stage_code)?;
            (store, d)
        }};
    }
    let (operation, scope, value) = match c {
        Command::BeginHistoricalImport { scope, descriptor } => {
            let (mut s, d) = open!(scope, descriptor, open_managed);
            let v = s.begin_historical_import(&d).map_err(stage_code)?;
            (
                "begin_historical_import",
                scope_value(s.scope()),
                outcome(v),
            )
        }
        Command::ReadHistoricalImportStatus { scope, import_id } => {
            let s = MemoryStore::open_managed_read_only(path, scope.into()).map_err(stage_code)?;
            let v = s
                .read_historical_import_status(&import_id)
                .map_err(stage_code)?;
            (
                "read_historical_import_status",
                scope_value(s.scope()),
                v.as_ref().map(status).unwrap_or(Value::Null),
            )
        }
        Command::AppendHistoricalEntries {
            scope,
            descriptor,
            start_ordinal,
            entries,
        } => {
            let scope: ScopeIdentity = scope.into();
            let d = descriptor.core(&scope)?;
            let entries = entries
                .0
                .into_iter()
                .map(InputEntryIn::core)
                .collect::<Result<Vec<_>>>()?;
            let mut s = MemoryStore::open_managed(path, scope).map_err(stage_code)?;
            let v = s
                .append_historical_entries(&d, start_ordinal.0, &entries)
                .map_err(stage_code)?;
            (
                "append_historical_entries",
                scope_value(s.scope()),
                outcome(v),
            )
        }
        Command::SealHistoricalImport { scope, descriptor } => {
            let (mut s, d) = open!(scope, descriptor, open_managed);
            let v = s.seal_historical_import(&d).map_err(stage_code)?;
            ("seal_historical_import", scope_value(s.scope()), outcome(v))
        }
        Command::ReadSealedHistoricalEntries {
            scope,
            descriptor,
            start_ordinal,
            limit,
            max_bytes,
        } => {
            let (s, d) = open!(scope, descriptor, open_managed_read_only);
            let v = s
                .read_sealed_historical_entries(
                    &d,
                    start_ordinal.0,
                    limit as usize,
                    max_bytes as usize,
                )
                .map_err(stage_code)?;
            (
                "read_sealed_historical_entries",
                scope_value(s.scope()),
                json!({"descriptor":self::descriptor(&v.descriptor),"entries":v.entries.iter().map(entry).collect::<Vec<_>>(),"nextOrdinal":Decimal(v.next_ordinal)}),
            )
        }
        Command::ReadHistoricalSourceHeaders {
            scope,
            descriptor,
            start_ordinal,
            limit,
            max_bytes,
        } => {
            let (s, d) = open!(scope, descriptor, open_managed_read_only);
            let v = s
                .read_historical_source_headers(
                    &d,
                    start_ordinal.0,
                    limit as usize,
                    max_bytes as usize,
                )
                .map_err(stage_code)?;
            (
                "read_historical_source_headers",
                scope_value(s.scope()),
                json!({"descriptor":self::descriptor(&v.descriptor),"headers":v.headers.iter().map(source_header).collect::<Vec<_>>(),"nextOrdinal":Decimal(v.next_ordinal)}),
            )
        }
        Command::ReadHistoricalEntriesBound {
            scope,
            descriptor,
            headers,
            max_bytes,
        } => {
            let scope: ScopeIdentity = scope.into();
            let d = descriptor.core(&scope)?;
            let headers = headers
                .0
                .into_iter()
                .map(SourceHeaderIn::core)
                .collect::<Result<Vec<_>>>()?;
            let s = MemoryStore::open_managed_read_only(path, scope).map_err(stage_code)?;
            let v = s
                .read_historical_entries_bound(&d, &headers, max_bytes as usize)
                .map_err(stage_code)?;
            (
                "read_historical_entries_bound",
                scope_value(s.scope()),
                json!({"descriptor":self::descriptor(&v.descriptor),"entries":v.entries.iter().map(entry).collect::<Vec<_>>(),"nextOrdinal":Decimal(v.next_ordinal)}),
            )
        }
        Command::ReadHistoricalStageProgress {
            scope,
            descriptor,
            stage,
        } => {
            let (s, d) = open!(scope, descriptor, open_managed_read_only);
            let v = s
                .read_historical_stage_progress(&d, stage)
                .map_err(stage_code)?;
            (
                "read_historical_stage_progress",
                scope_value(s.scope()),
                progress(&v),
            )
        }
        Command::PrepareHistoricalObserver {
            scope,
            descriptor,
            limit,
            max_bytes,
        } => {
            let (s, d) = open!(scope, descriptor, open_managed_read_only);
            let v = s
                .prepare_historical_observer(&d, limit as usize, max_bytes as usize)
                .map_err(stage_code)?;
            (
                "prepare_historical_observer",
                scope_value(s.scope()),
                v.as_ref().map(observer).unwrap_or(Value::Null),
            )
        }
        Command::PrepareHistoricalReflector {
            scope,
            descriptor,
            limit,
            max_bytes,
        } => {
            let (s, d) = open!(scope, descriptor, open_managed_read_only);
            let v = s
                .prepare_historical_reflector(&d, limit as usize, max_bytes as usize)
                .map_err(stage_code)?;
            (
                "prepare_historical_reflector",
                scope_value(s.scope()),
                v.as_ref().map(reflector).unwrap_or(Value::Null),
            )
        }
        Command::CommitHistoricalObserver {
            scope,
            batch_id,
            input,
            dispositions,
            records,
        } => {
            let scope: ScopeIdentity = scope.into();
            let input = input.core(&scope)?;
            let dispositions = dispositions
                .0
                .into_iter()
                .map(Into::into)
                .collect::<Vec<_>>();
            let records = records
                .0
                .into_iter()
                .map(RecordIn::core)
                .collect::<Result<Vec<_>>>()?;
            let mut s = MemoryStore::open_managed(path, scope).map_err(stage_code)?;
            let v = s
                .commit_historical_observer(&batch_id, &input, &dispositions, &records)
                .map_err(stage_code)?;
            (
                "commit_historical_observer",
                scope_value(s.scope()),
                result(&v),
            )
        }
        Command::CommitHistoricalReflector {
            scope,
            batch_id,
            input,
            records,
        } => {
            let scope: ScopeIdentity = scope.into();
            let input = input.core(&scope)?;
            let records = records
                .0
                .into_iter()
                .map(RecordIn::core)
                .collect::<Result<Vec<_>>>()?;
            let mut s = MemoryStore::open_managed(path, scope).map_err(stage_code)?;
            let v = s
                .commit_historical_reflector(&batch_id, &input, &records)
                .map_err(stage_code)?;
            (
                "commit_historical_reflector",
                scope_value(s.scope()),
                result(&v),
            )
        }
        Command::ReadHistoricalRecordHeaders {
            scope,
            descriptor,
            kind,
            cut: supplied_cut,
            after,
            limit,
        } => {
            let scope: ScopeIdentity = scope.into();
            let d = descriptor.core(&scope)?;
            let supplied_cut = supplied_cut.map(CutIn::core).transpose()?;
            let after = after.map(CoordinateIn::core).transpose()?;
            let s = MemoryStore::open_managed_read_only(path, scope).map_err(stage_code)?;
            let v = s
                .read_historical_record_headers(
                    &d,
                    kind,
                    supplied_cut.as_ref(),
                    after,
                    limit as usize,
                )
                .map_err(stage_code)?;
            (
                "read_historical_record_headers",
                scope_value(s.scope()),
                json!({"descriptor":self::descriptor(&v.descriptor),"cut":cut(&v.cut),"eligibleObserverRevision":Decimal(v.eligible_observer_revision),"kind":self::kind(v.kind),"headers":v.headers.iter().map(header).collect::<Vec<_>>(),"next":v.next.as_ref().map(coordinate)}),
            )
        }
        Command::ReadHistoricalRecordBody {
            scope,
            descriptor,
            cut,
            header,
        } => {
            let scope: ScopeIdentity = scope.into();
            let d = descriptor.core(&scope)?;
            let cut = cut.core()?;
            let header = header.core()?;
            let s = MemoryStore::open_managed_read_only(path, scope).map_err(stage_code)?;
            let v = s
                .read_historical_record_body(&d, &cut, &header)
                .map_err(stage_code)?;
            (
                "read_historical_record_body",
                scope_value(s.scope()),
                historical_record(&v),
            )
        }
        Command::ReadHistoricalFragmentPlan {
            scope,
            descriptor,
            ordinal,
        } => {
            let ordinal = i64::try_from(ordinal.0).map_err(|_| "INVALID_REQUEST")? as u64;
            let (s, d) = open!(scope, descriptor, open_managed_read_only);
            let v = s
                .read_historical_fragment_plan(&d, ordinal)
                .map_err(stage_code)?;
            (
                "read_historical_fragment_plan",
                scope_value(s.scope()),
                v.as_ref()
                    .map(crate::historical_fragment_wire::plan)
                    .unwrap_or(Value::Null),
            )
        }
        Command::CommitHistoricalObserverFragment {
            scope,
            batch_id,
            input,
            records,
        } => {
            let scope: ScopeIdentity = scope.into();
            let input = input.core(&scope)?;
            let records = records
                .0
                .into_iter()
                .map(RecordIn::core)
                .collect::<Result<Vec<_>>>()?;
            let mut s = MemoryStore::open_managed(path, scope).map_err(stage_code)?;
            let v = s
                .commit_historical_observer_fragment(&batch_id, &input, &records)
                .map_err(stage_code)?;
            (
                "commit_historical_observer_fragment",
                scope_value(s.scope()),
                result(&v),
            )
        }
        Command::ReadHistoricalDispositions {
            scope,
            descriptor,
            start_ordinal,
            limit,
        } => {
            let (s, d) = open!(scope, descriptor, open_managed_read_only);
            let v = s
                .read_historical_dispositions(&d, start_ordinal.0, limit as usize)
                .map_err(stage_code)?;
            (
                "read_historical_dispositions",
                scope_value(s.scope()),
                json!(v.iter().map(disposition).collect::<Vec<_>>()),
            )
        }
    };
    crate::runtime_store::reply(
        json!({"wireVersion":3,"status":"ok","operation":operation,"scope":scope,"result":value}),
    )
}
