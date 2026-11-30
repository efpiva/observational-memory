//! One typed fragment codec for pure work and the existing historical store lane.
use crate::{
    admission_read::ScopeWire,
    historical_store_wire::{descriptor, source_header, DescriptorIn, EntryIn, SourceHeaderIn},
    runtime_store::{scope_value, stage_code},
    source_json::{Bounded, PrepareSource},
    stage_store_wire::Decimal,
};
use om_core::{records::ScopeIdentity, source_json::PathPart, store::*};
use serde::Deserialize;
use serde_json::{json, Value};
type Result<T> = std::result::Result<T, &'static str>;
pub(crate) const REQUEST_BYTES: usize = 16 * 1024 * 1024;
const REPLY_BYTES: usize = 8 * 1024 * 1024;
type Path = Bounded<PathPart, 16>;
type Paths = Bounded<Path, 512>;
fn paths(p: Paths) -> Vec<Vec<PathPart>> {
    p.0.into_iter().map(|p| p.0).collect()
}
fn count(n: Decimal, max: usize) -> Result<usize> {
    let n = usize::try_from(n.0).map_err(|_| "INVALID_REQUEST")?;
    if n > max {
        return Err("INVALID_REQUEST");
    }
    Ok(n)
}
fn revision(n: Decimal) -> Result<u64> {
    i64::try_from(n.0).map_err(|_| "INVALID_REQUEST")?;
    Ok(n.0)
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FieldIn {
    path: Path,
    raw_value_bytes: Decimal,
    field_digest: String,
}
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum PartIn {
    WholeJson {
        #[serde(rename = "fieldIndex")]
        field_index: Decimal,
    },
    JsonStringSlice {
        #[serde(rename = "fieldIndex")]
        field_index: Decimal,
        start: Decimal,
        end: Decimal,
        total: Decimal,
        #[serde(rename = "sliceDigest")]
        slice_digest: String,
    },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RangeIn {
    start: Decimal,
    end: Decimal,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CorrespondenceIn {
    fragment_id: String,
    body_digest: String,
    body_bytes: Decimal,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ManifestIn {
    format: String,
    selection_profile: String,
    fragmentation_profile: String,
    body_limit: Decimal,
    descriptor: DescriptorIn,
    parent: SourceHeaderIn,
    object_paths: Paths,
    fields: Bounded<FieldIn, 512>,
    excluded_paths: Paths,
    context_field_indices: Bounded<Decimal, 32>,
    coverage_parts: Bounded<PartIn, 4096>,
    fragment_ranges: Bounded<RangeIn, 1024>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct PlanIn {
    manifest: ManifestIn,
    manifest_digest: String,
    fragments: Bounded<CorrespondenceIn, 1024>,
}
impl PlanIn {
    pub(crate) fn core(self, scope: &ScopeIdentity) -> Result<HistoricalFragmentPlan> {
        let m = self.manifest;
        let descriptor = m.descriptor.core(scope)?;
        revision(Decimal(descriptor.expected_event_count))?;
        revision(Decimal(descriptor.expected_encoded_bytes))?;
        let parent = m.parent.core()?;
        revision(Decimal(parent.ordinal))?;
        if parent.encoded_bytes > MAX_HISTORICAL_PAGE_BYTES {
            return Err("INVALID_REQUEST");
        }
        Ok(HistoricalFragmentPlan {
            manifest: HistoricalFragmentManifest {
                format: m.format,
                selection_profile: m.selection_profile,
                fragmentation_profile: m.fragmentation_profile,
                body_limit: count(m.body_limit, MAX_HISTORICAL_FRAGMENT_BODY_BYTES)?,
                descriptor,
                parent,
                object_paths: paths(m.object_paths),
                fields: m
                    .fields
                    .0
                    .into_iter()
                    .map(|f| {
                        Ok(HistoricalFragmentField {
                            path: f.path.0,
                            raw_value_bytes: count(f.raw_value_bytes, MAX_HISTORICAL_PAGE_BYTES)?,
                            field_digest: f.field_digest,
                        })
                    })
                    .collect::<Result<_>>()?,
                excluded_paths: paths(m.excluded_paths),
                context_field_indices: m
                    .context_field_indices
                    .0
                    .into_iter()
                    .map(|v| count(v, 511))
                    .collect::<Result<_>>()?,
                coverage_parts: m
                    .coverage_parts
                    .0
                    .into_iter()
                    .map(|p| {
                        Ok(match p {
                            PartIn::WholeJson { field_index } => {
                                HistoricalCoveragePart::WholeJson {
                                    field_index: count(field_index, 511)?,
                                }
                            }
                            PartIn::JsonStringSlice {
                                field_index,
                                start,
                                end,
                                total,
                                slice_digest,
                            } => HistoricalCoveragePart::JsonStringSlice {
                                field_index: count(field_index, 511)?,
                                start: count(start, MAX_HISTORICAL_PAGE_BYTES)?,
                                end: count(end, MAX_HISTORICAL_PAGE_BYTES)?,
                                total: count(total, MAX_HISTORICAL_PAGE_BYTES)?,
                                slice_digest,
                            },
                        })
                    })
                    .collect::<Result<_>>()?,
                fragment_ranges: m
                    .fragment_ranges
                    .0
                    .into_iter()
                    .map(|r| {
                        Ok(HistoricalFragmentRange {
                            start: count(r.start, 4096)?,
                            end: count(r.end, 4096)?,
                        })
                    })
                    .collect::<Result<_>>()?,
            },
            manifest_digest: self.manifest_digest,
            fragments: self
                .fragments
                .0
                .into_iter()
                .map(|f| {
                    Ok(HistoricalFragmentCorrespondence {
                        fragment_id: f.fragment_id,
                        body_digest: f.body_digest,
                        body_bytes: count(f.body_bytes, MAX_HISTORICAL_FRAGMENT_BODY_BYTES)?,
                    })
                })
                .collect::<Result<_>>()?,
        })
    }
}
pub(crate) fn plan(p: &HistoricalFragmentPlan) -> Value {
    let m = &p.manifest;
    json!({"manifest":{"format":m.format,"selectionProfile":m.selection_profile,"fragmentationProfile":m.fragmentation_profile,"bodyLimit":m.body_limit.to_string(),"descriptor":descriptor(&m.descriptor),"parent":source_header(&m.parent),"objectPaths":m.object_paths,"fields":m.fields.iter().map(|f| json!({"path":f.path,"rawValueBytes":f.raw_value_bytes.to_string(),"fieldDigest":f.field_digest})).collect::<Vec<_>>(),"excludedPaths":m.excluded_paths,"contextFieldIndices":m.context_field_indices.iter().map(usize::to_string).collect::<Vec<_>>(),"coverageParts":m.coverage_parts.iter().map(|p| match p {
        HistoricalCoveragePart::WholeJson { field_index } => json!({"kind":"whole_json","fieldIndex":field_index.to_string()}),
        HistoricalCoveragePart::JsonStringSlice { field_index,start,end,total,slice_digest } => json!({"kind":"json_string_slice","fieldIndex":field_index.to_string(),"start":start.to_string(),"end":end.to_string(),"total":total.to_string(),"sliceDigest":slice_digest}),
    }).collect::<Vec<_>>(),"fragmentRanges":m.fragment_ranges.iter().map(|r| json!({"start":r.start.to_string(),"end":r.end.to_string()})).collect::<Vec<_>>()},"manifestDigest":p.manifest_digest,"fragments":p.fragments.iter().map(|f| json!({"fragmentId":f.fragment_id,"bodyDigest":f.body_digest,"bodyBytes":f.body_bytes.to_string()})).collect::<Vec<_>>()})
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(crate) struct ObserverIn {
    descriptor: DescriptorIn,
    expected_stage_revision: Decimal,
    entry: EntryIn,
    plan: PlanIn,
    fragment_index: Decimal,
}
impl ObserverIn {
    pub(crate) fn core(self, scope: &ScopeIdentity) -> Result<HistoricalFragmentObserverInput> {
        let entry = self.entry.core()?;
        revision(Decimal(entry.ordinal))?;
        Ok(HistoricalFragmentObserverInput {
            descriptor: self.descriptor.core(scope)?,
            expected_stage_revision: revision(self.expected_stage_revision)?,
            entry,
            plan: self.plan.core(scope)?,
            fragment_index: count(self.fragment_index, 1023)?,
        })
    }
}
#[derive(Deserialize)]
#[serde(tag = "operation", rename_all = "snake_case", deny_unknown_fields)]
enum Request {
    #[serde(rename_all = "camelCase")]
    PlanHistoricalFragments {
        wire_version: u32,
        scope: ScopeWire,
        descriptor: DescriptorIn,
        entry: EntryIn,
        selection: PrepareSource,
        selection_profile: String,
        context_paths: Bounded<Path, 32>,
        #[serde(default)]
        source_envelope_max_bytes: Option<Decimal>,
    },
    #[serde(rename_all = "camelCase")]
    RenderHistoricalFragment {
        wire_version: u32,
        scope: ScopeWire,
        descriptor: DescriptorIn,
        entry: EntryIn,
        selection: PrepareSource,
        selection_profile: String,
        context_paths: Bounded<Path, 32>,
        plan: PlanIn,
        fragment_index: Decimal,
    },
}
fn reply(value: Value) -> Result<String> {
    let reply = serde_json::to_string(&value).map_err(|_| "NATIVE_FAILURE")?;
    if reply.len() > REPLY_BYTES {
        return Err("CANNOT_FIT");
    }
    Ok(reply)
}
pub(crate) fn execute(input: &str) -> Result<String> {
    if input.len() > REQUEST_BYTES {
        return Err("CANNOT_FIT");
    }
    let request: Request = serde_json::from_str(input).map_err(|_| "INVALID_REQUEST")?;
    let (name, scope, value) = match request {
        Request::PlanHistoricalFragments {
            wire_version,
            scope,
            descriptor,
            entry,
            selection,
            selection_profile,
            context_paths,
            source_envelope_max_bytes,
        } => {
            if wire_version != 1 {
                return Err("INCOMPATIBLE_WIRE");
            }
            let scope: ScopeIdentity = scope.into();
            let descriptor = descriptor.core(&scope)?;
            let entry = entry.core()?;
            revision(Decimal(entry.ordinal))?;
            let selection = selection.into_core();
            let contexts = context_paths.0.into_iter().map(|p| p.0).collect::<Vec<_>>();
            let p = match source_envelope_max_bytes {
                Some(n) => plan_installed_historical_fragments(
                    &descriptor,
                    &entry,
                    &selection,
                    &selection_profile,
                    &contexts,
                    count(n, MAX_HISTORICAL_FRAGMENT_BODY_BYTES)?,
                ),
                None => plan_historical_fragments(
                    &descriptor,
                    &entry,
                    &selection,
                    &selection_profile,
                    &contexts,
                ),
            }
            .map_err(stage_code)?;
            ("plan_historical_fragments", scope, plan(&p))
        }
        Request::RenderHistoricalFragment {
            wire_version,
            scope,
            descriptor,
            entry,
            selection,
            selection_profile,
            context_paths,
            plan,
            fragment_index,
        } => {
            if wire_version != 1 {
                return Err("INCOMPATIBLE_WIRE");
            }
            let scope: ScopeIdentity = scope.into();
            let descriptor = descriptor.core(&scope)?;
            let entry = entry.core()?;
            revision(Decimal(entry.ordinal))?;
            let p = plan.core(&scope)?;
            let r = render_historical_fragment(
                &descriptor,
                &entry,
                &selection.into_core(),
                &selection_profile,
                &context_paths.0.into_iter().map(|p| p.0).collect::<Vec<_>>(),
                &p,
                count(fragment_index, 1023)?,
            )
            .map_err(stage_code)?;
            (
                "render_historical_fragment",
                scope,
                json!({"body":r.body,"bodyBytes":r.body_bytes.to_string(),"bodyDigest":r.body_digest}),
            )
        }
    };
    reply(
        json!({"wireVersion":1,"status":"ok","operation":name,"scope":scope_value(&scope),"result":value}),
    )
}
#[cfg(test)]
#[path = "historical_fragment_wire_tests.rs"]
mod tests;
