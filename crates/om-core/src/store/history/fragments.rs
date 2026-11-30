//! Pure protected candidates, not sealed-import, policy, or examination authority.
//! SourceFields accounts for supplied partitions only, not unknown event semantics.
use super::*;
use crate::{
    source_json::{JsonError, PathPart},
    source_prepare::{extract_source, validate_sources, SourceFields},
};
use std::io::{self, Write};

pub const HISTORICAL_FRAGMENT_SELECTION_PROFILE: &str = "openclaw-2026.11.5/historical-event-v1";
pub const MAX_HISTORICAL_FRAGMENT_BODY_BYTES: usize = 65_536;
const MAX_CONTEXT_BYTES: usize = 8192;
pub(super) const MAX_PARTS: usize = 4096;
pub(in crate::store) const MAX_FRAGMENTS: usize = 1024;
pub(super) const MAX_MANIFEST_BYTES: usize = 2 * 1024 * 1024;
const GUIDANCE: &str = "These are portions of one historical event, not proof the entire event was examined. Adjacent portions may carry qualifications. Repeated context is not additional coverage; string slices are not original complete values.";

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalFragmentField {
    pub path: Vec<PathPart>,
    pub raw_value_bytes: usize,
    pub field_digest: String,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum HistoricalCoveragePart {
    WholeJson {
        field_index: usize,
    },
    JsonStringSlice {
        field_index: usize,
        start: usize,
        end: usize,
        total: usize,
        slice_digest: String,
    },
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalFragmentRange {
    /// Half-open coverage-part indices, never byte ranges over an event.
    pub start: usize,
    pub end: usize,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalFragmentManifest {
    pub format: String,
    pub selection_profile: String,
    pub fragmentation_profile: String,
    /// V1: inner fragment bytes. V2 installed profile: final source-envelope bytes.
    pub body_limit: usize,
    /// Caller validation context only. Does not prove actual sealed DB authority.
    pub descriptor: HistoricalImportDescriptor,
    pub parent: HistoricalSourceHeader,
    /// Preserve exact order and allowed repetitions of container-inspection paths.
    pub object_paths: Vec<Vec<PathPart>>,
    pub fields: Vec<HistoricalFragmentField>,
    pub excluded_paths: Vec<Vec<PathPart>>,
    pub context_field_indices: Vec<usize>,
    pub coverage_parts: Vec<HistoricalCoveragePart>,
    pub fragment_ranges: Vec<HistoricalFragmentRange>,
}
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalFragmentCorrespondence {
    pub fragment_id: String,
    pub body_digest: String,
    pub body_bytes: usize,
}
/// Metadata only, owned by the caller. Claimed plans are verified by recomputation.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalFragmentPlan {
    pub manifest: HistoricalFragmentManifest,
    pub manifest_digest: String,
    pub fragments: Vec<HistoricalFragmentCorrespondence>,
}
/// Exact bounded renderer output, with no model/admission/checkpoint effects.
#[derive(Clone, PartialEq, Eq)]
pub struct HistoricalRenderedFragment {
    pub body: String,
    pub body_bytes: usize,
    pub body_digest: String,
}
protected_debug!(
    HistoricalFragmentField,
    HistoricalCoveragePart,
    HistoricalFragmentRange,
    HistoricalFragmentManifest,
    HistoricalFragmentCorrespondence,
    HistoricalFragmentPlan,
    HistoricalRenderedFragment
);

fn json_error(error: JsonError) -> StoreError {
    invalid(match error {
        JsonError::CannotFit => ValidationError::RequestTooLarge,
        JsonError::InvalidPath => ValidationError::InvalidPath,
        _ => ValidationError::InvalidSource,
    })
}
fn too_large() -> StoreError {
    invalid(ValidationError::RequestTooLarge)
}
pub(super) fn digest(domain: &[u8], bytes: &[u8]) -> String {
    let mut hash = Sha256::new();
    hash.update(domain);
    hash.update(bytes);
    format!("{:x}", hash.finalize())
}
struct BoundedWriter {
    bytes: Vec<u8>,
    limit: usize,
}
impl Write for BoundedWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
            return Err(io::Error::other("CANNOT_FIT"));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
pub(super) fn bounded_json<T: Serialize>(value: &T, limit: usize) -> Result<String> {
    let mut writer = BoundedWriter {
        bytes: Vec::new(),
        limit,
    };
    serde_json::to_writer(&mut writer, value).map_err(|_| too_large())?;
    String::from_utf8(writer.bytes).map_err(|_| StoreError::Encoding)
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ContextField<'a> {
    path: &'a [PathPart],
    kind: &'static str,
    value_json: &'a str,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ContextEnvelope<'a> {
    context_fields: Vec<ContextField<'a>>,
}
#[derive(Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum CoverageField<'a> {
    #[serde(rename_all = "camelCase")]
    WholeJson {
        path: &'a [PathPart],
        value_json: &'a str,
    },
    #[serde(rename_all = "camelCase")]
    JsonStringSlice {
        path: &'a [PathPart],
        slice_json: String,
        start: usize,
        end: usize,
        total: usize,
    },
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Body<'a> {
    format: &'static str,
    parent_source_id: &'a str,
    parent_content_digest: &'a str,
    fragment_index: usize,
    guidance: &'static str,
    context_fields: Vec<ContextField<'a>>,
    fields: Vec<CoverageField<'a>>,
}
fn context_fields<'a>(
    selection: &'a SourceFields,
    raw: &[&'a str],
    indices: &[usize],
) -> Vec<ContextField<'a>> {
    indices
        .iter()
        .map(|&i| ContextField {
            path: &selection.value_paths[i],
            kind: "repeated_context",
            value_json: raw[i],
        })
        .collect()
}
fn inner_body(
    event: &HistoricalEntry,
    selection: &SourceFields,
    raw: &[&str],
    contexts: &[usize],
    parts: &[HistoricalCoveragePart],
    index: usize,
) -> Result<String> {
    let fields = parts
        .iter()
        .map(|part| match *part {
            HistoricalCoveragePart::WholeJson { field_index } => CoverageField::WholeJson {
                path: &selection.value_paths[field_index],
                value_json: raw[field_index],
            },
            HistoricalCoveragePart::JsonStringSlice {
                field_index,
                start,
                end,
                total,
                ..
            } => CoverageField::JsonStringSlice {
                path: &selection.value_paths[field_index],
                slice_json: format!("\"{}\"", &raw[field_index][1 + start..1 + end]),
                start,
                end,
                total,
            },
        })
        .collect();
    bounded_json(
        &Body {
            format: "om-historical-source-fragment-v1",
            parent_source_id: &event.source.entry_id,
            parent_content_digest: &event.source.content_digest,
            fragment_index: index,
            guidance: GUIDANCE,
            context_fields: context_fields(selection, raw, contexts),
            fields,
        },
        MAX_HISTORICAL_FRAGMENT_BODY_BYTES,
    )
}

/// Explicit profile handling preserves all legacy manifest bytes and hash domains.
pub(super) fn envelope_limit(m: &HistoricalFragmentManifest) -> Result<Option<usize>> {
    match (
        m.format.as_str(),
        m.fragmentation_profile.as_str(),
        m.body_limit,
    ) {
        (
            "om-historical-fragment-plan-v1",
            "raw-json-string-v1",
            MAX_HISTORICAL_FRAGMENT_BODY_BYTES,
        ) => Ok(None),
        ("om-historical-fragment-plan-v2", "installed-source-envelope-v1", n)
            if n > 0 && n <= MAX_HISTORICAL_FRAGMENT_BODY_BYTES =>
        {
            Ok(Some(n))
        }
        _ => Err(StoreError::ReadBindingMismatch),
    }
}
fn body(
    event: &HistoricalEntry,
    selection: &SourceFields,
    raw: &[&str],
    contexts: &[usize],
    parts: &[HistoricalCoveragePart],
    index: usize,
    envelope_limit: Option<usize>,
) -> Result<String> {
    let rendered = inner_body(event, selection, raw, contexts, parts, index)?;
    if let Some(limit) = envelope_limit {
        // Fixed-length hexadecimal sizing template, never a returned citation.
        crate::source_prepare::fit_fragment_source_envelope(
            &format!("historical-fragment:{}", "0".repeat(64)),
            &rendered,
            limit,
        )
        .map_err(json_error)?;
    }
    Ok(rendered)
}

/// Descriptor validation is not evidence of DB seal or source-policy authority.
/// Exact supplied selections, including ordered inspection paths, bind identity.
pub fn plan_historical_fragments(
    descriptor: &HistoricalImportDescriptor,
    event: &HistoricalEntry,
    selection: &SourceFields,
    selection_profile: &str,
    context_paths: &[Vec<PathPart>],
) -> Result<HistoricalFragmentPlan> {
    plan_with_profile(
        descriptor,
        event,
        selection,
        selection_profile,
        context_paths,
        None,
    )
}

/// Installed profile binds the final source-fields ceiling into durable plan identity.
pub fn plan_installed_historical_fragments(
    descriptor: &HistoricalImportDescriptor,
    event: &HistoricalEntry,
    selection: &SourceFields,
    selection_profile: &str,
    context_paths: &[Vec<PathPart>],
    source_envelope_max_bytes: usize,
) -> Result<HistoricalFragmentPlan> {
    if source_envelope_max_bytes == 0
        || source_envelope_max_bytes > MAX_HISTORICAL_FRAGMENT_BODY_BYTES
    {
        return Err(too_large());
    }
    plan_with_profile(
        descriptor,
        event,
        selection,
        selection_profile,
        context_paths,
        Some(source_envelope_max_bytes),
    )
}
fn plan_with_profile(
    descriptor: &HistoricalImportDescriptor,
    event: &HistoricalEntry,
    selection: &SourceFields,
    selection_profile: &str,
    context_paths: &[Vec<PathPart>],
    envelope_limit: Option<usize>,
) -> Result<HistoricalFragmentPlan> {
    validate_descriptor(descriptor, &descriptor.scope)?;
    // Reuse validators without cloning the protected event body.
    if event.raw_json.len() > MAX_HISTORICAL_PAGE_BYTES {
        return Err(too_large());
    }
    validate_native(&event.native)?;
    let root: &serde_json::value::RawValue = serde_json::from_str(&event.raw_json)
        .map_err(|_| invalid(ValidationError::InvalidSource))?;
    if !root.get().starts_with('{')
        || event.ordinal >= descriptor.expected_event_count
        || event.raw_json.len() as u64 + 1 > descriptor.expected_encoded_bytes
        || event.origin != ORIGIN
        || selection_profile != HISTORICAL_FRAGMENT_SELECTION_PROFILE
        || selection.captured_json != event.raw_json
        || selection.source_id != event.source.entry_id
        || source_reference(descriptor, event.ordinal, &event.raw_json, &event.native)?
            != event.source
    {
        return Err(invalid(ValidationError::InvalidSource));
    }
    validate_sources(std::slice::from_ref(selection)).map_err(json_error)?;
    let raw = extract_source(selection, &mut 0, &mut 0).map_err(json_error)?;
    if context_paths.len() > 32 {
        return Err(too_large());
    }
    let mut contexts = Vec::new();
    for path in context_paths {
        let index = selection
            .value_paths
            .iter()
            .position(|p| p == path)
            .ok_or_else(|| invalid(ValidationError::InvalidPath))?;
        if contexts.contains(&index) {
            return Err(invalid(ValidationError::InvalidPath));
        }
        contexts.push(index);
    }
    bounded_json(
        &ContextEnvelope {
            context_fields: context_fields(selection, &raw, &contexts),
        },
        MAX_CONTEXT_BYTES,
    )?;
    let mut manifest = HistoricalFragmentManifest {
        format: if envelope_limit.is_some() {
            "om-historical-fragment-plan-v2"
        } else {
            "om-historical-fragment-plan-v1"
        }
        .into(),
        selection_profile: selection_profile.into(),
        fragmentation_profile: if envelope_limit.is_some() {
            "installed-source-envelope-v1"
        } else {
            "raw-json-string-v1"
        }
        .into(),
        body_limit: envelope_limit.unwrap_or(MAX_HISTORICAL_FRAGMENT_BODY_BYTES),
        descriptor: descriptor.clone(),
        parent: HistoricalSourceHeader {
            ordinal: event.ordinal,
            native: event.native.clone(),
            source: event.source.clone(),
            origin: event.origin,
            encoded_bytes: event.raw_json.len(),
        },
        object_paths: selection.object_paths.clone(),
        fields: selection
            .value_paths
            .iter()
            .zip(&raw)
            .map(|(path, value)| HistoricalFragmentField {
                path: path.clone(),
                raw_value_bytes: value.len(),
                field_digest: digest(b"om-historical-fragment-field-v1\0", value.as_bytes()),
            })
            .collect(),
        excluded_paths: selection.excluded_paths.clone(),
        context_field_indices: contexts.clone(),
        coverage_parts: Vec::new(),
        fragment_ranges: Vec::new(),
    };
    // Refuse excessive path metadata before expanding any coverage.
    bounded_json(&manifest, MAX_MANIFEST_BYTES)?;
    let mut fragments = Vec::new();
    let mut start = 0;
    for (field_index, value) in raw[..selection.value_paths.len()].iter().enumerate() {
        let whole = HistoricalCoveragePart::WholeJson { field_index };
        let mut candidate = manifest.coverage_parts[start..].to_vec();
        candidate.push(whole.clone());
        if body(
            event,
            selection,
            &raw,
            &contexts,
            &candidate,
            fragments.len(),
            envelope_limit,
        )
        .is_ok()
        {
            push_part(&mut manifest.coverage_parts, whole)?;
            continue;
        }
        // Keep values whole if they fit an empty fragment at its actual next index.
        let next_index = fragments.len() + usize::from(start < manifest.coverage_parts.len());
        if body(
            event,
            selection,
            &raw,
            &contexts,
            std::slice::from_ref(&whole),
            next_index,
            envelope_limit,
        )
        .is_ok()
        {
            flush(
                event,
                selection,
                &raw,
                &contexts,
                &mut manifest,
                &mut fragments,
                &mut start,
            )?;
            push_part(&mut manifest.coverage_parts, whole)?;
            continue;
        }
        if !value.starts_with('"') {
            return Err(too_large());
        }
        let boundaries = string_boundaries(value)?;
        let interior = &value[1..value.len() - 1];
        if interior.is_empty() {
            return Err(too_large());
        }
        let mut at = 0;
        while at + 1 < boundaries.len() {
            // No substring larger than the body limit can fit. Binary search
            // bounded lexeme candidates, never serialize a growing MiB prefix.
            let end_limit = boundaries[at]
                .saturating_add(envelope_limit.unwrap_or(MAX_HISTORICAL_FRAGMENT_BODY_BYTES));
            let mut lo = at + 1;
            let mut hi = boundaries.partition_point(|&offset| offset <= end_limit);
            let mut best = None;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                let part = slice_part(field_index, boundaries[at], boundaries[mid], interior.len());
                let mut candidate = manifest.coverage_parts[start..].to_vec();
                candidate.push(part);
                if body(
                    event,
                    selection,
                    &raw,
                    &contexts,
                    &candidate,
                    fragments.len(),
                    envelope_limit,
                )
                .is_ok()
                {
                    best = Some(mid);
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            let Some(end) = best else {
                if start == manifest.coverage_parts.len() {
                    return Err(too_large());
                }
                flush(
                    event,
                    selection,
                    &raw,
                    &contexts,
                    &mut manifest,
                    &mut fragments,
                    &mut start,
                )?;
                continue;
            };
            let mut part = slice_part(field_index, boundaries[at], boundaries[end], interior.len());
            if let HistoricalCoveragePart::JsonStringSlice { slice_digest, .. } = &mut part {
                *slice_digest = digest(
                    b"om-historical-fragment-slice-v1\0",
                    interior[boundaries[at]..boundaries[end]].as_bytes(),
                );
            }
            push_part(&mut manifest.coverage_parts, part)?;
            at = end;
            if at + 1 < boundaries.len() {
                flush(
                    event,
                    selection,
                    &raw,
                    &contexts,
                    &mut manifest,
                    &mut fragments,
                    &mut start,
                )?;
            }
        }
    }
    flush(
        event,
        selection,
        &raw,
        &contexts,
        &mut manifest,
        &mut fragments,
        &mut start,
    )?;
    let payload = bounded_json(&manifest, MAX_MANIFEST_BYTES)?;
    let manifest_digest = digest(b"om-historical-fragment-manifest-v1\0", payload.as_bytes());
    for (index, fragment) in fragments.iter_mut().enumerate() {
        fragment.fragment_id = format!(
            "historical-fragment:{}",
            digest(
                b"om-historical-fragment-id-v1\0",
                encode(&(&manifest_digest, index))?.as_bytes()
            )
        );
    }
    Ok(HistoricalFragmentPlan {
        manifest,
        manifest_digest,
        fragments,
    })
}
fn push_part(parts: &mut Vec<HistoricalCoveragePart>, part: HistoricalCoveragePart) -> Result<()> {
    if parts.len() == MAX_PARTS {
        return Err(too_large());
    }
    parts.push(part);
    Ok(())
}
fn slice_part(
    field_index: usize,
    start: usize,
    end: usize,
    total: usize,
) -> HistoricalCoveragePart {
    HistoricalCoveragePart::JsonStringSlice {
        field_index,
        start,
        end,
        total,
        slice_digest: String::new(),
    }
}
fn flush(
    event: &HistoricalEntry,
    selection: &SourceFields,
    raw: &[&str],
    contexts: &[usize],
    manifest: &mut HistoricalFragmentManifest,
    fragments: &mut Vec<HistoricalFragmentCorrespondence>,
    start: &mut usize,
) -> Result<()> {
    if *start == manifest.coverage_parts.len() {
        return Ok(());
    }
    if fragments.len() == MAX_FRAGMENTS {
        return Err(too_large());
    }
    let rendered = body(
        event,
        selection,
        raw,
        contexts,
        &manifest.coverage_parts[*start..],
        fragments.len(),
        envelope_limit(manifest)?,
    )?;
    fragments.push(HistoricalFragmentCorrespondence {
        fragment_id: String::new(),
        body_digest: digest(b"om-historical-fragment-body-v1\0", rendered.as_bytes()),
        body_bytes: rendered.len(),
    });
    manifest.fragment_ranges.push(HistoricalFragmentRange {
        start: *start,
        end: manifest.coverage_parts.len(),
    });
    *start = manifest.coverage_parts.len();
    Ok(())
}

/// Verify the entire claimed metadata first, then return one bounded candidate.
/// Recomputing never retains duplicate source bodies or advances stage progress.
pub fn render_historical_fragment(
    descriptor: &HistoricalImportDescriptor,
    event: &HistoricalEntry,
    selection: &SourceFields,
    selection_profile: &str,
    context_paths: &[Vec<PathPart>],
    claimed: &HistoricalFragmentPlan,
    fragment_index: usize,
) -> Result<HistoricalRenderedFragment> {
    let verified = plan_with_profile(
        descriptor,
        event,
        selection,
        selection_profile,
        context_paths,
        envelope_limit(&claimed.manifest)?,
    )?;
    if verified != *claimed {
        return Err(StoreError::ReadBindingMismatch);
    }
    let range = verified
        .manifest
        .fragment_ranges
        .get(fragment_index)
        .ok_or(StoreError::InvalidCursor)?;
    let raw = extract_source(selection, &mut 0, &mut 0).map_err(json_error)?;
    let rendered = body(
        event,
        selection,
        &raw,
        &verified.manifest.context_field_indices,
        &verified.manifest.coverage_parts[range.start..range.end],
        fragment_index,
        envelope_limit(&verified.manifest)?,
    )?;
    if let Some(limit) = envelope_limit(&verified.manifest)? {
        crate::source_prepare::fit_fragment_source_envelope(
            &verified.fragments[fragment_index].fragment_id,
            &rendered,
            limit,
        )
        .map_err(json_error)?;
    }
    let body_digest = digest(b"om-historical-fragment-body-v1\0", rendered.as_bytes());
    let correspondence = &verified.fragments[fragment_index];
    if rendered.len() != correspondence.body_bytes || body_digest != correspondence.body_digest {
        return Err(StoreError::ReadBindingMismatch);
    }
    Ok(HistoricalRenderedFragment {
        body_bytes: rendered.len(),
        body: rendered,
        body_digest,
    })
}

/// Original interior byte boundaries: a Unicode scalar, simple escape, or a
/// complete Unicode escape (paired surrogates form one indivisible unit).
fn string_boundaries(raw: &str) -> Result<Vec<usize>> {
    // RawValue permits unpaired surrogate spelling; splitting must not repair it.
    serde_json::from_str::<String>(raw).map_err(|_| invalid(ValidationError::InvalidSource))?;
    let interior = &raw[1..raw.len() - 1];
    let bytes = interior.as_bytes();
    let mut boundaries = vec![0];
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at] != b'\\' {
            at += interior[at..]
                .chars()
                .next()
                .ok_or_else(|| invalid(ValidationError::InvalidSource))?
                .len_utf8();
        } else if bytes[at + 1] != b'u' {
            at += 2;
        } else {
            let code = u16::from_str_radix(&interior[at + 2..at + 6], 16)
                .map_err(|_| invalid(ValidationError::InvalidSource))?;
            at += if (0xd800..=0xdbff).contains(&code) {
                12
            } else {
                6
            };
        }
        boundaries.push(at);
    }
    Ok(boundaries)
}
