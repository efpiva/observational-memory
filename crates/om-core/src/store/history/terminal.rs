//! Terminal routing over existing sealed-source and installed-plan readers only.
use super::*;
use crate::source_prepare::SourceFields;
use stages::fragment_stages;

pub(in crate::store) fn load(
    c: &Connection,
    key: &str,
    scope: &ScopeIdentity,
    r: &TerminalSourceReference,
) -> Result<Option<TerminalSourceContainer>> {
    let (import_id, snapshot_digest, ordinal) = match &r.origin {
        TerminalSourceOrigin::HistoricalEvent {
            import_id,
            snapshot_digest,
            ordinal,
        }
        | TerminalSourceOrigin::HistoricalFragment {
            import_id,
            snapshot_digest,
            ordinal,
            ..
        } => (import_id, snapshot_digest, *ordinal),
        _ => return Err(StoreError::ReadBindingMismatch),
    };
    // Exact lookup, never import discovery. Descriptor is stored authority for
    // immutable bounds only, not for policy, native acceptance or examination.
    let Some(status) = read_status(c, key, import_id, scope)? else {
        return Ok(None);
    };
    let d = status.descriptor;
    if d.snapshot_digest != *snapshot_digest || ordinal >= d.expected_event_count {
        return Err(StoreError::ReadBindingMismatch);
    }
    source_reads::require_sealed(c, key, &d, scope)?;
    let mut stmt = c.prepare(&format!(
        "{} WHERE scope=?1 AND import_id=?2 AND ordinal=?3",
        source_reads::HEADER_SELECT
    ))?;
    let mut rows = stmt.query(params![key, import_id, ordinal as i64])?;
    let Some(row) = rows.next()? else {
        return Ok(None);
    };
    let header = source_reads::header_row(row, &d)?;
    match &r.origin {
        TerminalSourceOrigin::HistoricalEvent { .. } => {
            if header.source != r.source {
                return Err(StoreError::ReadBindingMismatch);
            }
            Ok(Some(TerminalSourceContainer::HistoricalEvent {
                descriptor: d,
                header,
            }))
        }
        TerminalSourceOrigin::HistoricalFragment {
            manifest_digest,
            fragment_index,
            ..
        } => {
            let Some(plan) = fragment_stages::read_plan(c, key, &d, ordinal)? else {
                return Ok(None);
            };
            if plan.manifest.parent != header
                || plan.manifest_digest != *manifest_digest
                || *fragment_index >= plan.fragments.len()
                || fragment_stages::source(&plan, *fragment_index)? != r.source
            {
                return Err(StoreError::ReadBindingMismatch);
            }
            Ok(Some(TerminalSourceContainer::HistoricalFragment {
                descriptor: d,
                plan,
            }))
        }
        _ => Err(StoreError::ReadBindingMismatch),
    }
}

/// Invoked only after same-snapshot header equality and exact owner verification.
pub(in crate::store) fn body(
    c: &Connection,
    key: &str,
    h: &TerminalSourceHeader,
) -> Result<String> {
    let (d, parent) = match &h.container {
        TerminalSourceContainer::HistoricalEvent { descriptor, header } => (descriptor, header),
        TerminalSourceContainer::HistoricalFragment { descriptor, plan } => {
            (descriptor, &plan.manifest.parent)
        }
        _ => return Err(StoreError::ReadBindingMismatch),
    };
    let mut page = source_reads::read_bound(
        c,
        key,
        d,
        std::slice::from_ref(parent),
        MAX_HISTORICAL_PAGE_BYTES,
    )?;
    let entry = page.entries.pop().ok_or(StoreError::InvalidStoredData)?;
    match (&h.container, &h.reference.origin) {
        (
            TerminalSourceContainer::HistoricalEvent { .. },
            TerminalSourceOrigin::HistoricalEvent { .. },
        ) => Ok(entry.raw_json),
        (
            TerminalSourceContainer::HistoricalFragment { plan, .. },
            TerminalSourceOrigin::HistoricalFragment { fragment_index, .. },
        ) => {
            let m = &plan.manifest;
            let selection = SourceFields {
                source_id: entry.source.entry_id.clone(),
                captured_json: entry.raw_json.clone(),
                object_paths: m.object_paths.clone(),
                value_paths: m.fields.iter().map(|f| f.path.clone()).collect(),
                excluded_paths: m.excluded_paths.clone(),
            };
            let contexts: Vec<_> = m
                .context_field_indices
                .iter()
                .map(|&i| m.fields[i].path.clone())
                .collect();
            Ok(render_historical_fragment(
                d,
                &entry,
                &selection,
                &m.selection_profile,
                &contexts,
                plan,
                *fragment_index,
            )?
            .body)
        }
        _ => Err(StoreError::ReadBindingMismatch),
    }
}
