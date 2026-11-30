//! Bounded protected field preparation. Caller claims and paths grant no authority.
use crate::source_json::{inspect_shared, JsonError, PathPart, MAX_CAPTURE};
use serde::Serialize;
use std::{
    collections::HashSet,
    io::{self, Write},
};

/// Protected input intentionally has no Debug implementation.
#[derive(Serialize)]
pub struct SourceFields {
    pub source_id: String,
    pub captured_json: String,
    pub object_paths: Vec<Vec<PathPart>>,
    pub value_paths: Vec<Vec<PathPart>>,
    pub excluded_paths: Vec<Vec<PathPart>>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExcludedPaths {
    pub source_id: String,
    pub paths: Vec<Vec<PathPart>>,
}
/// Candidate bytes are not model-authorized input or examination evidence.
pub struct PreparedFields {
    pub body: String,
    pub body_bytes: usize,
    pub excluded: Vec<ExcludedPaths>,
}
#[derive(Serialize)]
struct Envelope<'a> {
    format: &'static str,
    sources: Vec<Source<'a>>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Source<'a> {
    source_id: &'a str,
    fields: Vec<Field<'a>>,
}
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Field<'a> {
    path: &'a [PathPart],
    value_json: &'a str,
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
fn validate_path(path: &[PathPart]) -> Result<(), JsonError> {
    if path.len() > 16 {
        return Err(JsonError::CannotFit);
    }
    for part in path {
        if let PathPart::Key(key) = part {
            if key.is_empty() {
                return Err(JsonError::InvalidRequest);
            }
            if key.len() > 1024 {
                return Err(JsonError::CannotFit);
            }
        }
    }
    Ok(())
}
/// Exact spelling is embedded as JSON strings. Entire batches succeed or refuse.
pub fn prepare_source_fields(
    sources: &[SourceFields],
    max_output_bytes: usize,
) -> Result<PreparedFields, JsonError> {
    if sources.is_empty() || max_output_bytes == 0 {
        return Err(JsonError::InvalidRequest);
    }
    if sources.len() > 16 || max_output_bytes > MAX_CAPTURE {
        return Err(JsonError::CannotFit);
    }
    validate_sources(sources)?;
    let mut work = 0;
    let mut extracted = 0;
    let mut output = Vec::with_capacity(sources.len());
    for source in sources {
        let raw = extract_source(source, &mut work, &mut extracted)?;
        output.push(Source {
            source_id: &source.source_id,
            fields: source
                .value_paths
                .iter()
                .zip(raw)
                .map(|(path, value_json)| Field { path, value_json })
                .collect(),
        });
    }
    let body = write_envelope(output, max_output_bytes)?;
    Ok(PreparedFields {
        body_bytes: body.len(),
        body,
        excluded: sources
            .iter()
            .map(|s| ExcludedPaths {
                source_id: s.source_id.clone(),
                paths: s.excluded_paths.clone(),
            })
            .collect(),
    })
}

/// The exact final fragment field representation, including ID, wrapper and escaping.
/// Sizing templates must have the same escaped length as the eventual source ID.
pub(crate) fn fit_fragment_source_envelope(
    source_id: &str,
    body: &str,
    limit: usize,
) -> Result<(), JsonError> {
    let path = [PathPart::Key("fragment".into())];
    write_envelope(
        vec![Source {
            source_id,
            fields: vec![Field {
                path: &path,
                value_json: body,
            }],
        }],
        limit,
    )
    .map(|_| ())
}
fn write_envelope(output: Vec<Source<'_>>, max_output_bytes: usize) -> Result<String, JsonError> {
    let mut writer = BoundedWriter {
        bytes: Vec::new(),
        limit: max_output_bytes,
    };
    serde_json::to_writer(
        &mut writer,
        &Envelope {
            format: "om-source-fields-v1",
            sources: output,
        },
    )
    .map_err(|_| JsonError::CannotFit)?;
    String::from_utf8(writer.bytes).map_err(|_| JsonError::InvalidJson)
}

/// Shared structural validation only; selection assertions grant no authority.
pub(crate) fn validate_sources(sources: &[SourceFields]) -> Result<(), JsonError> {
    let mut ids = HashSet::new();
    let mut captures = 0usize;
    let mut paths = 0usize;
    for source in sources {
        if source.source_id.trim().is_empty()
            || !ids.insert(source.source_id.as_str())
            || source.value_paths.is_empty()
        {
            return Err(JsonError::InvalidRequest);
        }
        if source.source_id.len() > 1024 {
            return Err(JsonError::CannotFit);
        }
        captures = captures
            .checked_add(source.captured_json.len())
            .ok_or(JsonError::CannotFit)?;
        paths += source.object_paths.len() + source.value_paths.len() + source.excluded_paths.len();
        if captures > MAX_CAPTURE || paths > 512 {
            return Err(JsonError::CannotFit);
        }
        for path in source
            .object_paths
            .iter()
            .chain(&source.value_paths)
            .chain(&source.excluded_paths)
        {
            validate_path(path)?;
        }
        let partition: Vec<_> = source
            .value_paths
            .iter()
            .chain(&source.excluded_paths)
            .collect();
        for (i, path) in partition.iter().enumerate() {
            if path.is_empty() {
                return Err(JsonError::InvalidRequest);
            }
            if partition[..i]
                .iter()
                .any(|other| path.starts_with(other) || other.starts_with(path))
            {
                return Err(JsonError::InvalidRequest);
            }
        }
    }
    Ok(())
}

/// Validate/extract every partition before rendering; exclusions remain borrowed.
pub(crate) fn extract_source<'a>(
    source: &'a SourceFields,
    work: &mut usize,
    extracted: &mut usize,
) -> Result<Vec<&'a str>, JsonError> {
    let all: Vec<_> = source
        .value_paths
        .iter()
        .chain(&source.excluded_paths)
        .cloned()
        .collect();
    inspect_shared(
        &source.captured_json,
        &source.object_paths,
        &all,
        work,
        extracted,
    )
}
