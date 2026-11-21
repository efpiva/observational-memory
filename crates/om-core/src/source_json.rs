//! Bounded structural inspection. Returned spelling is protected, unauthenticated data.
use serde::de::{self, MapAccess, SeqAccess, Visitor};
use serde::Deserializer;
use serde_json::value::RawValue;
use std::{collections::HashSet, fmt};

pub const MAX_CAPTURE: usize = 2 * 1024 * 1024;
const MAX_WORK: usize = 32 * 1024 * 1024;
#[derive(Clone, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(untagged)]
pub enum PathPart {
    Key(String),
    Index(u32),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JsonError {
    InvalidRequest,
    InvalidJson,
    AmbiguousObject,
    InvalidPath,
    CannotFit,
}
impl JsonError {
    pub fn code(self) -> &'static str {
        match self {
            Self::InvalidRequest => "INVALID_REQUEST",
            Self::InvalidJson => "INVALID_JSON",
            Self::AmbiguousObject => "AMBIGUOUS_OBJECT",
            Self::InvalidPath => "INVALID_PATH",
            Self::CannotFit => "CANNOT_FIT",
        }
    }
}
struct Container<'a, 'e> {
    part: Option<&'a PathPart>,
    error: &'e mut JsonError,
}
impl<'de> Visitor<'de> for Container<'_, '_> {
    type Value = Option<&'de RawValue>;
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("container")
    }
    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
        let mut keys = HashSet::new();
        let mut selected = None;
        while let Some(key) = map.next_key::<String>()? {
            if keys.len() == 4096 {
                *self.error = JsonError::CannotFit;
                return Err(de::Error::custom("LIMIT"));
            }
            if !keys.insert(key.clone()) {
                *self.error = JsonError::AmbiguousObject;
                return Err(de::Error::custom("AMBIGUOUS"));
            }
            let raw = map.next_value::<&'de RawValue>()?;
            if matches!(self.part, Some(PathPart::Key(wanted)) if wanted == &key) {
                selected = Some(raw);
            }
        }
        if self.part.is_some() && selected.is_none() {
            return Err(de::Error::custom("PATH"));
        }
        Ok(selected)
    }
    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<Self::Value, S::Error> {
        let mut count = 0;
        let mut selected = None;
        while let Some(raw) = seq.next_element::<&'de RawValue>()? {
            if count == 4096 {
                *self.error = JsonError::CannotFit;
                return Err(de::Error::custom("LIMIT"));
            }
            if matches!(self.part, Some(PathPart::Index(i)) if *i as usize == count) {
                selected = Some(raw);
            }
            count += 1;
        }
        if selected.is_none() {
            return Err(de::Error::custom("PATH"));
        }
        Ok(selected)
    }
}
fn charge(work: &mut usize, bytes: usize) -> Result<(), JsonError> {
    *work = work.checked_add(bytes).ok_or(JsonError::CannotFit)?;
    if *work > MAX_WORK {
        return Err(JsonError::CannotFit);
    }
    Ok(())
}
fn container<'de>(
    raw: &'de RawValue,
    part: Option<&PathPart>,
    work: &mut usize,
) -> Result<Option<&'de RawValue>, JsonError> {
    charge(work, raw.get().len())?;
    let mut error = JsonError::InvalidPath;
    let mut deserializer = serde_json::Deserializer::from_str(raw.get());
    deserializer
        .deserialize_any(Container {
            part,
            error: &mut error,
        })
        .map_err(|_| error)
}
fn resolve<'de>(
    root: &'de RawValue,
    path: &[PathPart],
    work: &mut usize,
) -> Result<&'de RawValue, JsonError> {
    let mut current = root;
    for part in path {
        current = container(current, Some(part), work)?.ok_or(JsonError::InvalidPath)?;
    }
    Ok(current)
}
/// Protected success data intentionally has no Debug implementation.
pub struct JsonInspection {
    pub values: Vec<String>,
}
/// All paths and outputs succeed together.
pub fn inspect_json(
    capture: &str,
    object_paths: &[Vec<PathPart>],
    value_paths: &[Vec<PathPart>],
) -> Result<JsonInspection, JsonError> {
    if capture.len() > MAX_CAPTURE || object_paths.len().saturating_add(value_paths.len()) > 512 {
        return Err(JsonError::CannotFit);
    }
    for path in object_paths.iter().chain(value_paths) {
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
    }
    let mut work = 0;
    let mut total = 0;
    Ok(JsonInspection {
        values: inspect_shared(capture, object_paths, value_paths, &mut work, &mut total)?
            .into_iter()
            .map(str::to_owned)
            .collect(),
    })
}
/// Preparation reuses this scan accounting across captures without cloning excluded data.
pub(crate) fn inspect_shared<'a>(
    capture: &'a str,
    object_paths: &[Vec<PathPart>],
    value_paths: &[Vec<PathPart>],
    work: &mut usize,
    total: &mut usize,
) -> Result<Vec<&'a str>, JsonError> {
    charge(work, capture.len())?;
    let root: &RawValue = serde_json::from_str(capture).map_err(|_| JsonError::InvalidJson)?;
    for path in object_paths {
        container(resolve(root, path, work)?, None, work)?;
    }
    let mut selected = Vec::with_capacity(value_paths.len());
    for path in value_paths {
        let raw = resolve(root, path, work)?.get();
        *total = total.checked_add(raw.len()).ok_or(JsonError::CannotFit)?;
        if *total > MAX_CAPTURE {
            return Err(JsonError::CannotFit);
        }
        selected.push(raw);
    }
    Ok(selected)
}
