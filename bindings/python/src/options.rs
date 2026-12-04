// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::path::PathBuf;

use opendal::{self as ocore, BytesRange};
use pyo3::Borrowed;
use pyo3::Bound;
use pyo3::PyAny;
use pyo3::PyErr;
use pyo3::PyResult;
use pyo3::buffer::PyBuffer;
use pyo3::conversion::FromPyObjectOwned;
use pyo3::exceptions::PyTypeError;
use pyo3::exceptions::PyValueError;
use pyo3::types::PyAnyMethods;
use pyo3::types::PyDict;
use pyo3::types::PyDictMethods;
use pyo3::types::PyString;
use pyo3::types::PyStringMethods;
use pyo3::types::PyTuple;
use pyo3::types::PyTupleMethods;
use pyo3::types::PyTypeMethods;

use crate::errors::RangeNotSatisfied;

mod generated;
pub use generated::*;

fn map_exception(name: &str, err: PyErr) -> PyErr {
    PyErr::new::<PyTypeError, _>(format!("Unable to convert key: {name}. Error: {err}"))
}

fn extract_optional<'py, T>(dict: &pyo3::Bound<'py, PyDict>, name: &str) -> PyResult<Option<T>>
where
    T: FromPyObjectOwned<'py>,
{
    match dict.get_item(name)? {
        Some(v) if !v.is_none() => v
            .extract::<T>()
            .map(Some)
            .map_err(|err| map_exception(name, err.into())),
        _ => Ok(None),
    }
}

fn downcast_kwargs<'a, 'py>(obj: Borrowed<'a, 'py, PyAny>) -> PyResult<pyo3::Bound<'py, PyDict>> {
    let obj: &pyo3::Bound<'_, PyAny> = &obj;
    obj.cast::<PyDict>()
        .cloned()
        .map_err(|_| PyErr::new::<PyTypeError, _>("Invalid type to convert, expected dict"))
}

const OPEN_READ_OPTION_KEYS: &[&str] = &[
    "version",
    "concurrent",
    "chunk",
    "gap",
    "offset",
    "prefetch",
    "size",
    "if_match",
    "if_none_match",
    "if_version_match",
    "if_version_not_match",
    "if_modified_since",
    "if_unmodified_since",
    "content_length_hint",
];

const READ_OPTION_KEYS: &[&str] = &[
    "version",
    "concurrent",
    "chunk",
    "gap",
    "offset",
    "prefetch",
    "size",
    "limit",
    "if_match",
    "if_none_match",
    "if_version_match",
    "if_version_not_match",
    "if_modified_since",
    "if_unmodified_since",
    "content_length_hint",
    "content_type",
    "cache_control",
    "content_disposition",
];

const WRITE_OPTION_KEYS: &[&str] = &[
    "append",
    "chunk",
    "concurrent",
    "cache_control",
    "content_type",
    "content_disposition",
    "content_encoding",
    "content_language",
    "if_match",
    "if_none_match",
    "if_version_match",
    "if_version_not_match",
    "if_not_exists",
    "if_not_changed",
    "user_metadata",
    "expires",
    "checksum",
];

const DELETE_OPTION_KEYS: &[&str] = &[
    "version",
    "recursive",
    "if_match",
    "if_none_match",
    "if_version_match",
    "if_version_not_match",
    "if_not_changed",
];

fn reject_unknown_kwargs(
    dict: &pyo3::Bound<'_, PyDict>,
    allowed: &[&str],
    allow_inapplicable_none: bool,
) -> PyResult<()> {
    for (key, value) in dict.iter() {
        let name = key
            .extract::<String>()
            .map_err(|_| PyTypeError::new_err("keyword argument names must be strings"))?;
        if !allowed.contains(&name.as_str())
            && !(allow_inapplicable_none
                && value.is_none()
                && (READ_OPTION_KEYS.contains(&name.as_str())
                    || WRITE_OPTION_KEYS.contains(&name.as_str())))
        {
            return Err(PyTypeError::new_err(format!(
                "open() got an unexpected keyword argument '{name}'"
            )));
        }
    }
    Ok(())
}

impl ReadOptions {
    /// Extract reader options for `open(..., "rb")`.
    ///
    /// Rejects a non-None `limit` and non-None response header overrides
    /// because reader options cannot carry them. Use `read()` for both.
    pub fn from_open_kwargs(dict: &pyo3::Bound<'_, PyDict>) -> PyResult<Self> {
        reject_unknown_kwargs(dict, OPEN_READ_OPTION_KEYS, true)?;
        // `limit` and the overrides are now absent or `None`, so they stay unset.
        dict.extract()
    }

    pub fn make_range(&self) -> BytesRange {
        let offset = self.offset.unwrap_or_default();

        BytesRange::new(offset, self.size)
    }

    /// Reject bounded ranges that cannot be sent as an HTTP Range header.
    pub fn validate_presign_range(&self) -> PyResult<()> {
        if let Some(size) = self.size {
            let offset = self.offset.unwrap_or_default();
            if size == 0 || offset.checked_add(size - 1).is_none() {
                return Err(RangeNotSatisfied::new_err(
                    "presigned read range must have a positive size and an end offset that fits in u64",
                ));
            }
        }
        Ok(())
    }

    /// Validate the options before selecting the reader path for prefetching.
    pub fn use_prefetch_reader(&self) -> PyResult<bool> {
        let enabled = self.prefetch.unwrap_or_default() > 0;
        if enabled
            && (self.content_type.is_some()
                || self.cache_control.is_some()
                || self.content_disposition.is_some())
        {
            return Err(PyValueError::new_err(
                "prefetch cannot be combined with response header overrides",
            ));
        }
        if enabled && self.limit.is_some() {
            return Err(PyValueError::new_err(
                "prefetch cannot be combined with limit",
            ));
        }
        Ok(enabled)
    }
}

impl DeleteOptions {
    /// Extract the options of a `delete_many` entry. Rejects unknown keys, so
    /// a misspelled condition fails instead of being dropped.
    pub fn from_entry(dict: &pyo3::Bound<'_, PyDict>) -> PyResult<Self> {
        for key in dict.keys() {
            let name = key
                .extract::<String>()
                .map_err(|_| PyTypeError::new_err("delete option names must be strings"))?;
            if !DELETE_OPTION_KEYS.contains(&name.as_str()) {
                return Err(PyTypeError::new_err(format!(
                    "delete_many() got an unexpected delete option '{name}'"
                )));
            }
        }
        dict.extract()
    }
}

const COMPOSE_SOURCE_KEYS: &[&str] = &["path", "version", "if_match", "if_not_changed"];

impl ComposeSourceOptions {
    /// Extract a `ComposeSource` dict: its required `path` and its options.
    /// Rejects unknown keys, so a misspelled option fails instead of being
    /// dropped.
    pub fn from_source(dict: &pyo3::Bound<'_, PyDict>) -> PyResult<(PathBuf, Self)> {
        for key in dict.keys() {
            let name = key
                .extract::<String>()
                .map_err(|_| PyTypeError::new_err("compose source keys must be strings"))?;
            if !COMPOSE_SOURCE_KEYS.contains(&name.as_str()) {
                return Err(PyTypeError::new_err(format!(
                    "compose() got an unexpected source key '{name}'"
                )));
            }
        }
        let path = dict
            .get_item("path")?
            .ok_or_else(|| PyTypeError::new_err("compose() got a source without a 'path' key"))?
            .extract::<PathBuf>()
            .map_err(|err| map_exception("path", err))?;
        Ok((path, dict.extract()?))
    }
}

impl WriteOptions {
    /// Extract writer options for `open()` in a write mode. Rejects keys that
    /// are not write options, except read options set to `None`.
    pub fn from_open_kwargs(dict: &pyo3::Bound<'_, PyDict>) -> PyResult<Self> {
        reject_unknown_kwargs(dict, WRITE_OPTION_KEYS, true)?;
        dict.extract()
    }
}

fn parse_checksum_algorithm(name: &str) -> PyResult<ocore::ChecksumAlgo> {
    CHECKSUM_ALGORITHMS
        .iter()
        .find_map(|&(label, algo)| (label == name).then_some(algo))
        .ok_or_else(|| PyValueError::new_err(format!("unknown checksum algorithm {name:?}")))
}

/// Parse a write checksum from a name in `WRITE_CHECKSUM_NAMES`, a checksum
/// algorithm name, or an `(algorithm, digest)` tuple.
pub(crate) fn parse_write_checksum(value: &Bound<'_, PyAny>) -> PyResult<ocore::WriteChecksum> {
    if let Ok(name) = value.cast::<PyString>() {
        let name = name.to_str()?;
        if let Some((_, checksum)) = WRITE_CHECKSUM_NAMES.iter().find(|(n, _)| *n == name) {
            return Ok(checksum.clone());
        }
        return parse_checksum_algorithm(name).map(ocore::WriteChecksum::Algo);
    }
    if let Ok(tuple) = value.cast::<PyTuple>() {
        if tuple.len() != 2 {
            return Err(PyTypeError::new_err(format!(
                "checksum tuple must have 2 items (algorithm, digest), not {}",
                tuple.len()
            )));
        }
        let name = tuple.get_item(0)?;
        let name = name.cast::<PyString>().map_err(|_| {
            PyTypeError::new_err(format!(
                "checksum algorithm must be a str, not {}",
                type_name(&name)
            ))
        })?;
        let algo = parse_checksum_algorithm(name.to_str()?)?;
        let digest = tuple.get_item(1)?;
        let digest = PyBuffer::<u8>::get(&digest)
            .and_then(|buffer| buffer.to_vec(value.py()))
            .map_err(|_| {
                PyTypeError::new_err(format!(
                    "checksum digest must be bytes, not {}",
                    type_name(&digest)
                ))
            })?;
        return Ok(ocore::WriteChecksum::Expected(ocore::Checksum::new(
            algo, digest,
        )));
    }
    Err(PyTypeError::new_err(format!(
        "checksum must be a str or an (algorithm, digest) tuple, not {}",
        type_name(value)
    )))
}

fn type_name(value: &Bound<'_, PyAny>) -> String {
    value.get_type().name().map_or_else(
        |_| "an unknown type".to_string(),
        |name| format!("'{name}'"),
    )
}

pub(crate) fn checksum_into_python(checksum: ocore::Checksum) -> Option<(&'static str, Vec<u8>)> {
    let name = CHECKSUM_ALGORITHMS
        .iter()
        .find_map(|&(name, algo)| (algo == checksum.algo).then_some(name))?;
    Some((name, checksum.value))
}

impl From<ReadOptions> for ocore::options::ReaderOptions {
    fn from(opts: ReadOptions) -> Self {
        Self {
            version: opts.version,
            if_match: opts.if_match,
            if_none_match: opts.if_none_match,
            if_version_match: opts.if_version_match,
            if_version_not_match: opts.if_version_not_match,
            if_modified_since: opts
                .if_modified_since
                .map(crate::utils::timestamp_from_jiff),
            if_unmodified_since: opts
                .if_unmodified_since
                .map(crate::utils::timestamp_from_jiff),
            content_length_hint: opts.content_length_hint,
            concurrent: opts.concurrent.unwrap_or_default(),
            chunk: opts.chunk,
            gap: opts.gap,
            prefetch: opts.prefetch.unwrap_or_default(),
            ..Default::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_read_options_make_range_preserves_u64_values_above_u32_max() {
        const FIVE_GIB: u64 = 5 * 1024 * 1024 * 1024;
        const SIX_GIB: u64 = 6 * 1024 * 1024 * 1024;

        let opts = ReadOptions {
            offset: Some(FIVE_GIB),
            size: Some(SIX_GIB),
            ..Default::default()
        };
        let range = opts.make_range();
        assert_eq!(range.offset(), FIVE_GIB);
        assert_eq!(range.size(), Some(SIX_GIB));
        assert_eq!(range, BytesRange::new(FIVE_GIB, Some(SIX_GIB)));

        let open_ended = ReadOptions {
            offset: Some(u64::from(u32::MAX) + 1),
            size: None,
            ..Default::default()
        };
        assert_eq!(open_ended.make_range().offset(), u64::from(u32::MAX) + 1);
        assert_eq!(open_ended.make_range().size(), None);

        let default_offset = ReadOptions {
            offset: None,
            size: Some(FIVE_GIB),
            ..Default::default()
        };
        assert_eq!(default_offset.make_range().offset(), 0);
        assert_eq!(default_offset.make_range().size(), Some(FIVE_GIB));
    }
}
