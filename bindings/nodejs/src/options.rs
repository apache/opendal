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

use napi::Status;
use napi::bindgen_prelude::{BigInt, FromNapiValue, ToNapiValue, TypeName, ValidateNapiValue};
use napi::sys;
use opendal::BytesRange;
use opendal::raw::Timestamp;

mod compose;
mod compose_source;
mod copy;
mod delete;
mod deleter;
mod list;
mod read;
mod reader;
mod rename;
mod restore;
mod stat;
mod write;
pub use compose::ComposeOptions;
pub use compose_source::ComposeSource;
pub use copy::CopyOptions;
pub use delete::DeleteOptions;
pub use deleter::DeleterOptions;
pub use list::ListOptions;
pub use read::ReadOptions;
pub use reader::ReaderOptions;
pub use rename::RenameOptions;
pub use restore::RestoreOptions;
pub use stat::StatOptions;
pub use write::WriteOptions;

/// A JS `Metadata` passed as an option. It copies the core metadata when the
/// options convert from JS, so the options can move to another thread.
#[derive(Debug)]
pub struct MetadataArg(opendal::Metadata);

impl MetadataArg {
    fn into_inner(self) -> opendal::Metadata {
        self.0
    }
}

impl TypeName for MetadataArg {
    fn type_name() -> &'static str {
        crate::Metadata::type_name()
    }

    fn value_type() -> napi::ValueType {
        crate::Metadata::value_type()
    }
}

impl ValidateNapiValue for MetadataArg {
    unsafe fn validate(
        env: sys::napi_env,
        napi_val: sys::napi_value,
    ) -> napi::Result<sys::napi_value> {
        unsafe { <&crate::Metadata>::validate(env, napi_val) }
    }
}

impl FromNapiValue for MetadataArg {
    unsafe fn from_napi_value(env: sys::napi_env, napi_val: sys::napi_value) -> napi::Result<Self> {
        let metadata = unsafe { <&crate::Metadata>::from_napi_value(env, napi_val)? };
        Ok(Self(metadata.inner().clone()))
    }
}

impl ToNapiValue for MetadataArg {
    unsafe fn to_napi_value(env: sys::napi_env, val: Self) -> napi::Result<sys::napi_value> {
        unsafe { crate::Metadata::to_napi_value(env, crate::Metadata::new(val.0)) }
    }
}

/// Convert a JavaScript `BigInt` into a `u64` offset or size.
///
/// `BigInt::get_u64` only reports the lowest 64-bit word and returns the sign
/// separately, so `-1n` and `1n << 64n` would both be accepted as valid values
/// unless the caller rejects them here.
fn bigint_to_u64(value: &BigInt, field: &str) -> napi::Result<u64> {
    let (sign_bit, word, lossless) = value.get_u64();

    if sign_bit {
        return Err(napi::Error::new(
            Status::InvalidArg,
            format!("{field} must not be negative"),
        ));
    }

    if !lossless {
        return Err(napi::Error::new(
            Status::InvalidArg,
            format!("{field} must not be greater than {}", u64::MAX),
        ));
    }

    Ok(word)
}

fn bigint_to_usize(value: &BigInt, field: &str) -> napi::Result<usize> {
    let value = bigint_to_u64(value, field)?;
    usize::try_from(value).map_err(|_| {
        napi::Error::new(
            Status::InvalidArg,
            format!("{field} must not be greater than {}", usize::MAX),
        )
    })
}

/// Convert the JavaScript `offset` and `size` of a read into a byte range.
///
/// An omitted `offset` reads from the start, and an omitted `size` reads to
/// the end.
fn bytes_range(offset: Option<BigInt>, size: Option<BigInt>) -> napi::Result<BytesRange> {
    let offset = offset
        .map(|offset| bigint_to_u64(&offset, "offset"))
        .transpose()?
        .unwrap_or_default();
    let size = size.map(|size| bigint_to_u64(&size, "size")).transpose()?;

    Ok(BytesRange::new(offset, size))
}

/// Parse a conditional request timestamp received from JavaScript.
///
/// Dropping an unparsable value would silently turn a conditional read or stat
/// into an unconditional one, so an invalid timestamp is reported instead.
fn parse_timestamp(value: &str, field: &str) -> napi::Result<Timestamp> {
    value.parse::<Timestamp>().map_err(|_| {
        napi::Error::new(
            Status::InvalidArg,
            format!("{field} must be an ISO 8601 timestamp, for example 2024-01-01T00:00:00Z"),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::ListOptions;

    #[test]
    fn test_list_options_pass_explicit_zero_limit() {
        let options = opendal::options::ListOptions::from(ListOptions {
            limit: Some(0),
            ..Default::default()
        });
        assert_eq!(options.limit, Some(0));
    }

    #[test]
    fn test_list_options_default_omitted_fields() {
        let options = opendal::options::ListOptions::from(ListOptions::default());
        assert_eq!(options.limit, None);
        assert!(!options.recursive);
        assert!(!options.versions);
        assert!(!options.deleted);
    }
}
