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

use crate::{datetime_to_timestamp, timestamp_to_datetime};
use object_store::{
    Attribute, AttributeValue, GetOptions, GetRange, GetResult, ObjectMeta, PutOptions, PutResult,
};
use opendal::raw::*;
use opendal::*;
use std::borrow::Cow;

/// Parse OpStat arguments to object_store GetOptions for head requests
pub fn parse_op_stat(args: &OpStat) -> Result<GetOptions> {
    let mut options = GetOptions {
        head: true, // This is a head request
        ..Default::default()
    };

    if let Some(version) = args.version() {
        options.version = Some(version.to_string());
    }

    if let Some(if_match) = args.if_match() {
        options.if_match = Some(if_match.to_string());
    }

    if let Some(if_none_match) = args.if_none_match() {
        options.if_none_match = Some(if_none_match.to_string());
    }

    if let Some(if_modified_since) = args.if_modified_since() {
        options.if_modified_since = timestamp_to_datetime(if_modified_since);
    }

    if let Some(if_unmodified_since) = args.if_unmodified_since() {
        options.if_unmodified_since = timestamp_to_datetime(if_unmodified_since);
    }

    check_get_conditions(&options)?;
    Ok(options)
}

/// Parse OpRead arguments to object_store GetOptions
pub fn parse_op_read(args: &OpRead) -> Result<GetOptions> {
    let mut options = GetOptions::default();

    if let Some(version) = args.version() {
        options.version = Some(version.to_string());
    }

    if let Some(if_match) = args.if_match() {
        options.if_match = Some(if_match.to_string());
    }

    if let Some(if_none_match) = args.if_none_match() {
        options.if_none_match = Some(if_none_match.to_string());
    }

    if let Some(if_modified_since) = args.if_modified_since() {
        options.if_modified_since = timestamp_to_datetime(if_modified_since);
    }

    if let Some(if_unmodified_since) = args.if_unmodified_since() {
        options.if_unmodified_since = timestamp_to_datetime(if_unmodified_since);
    }

    check_get_conditions(&options)?;
    Ok(options)
}

pub fn format_get_range(range: BytesRange) -> Result<Option<GetRange>> {
    let range = match range {
        BytesRange::Range {
            offset: 0,
            size: None,
        } => None,
        BytesRange::Range {
            offset,
            size: Some(size),
        } => {
            let end = offset.checked_add(size).ok_or_else(|| {
                Error::new(ErrorKind::RangeNotSatisfied, "range exceeds content length")
                    .with_context("offset", offset)
                    .with_context("size", size)
            })?;
            Some(GetRange::Bounded(offset..end))
        }
        BytesRange::Range { offset, size: None } => Some(GetRange::Offset(offset)),
        BytesRange::Suffix { size } => Some(GetRange::Suffix(size)),
    };
    Ok(range)
}

fn check_get_conditions(options: &GetOptions) -> Result<()> {
    // GetOptions follows HTTP precedence and skips time conditions in these pairs.
    let pair = if options.if_match.is_some() && options.if_unmodified_since.is_some() {
        "if_match and if_unmodified_since"
    } else if options.if_none_match.is_some() && options.if_modified_since.is_some() {
        "if_none_match and if_modified_since"
    } else {
        return Ok(());
    };
    Err(Error::new(
        ErrorKind::Unsupported,
        "object_store cannot enforce both conditions",
    )
    .with_context("conditions", pair))
}

/// Parse OpWrite arguments to object_store PutOptions
pub fn parse_op_write(args: &OpWrite) -> Result<PutOptions> {
    let mut opts = PutOptions::default();

    if let Some(content_type) = args.content_type() {
        opts.attributes.insert(
            Attribute::ContentType,
            AttributeValue::from(content_type.to_string()),
        );
    }

    if let Some(content_disposition) = args.content_disposition() {
        opts.attributes.insert(
            Attribute::ContentDisposition,
            AttributeValue::from(content_disposition.to_string()),
        );
    }

    if let Some(content_encoding) = args.content_encoding() {
        opts.attributes.insert(
            Attribute::ContentEncoding,
            AttributeValue::from(content_encoding.to_string()),
        );
    }

    if let Some(content_language) = args.content_language() {
        opts.attributes.insert(
            Attribute::ContentLanguage,
            AttributeValue::from(content_language.to_string()),
        );
    }

    if let Some(cache_control) = args.cache_control() {
        opts.attributes.insert(
            Attribute::CacheControl,
            AttributeValue::from(cache_control.to_string()),
        );
    }

    if let Some(user_metadata) = args.user_metadata() {
        for (key, value) in user_metadata {
            opts.attributes.insert(
                Attribute::Metadata(Cow::from(key.to_string())),
                AttributeValue::from(value.to_string()),
            );
        }
    }
    Ok(opts)
}

/// Convert PutOptions to PutMultipartOptions
pub fn format_put_multipart_options(opts: PutOptions) -> object_store::PutMultipartOptions {
    object_store::PutMultipartOptions {
        attributes: opts.attributes,
        ..Default::default()
    }
}

/// Format PutResult to OpenDAL Metadata
pub fn format_put_result(result: PutResult) -> Metadata {
    let mut metadata = MetadataBuilder::unknown();
    if let Some(etag) = &result.e_tag {
        metadata.etag(etag);
    }
    if let Some(version) = &result.version {
        metadata.version(version);
    }
    metadata.build()
}

/// Format `object_store::ObjectMeta` to `opendal::Metadata`.
pub fn format_metadata(meta: &ObjectMeta) -> Metadata {
    metadata_builder(meta).build()
}

/// Format the metadata and attributes that the store returns in a read or head response.
pub(super) fn format_get_metadata(result: &GetResult) -> Metadata {
    let mut metadata = metadata_builder(&result.meta);
    if result.attributes.is_empty() {
        return metadata.build();
    }

    // Compact metadata stores a u16 bitmap and a u16 end offset per field.
    const INDEX_BYTES: usize = size_of::<u16>();
    let mut remaining_bytes = u16::MAX as usize - INDEX_BYTES;
    for identity in [result.meta.e_tag.as_deref(), result.meta.version.as_deref()]
        .into_iter()
        .flatten()
    {
        remaining_bytes = remaining_bytes.saturating_sub(INDEX_BYTES + identity.len());
    }

    let mut header = |attribute| {
        let value = result.attributes.get(&attribute)?;
        remaining_bytes = remaining_bytes.checked_sub(INDEX_BYTES + value.len())?;
        Some(value.as_ref())
    };
    if let Some(value) = header(Attribute::CacheControl) {
        metadata.cache_control(value);
    }
    if let Some(value) = header(Attribute::ContentDisposition) {
        metadata.content_disposition(value);
    }
    if let Some(value) = header(Attribute::ContentEncoding) {
        metadata.content_encoding(value);
    }
    if let Some(value) = header(Attribute::ContentLanguage) {
        metadata.content_language(value);
    }
    if let Some(value) = header(Attribute::ContentType) {
        metadata.content_type(value);
    }

    let mut user_metadata = Vec::new();
    // Keep user metadata as a unit. The map has a field offset, a pair count,
    // and two offsets per pair.
    let mut map_size = 2 * INDEX_BYTES;
    for (attribute, value) in &result.attributes {
        if let Attribute::Metadata(key) = attribute {
            map_size = map_size
                .saturating_add(2 * INDEX_BYTES)
                .saturating_add(key.len())
                .saturating_add(value.len());
            if map_size > remaining_bytes {
                return metadata.build();
            }
            user_metadata.push((key.as_ref(), value.as_ref()));
        }
    }
    if !user_metadata.is_empty() {
        metadata.user_metadata(
            user_metadata
                .into_iter()
                .map(|(key, value)| (key.to_owned(), value.to_owned())),
        );
    }
    metadata.build()
}

fn metadata_builder(meta: &ObjectMeta) -> MetadataBuilder {
    let mut metadata = MetadataBuilder::file(meta.size);
    if let Some(last_modified) = datetime_to_timestamp(meta.last_modified) {
        metadata.last_modified(last_modified);
    }
    if let Some(etag) = &meta.e_tag {
        metadata.etag(etag);
    }
    if let Some(version) = &meta.version {
        metadata.version(version);
    }
    metadata
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_get_suffix_range() -> Result<()> {
        assert_eq!(
            format_get_range(BytesRange::suffix(8))?,
            Some(GetRange::Suffix(8))
        );
        Ok(())
    }
}
