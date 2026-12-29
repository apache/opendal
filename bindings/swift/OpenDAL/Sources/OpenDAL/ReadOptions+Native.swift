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

import COpenDAL
import Foundation

/// A byte selection relative to the beginning or end of the file.
public enum BytesRange: Sendable, Equatable {
    /// Read from the offset to the end of the file.
    case from(UInt64)
    /// Read the requested number of bytes starting at the offset.
    case bounded(offset: UInt64, length: UInt64)
    /// Read the last bytes, or the whole file if it is shorter.
    case suffix(UInt64)
}

extension ReadOptions {
    func withNativeOptions<T>(_ body: (OpaquePointer?) throws -> T) throws -> T {
        let options = opendal_read_options_new()
        defer { opendal_read_options_free(options) }

        switch range {
        case .from(let offset):
            opendal_read_options_set_range_from(options, offset)
        case .bounded(let offset, let length):
            opendal_read_options_set_range(options, offset, length)
        case .suffix(let length):
            opendal_read_options_set_range_suffix(options, length)
        }
        if let limit {
            opendal_read_options_set_limit(options, limit)
        }
        if let ifModifiedSince {
            opendal_read_options_set_if_modified_since(options, try conditionMilliseconds(ifModifiedSince))
        }
        if let ifUnmodifiedSince {
            opendal_read_options_set_if_unmodified_since(options, try conditionMilliseconds(ifUnmodifiedSince))
        }
        if let contentLengthHint {
            opendal_read_options_set_content_length_hint(options, contentLengthHint)
        }
        opendal_read_options_set_concurrent(options, concurrent)
        if let chunk {
            opendal_read_options_set_chunk(options, chunk)
        }

        try setOptionString(options, "version", version, opendal_read_options_set_version)
        try setOptionString(options, "ifMatch", ifMatch, opendal_read_options_set_if_match)
        try setOptionString(options, "ifNoneMatch", ifNoneMatch, opendal_read_options_set_if_none_match)
        try setOptionString(options, "ifVersionMatch", ifVersionMatch, opendal_read_options_set_if_version_match)
        try setOptionString(options, "ifVersionNotMatch", ifVersionNotMatch, opendal_read_options_set_if_version_not_match)
        try setOptionString(options, "overrideContentType", overrideContentType, opendal_read_options_set_override_content_type)
        try setOptionString(options, "overrideCacheControl", overrideCacheControl, opendal_read_options_set_override_cache_control)
        try setOptionString(
            options, "overrideContentDisposition", overrideContentDisposition,
            opendal_read_options_set_override_content_disposition
        )
        return try body(options)
    }
}
