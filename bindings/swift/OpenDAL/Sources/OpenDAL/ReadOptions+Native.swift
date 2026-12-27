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
        // Round to recover milliseconds from Metadata.lastModified despite floating-point error.
        func milliseconds(_ date: Date) throws -> Int64 {
            guard let value = Int64(exactly: (date.timeIntervalSince1970 * 1000).rounded()) else {
                throw OperatorError(code: OPENDAL_CONFIG_INVALID, message: "Invalid read condition date.")
            }
            return value
        }
        if let ifModifiedSince {
            opendal_read_options_set_if_modified_since(options, try milliseconds(ifModifiedSince))
        }
        if let ifUnmodifiedSince {
            opendal_read_options_set_if_unmodified_since(options, try milliseconds(ifUnmodifiedSince))
        }
        if let contentLengthHint {
            opendal_read_options_set_content_length_hint(options, contentLengthHint)
        }
        opendal_read_options_set_concurrent(options, concurrent)
        if let chunk {
            opendal_read_options_set_chunk(options, chunk)
        }

        // The C setters copy NUL-terminated strings, including explicit empty values.
        func setString(
            _ name: String, _ value: String?, _ setter: (OpaquePointer?, UnsafePointer<CChar>?) -> Void
        ) throws {
            guard let value else { return }
            if value.utf8.contains(0) {
                throw OperatorError(
                    code: OPENDAL_UNEXPECTED,
                    message: "\(name) contains a NUL character (U+0000)."
                )
            }
            setter(options, value)
        }
        try setString("version", version, opendal_read_options_set_version)
        try setString("ifMatch", ifMatch, opendal_read_options_set_if_match)
        try setString("ifNoneMatch", ifNoneMatch, opendal_read_options_set_if_none_match)
        try setString("ifVersionMatch", ifVersionMatch, opendal_read_options_set_if_version_match)
        try setString("ifVersionNotMatch", ifVersionNotMatch, opendal_read_options_set_if_version_not_match)
        try setString("overrideContentType", overrideContentType, opendal_read_options_set_override_content_type)
        try setString("overrideCacheControl", overrideCacheControl, opendal_read_options_set_override_cache_control)
        try setString(
            "overrideContentDisposition", overrideContentDisposition,
            opendal_read_options_set_override_content_disposition
        )
        return try body(options)
    }
}
