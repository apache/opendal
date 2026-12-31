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

extension StatOptions {
    func withNativeOptions<T>(_ body: (OpaquePointer?) throws -> T) throws -> T {
        let options = opendal_stat_options_new()
        defer { opendal_stat_options_free(options) }

        if let ifModifiedSince {
            opendal_stat_options_set_if_modified_since(options, try conditionMilliseconds(ifModifiedSince))
        }
        if let ifUnmodifiedSince {
            opendal_stat_options_set_if_unmodified_since(options, try conditionMilliseconds(ifUnmodifiedSince))
        }
        opendal_stat_options_set_checksum(options, checksum)
        try setOptionString(options, "version", version, opendal_stat_options_set_version)
        try setOptionString(options, "ifMatch", ifMatch, opendal_stat_options_set_if_match)
        try setOptionString(options, "ifNoneMatch", ifNoneMatch, opendal_stat_options_set_if_none_match)
        try setOptionString(options, "ifVersionMatch", ifVersionMatch, opendal_stat_options_set_if_version_match)
        try setOptionString(options, "ifVersionNotMatch", ifVersionNotMatch, opendal_stat_options_set_if_version_not_match)
        try setOptionString(options, "overrideContentType", overrideContentType, opendal_stat_options_set_override_content_type)
        try setOptionString(options, "overrideCacheControl", overrideCacheControl, opendal_stat_options_set_override_cache_control)
        try setOptionString(
            options, "overrideContentDisposition", overrideContentDisposition,
            opendal_stat_options_set_override_content_disposition
        )
        return try body(options)
    }
}
