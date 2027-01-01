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

extension DeleteOptions {
    func withNativeOptions<T>(_ body: (OpaquePointer?) throws -> T) throws -> T {
        let options = opendal_delete_options_new()
        defer { opendal_delete_options_free(options) }

        opendal_delete_options_set_recursive(options, recursive)
        try setOptionString(options, "version", version, opendal_delete_options_set_version)
        try setOptionString(options, "ifMatch", ifMatch, opendal_delete_options_set_if_match)
        try setOptionString(options, "ifNoneMatch", ifNoneMatch, opendal_delete_options_set_if_none_match)
        try setOptionString(options, "ifVersionMatch", ifVersionMatch, opendal_delete_options_set_if_version_match)
        try setOptionString(
            options, "ifVersionNotMatch", ifVersionNotMatch, opendal_delete_options_set_if_version_not_match
        )
        if let ifNotChanged {
            guard let metadata = opendal_metadata_new_for_condition(ifNotChanged.version, ifNotChanged.etag) else {
                throw OperatorError(code: OPENDAL_CONFIG_INVALID, message: "Invalid delete condition metadata.")
            }
            defer { opendal_metadata_free(metadata) }
            opendal_delete_options_set_if_not_changed(options, metadata)
        }
        return try body(options)
    }
}
