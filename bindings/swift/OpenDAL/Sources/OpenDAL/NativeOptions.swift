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

// Round to recover milliseconds from Metadata.lastModified despite floating-point error.
func conditionMilliseconds(_ date: Date) throws -> Int64 {
    guard let value = Int64(exactly: (date.timeIntervalSince1970 * 1000).rounded()) else {
        throw OperatorError(code: OPENDAL_CONFIG_INVALID, message: "Invalid condition date.")
    }
    return value
}

// The C setters copy NUL-terminated strings, including explicit empty values.
func setOptionString(
    _ options: OpaquePointer?, _ name: String, _ value: String?, _ setter: (OpaquePointer?, UnsafePointer<CChar>?) -> Void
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
