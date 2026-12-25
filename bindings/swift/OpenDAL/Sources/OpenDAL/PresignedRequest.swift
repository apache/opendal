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

/// A signed HTTP request that remains usable after the operator is released.
public struct PresignedRequest: CustomStringConvertible, CustomDebugStringConvertible {
    /// A single HTTP header field.
    public struct Header {
        public let name: String

        /// The original bytes of the field value, which can contain non-UTF-8 data.
        public let value: Data
    }

    /// The HTTP method to use when sending the request.
    public let method: String

    /// The signed URI, including its query string.
    public let uri: String

    /// All header fields in the order returned by OpenDAL, including repeated names.
    public let headers: [Header]

    /// Omit the signed URI and headers because they may contain credentials.
    public var description: String {
        "PresignedRequest(method: \(method))"
    }

    public var debugDescription: String {
        description
    }

    init(consuming request: UnsafeMutablePointer<opendal_presigned_request>) {
        // All accessors borrow storage from the same request.
        defer { opendal_presigned_request_free(request) }
        self.method = String(cString: opendal_presigned_request_method(request))
        self.uri = String(cString: opendal_presigned_request_uri(request))
        let fields = UnsafeBufferPointer(
            start: opendal_presigned_request_headers(request),
            count: Int(opendal_presigned_request_headers_len(request))
        )
        self.headers = Self.copyHeaders(fields)
    }

    static func copyHeaders(_ fields: UnsafeBufferPointer<opendal_http_header_pair>) -> [Header] {
        fields.map { field in
            Header(
                name: String(cString: field.key),
                value: Data(bytes: field.value, count: strlen(field.value))
            )
        }
    }
}
