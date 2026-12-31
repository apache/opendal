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

/// Describes an entry at the time it was inspected.
public struct Metadata {
    /// Whether the entry is a file.
    public let isFile: Bool

    /// Whether the entry is a directory. Both flags are false for an unknown entry type.
    public let isDirectory: Bool

    /// The full file size in bytes. Directory and unknown entries return zero.
    public let contentLength: UInt64

    /// The modification date at millisecond precision, or `nil` if unavailable.
    /// Any timestamp that the C binding truncates to -1 millisecond relative to the
    /// Unix epoch also returns `nil` because C reserves that value.
    public let lastModified: Date?

    /// Full-file checksum reported by the service, if available. The digest
    /// contains raw bytes (big-endian for CRCs), not a hex or base64 string.
    public let checksum: (algorithm: String, digest: Data)?

    init(consuming metadata: UnsafeMutablePointer<opendal_metadata>) {
        defer { opendal_metadata_free(metadata) }
        let lastModifiedMilliseconds = opendal_metadata_last_modified_ms(metadata)
        var digest = opendal_bytes()
        if let algorithm = opendal_metadata_checksum(metadata, &digest) {
            self.checksum = (String(cString: algorithm), Data(openDALBytes: digest))
        } else {
            self.checksum = nil
        }
        self.isFile = opendal_metadata_is_file(metadata)
        self.isDirectory = opendal_metadata_is_dir(metadata)
        self.contentLength = opendal_metadata_content_length(metadata)
        self.lastModified =
            lastModifiedMilliseconds == -1
            ? nil
            : Date(timeIntervalSince1970: TimeInterval(lastModifiedMilliseconds) / 1_000)
    }
}
