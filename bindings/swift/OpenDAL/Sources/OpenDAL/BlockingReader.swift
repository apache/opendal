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

/// A seekable reader that can outlive the operator that opened it.
/// Call `read(into:)` and `seek(_:from:)` serially. The reader releases its
/// resources on deinitialization.
public final class BlockingReader {
    /// The reference point for a byte offset.
    public enum SeekOrigin {
        case start
        case current
        case end
    }

    private let nativeReader: UnsafeMutablePointer<opendal_reader>

    init(consuming reader: UnsafeMutablePointer<opendal_reader>) {
        self.nativeReader = reader
    }

    deinit {
        opendal_reader_free(nativeReader)
    }

    /// Reads from the current position into a contiguous buffer of initialized,
    /// writable bytes. The reader borrows the buffer for the duration of this call.
    ///
    /// Returns the number of bytes written, which can be less than the buffer's
    /// count. With a nonempty buffer, zero indicates end of file. An empty buffer
    /// returns zero immediately. Throws `OperatorError` if reading fails.
    /// The underlying service can fetch more data than fits in the buffer.
    public func read(into buffer: UnsafeMutableRawBufferPointer) throws -> Int {
        guard !buffer.isEmpty else { return 0 }

        // Pass the address to C as bytes and preserve the caller's memory binding.
        let bytes = UnsafeMutablePointer<UInt8>(OpaquePointer(buffer.baseAddress))
        var count: UInt = 0
        if let err = opendal_reader_read(nativeReader, bytes, UInt(buffer.count), &count) {
            throw OperatorError(consuming: err)
        }
        return Int(count)
    }

    /// Moves the reader by `offset` bytes relative to `origin` and returns
    /// the new byte position from the start of the file.
    ///
    /// Seeking from `.end` can require a stat request to determine the file size.
    /// Throws `OperatorError` if the position is invalid or the service fails.
    @discardableResult
    public func seek(_ offset: Int64, from origin: SeekOrigin) throws -> UInt64 {
        let whence: Int32
        switch origin {
        case .start:
            whence = OPENDAL_SEEK_SET
        case .current:
            whence = OPENDAL_SEEK_CUR
        case .end:
            whence = OPENDAL_SEEK_END
        }

        var position: UInt64 = 0
        if let err = opendal_reader_seek(nativeReader, offset, whence, &position) {
            throw OperatorError(consuming: err)
        }
        return position
    }
}
