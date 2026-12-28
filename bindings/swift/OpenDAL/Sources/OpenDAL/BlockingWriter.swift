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

/// A sequential writer that can outlive the operator that opened it.
/// Call its methods serially. After `close()` or `abort()` succeeds, all
/// further calls throw `OperatorError`. Releasing an unfinished writer
/// attempts to abort it and discards any cleanup error.
public final class BlockingWriter {
    private var nativeWriter: UnsafeMutablePointer<opendal_writer>?

    init(consuming writer: UnsafeMutablePointer<opendal_writer>) {
        self.nativeWriter = writer
    }

    deinit {
        guard let writer = nativeWriter else { return }
        if let err = opendal_writer_abort(writer) {
            opendal_error_free(err)
        }
        opendal_writer_free(writer)
    }

    /// Writes a chunk and returns the number of bytes accepted.
    /// Throws `OperatorError` on failure. If a write fails after accepting
    /// part of a chunk, abort the writer and start a new one.
    @discardableResult
    public func write(_ data: Data) throws -> Int {
        let writer = try requireWriter()
        return try data.withUnsafeBytes { buffer in
            // C borrows the bytes for this call and requires a null pointer for empty input.
            var bytes = opendal_bytes()
            if !buffer.isEmpty {
                bytes.data = UnsafeMutablePointer<UInt8>(OpaquePointer(buffer.baseAddress))
                bytes.len = UInt(buffer.count)
                bytes.capacity = bytes.len
            }
            var count: UInt = 0
            if let err = opendal_writer_write(writer, &bytes, &count) {
                throw OperatorError(consuming: err)
            }
            return Int(count)
        }
    }

    /// Commits the write and returns the metadata reported by the service.
    /// Throws `OperatorError` on failure.
    @discardableResult
    public func close() throws -> Metadata {
        let writer = try requireWriter()
        var result: UnsafeMutablePointer<opendal_metadata>? = nil
        if let err = opendal_writer_close_with_metadata(writer, &result) {
            throw OperatorError(consuming: err)
        }
        nativeWriter = nil
        opendal_writer_free(writer)
        guard let metadata = result else {
            throw OperatorError(code: OPENDAL_UNEXPECTED, message: "Close returned no metadata.")
        }
        return Metadata(consuming: metadata)
    }

    /// Discards buffered data and requests cleanup. Already visible data may remain.
    /// If cleanup throws `OperatorError`, you can retry `abort()`. Once abort
    /// starts, writes and close fail.
    public func abort() throws {
        let writer = try requireWriter()
        if let err = opendal_writer_abort(writer) {
            throw OperatorError(consuming: err)
        }
        nativeWriter = nil
        opendal_writer_free(writer)
    }

    private func requireWriter() throws -> UnsafeMutablePointer<opendal_writer> {
        guard let writer = nativeWriter else {
            throw OperatorError(code: OPENDAL_UNEXPECTED, message: "Writer is closed or aborted.")
        }
        return writer
    }
}
