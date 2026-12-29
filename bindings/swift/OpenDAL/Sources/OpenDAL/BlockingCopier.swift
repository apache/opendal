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

/// A file copy that can outlive its operator. Call `next()` and `abort()` serially.
/// Releasing the copier frees its handle. Call `abort()` to clean up a pending copy.
public final class BlockingCopier {
    private let nativeCopier: UnsafeMutablePointer<opendal_copier>
    private var canAdvance = true

    init(consuming copier: UnsafeMutablePointer<opendal_copier>) {
        self.nativeCopier = copier
    }

    deinit {
        opendal_copier_free(nativeCopier)
    }

    /// Advances the copy by one step and returns its best-effort byte count.
    /// Zero is valid progress. A single-step copy can finish on the first call
    /// and return `nil` without reporting a byte count.
    ///
    /// Throws `OperatorError` on failure. After completion, failure, or a
    /// successful abort, subsequent calls return `nil`.
    public func next() throws -> UInt? {
        guard canAdvance else { return nil }

        var size: UInt = 0
        var hasNext = false
        if let err = opendal_copier_next(nativeCopier, &size, &hasNext) {
            // Another native next call would discard the failed copy before abort.
            canAdvance = false
            throw OperatorError(consuming: err)
        }
        canAdvance = hasNext
        return hasNext ? size : nil
    }

    /// Aborts a pending copy, including after `next()` throws. Calling this
    /// after completion or a successful abort has no effect.
    /// Throws `OperatorError` if cleanup fails. You can retry the abort.
    public func abort() throws {
        if let err = opendal_copier_abort(nativeCopier) {
            throw OperatorError(consuming: err)
        }
        canAdvance = false
    }
}
