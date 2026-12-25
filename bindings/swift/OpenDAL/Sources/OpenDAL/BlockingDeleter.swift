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

/// Deletes multiple paths in batches when the service supports batching.
/// A deleter can outlive its operator. Call its methods serially.
/// Releasing the deleter discards any paths still queued for deletion.
public final class BlockingDeleter {
    private let nativeDeleter: UnsafeMutablePointer<opendal_deleter>

    init(consuming deleter: UnsafeMutablePointer<opendal_deleter>) {
        self.nativeDeleter = deleter
    }

    deinit {
        opendal_deleter_free(nativeDeleter)
    }

    /// Submits a path for nonrecursive deletion. The service may delete it immediately.
    /// Throws `OperatorError` on failure or if the path contains a NUL character (U+0000).
    public func delete(_ path: String) throws {
        try Operator.validatePath(path)

        if let err = opendal_deleter_delete(nativeDeleter, path) {
            throw OperatorError(consuming: err)
        }
    }

    /// Submits one path with its own delete options. Call `flush()` to finish pending work.
    /// Throws `OperatorError` on failure or if the path or an option contains a NUL character.
    @_disfavoredOverload
    public func delete(_ path: String, options: DeleteOptions) throws {
        try Operator.validatePath(path)
        try options.withNativeOptions { nativeOptions in
            if let err = opendal_deleter_delete_with(nativeDeleter, path, nativeOptions) {
                throw OperatorError(consuming: err)
            }
        }
    }

    /// Waits for pending deletions to complete. You can submit more paths afterward.
    /// Throws `OperatorError` on failure. If a batch fails, call `flush()` again
    /// to retry pending paths.
    public func flush() throws {
        if let err = opendal_deleter_flush(nativeDeleter) {
            throw OperatorError(consuming: err)
        }
    }
}

extension DeleteOptions {
    func withNativeOptions<T>(_ body: (OpaquePointer?) throws -> T) throws -> T {
        for (name, value) in [
            ("version", version), ("ifMatch", ifMatch), ("ifNoneMatch", ifNoneMatch),
            ("ifVersionMatch", ifVersionMatch), ("ifVersionNotMatch", ifVersionNotMatch),
        ] where value?.utf8.contains(0) == true {
            throw OperatorError(
                code: OPENDAL_UNEXPECTED,
                message: "\(name) contains a NUL character (U+0000)."
            )
        }

        let options = opendal_delete_options_new()
        defer { opendal_delete_options_free(options) }
        if let version {
            opendal_delete_options_set_version(options, version)
        }
        opendal_delete_options_set_recursive(options, recursive)
        if let ifMatch {
            opendal_delete_options_set_if_match(options, ifMatch)
        }
        if let ifNoneMatch {
            opendal_delete_options_set_if_none_match(options, ifNoneMatch)
        }
        if let ifVersionMatch {
            opendal_delete_options_set_if_version_match(options, ifVersionMatch)
        }
        if let ifVersionNotMatch {
            opendal_delete_options_set_if_version_not_match(options, ifVersionNotMatch)
        }
        ifNotChanged?.withNativeMetadata { opendal_delete_options_set_if_not_changed(options, $0) }

        return try body(options)
    }
}
