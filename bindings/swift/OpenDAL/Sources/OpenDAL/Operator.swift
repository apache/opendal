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

public struct OperatorError: Error {
    let code: UInt32
    let message: Data

    /// Creates an `OperatorError` by copying the code and message out
    /// of a `opendal_error` and freeing it afterwards.
    ///
    /// The caller transfers ownership of `error` to this initializer;
    /// it must not be used or freed again afterwards.
    init(consuming error: UnsafeMutablePointer<opendal_error>) {
        self.code = error.pointee.code.rawValue
        if let data = error.pointee.message.data, error.pointee.message.len > 0 {
            self.message = Data(bytes: data, count: Int(error.pointee.message.len))
        }
        else {
            self.message = Data()
        }
        opendal_error_free(error)
    }

    init(code: opendal_code, message: String) {
        self.code = code.rawValue
        self.message = Data(message.utf8)
    }
}

public class Operator {
    var nativeOp: UnsafePointer<opendal_operator>

    deinit {
        opendal_operator_free(nativeOp)
    }

    /// Creates an operator from a trusted storage URI and trusted options.
    /// Options override matching query keys. Other query settings still apply.
    /// Throws `OperatorError` if construction fails or the URI, an option key,
    /// or an option value contains a NUL character (U+0000).
    public convenience init(uri: String, options: [String: String] = [:]) throws {
        if uri.utf8.contains(0) || options.contains(where: { $0.key.utf8.contains(0) || $0.value.utf8.contains(0) }) {
            throw OperatorError(
                code: OPENDAL_UNEXPECTED,
                message: "URI or option contains a NUL character (U+0000)."
            )
        }
        try self.init(scheme: uri, options: options)
    }

    public init(scheme: String, options: [String: String] = [:]) throws {
        let nativeOptions = opendal_operator_options_new()
        defer {
            opendal_operator_options_free(nativeOptions)
        }

        for option in options {
            opendal_operator_options_set(nativeOptions, option.key, option.value)
        }

        var op: UnsafeMutablePointer<opendal_operator>? = nil
        if let err = opendal_operator_new(scheme, nativeOptions, &op) {
            throw OperatorError(consuming: err)
        }

        self.nativeOp = UnsafePointer(op!)
    }

    /// Returns the supported operations and limits of the operator.
    public func capability() -> Capability {
        let info = opendal_operator_info_new(nativeOp)
        defer { opendal_operator_info_free(info) }
        var snapshot = opendal_capability()
        _ = opendal_operator_info_get_capability(info, &snapshot, MemoryLayout<opendal_capability>.size)
        return Capability(snapshot)
    }

    /// Returns behavioral properties of the backend and layer stack.
    public func hints() -> Hints {
        let info = opendal_operator_info_new(nativeOp)
        defer { opendal_operator_info_free(info) }
        return Hints(opendal_operator_info_get_hints(info))
    }

    /// Signs a read with a byte range, conditions, or response header overrides.
    /// Requires `presignRead`. Throws `OperatorError` if signing fails or the path
    /// or a string option contains a NUL character.
    public func blockingPresignRead(
        _ path: String, expiresInSeconds: UInt64, options: PresignReadOptions = .init()
    ) throws -> PresignedRequest {
        try options.readOptions.withNativeOptions { nativeOptions in
            try presign(path) { path, request in
                opendal_operator_presign_read_with(nativeOp, path, expiresInSeconds, nativeOptions, &request)
            }
        }
    }

    /// Signs a write request for a service that supports `presignWrite`.
    /// Throws `OperatorError` if signing fails or the path contains a NUL character.
    public func blockingPresignWrite(_ path: String, expiresInSeconds: UInt64) throws -> PresignedRequest {
        try presign(path) { path, request in
            opendal_operator_presign_write(nativeOp, path, expiresInSeconds, &request)
        }
    }

    /// Signs a metadata request for a service that supports `presignStat`.
    /// Throws `OperatorError` if signing fails or the path contains a NUL character.
    public func blockingPresignStat(
        _ path: String, expiresInSeconds: UInt64, options: StatOptions = .init()
    ) throws -> PresignedRequest {
        try options.withNativeOptions { nativeOptions in
            try presign(path) { path, request in
                opendal_operator_presign_stat_with(nativeOp, path, expiresInSeconds, nativeOptions, &request)
            }
        }
    }

    /// Signs a nonrecursive delete request. The service evaluates the conditions
    /// when the signed request is used. Recursive deletes cannot be presigned.
    /// Throws `OperatorError` if signing fails or the path or a string option contains a NUL character.
    public func blockingPresignDelete(
        _ path: String, expiresInSeconds: UInt64, options: DeleteOptions = .init()
    ) throws -> PresignedRequest {
        try options.withNativeOptions { nativeOptions in
            try presign(path) { path, request in
                opendal_operator_presign_delete_with(nativeOp, path, expiresInSeconds, nativeOptions, &request)
            }
        }
    }

    private func presign(
        _ path: String,
        using sign: (
            String, inout UnsafeMutablePointer<opendal_presigned_request>?
        ) -> UnsafeMutablePointer<opendal_error>?
    ) throws -> PresignedRequest {
        try Self.validatePath(path)

        var result: UnsafeMutablePointer<opendal_presigned_request>? = nil
        if let err = sign(path, &result) {
            throw OperatorError(consuming: err)
        }
        guard let request = result else {
            throw OperatorError(code: OPENDAL_UNEXPECTED, message: "Presign returned no request.")
        }
        return PresignedRequest(consuming: request)
    }

    /// Writes a file. The service must support write.
    /// Throws `OperatorError` if the write fails or the path contains a NUL character.
    public func blockingWrite(_ data: inout Data, to path: String) throws {
        try Self.validatePath(path)

        try withWriteBytes(&data) { bytes in
            opendal_operator_write(nativeOp, path, bytes)
        }
    }

    /// Writes a file and returns the metadata reported by the write itself.
    /// The service must support write. Throws `OperatorError` on failure,
    /// including a directory path or a path containing a NUL character (U+0000).
    public func blockingWriteWithMetadata(_ data: inout Data, to path: String) throws -> Metadata {
        try Self.validatePath(path)

        var result: UnsafeMutablePointer<opendal_metadata>? = nil
        try withWriteBytes(&data) { bytes in
            opendal_operator_write_with_metadata(nativeOp, path, bytes, nil, &result)
        }
        guard let metadata = result else {
            throw OperatorError(code: OPENDAL_UNEXPECTED, message: "Write returned no metadata.")
        }
        return Metadata(consuming: metadata)
    }

    private func withWriteBytes(
        _ data: inout Data,
        _ write: (UnsafePointer<opendal_bytes>) -> UnsafeMutablePointer<opendal_error>?
    ) throws {
        try data.withUnsafeMutableBytes { buffer in
            // C borrows the bytes for this call and requires a null pointer for empty input.
            var bytes = opendal_bytes()
            if !buffer.isEmpty {
                bytes.data = buffer.baseAddress?.assumingMemoryBound(to: UInt8.self)
                bytes.len = UInt(buffer.count)
                bytes.capacity = bytes.len
            }
            if let err = write(&bytes) {
                throw OperatorError(consuming: err)
            }
        }
    }

    /// Opens a sequential writer for a file. The service must support write.
    /// Check `capability().writeCanMulti` before sending multiple chunks.
    /// Call `close()` to commit the write or `abort()` to request cleanup.
    /// Throws `OperatorError` if opening fails or the path contains a NUL
    /// character (U+0000).
    public func blockingWriter(_ path: String) throws -> BlockingWriter {
        try Self.validatePath(path)

        var result: UnsafeMutablePointer<opendal_writer>? = nil
        if let err = opendal_operator_writer(nativeOp, path, &result) {
            throw OperatorError(consuming: err)
        }
        guard let writer = result else {
            throw OperatorError(code: OPENDAL_UNEXPECTED, message: "Open returned no writer.")
        }
        return BlockingWriter(consuming: writer)
    }

    /// Reads a file with the selected range, byte limit, and conditions.
    /// The service must support read. Throws `OperatorError` if the read fails
    /// or the path or a string option contains a NUL character.
    ///
    /// ```swift
    /// let tail = try op.blockingRead("events.log", options: .init(range: .suffix(4096)))
    /// ```
    public func blockingRead(_ path: String, options: ReadOptions = .init()) throws -> Data {
        try Self.validatePath(path)
        return try options.withNativeOptions { nativeOptions in
            var data = opendal_bytes()
            if let err = opendal_operator_read_with(nativeOp, path, nativeOptions, &data) {
                throw OperatorError(consuming: err)
            }
            return Data(openDALBytes: data)
        }
    }

    /// Opens a seekable reader with optional version, conditions, and read-ahead settings.
    /// Throws `OperatorError` if opening fails or the path or a string option contains a NUL character.
    /// A positive `chunk` without `contentLengthHint` requires an initial stat.
    /// Otherwise a missing file can surface on the first nonempty read or a seek from the end.
    public func blockingReader(_ path: String, options: ReaderOptions = .init()) throws -> BlockingReader {
        try Self.validatePath(path)
        return try options.withNativeOptions { nativeOptions in
            var result: UnsafeMutablePointer<opendal_reader>? = nil
            if let err = opendal_operator_reader_with(nativeOp, path, nativeOptions, &result) {
                throw OperatorError(consuming: err)
            }
            guard let reader = result else {
                throw OperatorError(code: OPENDAL_UNEXPECTED, message: "Open returned no reader.")
            }
            return BlockingReader(consuming: reader)
        }
    }

    /// Returns metadata for an existing path.
    /// Use a trailing slash for a named directory. The service must support stat.
    /// Throws `OperatorError` on failure, including a missing path or a path
    /// containing a NUL character (U+0000).
    public func blockingStat(_ path: String, options: StatOptions = .init()) throws -> Metadata {
        try Self.validatePath(path)

        return try options.withNativeOptions { nativeOptions in
            var result: UnsafeMutablePointer<opendal_metadata>? = nil
            if let err = opendal_operator_stat_with(nativeOp, path, nativeOptions, &result) {
                throw OperatorError(consuming: err)
            }
            guard let metadata = result else {
                throw OperatorError(code: OPENDAL_UNEXPECTED, message: "Stat returned no metadata.")
            }
            return Metadata(consuming: metadata)
        }
    }

    /// Opens a listing, nonrecursive by default. Use a trailing slash to list a named directory.
    /// The service must support list and may return the directory itself. Both `nil` and `0` leave
    /// the per-request limit unset. Opening or advancing the cursor can throw `OperatorError`.
    /// The path, `startAfter` and `glob` must not contain NUL characters.
    ///
    /// ```swift
    /// let lister = try op.blockingLister("logs/")
    /// while let entry = try lister.next() {
    ///     print(entry.path)
    /// }
    /// ```
    public func blockingLister(_ path: String, options: ListOptions = .init()) throws -> BlockingLister {
        try Self.validatePath(path)
        if options.startAfter?.utf8.contains(0) == true {
            throw OperatorError(
                code: OPENDAL_UNEXPECTED,
                message: "startAfter contains a NUL character (U+0000)."
            )
        }
        if options.glob?.utf8.contains(0) == true {
            throw OperatorError(
                code: OPENDAL_UNEXPECTED,
                message: "glob contains a NUL character (U+0000)."
            )
        }

        let nativeOptions = opendal_list_options_new()
        defer { opendal_list_options_free(nativeOptions) }
        opendal_list_options_set_limit(nativeOptions, options.limit ?? 0)
        if let startAfter = options.startAfter {
            opendal_list_options_set_start_after(nativeOptions, startAfter)
        }
        opendal_list_options_set_recursive(nativeOptions, options.recursive)
        opendal_list_options_set_versions(nativeOptions, options.versions)
        opendal_list_options_set_deleted(nativeOptions, options.deleted)
        if let glob = options.glob {
            opendal_list_options_set_glob(nativeOptions, glob)
        }

        var result: UnsafeMutablePointer<opendal_lister>? = nil
        if let err = opendal_operator_list_with(nativeOp, path, nativeOptions, &result) {
            throw OperatorError(consuming: err)
        }
        guard let lister = result else {
            throw OperatorError(code: OPENDAL_UNEXPECTED, message: "List returned no lister.")
        }
        return BlockingLister(consuming: lister)
    }

    /// Returns `true` if the path exists or `false` if it is missing.
    /// The service must support stat. Throws `OperatorError` on failure or
    /// if the path contains a NUL character (U+0000).
    public func blockingExists(_ path: String) throws -> Bool {
        try Self.validatePath(path)

        var exists = false
        if let err = opendal_operator_exists(nativeOp, path, &exists) {
            throw OperatorError(consuming: err)
        }

        return exists
    }

    /// Restores a file from its latest deleted state. If the file already
    /// exists, the default restore succeeds without changing it.
    ///
    /// Pass `version` to make a historical version current. Set `ifNotExists`
    /// to `true` to fail if the file has been recreated. This requires a version.
    /// Check `capability().restore`, `restoreWithVersion`, and
    /// `restoreWithIfNotExists` for support.
    ///
    /// Throws `OperatorError` on failure, including a directory path, an
    /// unsupported operation or option, or a NUL character (U+0000) in the
    /// path or version.
    ///
    /// ```swift
    /// try op.blockingRestore("notes.txt")
    /// try op.blockingRestore("report.csv", version: savedVersion, ifNotExists: true)
    /// ```
    public func blockingRestore(
        _ path: String,
        version: String? = nil,
        ifNotExists: Bool = false
    ) throws {
        try Self.validatePath(path)
        if version?.utf8.contains(0) == true {
            throw OperatorError(
                code: OPENDAL_UNEXPECTED,
                message: "Version contains a NUL character (U+0000)."
            )
        }

        let options = opendal_restore_options_new()
        defer { opendal_restore_options_free(options) }
        opendal_restore_options_set_version(options, version)
        opendal_restore_options_set_if_not_exists(options, ifNotExists)

        if let err = opendal_operator_restore_with(nativeOp, path, options) {
            throw OperatorError(consuming: err)
        }
    }

    /// Deletes a path, optionally selecting a version, applying conditions, or deleting recursively.
    /// By default, deleting a missing file succeeds.
    /// Throws `OperatorError` if deletion fails or the path or a string option contains a NUL character.
    public func blockingDelete(_ path: String, options: DeleteOptions = .init()) throws {
        try Self.validatePath(path)
        try options.withNativeOptions { nativeOptions in
            if let err = opendal_operator_delete_with(nativeOp, path, nativeOptions) {
                throw OperatorError(consuming: err)
            }
        }
    }

    /// Opens a reusable deleter. The service must support delete.
    /// Both `0` and `1` run one backend task at a time. Each task deletes one path
    /// or one batch. Call the deleter's methods serially and call `flush()` to
    /// finish pending deletions and surface errors before releasing it.
    /// Throws `OperatorError` if opening the deleter fails.
    public func blockingDeleter(concurrent: UInt = 0) throws -> BlockingDeleter {
        let nativeOptions = opendal_deleter_options_new()
        defer { opendal_deleter_options_free(nativeOptions) }
        opendal_deleter_options_set_concurrent(nativeOptions, concurrent)

        var result: UnsafeMutablePointer<opendal_deleter>? = nil
        if let err = opendal_operator_deleter_with_options(nativeOp, nativeOptions, nil, &result) {
            throw OperatorError(consuming: err)
        }
        guard let deleter = result else {
            throw OperatorError(code: OPENDAL_UNEXPECTED, message: "Open returned no deleter.")
        }
        return BlockingDeleter(consuming: deleter)
    }

    /// Creates the directory and any missing parents. Succeeds if the directory already exists.
    /// Both `logs/archive` and `logs/archive/` create `logs/archive/`.
    /// The service must support directory creation. Throws `OperatorError` on failure or
    /// if the path contains a NUL character (U+0000).
    public func blockingCreateDirectory(_ path: String) throws {
        try Self.validatePath(path)

        if let err = opendal_operator_create_dir(nativeOp, path) {
            throw OperatorError(consuming: err)
        }
    }

    /// Copies a file within this operator, overwriting an existing destination file.
    /// The service must support copy. Throws `OperatorError` on failure, including
    /// directory paths, identical normalized paths, or embedded NUL characters
    /// (U+0000) in either path.
    public func blockingCopy(_ source: String, to destination: String) throws {
        try Self.validatePath(source)
        try Self.validatePath(destination)

        if let err = opendal_operator_copy(nativeOp, source, destination) {
            throw OperatorError(consuming: err)
        }
    }

    /// Opens a file copy within this operator. Call `next()` until it returns
    /// `nil` to finish the copy, overwriting an existing destination file.
    /// The service must support copy. Throws `OperatorError` if opening fails
    /// or either path contains a NUL character (U+0000).
    public func blockingCopier(_ source: String, to destination: String) throws -> BlockingCopier {
        try Self.validatePath(source)
        try Self.validatePath(destination)

        var result: UnsafeMutablePointer<opendal_copier>? = nil
        if let err = opendal_operator_copier(nativeOp, source, destination, &result) {
            throw OperatorError(consuming: err)
        }
        guard let copier = result else {
            throw OperatorError(code: OPENDAL_UNEXPECTED, message: "Open returned no copier.")
        }
        return BlockingCopier(consuming: copier)
    }

    /// Moves a file, overwriting an existing destination by default. With `ifNotExists`,
    /// the service must support `renameWithIfNotExists` and an existing destination
    /// fails with `OPENDAL_CONDITION_NOT_MATCH`.
    /// The service must support rename. Throws `OperatorError` on failure,
    /// including directory paths, identical normalized paths, or embedded NUL
    /// characters (U+0000) in either path.
    public func blockingRename(
        _ source: String,
        to destination: String,
        ifNotExists: Bool = false
    ) throws {
        try Self.validatePath(source)
        try Self.validatePath(destination)

        let nativeOptions = opendal_rename_options_new()
        defer { opendal_rename_options_free(nativeOptions) }
        opendal_rename_options_set_if_not_exists(nativeOptions, ifNotExists)

        if let err = opendal_operator_rename_with(nativeOp, source, destination, nativeOptions) {
            throw OperatorError(consuming: err)
        }
    }

    static func validatePath(_ path: String) throws {
        // The C API treats the first NUL byte as the end of the path.
        if path.utf8.contains(0) {
            throw OperatorError(
                code: OPENDAL_UNEXPECTED,
                message: "Path contains a NUL character (U+0000)."
            )
        }
    }
}
