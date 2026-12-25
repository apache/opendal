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

    /// Signs a read request for a service that supports `presignRead`.
    /// Throws `OperatorError` if signing fails or the path contains a NUL character.
    public func blockingPresignRead(_ path: String, expiresInSeconds: UInt64) throws -> PresignedRequest {
        try blockingPresignRead(path, expiresInSeconds: expiresInSeconds, options: ReadOptions())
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
    public func blockingPresignStat(_ path: String, expiresInSeconds: UInt64) throws -> PresignedRequest {
        try presign(path) { path, request in
            opendal_operator_presign_stat(nativeOp, path, expiresInSeconds, &request)
        }
    }

    /// Signs a delete request for a service that supports `presignDelete`.
    /// Throws `OperatorError` if signing fails or the path contains a NUL character.
    public func blockingPresignDelete(_ path: String, expiresInSeconds: UInt64) throws -> PresignedRequest {
        try presign(path) { path, request in
            opendal_operator_presign_delete(nativeOp, path, expiresInSeconds, &request)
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

    /// Reads an entire file. The service must support read.
    /// Throws `OperatorError` if the read fails or the path contains a NUL character.
    public func blockingRead(_ path: String) throws -> Data {
        try blockingRead(path, options: ReadOptions())
    }

    /// Opens a seekable reader for a file. The service must support read.
    /// Throws `OperatorError` if opening fails or the path contains a NUL
    /// character (U+0000). A missing file can surface as an error on the
    /// first nonempty read or a seek from the end.
    public func blockingReader(_ path: String) throws -> BlockingReader {
        try Self.validatePath(path)

        var result: UnsafeMutablePointer<opendal_reader>? = nil
        if let err = opendal_operator_reader(nativeOp, path, &result) {
            throw OperatorError(consuming: err)
        }
        guard let reader = result else {
            throw OperatorError(code: OPENDAL_UNEXPECTED, message: "Open returned no reader.")
        }
        return BlockingReader(consuming: reader)
    }

    /// Returns metadata for an existing path.
    /// Use a trailing slash for a named directory. The service must support stat.
    /// Throws `OperatorError` on failure, including a missing path or a path
    /// containing a NUL character (U+0000).
    public func blockingStat(_ path: String) throws -> Metadata {
        try Self.validatePath(path)

        var result: UnsafeMutablePointer<opendal_metadata>? = nil
        if let err = opendal_operator_stat(nativeOp, path, &result) {
            throw OperatorError(consuming: err)
        }
        guard let metadata = result else {
            throw OperatorError(code: OPENDAL_UNEXPECTED, message: "Stat returned no metadata.")
        }
        return Metadata(consuming: metadata)
    }

    /// Opens a cursor for a nonrecursive listing at the given path.
    /// Use a trailing slash to list a named directory. Some services also
    /// return an entry for the directory itself. The service must support list.
    /// Throws `OperatorError` if opening the cursor fails or the path contains
    /// a NUL character (U+0000). Advancing the cursor can also throw.
    ///
    /// ```swift
    /// let lister = try op.blockingLister("logs/")
    /// while let entry = try lister.next() {
    ///     print(entry.path)
    /// }
    /// ```
    public func blockingLister(_ path: String) throws -> BlockingLister {
        try blockingLister(path, options: ListOptions())
    }

    /// Opens a listing with traversal, pagination, versioning, and glob options.
    /// Both `nil` and `0` leave the per-request limit unset.
    /// Throws `OperatorError` if the path, `startAfter`, or `glob` contains a NUL
    /// character or if the service cannot open the cursor.
    @_disfavoredOverload
    public func blockingLister(_ path: String, options: ListOptions) throws -> BlockingLister {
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

    /// Deletes the path without recursion. Deleting a missing file succeeds.
    /// The service must support delete. Throws `OperatorError` on failure or
    /// if the path contains a NUL character (U+0000).
    public func blockingDelete(_ path: String) throws {
        try Self.validatePath(path)

        if let err = opendal_operator_delete(nativeOp, path) {
            throw OperatorError(consuming: err)
        }
    }

    /// Opens a reusable deleter for multiple paths. The service must support delete.
    /// Throws `OperatorError` if opening the deleter fails.
    /// Call `flush()` to complete pending deletions before releasing the deleter.
    public func blockingDeleter() throws -> BlockingDeleter {
        try blockingDeleter(options: DeleterOptions())
    }

    /// Opens a reusable deleter with a limit on concurrent backend tasks.
    /// The service must support delete. Call the deleter's methods serially
    /// and call `flush()` to finish pending deletions and surface errors.
    /// Throws `OperatorError` if opening the deleter fails.
    // Keep untyped references like `let open = op.blockingDeleter` unambiguous.
    @_disfavoredOverload
    public func blockingDeleter(options: DeleterOptions) throws -> BlockingDeleter {
        let nativeOptions = opendal_deleter_options_new()
        defer { opendal_deleter_options_free(nativeOptions) }
        opendal_deleter_options_set_concurrent(nativeOptions, options.concurrent)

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
    /// Use a trailing slash for a named directory (for example, `logs/archive/`).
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
        try blockingCopy(source, to: destination, options: CopyOptions())
    }

    /// Copies a file with the supplied conditions, metadata and execution options.
    /// Throws `OperatorError` if the copy fails or a path or option contains a NUL character.
    @_disfavoredOverload
    public final func blockingCopy(_ source: String, to destination: String, options: CopyOptions) throws {
        try Self.validatePath(source)
        try Self.validatePath(destination)

        let nativeOptions = opendal_copy_options_new()
        defer { opendal_copy_options_free(nativeOptions) }
        try options.apply(to: nativeOptions)
        if let err = opendal_operator_copy_with(nativeOp, source, destination, nativeOptions) {
            throw OperatorError(consuming: err)
        }
    }

    /// Opens a file copy within this operator. Call `next()` until it returns
    /// `nil` to finish the copy, overwriting an existing destination file.
    /// The service must support copy. Throws `OperatorError` if opening fails
    /// or either path contains a NUL character (U+0000).
    public func blockingCopier(_ source: String, to destination: String) throws -> BlockingCopier {
        try blockingCopier(source, to: destination, options: CopyOptions())
    }

    /// Opens a copy with the supplied options. Call `next()` until it returns `nil`.
    /// Throws `OperatorError` if opening fails or a path or option contains a NUL character.
    @_disfavoredOverload
    public final func blockingCopier(
        _ source: String, to destination: String, options: CopyOptions
    ) throws -> BlockingCopier {
        try Self.validatePath(source)
        try Self.validatePath(destination)

        let nativeOptions = opendal_copy_options_new()
        defer { opendal_copy_options_free(nativeOptions) }
        try options.apply(to: nativeOptions)
        var result: UnsafeMutablePointer<opendal_copier>? = nil
        if let err = opendal_operator_copier_with(nativeOp, source, destination, nativeOptions, &result) {
            throw OperatorError(consuming: err)
        }
        guard let copier = result else {
            throw OperatorError(code: OPENDAL_UNEXPECTED, message: "Open returned no copier.")
        }
        return BlockingCopier(consuming: copier)
    }

    /// Moves a file within this operator, overwriting an existing destination file.
    /// The service must support rename. Throws `OperatorError` on failure, including
    /// directory paths, identical normalized paths, or embedded NUL characters
    /// (U+0000) in either path.
    public func blockingRename(_ source: String, to destination: String) throws {
        try Self.validatePath(source)
        try Self.validatePath(destination)

        if let err = opendal_operator_rename(nativeOp, source, destination) {
            throw OperatorError(consuming: err)
        }
    }

    /// Moves a file within this operator according to `options`.
    /// The service must support rename. Throws `OperatorError` on failure,
    /// including directory paths, identical normalized paths, or embedded NUL
    /// characters (U+0000) in either path.
    @_disfavoredOverload
    public func blockingRename(
        _ source: String,
        to destination: String,
        options: RenameOptions
    ) throws {
        try Self.validatePath(source)
        try Self.validatePath(destination)

        let nativeOptions = opendal_rename_options_new()
        defer { opendal_rename_options_free(nativeOptions) }
        opendal_rename_options_set_if_not_exists(nativeOptions, options.ifNotExists)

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

// Keep the original method slots intact for existing callers.
extension Operator {
    /// Signs a read with a byte range, conditions, or response header overrides.
    /// Throws `OperatorError` if `limit` is set, the path or a string option
    /// contains a NUL character, or signing fails.
    @_disfavoredOverload
    public func blockingPresignRead(
        _ path: String, expiresInSeconds: UInt64, options: ReadOptions
    ) throws -> PresignedRequest {
        try options.withNativeOptions { nativeOptions in
            try presign(path) { path, request in
                opendal_operator_presign_read_with(nativeOp, path, expiresInSeconds, nativeOptions, &request)
            }
        }
    }

    /// Reads a file with the selected range, byte limit, and conditions.
    /// Throws `OperatorError` if the read fails or the path or a string option
    /// contains a NUL character.
    ///
    /// ```swift
    /// let tail = try op.blockingRead("events.log", options: ReadOptions(range: .suffix(4096)))
    /// ```
    @_disfavoredOverload
    public func blockingRead(_ path: String, options: ReadOptions) throws -> Data {
        try Self.validatePath(path)
        return try options.withNativeOptions { nativeOptions in
            var data = opendal_bytes()
            if let err = opendal_operator_read_with(nativeOp, path, nativeOptions, &data) {
                throw OperatorError(consuming: err)
            }
            return Data(openDALBytes: data)
        }
    }
}

private extension CopyOptions {
    func apply(to options: OpaquePointer?) throws {
        for (name, value) in [
            ("ifMatch", ifMatch), ("ifNoneMatch", ifNoneMatch),
            ("ifVersionMatch", ifVersionMatch), ("ifVersionNotMatch", ifVersionNotMatch),
            ("sourceVersion", sourceVersion), ("contentType", contentType),
            ("contentLanguage", contentLanguage),
        ] where value?.utf8.contains(0) == true {
            throw OperatorError(code: OPENDAL_UNEXPECTED, message: "\(name) contains a NUL character (U+0000).")
        }

        opendal_copy_options_set_if_not_exists(options, ifNotExists)
        opendal_copy_options_set_if_match(options, ifMatch)
        opendal_copy_options_set_if_none_match(options, ifNoneMatch)
        opendal_copy_options_set_if_version_match(options, ifVersionMatch)
        opendal_copy_options_set_if_version_not_match(options, ifVersionNotMatch)
        ifNotChanged?.withNativeMetadata { opendal_copy_options_set_if_not_changed(options, $0) }
        opendal_copy_options_set_source_version(options, sourceVersion)
        opendal_copy_options_set_replace_metadata(options, replaceMetadata)
        if let userMetadata {
            try setUserMetadata(userMetadata, on: options)
        }
        opendal_copy_options_set_content_type(options, contentType)
        opendal_copy_options_set_content_language(options, contentLanguage)
        if let sourceContentLengthHint {
            opendal_copy_options_set_source_content_length_hint(options, sourceContentLengthHint)
        }
        opendal_copy_options_set_concurrent(options, concurrent)
        if let chunk {
            opendal_copy_options_set_chunk(options, chunk)
        }
    }

    func setUserMetadata(_ metadata: [String: String], on options: OpaquePointer?) throws {
        // C distinguishes an empty map from a null pointer, which clears the option.
        if metadata.isEmpty {
            var placeholder = opendal_write_user_metadata_pair()
            opendal_copy_options_set_user_metadata(options, &placeholder, 0)
            return
        }

        var strings = [CChar]()
        var offsets = [(key: Int, value: Int)]()
        for (key, value) in metadata {
            guard !key.utf8.contains(0), !value.utf8.contains(0) else {
                throw OperatorError(
                    code: OPENDAL_UNEXPECTED, message: "userMetadata contains a NUL character (U+0000)."
                )
            }
            let keyOffset = strings.count
            strings.append(contentsOf: key.utf8CString)
            offsets.append((keyOffset, strings.count))
            strings.append(contentsOf: value.utf8CString)
        }
        strings.withUnsafeBufferPointer { buffer in
            let pairs = offsets.map {
                opendal_write_user_metadata_pair(key: buffer.baseAddress! + $0.key, value: buffer.baseAddress! + $0.value)
            }
            opendal_copy_options_set_user_metadata(options, pairs, UInt(pairs.count))
        }
    }
}
