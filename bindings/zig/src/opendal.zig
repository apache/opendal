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

const std = @import("std");
pub const c = @import("opendal_c_header");

/// Owns a NUL-terminated string allocated by the underlying Rust library.
/// Keep a single owner for the allocation. Call `deinit()` after using the slices
/// returned by `slice()`.
pub const OwnedString = struct {
    ptr: [*c]u8,

    pub fn slice(self: OwnedString) [:0]const u8 {
        if (self.ptr == null) {
            return "";
        }
        return std.mem.span(self.ptr);
    }

    pub fn deinit(self: *OwnedString) void {
        if (self.ptr != null) {
            c.opendal_string_free(self.ptr);
            self.ptr = null;
        }
    }
};

/// Owns a byte buffer allocated by the underlying Rust library.
/// Keep a single owner for the allocation. Call `deinit()` after using the slices
/// returned by `slice()`.
pub const Bytes = struct {
    inner: c.opendal_bytes,

    pub fn slice(self: Bytes) []const u8 {
        if (self.inner.len == 0 or self.inner.data == null) {
            return &.{};
        }
        return self.inner.data[0..self.inner.len];
    }

    pub fn deinit(self: *Bytes) void {
        c.opendal_bytes_free(&self.inner);
    }
};

pub const Operator = struct {
    inner: *c.opendal_operator,

    pub fn init(scheme: [:0]const u8, options: ?*c.opendal_operator_options) !Operator {
        var op: [*c]c.opendal_operator = null;
        if (c.opendal_operator_new(scheme.ptr, options, &op)) |err| {
            c.opendal_error_free(err);
            return error.OperatorInitFailed;
        }
        if (op == null) return error.OperatorInitFailed;
        return .{ .inner = op };
    }

    pub fn deinit(self: *Operator) void {
        c.opendal_operator_free(self.inner);
    }

    pub fn write(self: *const Operator, path: [:0]const u8, data: []const u8) !void {
        return self.writeWith(path, data, null);
    }

    /// Writes `data` to `path` with the supplied options, or the defaults for `null`.
    /// The caller owns `opts` and must keep it valid and unchanged until the call returns.
    ///
    /// With `if_not_exists`, an existing file causes `error.ConditionNotMatch`.
    /// Services without `OPENDAL_CAP_WRITE_WITH_IF_NOT_EXISTS` return `error.Unsupported`
    /// for this condition. Services may ignore the content type.
    ///
    /// A report exporter can upload a CSV once and request `text/csv` metadata.
    ///
    /// ```zig
    /// const opts = opendal.c.opendal_write_options_new() orelse return error.OutOfMemory;
    /// defer opendal.c.opendal_write_options_free(opts);
    /// opendal.c.opendal_write_options_set_content_type(opts, "text/csv");
    /// opendal.c.opendal_write_options_set_if_not_exists(opts, true);
    /// try op.writeWith("report.csv", "id,total\n1,42\n", opts);
    /// ```
    pub fn writeWith(
        self: *const Operator,
        path: [:0]const u8,
        data: []const u8,
        opts: ?*const c.opendal_write_options,
    ) !void {
        var bytes = c.opendal_bytes{
            .data = null,
            .len = 0,
            .capacity = 0,
        };
        if (data.len > 0) {
            bytes.data = @constCast(data.ptr);
            bytes.len = data.len;
            bytes.capacity = data.len;
        }
        if (c.opendal_operator_write_with(self.inner, path.ptr, &bytes, opts)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
    }

    pub fn read(self: *const Operator, path: [:0]const u8) !Bytes {
        return self.readWith(path, null);
    }

    /// Reads `path` with the supplied options, or the defaults for `null`.
    /// The operator borrows `options` for this call. Release the returned
    /// bytes with `deinit()`.
    ///
    /// Read the four-byte metadata length at the start of a Parquet file's
    /// final eight bytes. The limit applies from the start of the suffix.
    ///
    /// ```zig
    /// const opts = opendal.c.opendal_read_options_new() orelse return error.OutOfMemory;
    /// defer opendal.c.opendal_read_options_free(opts);
    /// opendal.c.opendal_read_options_set_range_suffix(opts, 8);
    /// opendal.c.opendal_read_options_set_limit(opts, 4);
    /// var length = try op.readWith("data.parquet", opts);
    /// defer length.deinit();
    /// ```
    pub fn readWith(self: *const Operator, path: [:0]const u8, options: ?*const c.opendal_read_options) !Bytes {
        var data = c.opendal_bytes{
            .data = null,
            .len = 0,
            .capacity = 0,
        };
        if (c.opendal_operator_read_with(self.inner, path.ptr, options, &data)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return .{ .inner = data };
    }

    /// Opens a streaming reader with default options. Call `deinit()` when done.
    /// A missing file can surface on the first read or end-relative seek.
    pub fn reader(self: *const Operator, path: [:0]const u8) !Reader {
        return self.readerWith(path, null);
    }

    /// Opens a streaming reader with the generated C reader options, or defaults
    /// for `null`. The caller can reuse or free `options` when this call returns.
    /// A positive `chunk` without a content length hint triggers a stat here.
    ///
    /// A Parquet scanner that knows the file size from a manifest can seek to
    /// the final eight bytes without a separate stat. Reads can be short.
    ///
    /// ```zig
    /// const opts = opendal.c.opendal_reader_options_new() orelse return error.OutOfMemory;
    /// defer opendal.c.opendal_reader_options_free(opts);
    /// opendal.c.opendal_reader_options_set_content_length_hint(opts, file_size);
    /// var stream = try op.readerWith("data.parquet", opts);
    /// defer stream.deinit();
    /// _ = try stream.seek(-8, .end);
    /// var footer: [8]u8 = undefined;
    /// var filled: usize = 0;
    /// while (filled < footer.len) {
    ///     const n = try stream.read(footer[filled..]);
    ///     if (n == 0) return error.EndOfStream;
    ///     filled += n;
    /// }
    /// ```
    pub fn readerWith(
        self: *const Operator,
        path: [:0]const u8,
        options: ?*const c.opendal_reader_options,
    ) !Reader {
        var stream: [*c]c.opendal_reader = null;
        if (c.opendal_operator_reader_with(self.inner, path.ptr, options, &stream)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return .{ .inner = stream };
    }

    pub fn delete(self: *const Operator, path: [:0]const u8) !void {
        return self.deleteWith(path, null);
    }

    /// Deletes `path` with the supplied options, or the defaults for `null`.
    /// The caller owns the options and must keep them valid and unchanged
    /// until this call returns.
    pub fn deleteWith(self: *const Operator, path: [:0]const u8, options: ?*const c.opendal_delete_options) !void {
        if (c.opendal_operator_delete_with(self.inner, path.ptr, options)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
    }

    /// Restores `path` from its latest deleted state.
    pub fn restore(self: *const Operator, path: [:0]const u8) !void {
        return self.restoreWith(path, null);
    }

    /// Restores `path` using borrowed C options, or the defaults for `null`.
    /// `version` selects the historical version to promote. With `if_not_exists`,
    /// an existing file at `path` causes `error.ConditionNotMatch`. Setting
    /// this condition without a version returns `error.ConfigInvalid`.
    /// Services that lack a requested capability return `error.Unsupported`.
    ///
    /// On a service with `OPENDAL_CAP_RESTORE_WITH_VERSION` and
    /// `OPENDAL_CAP_RESTORE_WITH_IF_NOT_EXISTS`, a recovery job can restore
    /// a saved version without overwriting a recreated report.
    ///
    /// ```zig
    /// const opts = opendal.c.opendal_restore_options_new() orelse return error.OutOfMemory;
    /// defer opendal.c.opendal_restore_options_free(opts);
    /// opendal.c.opendal_restore_options_set_version(opts, "v1");
    /// opendal.c.opendal_restore_options_set_if_not_exists(opts, true);
    /// try op.restoreWith("report.csv", opts);
    /// ```
    pub fn restoreWith(self: *const Operator, path: [:0]const u8, opts: ?*const c.opendal_restore_options) !void {
        if (c.opendal_operator_restore_with(self.inner, path.ptr, opts)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
    }

    pub fn stat(self: *const Operator, path: [:0]const u8) !Metadata {
        var meta: [*c]c.opendal_metadata = null;
        if (c.opendal_operator_stat(self.inner, path.ptr, &meta)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return .{ .inner = meta };
    }

    /// Returns metadata using the caller's stat options. The operator borrows
    /// `opts` for this call. Release the returned metadata with `deinit()`.
    ///
    /// On a service with `OPENDAL_CAP_STAT_WITH_IF_MATCH`, check a cached ETag:
    ///
    /// ```zig
    /// const opts = opendal.c.opendal_stat_options_new() orelse return error.OutOfMemory;
    /// defer opendal.c.opendal_stat_options_free(opts);
    /// opendal.c.opendal_stat_options_set_if_match(opts, "\"v1\"");
    /// var meta = try op.statWith("/report.csv", opts);
    /// defer meta.deinit();
    /// ```
    pub fn statWith(self: *const Operator, path: [:0]const u8, opts: *const c.opendal_stat_options) !Metadata {
        var meta: [*c]c.opendal_metadata = null;
        if (c.opendal_operator_stat_with(self.inner, path.ptr, opts, &meta)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return .{ .inner = meta };
    }

    pub fn exists(self: *const Operator, path: [:0]const u8) !bool {
        var is_exist: bool = false;
        if (c.opendal_operator_is_exist(self.inner, path.ptr, &is_exist)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return is_exist;
    }

    pub fn list(self: *const Operator, path: [:0]const u8) !Lister {
        var lister: [*c]c.opendal_lister = null;
        if (c.opendal_operator_list(self.inner, path.ptr, &lister)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return .{ .inner = lister };
    }

    /// List entries with the generated C list options. The caller can reuse or
    /// free `opts` as soon as `listWith` returns.
    ///
    /// ```zig
    /// const opts = opendal.c.opendal_list_options_new() orelse return error.OutOfMemory;
    /// defer opendal.c.opendal_list_options_free(opts);
    /// opendal.c.opendal_list_options_set_glob(opts, "**/*.txt");
    /// var lister = try op.listWith("docs/", opts);
    /// defer lister.deinit();
    /// ```
    pub fn listWith(self: *const Operator, path: [:0]const u8, opts: *const c.opendal_list_options) !Lister {
        var lister: [*c]c.opendal_lister = null;
        if (c.opendal_operator_list_with(self.inner, path.ptr, opts, &lister)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return .{ .inner = lister };
    }

    pub fn createDir(self: *const Operator, path: [:0]const u8) !void {
        if (c.opendal_operator_create_dir(self.inner, path.ptr)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
    }

    pub fn rename(self: *const Operator, src: [:0]const u8, dest: [:0]const u8) !void {
        if (c.opendal_operator_rename(self.inner, src.ptr, dest.ptr)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
    }

    /// Renames `src` to `dest` using borrowed C options.
    /// With `if_not_exists`, an existing destination file causes `error.ConditionNotMatch`.
    /// Services without `OPENDAL_CAP_RENAME_WITH_IF_NOT_EXISTS` return `error.Unsupported`
    /// when the condition is requested.
    ///
    /// ```zig
    /// const opts = opendal.c.opendal_rename_options_new() orelse return error.OutOfMemory;
    /// defer opendal.c.opendal_rename_options_free(opts);
    /// opendal.c.opendal_rename_options_set_if_not_exists(opts, true);
    /// try op.renameWith("report.tmp", "report.csv", opts);
    /// ```
    pub fn renameWith(
        self: *const Operator,
        src: [:0]const u8,
        dest: [:0]const u8,
        opts: *const c.opendal_rename_options,
    ) !void {
        if (c.opendal_operator_rename_with(self.inner, src.ptr, dest.ptr, opts)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
    }

    pub fn copy(self: *const Operator, src: [:0]const u8, dest: [:0]const u8) !void {
        if (c.opendal_operator_copy(self.inner, src.ptr, dest.ptr)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
    }

    /// Copies `src` to `dest` and borrows `opts` for the duration of the call.
    /// With `if_not_exists`, an existing destination file causes `error.ConditionNotMatch`.
    /// Services without `OPENDAL_CAP_COPY_WITH_IF_NOT_EXISTS` return `error.Unsupported`
    /// when the condition is requested.
    ///
    /// ```zig
    /// const opts = opendal.c.opendal_copy_options_new() orelse return error.OutOfMemory;
    /// defer opendal.c.opendal_copy_options_free(opts);
    /// opendal.c.opendal_copy_options_set_if_not_exists(opts, true);
    /// try op.copyWith("report.csv", "archive/report.csv", opts);
    /// ```
    pub fn copyWith(
        self: *const Operator,
        src: [:0]const u8,
        dest: [:0]const u8,
        opts: *const c.opendal_copy_options,
    ) !void {
        if (c.opendal_operator_copy_with(self.inner, src.ptr, dest.ptr, opts)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
    }

    pub fn info(self: *const Operator) !OperatorInfo {
        const info_new: ?*c.opendal_operator_info = c.opendal_operator_info_new(self.inner);
        if (info_new) |inner| {
            return .{ .inner = inner };
        }
        return error.InfoFailed;
    }
};

pub const OperatorInfo = struct {
    inner: *c.opendal_operator_info,

    pub fn deinit(self: *OperatorInfo) void {
        c.opendal_operator_info_free(self.inner);
    }

    pub fn scheme(self: *const OperatorInfo) OwnedString {
        return .{ .ptr = c.opendal_operator_info_get_scheme(self.inner) };
    }

    pub fn root(self: *const OperatorInfo) OwnedString {
        return .{ .ptr = c.opendal_operator_info_get_root(self.inner) };
    }

    pub fn name(self: *const OperatorInfo) OwnedString {
        return .{ .ptr = c.opendal_operator_info_get_name(self.inner) };
    }

    pub fn capability(self: *const OperatorInfo) Capability {
        var snapshot: c.opendal_capability = undefined;
        _ = c.opendal_operator_info_get_capability(self.inner, &snapshot, @sizeOf(c.opendal_capability));
        return .{ .snapshot = snapshot };
    }

    pub fn hints(self: *const OperatorInfo) Hints {
        return .{ .bits = c.opendal_operator_info_get_hints(self.inner) };
    }
};

/// Supported operations and limits of the underlying operator.
pub const Capability = struct {
    snapshot: c.opendal_capability,

    pub fn has(self: *const Capability, bit: u16) bool {
        return c.opendal_capability_has(&self.snapshot, bit);
    }
};

/// Behavioral properties of the operator's backend and layer stack.
pub const Hints = struct {
    bits: u64,

    pub fn has(self: Hints, bit: u16) bool {
        return c.opendal_hints_has(self.bits, bit);
    }
};

/// Owns a seekable stream. Keep a single owner and call `deinit()` once.
pub const Reader = struct {
    inner: *c.opendal_reader,

    pub const Origin = enum(i32) {
        start = c.OPENDAL_SEEK_SET,
        current = c.OPENDAL_SEEK_CUR,
        end = c.OPENDAL_SEEK_END,
    };

    pub fn deinit(self: *Reader) void {
        c.opendal_reader_free(self.inner);
    }

    /// Reads up to `buf.len` bytes. Returns zero at EOF or for an empty buffer.
    pub fn read(self: *Reader, buf: []u8) !usize {
        if (buf.len == 0) return 0;
        var count: usize = 0;
        if (c.opendal_reader_read(self.inner, buf.ptr, buf.len, &count)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return count;
    }

    /// Moves by `offset` bytes relative to `origin` and returns the absolute position.
    pub fn seek(self: *Reader, offset: i64, origin: Origin) !u64 {
        var position: u64 = 0;
        if (c.opendal_reader_seek(self.inner, offset, @intFromEnum(origin), &position)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return position;
    }
};

pub const Lister = struct {
    inner: *c.opendal_lister,

    pub fn deinit(self: *Lister) void {
        c.opendal_lister_free(self.inner);
    }

    pub fn next(self: *const Lister) !?Entry {
        var entry: [*c]c.opendal_entry = null;
        if (c.opendal_lister_next(self.inner, &entry)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        if (entry == null) return null;
        return Entry{ .inner = entry };
    }
};

pub const Entry = struct {
    inner: *c.opendal_entry,

    pub fn deinit(self: *Entry) void {
        c.opendal_entry_free(self.inner);
    }

    pub fn path(self: *const Entry) OwnedString {
        return .{ .ptr = c.opendal_entry_path(self.inner) };
    }

    pub fn name(self: *const Entry) OwnedString {
        return .{ .ptr = c.opendal_entry_name(self.inner) };
    }
};

pub const Metadata = struct {
    inner: *c.opendal_metadata,

    pub fn deinit(self: *Metadata) void {
        c.opendal_metadata_free(self.inner);
    }

    pub fn mode(self: *const Metadata) u32 {
        return c.opendal_metadata_mode(self.inner);
    }

    pub fn isDir(self: *const Metadata) bool {
        return c.opendal_metadata_is_dir(self.inner);
    }

    pub fn isFile(self: *const Metadata) bool {
        return c.opendal_metadata_is_file(self.inner);
    }

    pub fn contentLength(self: *const Metadata) u64 {
        return c.opendal_metadata_content_length(self.inner);
    }

    pub fn contentType(self: *const Metadata) ?OwnedString {
        const ptr = c.opendal_metadata_content_type(self.inner);
        if (ptr == null) {
            return null;
        }
        return OwnedString{ .ptr = ptr };
    }

    pub fn etag(self: *const Metadata) ?OwnedString {
        const ptr = c.opendal_metadata_etag(self.inner);
        if (ptr == null) {
            return null;
        }
        return OwnedString{ .ptr = ptr };
    }

    /// Returns the last-modified timestamp in milliseconds since the Unix epoch, or `-1` if absent.
    pub fn lastModified(self: *const Metadata) i64 {
        return c.opendal_metadata_last_modified_ms(self.inner);
    }
};

pub const Code = enum(c.opendal_code) {
    UNEXPECTED = c.OPENDAL_UNEXPECTED,
    UNSUPPORTED = c.OPENDAL_UNSUPPORTED,
    CONFIG_INVALID = c.OPENDAL_CONFIG_INVALID,
    NOT_FOUND = c.OPENDAL_NOT_FOUND,
    PERMISSION_DENIED = c.OPENDAL_PERMISSION_DENIED,
    IS_A_DIRECTORY = c.OPENDAL_IS_A_DIRECTORY,
    NOT_A_DIRECTORY = c.OPENDAL_NOT_A_DIRECTORY,
    ALREADY_EXISTS = c.OPENDAL_ALREADY_EXISTS,
    RATE_LIMITED = c.OPENDAL_RATE_LIMITED,
    IS_SAME_FILE = c.OPENDAL_IS_SAME_FILE,
    CONDITION_NOT_MATCH = c.OPENDAL_CONDITION_NOT_MATCH,
    RANGE_NOT_SATISFIED = c.OPENDAL_RANGE_NOT_SATISFIED,
    CONFLICT = c.OPENDAL_CONFLICT,
    CANCELLED = c.OPENDAL_CANCELLED,
    CHECKSUM_MISMATCH = c.OPENDAL_CHECKSUM_MISMATCH,
};

pub const OpendalError = error{
    Unexpected,
    Unsupported,
    ConfigInvalid,
    NotFound,
    PermissionDenied,
    IsDirectory,
    IsNotDirectory,
    AlreadyExists,
    RateLimited,
    IsSameFile,
    ConditionNotMatch,
    RangeNotSatisfied,
    Conflict,
    Cancelled,
    ChecksumMismatch,
};

/// Converts a C error code to a Zig error. Unrecognized codes return `error.Unexpected`.
pub fn codeToError(code: c.opendal_code) OpendalError!void {
    return errorFromCode(code);
}

fn errorFromCode(code: c.opendal_code) OpendalError {
    return switch (code) {
        c.OPENDAL_UNEXPECTED => error.Unexpected,
        c.OPENDAL_UNSUPPORTED => error.Unsupported,
        c.OPENDAL_NOT_FOUND => error.NotFound,
        c.OPENDAL_CONFIG_INVALID => error.ConfigInvalid,
        c.OPENDAL_PERMISSION_DENIED => error.PermissionDenied,
        c.OPENDAL_IS_A_DIRECTORY => error.IsDirectory,
        c.OPENDAL_NOT_A_DIRECTORY => error.IsNotDirectory,
        c.OPENDAL_ALREADY_EXISTS => error.AlreadyExists,
        c.OPENDAL_RATE_LIMITED => error.RateLimited,
        c.OPENDAL_IS_SAME_FILE => error.IsSameFile,
        c.OPENDAL_CONDITION_NOT_MATCH => error.ConditionNotMatch,
        c.OPENDAL_RANGE_NOT_SATISFIED => error.RangeNotSatisfied,
        c.OPENDAL_CONFLICT => error.Conflict,
        c.OPENDAL_CANCELLED => error.Cancelled,
        c.OPENDAL_CHECKSUM_MISMATCH => error.ChecksumMismatch,
        else => error.Unexpected,
    };
}

pub fn errorToCode(err: OpendalError) c_int {
    return switch (err) {
        error.Unexpected => c.OPENDAL_UNEXPECTED,
        error.Unsupported => c.OPENDAL_UNSUPPORTED,
        error.ConfigInvalid => c.OPENDAL_CONFIG_INVALID,
        error.NotFound => c.OPENDAL_NOT_FOUND,
        error.PermissionDenied => c.OPENDAL_PERMISSION_DENIED,
        error.IsDirectory => c.OPENDAL_IS_A_DIRECTORY,
        error.IsNotDirectory => c.OPENDAL_NOT_A_DIRECTORY,
        error.AlreadyExists => c.OPENDAL_ALREADY_EXISTS,
        error.RateLimited => c.OPENDAL_RATE_LIMITED,
        error.IsSameFile => c.OPENDAL_IS_SAME_FILE,
        error.ConditionNotMatch => c.OPENDAL_CONDITION_NOT_MATCH,
        error.RangeNotSatisfied => c.OPENDAL_RANGE_NOT_SATISFIED,
        error.Conflict => c.OPENDAL_CONFLICT,
        error.Cancelled => c.OPENDAL_CANCELLED,
        error.ChecksumMismatch => c.OPENDAL_CHECKSUM_MISMATCH,
    };
}

const testing = std.testing;

test "Error Tests" {
    // C code to Zig error
    try testing.expectError(error.Unexpected, codeToError(c.OPENDAL_UNEXPECTED));
    try testing.expectError(error.Unsupported, codeToError(c.OPENDAL_UNSUPPORTED));
    try testing.expectError(error.ConfigInvalid, codeToError(c.OPENDAL_CONFIG_INVALID));
    try testing.expectError(error.NotFound, codeToError(c.OPENDAL_NOT_FOUND));
    try testing.expectError(error.PermissionDenied, codeToError(c.OPENDAL_PERMISSION_DENIED));
    try testing.expectError(error.IsDirectory, codeToError(c.OPENDAL_IS_A_DIRECTORY));
    try testing.expectError(error.IsNotDirectory, codeToError(c.OPENDAL_NOT_A_DIRECTORY));
    try testing.expectError(error.AlreadyExists, codeToError(c.OPENDAL_ALREADY_EXISTS));
    try testing.expectError(error.RateLimited, codeToError(c.OPENDAL_RATE_LIMITED));
    try testing.expectError(error.IsSameFile, codeToError(c.OPENDAL_IS_SAME_FILE));
    try testing.expectError(error.ConditionNotMatch, codeToError(c.OPENDAL_CONDITION_NOT_MATCH));
    try testing.expectError(error.RangeNotSatisfied, codeToError(c.OPENDAL_RANGE_NOT_SATISFIED));
    try testing.expectError(error.Conflict, codeToError(c.OPENDAL_CONFLICT));
    try testing.expectError(error.Cancelled, codeToError(c.OPENDAL_CANCELLED));
    try testing.expectError(error.ChecksumMismatch, codeToError(@intFromEnum(Code.CHECKSUM_MISMATCH)));
    try testing.expectError(error.Unexpected, codeToError(999));

    // Zig error to C code
    try testing.expectEqual(c.OPENDAL_UNEXPECTED, errorToCode(error.Unexpected));
    try testing.expectEqual(c.OPENDAL_UNSUPPORTED, errorToCode(error.Unsupported));
    try testing.expectEqual(c.OPENDAL_CONFIG_INVALID, errorToCode(error.ConfigInvalid));
    try testing.expectEqual(c.OPENDAL_NOT_FOUND, errorToCode(error.NotFound));
    try testing.expectEqual(c.OPENDAL_PERMISSION_DENIED, errorToCode(error.PermissionDenied));
    try testing.expectEqual(c.OPENDAL_IS_A_DIRECTORY, errorToCode(error.IsDirectory));
    try testing.expectEqual(c.OPENDAL_NOT_A_DIRECTORY, errorToCode(error.IsNotDirectory));
    try testing.expectEqual(c.OPENDAL_ALREADY_EXISTS, errorToCode(error.AlreadyExists));
    try testing.expectEqual(c.OPENDAL_RATE_LIMITED, errorToCode(error.RateLimited));
    try testing.expectEqual(c.OPENDAL_IS_SAME_FILE, errorToCode(error.IsSameFile));
    try testing.expectEqual(c.OPENDAL_CONDITION_NOT_MATCH, errorToCode(error.ConditionNotMatch));
    try testing.expectEqual(c.OPENDAL_RANGE_NOT_SATISFIED, errorToCode(error.RangeNotSatisfied));
    try testing.expectEqual(c.OPENDAL_CONFLICT, errorToCode(error.Conflict));
    try testing.expectEqual(c.OPENDAL_CANCELLED, errorToCode(error.Cancelled));
    try testing.expectEqual(c.OPENDAL_CHECKSUM_MISMATCH, errorToCode(error.ChecksumMismatch));
}

test "Semantic Analyzer" {
    testing.refAllDecls(@This());
    testing.refAllDecls(OwnedString);
    testing.refAllDecls(Bytes);
    testing.refAllDecls(Operator);
    testing.refAllDecls(OperatorInfo);
    testing.refAllDecls(Reader);
    testing.refAllDecls(Lister);
    testing.refAllDecls(Entry);
    testing.refAllDecls(Metadata);
}

test "operator capability and hints snapshots" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    var info = try op.info();
    const cap = info.capability();
    const hints = info.hints();
    info.deinit();

    try testing.expectEqual(@as(u32, 72), cap.snapshot.struct_size);
    try testing.expect(cap.has(c.OPENDAL_CAP_READ));
    try testing.expect(cap.has(c.OPENDAL_CAP_LIST));
    try testing.expect(!cap.has(c.OPENDAL_CAP_PRESIGN));
    try testing.expectEqual(@as(u64, 0), cap.snapshot.write_multi_max_size);
    try testing.expect(!hints.has(c.OPENDAL_HINT_SHARED));
}

test "operator basic operations" {
    // Initialize a operator for "memory" backend, with no options
    var op = try Operator.init("memory", null);
    defer op.deinit();

    try testing.expectError(error.NotFound, op.read("/testpath"));

    // Prepare some data to be written
    const data = "this_string_length_is_24";

    // Write this into path "/testpath"
    try op.write("/testpath", data);
    defer op.delete("/testpath") catch |err| {
        std.debug.panic("Error deleting file: {}\n", .{err});
    };

    // We can read it out, make sure the data is the same
    var read_bytes = try op.read("/testpath");
    defer read_bytes.deinit();
    try testing.expectEqual(read_bytes.slice().len, 24);
    try testing.expectEqualStrings(read_bytes.slice(), data);
}

test "readWith applies the limit from the start of the suffix" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    try op.write("data.parquet", "body\x04\x00\x00\x00PAR1");

    const opts = c.opendal_read_options_new() orelse return error.OutOfMemory;
    defer c.opendal_read_options_free(opts);
    c.opendal_read_options_set_range_suffix(opts, 8);
    var footer = try op.readWith("data.parquet", opts);
    defer footer.deinit();
    try testing.expectEqualStrings("\x04\x00\x00\x00PAR1", footer.slice());

    c.opendal_read_options_set_limit(opts, 4);
    var length = try op.readWith("data.parquet", opts);
    defer length.deinit();
    try testing.expectEqualStrings("\x04\x00\x00\x00", length.slice());

    c.opendal_read_options_set_chunk(opts, 2);
    try testing.expectError(error.ConfigInvalid, op.readWith("data.parquet", opts));
}

test "reader streams into a reusable buffer and seeks after EOF" {
    var stream = blk: {
        var op = try Operator.init("memory", null);
        defer op.deinit();
        try op.write("file", "ab\x00de");
        break :blk try op.reader("file");
    };
    defer stream.deinit();

    var buf: [3]u8 = undefined;
    try testing.expectEqual(0, try stream.read(buf[0..0]));
    try testing.expectEqual(3, try stream.read(&buf));
    try testing.expectEqualStrings("ab\x00", &buf);
    try testing.expectEqual(2, try stream.read(&buf));
    try testing.expectEqualStrings("de", buf[0..2]);
    try testing.expectEqual(0, try stream.read(&buf));
    try testing.expectEqual(0, try stream.read(&buf));

    try testing.expectEqual(1, try stream.seek(1, .start));
    try testing.expectEqual(3, try stream.seek(2, .current));
    try testing.expectEqual(2, try stream.read(&buf));
    try testing.expectEqualStrings("de", buf[0..2]);
    try testing.expectEqual(4, try stream.seek(-1, .end));
    try testing.expectEqual(1, try stream.read(&buf));
    try testing.expectEqual('e', buf[0]);
    try testing.expectError(error.Unexpected, stream.seek(-1, .start));
}

test "reader returns EOF for an empty file and preserves deferred errors" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    try op.write("empty", "");
    var empty = try op.reader("empty");
    defer empty.deinit();
    var buf: [1]u8 = undefined;
    try testing.expectEqual(0, try empty.read(&buf));

    var missing = try op.reader("missing");
    defer missing.deinit();
    try testing.expectEqual(0, try missing.read(buf[0..0]));
    try testing.expectError(error.NotFound, missing.seek(0, .end));
    try testing.expectError(error.NotFound, missing.read(&buf));
}

test "readerWith snapshots the length hint and checks chunked reads at open" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    var stream = blk: {
        const opts = c.opendal_reader_options_new() orelse return error.OutOfMemory;
        defer c.opendal_reader_options_free(opts);
        c.opendal_reader_options_set_chunk(opts, 4);
        try testing.expectError(error.NotFound, op.readerWith("missing", opts));

        c.opendal_reader_options_set_content_length_hint(opts, 12);
        const result = try op.readerWith("missing", opts);
        c.opendal_reader_options_set_content_length_hint(opts, 20);
        break :blk result;
    };
    defer stream.deinit();

    try testing.expectEqual(4, try stream.seek(-8, .end));
    var buf: [8]u8 = undefined;
    try testing.expectError(error.NotFound, stream.read(&buf));
}

test "renameWith respects the destination condition and rename overwrites by default" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const root = try testing.allocator.dupeZ(u8, try tmp.dir.realpath(".", &buf));
    defer testing.allocator.free(root);

    const config = c.opendal_operator_options_new() orelse return error.OutOfMemory;
    defer c.opendal_operator_options_free(config);
    c.opendal_operator_options_set(config, "root", root.ptr);
    var op = try Operator.init("fs", config);
    defer op.deinit();
    var info = try op.info();
    defer info.deinit();
    const supports_condition = info.capability().has(c.OPENDAL_CAP_RENAME_WITH_IF_NOT_EXISTS);

    const opts = c.opendal_rename_options_new() orelse return error.OutOfMemory;
    defer c.opendal_rename_options_free(opts);

    try op.write("src", "original");
    c.opendal_rename_options_set_if_not_exists(opts, supports_condition);
    try op.renameWith("src", "dest", opts);
    try testing.expect(!try op.exists("src"));

    try op.write("src", "replacement");
    c.opendal_rename_options_set_if_not_exists(opts, true);
    const expected_error = if (supports_condition) error.ConditionNotMatch else error.Unsupported;
    try testing.expectError(expected_error, op.renameWith("src", "dest", opts));
    var dest = try op.read("dest");
    defer dest.deinit();
    try testing.expectEqualStrings("original", dest.slice());

    try op.rename("src", "dest");
    try testing.expect(!try op.exists("src"));
    var replaced = try op.read("dest");
    defer replaced.deinit();
    try testing.expectEqualStrings("replacement", replaced.slice());
}

test "copyWith protects the destination and copy overwrites by default" {
    var tmp = testing.tmpDir(.{});
    defer tmp.cleanup();
    var buf: [std.fs.max_path_bytes]u8 = undefined;
    const root = try testing.allocator.dupeZ(u8, try tmp.dir.realpath(".", &buf));
    defer testing.allocator.free(root);

    const config = c.opendal_operator_options_new() orelse return error.OutOfMemory;
    defer c.opendal_operator_options_free(config);
    c.opendal_operator_options_set(config, "root", root.ptr);
    var op = try Operator.init("fs", config);
    defer op.deinit();
    var info = try op.info();
    defer info.deinit();
    const supports_condition = info.capability().has(c.OPENDAL_CAP_COPY_WITH_IF_NOT_EXISTS);

    const opts = c.opendal_copy_options_new() orelse return error.OutOfMemory;
    defer c.opendal_copy_options_free(opts);
    try op.write("src", "original");
    c.opendal_copy_options_set_if_not_exists(opts, supports_condition);
    try op.copyWith("src", "dest", opts);
    try testing.expect(try op.exists("src"));

    try op.write("src", "replacement");
    c.opendal_copy_options_set_if_not_exists(opts, true);
    const expected_error = if (supports_condition) error.ConditionNotMatch else error.Unsupported;
    try testing.expectError(expected_error, op.copyWith("src", "dest", opts));
    var dest = try op.read("dest");
    defer dest.deinit();
    try testing.expectEqualStrings("original", dest.slice());

    try op.copy("src", "dest");
    var replaced = try op.read("dest");
    defer replaced.deinit();
    try testing.expectEqualStrings("replacement", replaced.slice());
}

test "operator advanced operations" {
    var op = try Operator.init("memory", null);
    defer op.deinit();

    // Test directory creation
    try op.createDir("/testdir/");
    try testing.expect(try op.exists("/testdir/"));

    // Test file operations in directory
    const data = "hello world";
    try op.write("/testdir/file.txt", data);
    try testing.expect(try op.exists("/testdir/file.txt"));

    // Test metadata
    var meta = try op.stat("/testdir/file.txt");
    defer meta.deinit();
    try testing.expect(meta.isFile());
    try testing.expect(!meta.isDir());
    try testing.expectEqual(meta.contentLength(), data.len);

    // ================================================================================
    // "operator advanced operations" - Unsupported
    // ================================================================================
    // /home/kassane/opendal/bindings/zig/src/opendal.zig:269:5: 0x103d9a0 in codeToError (test)
    //     return switch (code) {
    //     ^
    // /home/kassane/opendal/bindings/zig/src/opendal.zig:113:13: 0x103f725 in copy (test)
    //             try codeToError(err.*.code);
    //             ^
    // /home/kassane/opendal/bindings/zig/src/opendal.zig:385:5: 0x1040031 in test.operator advanced operations (test)
    //     try op.copy("/testdir/renamed.txt", "/testdir/copied.txt");
    //     ^
    // operator advanced operations (0.99ms)

    // 3 of 4 tests passed

    // Test rename operation
    // try op.rename("/testdir/file.txt", "/testdir/renamed.txt");
    // try testing.expect(!try op.exists("/testdir/file.txt"));
    // try testing.expect(try op.exists("/testdir/renamed.txt"));

    // Test copy operation
    // try op.copy("/testdir/renamed.txt", "/testdir/copied.txt");
    // try testing.expect(try op.exists("/testdir/renamed.txt"));
    // try testing.expect(try op.exists("/testdir/copied.txt"));
    //============================================

    // Test list operation
    var lister = try op.list("/testdir/");
    defer lister.deinit();
    var count: usize = 0;
    while (try lister.next()) |e| {
        var entry = e;
        defer entry.deinit();
        count += 1;
        var entry_path = entry.path();
        defer entry_path.deinit();
        var entry_name = entry.name();
        defer entry_name.deinit();
        try testing.expect(entry_path.slice().len > 0);
        try testing.expect(entry_name.slice().len > 0);
        try testing.expect(try op.exists(entry_path.slice()));
    }
    try testing.expectEqual(count, 2);

    // Test delete operation
    // try op.delete("/testdir/renamed.txt");
    try testing.expect(!try op.exists("/testdir/renamed.txt"));
}

test "restoreWith requires a version to protect the current file" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    const path = "report.csv";
    try op.write(path, "recreated");
    try testing.expectError(error.Unsupported, op.restore(path));
    try testing.expectError(error.IsDirectory, op.restore("reports/"));

    const opts = c.opendal_restore_options_new() orelse return error.OutOfMemory;
    defer c.opendal_restore_options_free(opts);
    c.opendal_restore_options_set_if_not_exists(opts, true);
    try testing.expectError(error.ConfigInvalid, op.restoreWith(path, opts));

    // Core validates the condition before checking Memory's restore capability.
    c.opendal_restore_options_set_version(opts, "v1");
    try testing.expectError(error.Unsupported, op.restoreWith(path, opts));
    var current = try op.read(path);
    defer current.deinit();
    try testing.expectEqualStrings("recreated", current.slice());
}

fn expectOnlyPath(lister: *const Lister, expected: []const u8) !void {
    var entry = (try lister.next()) orelse return error.TestExpectedEntry;
    defer entry.deinit();
    var path = entry.path();
    defer path.deinit();
    try testing.expectEqualStrings(expected, path.slice());
    try testing.expect(try lister.next() == null);
}

test "listWith snapshots recursive and glob options before iteration" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    try op.write("docs/sub/a.log", "a");
    try op.write("docs/sub/b.txt", "b");

    const opts = c.opendal_list_options_new() orelse return error.OutOfMemory;
    defer c.opendal_list_options_free(opts);
    c.opendal_list_options_set_recursive(opts, true);
    c.opendal_list_options_set_start_after(opts, "docs/sub/a.log");
    var recursive = try op.listWith("docs/", opts);
    defer recursive.deinit();

    c.opendal_list_options_set_recursive(opts, false);
    c.opendal_list_options_set_start_after(opts, null);
    c.opendal_list_options_set_glob(opts, "**/*.log");
    var filtered = try op.listWith("docs/", opts);
    defer filtered.deinit();

    try expectOnlyPath(&recursive, "docs/sub/b.txt");
    try expectOnlyPath(&filtered, "docs/sub/a.log");
}

test "listWith propagates invalid glob errors" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    const opts = c.opendal_list_options_new() orelse return error.OutOfMemory;
    defer c.opendal_list_options_free(opts);
    c.opendal_list_options_set_glob(opts, "[");
    try testing.expectError(error.ConfigInvalid, op.listWith("docs/", opts));
}

test "deleteWith scopes recursive deletion to the directory" {
    var op = try Operator.init("memory", null);
    defer op.deinit();

    try op.write("logs/nested/file.txt", "remove");
    try op.write("logs-archive/file.txt", "keep");
    try testing.expectError(error.Unexpected, op.delete("logs/"));
    try testing.expect(try op.exists("logs/nested/file.txt"));

    const options = c.opendal_delete_options_new();
    defer c.opendal_delete_options_free(options);
    c.opendal_delete_options_set_recursive(options, true);
    try op.deleteWith("logs/", options);

    try testing.expect(!try op.exists("logs/nested/file.txt"));
    try testing.expect(try op.exists("logs-archive/file.txt"));
}

test "deleteWith preserves the file when a condition is unsupported" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    try op.write("file.txt", "keep");

    const options = c.opendal_delete_options_new();
    defer c.opendal_delete_options_free(options);
    c.opendal_delete_options_set_if_match(options, "\"etag\"");
    try testing.expectError(error.Unsupported, op.deleteWith("file.txt", options));
    try testing.expect(try op.exists("file.txt"));
}

test "operator info" {
    var op = try Operator.init("memory", null);
    defer op.deinit();

    var op_info = try op.info();
    defer op_info.deinit();

    var scheme = op_info.scheme();
    defer scheme.deinit();
    try testing.expectEqualStrings("memory", scheme.slice());

    var root = op_info.root();
    defer root.deinit();
    try testing.expectEqualStrings("/", root.slice());

    var name = op_info.name();
    defer name.deinit();
    try testing.expect(name.slice().len > 0);
    // Exercise idempotent double-deinit alongside the deferred `name.deinit()`.
    name.deinit();
    try testing.expectEqualStrings("", name.slice());

    const cap = op_info.capability();
    try testing.expect(cap.has(c.OPENDAL_CAP_READ));
    try testing.expect(cap.has(c.OPENDAL_CAP_WRITE));
    try testing.expect(cap.has(c.OPENDAL_CAP_STAT));
}

test "statWith forwards and borrows stat options" {
    var op = try Operator.init("memory", null);
    defer op.deinit();

    const path = "/stat.txt";
    const data = "metadata";
    try op.write(path, data);

    const opts = c.opendal_stat_options_new() orelse return error.OutOfMemory;
    defer c.opendal_stat_options_free(opts);

    // Memory does not support conditional stat by ETag.
    c.opendal_stat_options_set_if_match(opts, "\"v1\"");
    try testing.expectError(error.Unsupported, op.statWith(path, opts));

    c.opendal_stat_options_set_if_match(opts, null);
    var meta = try op.statWith(path, opts);
    defer meta.deinit();
    try testing.expect(meta.isFile());
    try testing.expectEqual(@as(u64, data.len), meta.contentLength());
    try testing.expectError(error.NotFound, op.statWith("/missing.txt", opts));
}

test "metadata optional fields" {
    var op = try Operator.init("memory", null);
    defer op.deinit();

    try op.write("/meta.txt", "metadata test");
    defer op.delete("/meta.txt") catch {};

    var meta = try op.stat("/meta.txt");
    defer meta.deinit();
    try testing.expect(meta.contentType() == null);
    try testing.expect(meta.etag() == null);
    try testing.expectEqual(@as(i64, -1), meta.lastModified());

    const opts = c.opendal_write_options_new() orelse return error.OutOfMemory;
    defer c.opendal_write_options_free(opts);
    c.opendal_write_options_set_content_type(opts, "text/plain");
    const payload: []const u8 = "typed payload";
    try op.writeWith("/typed.txt", payload, opts);
    defer op.delete("/typed.txt") catch {};

    var typed_meta = try op.stat("/typed.txt");
    defer typed_meta.deinit();
    try testing.expect(typed_meta.isFile());
    try testing.expectEqual(@as(u64, payload.len), typed_meta.contentLength());
    var typed_data = try op.read("/typed.txt");
    defer typed_data.deinit();
    try testing.expectEqualStrings(payload, typed_data.slice());
    var content_type = typed_meta.contentType() orelse return error.TestExpectedContentType;
    defer content_type.deinit();
    try testing.expectEqualStrings("text/plain", content_type.slice());
}

test "writeWith protects an existing file and write overwrites by default" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    const opts = c.opendal_write_options_new() orelse return error.OutOfMemory;
    defer c.opendal_write_options_free(opts);
    c.opendal_write_options_set_if_not_exists(opts, true);

    const path = "/report.csv";
    try op.writeWith(path, "original", opts);
    try testing.expectError(error.ConditionNotMatch, op.writeWith(path, "replacement", opts));
    var original = try op.read(path);
    defer original.deinit();
    try testing.expectEqualStrings("original", original.slice());

    try op.write(path, "replacement");
    var replaced = try op.read(path);
    defer replaced.deinit();
    try testing.expectEqualStrings("replacement", replaced.slice());
}

test "empty write and read" {
    var op = try Operator.init("memory", null);
    defer op.deinit();

    try op.write("/empty.txt", "");
    defer op.delete("/empty.txt") catch {};

    var read_bytes = try op.read("/empty.txt");
    defer read_bytes.deinit();
    try testing.expectEqual(@as(usize, 0), read_bytes.slice().len);
    try testing.expectEqualStrings("", read_bytes.slice());

    read_bytes.deinit();
    try testing.expectEqual(@as(usize, 0), read_bytes.slice().len);
}

test "runtime sentinel path" {
    const allocator = testing.allocator;

    var op = try Operator.init("memory", null);
    defer op.deinit();

    const path = try std.fmt.allocPrintZ(allocator, "/runtime-{d}.txt", .{42});
    defer allocator.free(path);

    const payload = "runtime path payload";
    try op.write(path, payload);
    defer op.delete(path) catch {};

    var read_bytes = try op.read(path);
    defer read_bytes.deinit();
    try testing.expectEqualStrings(payload, read_bytes.slice());
}

test "operator init invalid scheme" {
    try testing.expectError(error.OperatorInitFailed, Operator.init("nonexistent_scheme", null));
}

test "sync operations" {
    var op = try Operator.init("memory", null);
    defer op.deinit();

    const data = [_]u8{ 1, 2, 3, 4, 5 };

    // Test first path
    try writeData(&op, "test_path", &data);
    var read_bytes1 = try readData(&op, "test_path");
    defer read_bytes1.deinit();
    try testing.expectEqualSlices(u8, &data, read_bytes1.slice());
}

// FIXME: test async operations
// test "async operations" {
//     const coro = @import("libcoro");

//     const allocator = std.testing.allocator;
//     const stack = try coro.stackAlloc(allocator, null);
//     defer allocator.free(stack);

//     var op = try Operator.init("memory", null);
//     defer op.deinit();

//     const data = [_]u8{ 1, 2, 3, 4, 5 };

//     // Test first path
//     const write_frame1 = try coro.xasync(writeData, .{ &op, "test_path", &data }, stack);
//     const read_frame1 = try coro.xasync(readData, .{ &op, "test_path" }, stack);
//     try testing.expectEqual(write_frame1.status(), .Suspended);
//     try testing.expectEqual(read_frame1.status(), .Suspended);

//     try coro.xawait(write_frame1);
//     var read_bytes1 = try coro.xawait(read_frame1);
//     defer read_bytes1.deinit();
//     try testing.expectEqual(write_frame1.status(), .Done);
//     try testing.expectEqual(read_frame1.status(), .Done);
//     try testing.expectEqualSlices(u8, &data, read_bytes1.slice());
// }

fn writeData(op: *Operator, path: [:0]const u8, data: []const u8) !void {
    try op.write(path, data);
}

fn readData(op: *Operator, path: [:0]const u8) !Bytes {
    return try op.read(path);
}
