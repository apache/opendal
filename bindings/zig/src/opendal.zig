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

pub const BytesRange = union(enum) {
    full,
    from: u64,
    bounded: struct { offset: u64, length: u64 },
    suffix: u64,
};

/// Borrowed NUL-terminated UTF-8 strings. The C setter copies both strings.
pub const KeyValue = struct {
    key: [:0]const u8,
    value: [:0]const u8,
};

pub const ListOptions = struct {
    recursive: bool = false,
    /// Page size hint. Zero uses the service default.
    limit: usize = 0,
    start_after: ?[:0]const u8 = null,
    versions: bool = false,
    deleted: bool = false,
    glob: ?[:0]const u8 = null,
};

pub const StatOptions = struct {
    version: ?[:0]const u8 = null,
    if_match: ?[:0]const u8 = null,
    if_none_match: ?[:0]const u8 = null,
    if_version_match: ?[:0]const u8 = null,
    if_version_not_match: ?[:0]const u8 = null,
    /// Milliseconds since the Unix epoch.
    if_modified_since: ?i64 = null,
    /// Milliseconds since the Unix epoch.
    if_unmodified_since: ?i64 = null,
    override_content_type: ?[:0]const u8 = null,
    override_cache_control: ?[:0]const u8 = null,
    override_content_disposition: ?[:0]const u8 = null,
    /// Request a full-file checksum if available.
    checksum: bool = false,
};

pub const DeleteOptions = struct {
    version: ?[:0]const u8 = null,
    recursive: bool = false,
    if_match: ?[:0]const u8 = null,
    if_none_match: ?[:0]const u8 = null,
    if_version_match: ?[:0]const u8 = null,
    if_version_not_match: ?[:0]const u8 = null,
    if_not_changed: ?*const Metadata = null,
};

pub const DeleterOptions = struct {
    concurrent: usize = 0,
};

pub const ReadOptions = struct {
    range: BytesRange = .full,
    /// Maximum bytes from the start of the selected range. Zero returns an empty buffer.
    /// A positive chunk or concurrent > 1 with a limit returns error.ConfigInvalid.
    limit: ?u64 = null,
    version: ?[:0]const u8 = null,
    if_match: ?[:0]const u8 = null,
    if_none_match: ?[:0]const u8 = null,
    if_version_match: ?[:0]const u8 = null,
    if_version_not_match: ?[:0]const u8 = null,
    /// Milliseconds since the Unix epoch.
    if_modified_since: ?i64 = null,
    /// Milliseconds since the Unix epoch.
    if_unmodified_since: ?i64 = null,
    concurrent: usize = 0,
    chunk: ?usize = null,
    content_length_hint: ?u64 = null,
    override_content_type: ?[:0]const u8 = null,
    override_cache_control: ?[:0]const u8 = null,
    override_content_disposition: ?[:0]const u8 = null,
};

pub const ReaderOptions = struct {
    version: ?[:0]const u8 = null,
    if_match: ?[:0]const u8 = null,
    if_none_match: ?[:0]const u8 = null,
    if_version_match: ?[:0]const u8 = null,
    if_version_not_match: ?[:0]const u8 = null,
    /// Milliseconds since the Unix epoch.
    if_modified_since: ?i64 = null,
    /// Milliseconds since the Unix epoch.
    if_unmodified_since: ?i64 = null,
    content_length_hint: ?u64 = null,
    concurrent: usize = 0,
    chunk: ?usize = null,
    prefetch: usize = 0,
};

pub const WriteOptions = struct {
    append: bool = false,
    cache_control: ?[:0]const u8 = null,
    content_type: ?[:0]const u8 = null,
    content_disposition: ?[:0]const u8 = null,
    content_encoding: ?[:0]const u8 = null,
    if_match: ?[:0]const u8 = null,
    if_none_match: ?[:0]const u8 = null,
    if_not_exists: bool = false,
    concurrent: usize = 0,
    chunk: ?usize = null,
    /// An empty slice omits user metadata.
    user_metadata: []const KeyValue = &.{},
    content_language: ?[:0]const u8 = null,
    if_version_match: ?[:0]const u8 = null,
    if_version_not_match: ?[:0]const u8 = null,
    /// Lifetime in nanoseconds. Zero is an explicit lifetime.
    expires: ?u64 = null,
    if_not_changed: ?*const Metadata = null,
};

pub const CopyOptions = struct {
    if_not_exists: bool = false,
    if_match: ?[:0]const u8 = null,
    if_none_match: ?[:0]const u8 = null,
    if_version_match: ?[:0]const u8 = null,
    if_version_not_match: ?[:0]const u8 = null,
    if_not_changed: ?*const Metadata = null,
    source_version: ?[:0]const u8 = null,
    source_content_length_hint: ?u64 = null,
    content_type: ?[:0]const u8 = null,
    content_language: ?[:0]const u8 = null,
    /// Requires replace_metadata. Pass &.{} for an explicit empty map.
    user_metadata: ?[]const KeyValue = null,
    concurrent: usize = 0,
    chunk: ?usize = null,
    replace_metadata: bool = false,
};

pub const RenameOptions = struct {
    if_not_exists: bool = false,
};

pub const RestoreOptions = struct {
    version: ?[:0]const u8 = null,
    if_not_exists: bool = false,
};

pub const PresignReadOptions = struct {
    range: BytesRange = .full,
    version: ?[:0]const u8 = null,
    if_match: ?[:0]const u8 = null,
    if_none_match: ?[:0]const u8 = null,
    if_version_match: ?[:0]const u8 = null,
    if_version_not_match: ?[:0]const u8 = null,
    /// Milliseconds since the Unix epoch.
    if_modified_since: ?i64 = null,
    /// Milliseconds since the Unix epoch.
    if_unmodified_since: ?i64 = null,
    override_content_type: ?[:0]const u8 = null,
    override_cache_control: ?[:0]const u8 = null,
    override_content_disposition: ?[:0]const u8 = null,
};

pub const PresignWriteOptions = struct {
    cache_control: ?[:0]const u8 = null,
    content_type: ?[:0]const u8 = null,
    content_disposition: ?[:0]const u8 = null,
    content_encoding: ?[:0]const u8 = null,
    if_match: ?[:0]const u8 = null,
    if_none_match: ?[:0]const u8 = null,
    if_not_exists: bool = false,
    /// An empty slice omits user metadata.
    user_metadata: []const KeyValue = &.{},
    content_language: ?[:0]const u8 = null,
    if_version_match: ?[:0]const u8 = null,
    if_version_not_match: ?[:0]const u8 = null,
    if_not_changed: ?*const Metadata = null,
};

pub const PresignDeleteOptions = struct {
    version: ?[:0]const u8 = null,
    if_match: ?[:0]const u8 = null,
    if_none_match: ?[:0]const u8 = null,
    if_version_match: ?[:0]const u8 = null,
    if_version_not_match: ?[:0]const u8 = null,
    if_not_changed: ?*const Metadata = null,
};

// C setters require UTF-8 and stop at the first NUL.
fn optionString(s: [:0]const u8) ![*:0]const u8 {
    if (std.mem.indexOfScalar(u8, s, 0) != null or !std.unicode.utf8ValidateSlice(s)) {
        return error.ConfigInvalid;
    }
    return s.ptr;
}

fn setUserMetadata(comptime set: anytype, handle: anytype, pairs: []const KeyValue) !void {
    const Pair = c.opendal_write_user_metadata_pair;
    if (pairs.len == 0) {
        // Copy needs a non-null pointer to distinguish an empty map from omission.
        const empty = std.mem.zeroes(Pair);
        set(handle, &empty, 0);
        return;
    }

    var storage = std.heap.stackFallback(8 * @sizeOf(Pair), std.heap.c_allocator);
    const allocator = storage.get();
    const native = try allocator.alloc(Pair, pairs.len);
    defer allocator.free(native);
    for (pairs, native) |pair, *out| {
        out.* = .{ .key = try optionString(pair.key), .value = try optionString(pair.value) };
    }
    set(handle, native.ptr, native.len);
}

// Resolve each Zig field against the generated C setters at compile time.
fn makeOptions(comptime operation: []const u8, options: anytype) !*@field(c, "opendal_" ++ operation ++ "_options") {
    const prefix = "opendal_" ++ operation ++ "_options";
    const handle = @field(c, prefix ++ "_new")() orelse return error.OutOfMemory;
    errdefer @field(c, prefix ++ "_free")(handle);
    inline for (std.meta.fields(@TypeOf(options))) |field| {
        const value = @field(options, field.name);
        const set = @field(c, prefix ++ "_set_" ++ field.name);
        switch (field.type) {
            BytesRange => switch (value) {
                .full => {},
                .from => |offset| c.opendal_read_options_set_range_from(handle, offset),
                .bounded => |r| set(handle, r.offset, r.length),
                .suffix => |length| c.opendal_read_options_set_range_suffix(handle, length),
            },
            ?[:0]const u8 => if (value) |s| set(handle, try optionString(s)),
            ?*const Metadata => if (value) |meta| set(handle, meta.inner),
            []const KeyValue => if (value.len != 0) try setUserMetadata(set, handle, value),
            ?[]const KeyValue => if (value) |pairs| try setUserMetadata(set, handle, pairs),
            bool, usize => set(handle, value),
            else => if (value) |number| set(handle, number),
        }
    }
    return handle;
}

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

    /// Builds an operator from a trusted URI and optional, caller-owned options.
    /// Options override matching query keys. Other query settings still apply.
    /// Invalid UTF-8 or embedded NUL bytes return `error.ConfigInvalid`.
    /// Native configuration errors return `error.OperatorInitFailed`.
    pub fn fromUri(uri: [:0]const u8, options: ?*c.opendal_operator_options) !Operator {
        _ = try optionString(uri);
        return init(uri, options);
    }

    pub fn deinit(self: *Operator) void {
        c.opendal_operator_free(self.inner);
    }

    /// Writes `data` to `path`. Pass `.{}` for the default overwrite behavior.
    ///
    /// With `if_not_exists`, an existing file causes `error.ConditionNotMatch`.
    /// Services without `OPENDAL_CAP_WRITE_WITH_IF_NOT_EXISTS` return `error.Unsupported`
    /// for this condition. Services may ignore the content type.
    ///
    /// A report exporter can upload a CSV once and request `text/csv` metadata.
    ///
    /// ```zig
    /// try op.write("report.csv", "id,total\n1,42\n", .{ .content_type = "text/csv", .if_not_exists = true });
    /// ```
    pub fn write(
        self: *const Operator,
        path: [:0]const u8,
        data: []const u8,
        options: WriteOptions,
    ) !void {
        const opts = try makeOptions("write", options);
        defer c.opendal_write_options_free(opts);
        const bytes = c.opendal_bytes{
            .data = if (data.len == 0) null else @constCast(data.ptr),
            .len = data.len,
            .capacity = data.len,
        };
        if (c.opendal_operator_write_with(self.inner, path.ptr, &bytes, opts)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
    }

    /// Writes `data` and returns the service's metadata for this write.
    /// `checksum()` returns `null` if the service omits the checksum.
    /// Release the returned metadata with `deinit()`.
    ///
    /// Record the size of this upload even if another writer replaces the file.
    ///
    /// ```zig
    /// var meta = try op.writeWithMetadata("report.csv", "id,total\n1,42\n", .{});
    /// defer meta.deinit();
    /// std.debug.print("uploaded {d} bytes\n", .{meta.contentLength()});
    /// ```
    pub fn writeWithMetadata(
        self: *const Operator,
        path: [:0]const u8,
        data: []const u8,
        options: WriteOptions,
    ) !Metadata {
        const opts = try makeOptions("write", options);
        defer c.opendal_write_options_free(opts);
        const bytes = c.opendal_bytes{
            .data = if (data.len == 0) null else @constCast(data.ptr),
            .len = data.len,
            .capacity = data.len,
        };
        var meta: [*c]c.opendal_metadata = null;
        if (c.opendal_operator_write_with_metadata(self.inner, path.ptr, &bytes, opts, &meta)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return .{ .inner = meta orelse return error.Unexpected };
    }

    /// Opens a streaming writer with the supplied write options. Call `close` or
    /// `closeWithMetadata` to commit, or `abort` to cancel. Release it with `deinit`.
    ///
    /// A CSV exporter can write rows as they arrive and commit the report once.
    ///
    /// ```zig
    /// var report = try op.writer("report.csv", .{ .content_type = "text/csv" });
    /// defer report.deinit();
    /// errdefer report.abort() catch {};
    /// _ = try report.write("id,total\n");
    /// _ = try report.write("1,42\n");
    /// var meta = try report.closeWithMetadata();
    /// defer meta.deinit();
    /// std.debug.print("uploaded {d} bytes\n", .{meta.contentLength()});
    /// ```
    pub fn writer(
        self: *const Operator,
        path: [:0]const u8,
        options: WriteOptions,
    ) !Writer {
        const opts = try makeOptions("write", options);
        defer c.opendal_write_options_free(opts);
        var handle: [*c]c.opendal_writer = null;
        if (c.opendal_operator_writer_with(self.inner, path.ptr, opts, &handle)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return .{ .inner = handle orelse return error.Unexpected };
    }

    /// Reads the selected range. Release the returned bytes with `deinit()`.
    ///
    /// Read the four-byte metadata length at the start of a Parquet file's
    /// final eight bytes. The limit applies from the start of the suffix.
    ///
    /// ```zig
    /// var length = try op.read("data.parquet", .{ .range = .{ .suffix = 8 }, .limit = 4 });
    /// defer length.deinit();
    /// ```
    pub fn read(self: *const Operator, path: [:0]const u8, options: ReadOptions) !Bytes {
        const opts = try makeOptions("read", options);
        defer c.opendal_read_options_free(opts);
        var data = c.opendal_bytes{
            .data = null,
            .len = 0,
            .capacity = 0,
        };
        if (c.opendal_operator_read_with(self.inner, path.ptr, opts, &data)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return .{ .inner = data };
    }

    /// Opens a streaming reader with the supplied options. Call `deinit()` when done.
    /// A missing file can surface on the first read or end-relative seek.
    /// A positive `chunk` without a content length hint triggers a stat here.
    ///
    /// A Parquet scanner that knows the file size from a manifest can seek to
    /// the final eight bytes without a separate stat. Reads can be short.
    ///
    /// ```zig
    /// var stream = try op.reader("data.parquet", .{ .content_length_hint = file_size });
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
    pub fn reader(
        self: *const Operator,
        path: [:0]const u8,
        options: ReaderOptions,
    ) !Reader {
        const opts = try makeOptions("reader", options);
        defer c.opendal_reader_options_free(opts);
        var stream: [*c]c.opendal_reader = null;
        if (c.opendal_operator_reader_with(self.inner, path.ptr, opts, &stream)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return .{ .inner = stream };
    }

    /// Deletes a file, or a directory tree with `.recursive = true`.
    pub fn delete(self: *const Operator, path: [:0]const u8, options: DeleteOptions) !void {
        const opts = try makeOptions("delete", options);
        defer c.opendal_delete_options_free(opts);
        if (c.opendal_operator_delete_with(self.inner, path.ptr, opts)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
    }

    /// `concurrent` sets the maximum number of in-flight backend tasks.
    /// Defaults to `0`. Both `0` and `1` run one backend task at a time. Each
    /// task handles an individual deletion or one batch when the service
    /// supports batching. A service can use multiple requests to process a
    /// single task.
    ///
    /// A cleanup job can remove expired exports with up to two tasks in flight.
    ///
    /// ```zig
    /// var cleanup = try op.deleter(.{ .concurrent = 2 });
    /// defer cleanup.deinit();
    /// try cleanup.delete("exports/january.csv", .{});
    /// try cleanup.delete("exports/february.csv", .{});
    /// try cleanup.flush();
    /// ```
    pub fn deleter(self: *const Operator, options: DeleterOptions) !Deleter {
        const opts = try makeOptions("deleter", options);
        defer c.opendal_deleter_options_free(opts);
        var handle: [*c]c.opendal_deleter = null;
        if (c.opendal_operator_deleter_with_options(self.inner, opts, null, &handle)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return .{ .inner = handle };
    }

    /// Restores the latest deleted state or a selected version.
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
    /// try op.restore("report.csv", .{ .version = "v1", .if_not_exists = true });
    /// ```
    pub fn restore(self: *const Operator, path: [:0]const u8, options: RestoreOptions) !void {
        const opts = try makeOptions("restore", options);
        defer c.opendal_restore_options_free(opts);
        if (c.opendal_operator_restore_with(self.inner, path.ptr, opts)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
    }

    /// Returns owned metadata. Release it with `deinit()`.
    ///
    /// On a service with `OPENDAL_CAP_STAT_WITH_IF_MATCH`, check a cached ETag:
    ///
    /// ```zig
    /// var meta = try op.stat("/report.csv", .{ .if_match = "\"v1\"" });
    /// defer meta.deinit();
    /// ```
    pub fn stat(self: *const Operator, path: [:0]const u8, options: StatOptions) !Metadata {
        const opts = try makeOptions("stat", options);
        defer c.opendal_stat_options_free(opts);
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

    /// Opens a lister that snapshots the options before returning.
    ///
    /// ```zig
    /// var lister = try op.list("docs/", .{ .glob = "**/*.txt" });
    /// defer lister.deinit();
    /// ```
    ///
    /// To distinguish versions of the same path, read `Entry.metadata()`
    /// on each result. On services with `OPENDAL_CAP_LIST_WITH_VERSIONS`
    /// and `OPENDAL_CAP_LIST_WITH_DELETED`, request both before listing:
    ///
    /// ```zig
    /// var history = try op.list("docs/", .{ .versions = true, .deleted = true });
    /// defer history.deinit();
    /// ```
    pub fn list(self: *const Operator, path: [:0]const u8, options: ListOptions) !Lister {
        const opts = try makeOptions("list", options);
        defer c.opendal_list_options_free(opts);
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

    /// Renames `src` to `dest`.
    /// With `if_not_exists`, an existing destination file causes `error.ConditionNotMatch`.
    /// Services without `OPENDAL_CAP_RENAME_WITH_IF_NOT_EXISTS` return `error.Unsupported`
    /// when the condition is requested.
    ///
    /// ```zig
    /// try op.rename("report.tmp", "report.csv", .{ .if_not_exists = true });
    /// ```
    pub fn rename(
        self: *const Operator,
        src: [:0]const u8,
        dest: [:0]const u8,
        options: RenameOptions,
    ) !void {
        const opts = try makeOptions("rename", options);
        defer c.opendal_rename_options_free(opts);
        if (c.opendal_operator_rename_with(self.inner, src.ptr, dest.ptr, opts)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
    }

    /// Copies `src` to `dest`.
    /// With `if_not_exists`, an existing destination file causes `error.ConditionNotMatch`.
    /// Services without `OPENDAL_CAP_COPY_WITH_IF_NOT_EXISTS` return `error.Unsupported`
    /// when the condition is requested.
    ///
    /// ```zig
    /// try op.copy("report.csv", "archive/report.csv", .{ .if_not_exists = true });
    /// ```
    pub fn copy(
        self: *const Operator,
        src: [:0]const u8,
        dest: [:0]const u8,
        options: CopyOptions,
    ) !void {
        const opts = try makeOptions("copy", options);
        defer c.opendal_copy_options_free(opts);
        if (c.opendal_operator_copy_with(self.inner, src.ptr, dest.ptr, opts)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
    }

    /// Creates a copier with the supplied options. Call `next()` until it returns
    /// `null` to finish the copy, then release the copier with `deinit()`.
    /// An archive job can request 8 MiB chunks and report progress. Services
    /// that copy in a single request can ignore the chunk size.
    ///
    /// ```zig
    /// var job = try op.copier("report.csv", "archive/report.csv", .{ .chunk = 8 * 1024 * 1024 });
    /// defer job.deinit();
    /// errdefer job.abort() catch {};
    /// while (try job.next()) |bytes| {
    ///     std.debug.print("Copied {d} bytes this step\n", .{bytes});
    /// }
    /// ```
    pub fn copier(
        self: *const Operator,
        src: [:0]const u8,
        dest: [:0]const u8,
        options: CopyOptions,
    ) !Copier {
        const opts = try makeOptions("copy", options);
        defer c.opendal_copy_options_free(opts);
        var handle: [*c]c.opendal_copier = null;
        if (c.opendal_operator_copier_with(self.inner, src.ptr, dest.ptr, opts, &handle)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return .{ .inner = handle };
    }

    /// Signs a read for `expire_secs` seconds. Release the request with `deinit()`.
    ///
    /// A download service can give a client five minutes to fetch a specific
    /// report version. The client must use the returned method, URI and headers.
    ///
    /// ```zig
    /// var request = try op.presignRead("report.csv", 300, .{ .version = "v1" });
    /// defer request.deinit();
    /// ```
    pub fn presignRead(
        self: *const Operator,
        path: [:0]const u8,
        expire_secs: u64,
        options: PresignReadOptions,
    ) !PresignedRequest {
        const opts = try makeOptions("read", options);
        defer c.opendal_read_options_free(opts);
        var req: [*c]c.opendal_presigned_request = null;
        if (c.opendal_operator_presign_read_with(self.inner, path.ptr, expire_secs, opts, &req)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return .{ .inner = req orelse return error.Unexpected };
    }

    /// Signs a write for `expire_secs` seconds. Release the request with `deinit()`.
    pub fn presignWrite(
        self: *const Operator,
        path: [:0]const u8,
        expire_secs: u64,
        options: PresignWriteOptions,
    ) !PresignedRequest {
        const opts = try makeOptions("write", options);
        defer c.opendal_write_options_free(opts);
        var req: [*c]c.opendal_presigned_request = null;
        if (c.opendal_operator_presign_write_with(self.inner, path.ptr, expire_secs, opts, &req)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return .{ .inner = req orelse return error.Unexpected };
    }

    /// Signs a stat for `expire_secs` seconds. Release the request with `deinit()`.
    pub fn presignStat(
        self: *const Operator,
        path: [:0]const u8,
        expire_secs: u64,
        options: StatOptions,
    ) !PresignedRequest {
        const opts = try makeOptions("stat", options);
        defer c.opendal_stat_options_free(opts);
        var req: [*c]c.opendal_presigned_request = null;
        if (c.opendal_operator_presign_stat_with(self.inner, path.ptr, expire_secs, opts, &req)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return .{ .inner = req orelse return error.Unexpected };
    }

    /// Signs a delete for `expire_secs` seconds. Release the request with `deinit()`.
    pub fn presignDelete(
        self: *const Operator,
        path: [:0]const u8,
        expire_secs: u64,
        options: PresignDeleteOptions,
    ) !PresignedRequest {
        const opts = try makeOptions("delete", options);
        defer c.opendal_delete_options_free(opts);
        var req: [*c]c.opendal_presigned_request = null;
        if (c.opendal_operator_presign_delete_with(self.inner, path.ptr, expire_secs, opts, &req)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return .{ .inner = req orelse return error.Unexpected };
    }

    pub fn info(self: *const Operator) !OperatorInfo {
        const info_new: ?*c.opendal_operator_info = c.opendal_operator_info_new(self.inner);
        if (info_new) |inner| {
            return .{ .inner = inner };
        }
        return error.InfoFailed;
    }
};

/// Owns a streaming write handle. Keep a single owner and call `close` or
/// `closeWithMetadata` to commit, or `abort` to request cleanup.
/// Release the handle with `deinit`.
pub const Writer = struct {
    inner: ?*c.opendal_writer,

    /// Writes a chunk and returns the number of bytes accepted.
    /// The caller can reuse the buffer when this call returns.
    pub fn write(self: *Writer, data: []const u8) !usize {
        const handle = self.inner orelse return error.Unexpected;
        const bytes = c.opendal_bytes{
            .data = if (data.len == 0) null else @constCast(data.ptr),
            .len = data.len,
            .capacity = data.len,
        };
        var written: usize = 0;
        if (c.opendal_writer_write(handle, &bytes, &written)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return written;
    }

    /// Commits the write. The service may check write conditions at this point.
    pub fn close(self: *Writer) !void {
        const handle = self.inner orelse return error.Unexpected;
        if (c.opendal_writer_close(handle)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
    }

    /// Commits the write and returns the service's metadata for the completed file.
    /// The metadata can outlive the writer. Call `deinit()` on each separately.
    pub fn closeWithMetadata(self: *Writer) !Metadata {
        const handle = self.inner orelse return error.Unexpected;
        var meta: [*c]c.opendal_metadata = null;
        if (c.opendal_writer_close_with_metadata(handle, &meta)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return .{ .inner = meta orelse return error.Unexpected };
    }

    /// Discards buffered data and requests cleanup. Already visible data may remain.
    /// Once abort starts, further writes and close fail. A failed abort can be retried.
    pub fn abort(self: *Writer) !void {
        const handle = self.inner orelse return error.Unexpected;
        if (c.opendal_writer_abort(handle)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
    }

    /// Releases the handle without committing the write.
    pub fn deinit(self: *Writer) void {
        c.opendal_writer_free(self.inner);
        self.inner = null;
    }
};

/// Owns a signed HTTP request independently of the operator and options.
/// Keep a single owner. All slices and header iterators borrow the request
/// and are valid until `deinit()`.
pub const PresignedRequest = struct {
    inner: ?*c.opendal_presigned_request,

    pub fn deinit(self: *PresignedRequest) void {
        c.opendal_presigned_request_free(self.inner);
        self.inner = null;
    }

    pub fn method(self: *const PresignedRequest) [:0]const u8 {
        return std.mem.span(c.opendal_presigned_request_method(self.inner) orelse return "");
    }

    pub fn uri(self: *const PresignedRequest) [:0]const u8 {
        return std.mem.span(c.opendal_presigned_request_uri(self.inner) orelse return "");
    }

    /// Iterates every header, including repeated names. Values are raw bytes.
    pub fn headers(self: *const PresignedRequest) HeaderIterator {
        const len = c.opendal_presigned_request_headers_len(self.inner);
        if (len == 0) return .{ .remaining = &.{} };
        return .{ .remaining = c.opendal_presigned_request_headers(self.inner)[0..len] };
    }

    pub const HeaderIterator = struct {
        remaining: []const c.opendal_http_header_pair,

        pub fn next(self: *HeaderIterator) ?std.http.Header {
            if (self.remaining.len == 0) return null;
            const pair = self.remaining[0];
            self.remaining = self.remaining[1..];
            return .{ .name = std.mem.span(pair.key), .value = std.mem.span(pair.value) };
        }
    };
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

/// Owns a blocking copy operation. Keep a single owner and call `deinit()`
/// even after completion or abort.
pub const Copier = struct {
    inner: *c.opendal_copier,

    /// Advances the copy by one step. A byte count is best-effort and can
    /// be zero. A single-request copy can finish on the first call.
    /// Returns `null` on completion and on later calls after an abort or error.
    pub fn next(self: *Copier) !?usize {
        var size: usize = 0;
        var has_next = false;
        if (c.opendal_copier_next(self.inner, &size, &has_next)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
        return if (has_next) size else null;
    }

    /// Aborts a pending copy. Call this before releasing an unfinished
    /// copier, including when `next()` fails.
    pub fn abort(self: *Copier) !void {
        if (c.opendal_copier_abort(self.inner)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
    }

    pub fn deinit(self: *Copier) void {
        c.opendal_copier_free(self.inner);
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

    /// Returns a copy of the metadata supplied by the listing. It can outlive
    /// the entry and lister. Release it with `Metadata.deinit()`.
    pub fn metadata(self: *const Entry) Metadata {
        return .{ .inner = c.opendal_entry_metadata(self.inner) };
    }
};

/// Submits paths for deletion, using batches when the service supports them.
/// Calls on the same handle must run one at a time. A submission may delete
/// immediately or buffer work. Call `flush` before `deinit` to finish it.
pub const Deleter = struct {
    inner: *c.opendal_deleter,

    /// Releases the handle and discards buffered work. Requests already
    /// sent to the service may still complete.
    pub fn deinit(self: *Deleter) void {
        c.opendal_deleter_free(self.inner);
    }

    /// Submits `path` with its own delete options.
    pub fn delete(self: *Deleter, path: [:0]const u8, options: DeleteOptions) !void {
        const opts = try makeOptions("delete", options);
        defer c.opendal_delete_options_free(opts);
        if (c.opendal_deleter_delete_with(self.inner, path.ptr, opts)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
    }

    /// Waits for pending deletions and keeps the deleter usable.
    /// If a batch fails, call `flush` again to retry pending paths.
    pub fn flush(self: *Deleter) !void {
        if (c.opendal_deleter_flush(self.inner)) |err| {
            defer c.opendal_error_free(err);
            return errorFromCode(err.*.code);
        }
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

    /// Returns the service-specific version ID or `null` if absent.
    /// Release each returned string with `OwnedString.deinit()`.
    pub fn version(self: *const Metadata) ?OwnedString {
        const ptr = c.opendal_metadata_version(self.inner);
        if (ptr == null) return null;
        return .{ .ptr = ptr };
    }

    /// Returns whether this version is current, or `null` if unknown.
    pub fn isCurrent(self: *const Metadata) ?bool {
        return switch (c.opendal_metadata_is_current(self.inner)) {
            0 => false,
            1 => true,
            else => null,
        };
    }

    /// Returns whether this metadata describes a deleted object or delete marker.
    pub fn isDeleted(self: *const Metadata) bool {
        return c.opendal_metadata_is_deleted(self.inner);
    }

    pub fn contentLength(self: *const Metadata) u64 {
        return c.opendal_metadata_content_length(self.inner);
    }

    /// Returns the full-file checksum or `null` if the service omitted it.
    /// Each call returns an independent digest. Release it with `Checksum.deinit()`.
    pub fn checksum(self: *const Metadata) ?Checksum {
        var digest: c.opendal_bytes = undefined;
        const algorithm = c.opendal_metadata_checksum(self.inner, &digest);
        return Checksum.fromC(algorithm, digest);
    }

    pub fn contentType(self: *const Metadata) ?OwnedString {
        const ptr = c.opendal_metadata_content_type(self.inner);
        if (ptr == null) {
            return null;
        }
        return OwnedString{ .ptr = ptr };
    }

    /// Returns Cache-Control or `null` if absent. Release the value with `deinit()`.
    pub fn cacheControl(self: *const Metadata) ?OwnedString {
        const ptr = c.opendal_metadata_cache_control(self.inner);
        if (ptr == null) return null;
        return OwnedString{ .ptr = ptr };
    }

    /// Returns Content-Disposition or `null` if absent. Release the value with `deinit()`.
    pub fn contentDisposition(self: *const Metadata) ?OwnedString {
        const ptr = c.opendal_metadata_content_disposition(self.inner);
        if (ptr == null) return null;
        return OwnedString{ .ptr = ptr };
    }

    /// Returns Content-Encoding or `null` if absent. Release the value with `deinit()`.
    pub fn contentEncoding(self: *const Metadata) ?OwnedString {
        const ptr = c.opendal_metadata_content_encoding(self.inner);
        if (ptr == null) return null;
        return OwnedString{ .ptr = ptr };
    }

    /// Returns Content-Language or `null` if absent. Release the value with `deinit()`.
    pub fn contentLanguage(self: *const Metadata) ?OwnedString {
        const ptr = c.opendal_metadata_content_language(self.inner);
        if (ptr == null) return null;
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

    /// Returns an owned snapshot of the user metadata, or `null` if the service
    /// omitted it. A present but empty snapshot has length zero.
    ///
    /// ```zig
    /// var tags = meta.userMetadata() orelse return;
    /// defer tags.deinit();
    /// if (tags.get("owner")) |owner| {
    ///     std.debug.print("Uploaded by {s}\n", .{owner});
    /// }
    /// ```
    pub fn userMetadata(self: *const Metadata) ?UserMetadata {
        const inner = c.opendal_metadata_get_user_metadata(self.inner) orelse return null;
        return .{ .inner = inner };
    }
};

/// A snapshot that can outlive its source `Metadata`. Call `deinit()` once
/// after using all iterators and borrowed key and value slices.
pub const UserMetadata = struct {
    inner: *c.opendal_metadata_user_metadata,

    pub fn deinit(self: *UserMetadata) void {
        c.opendal_metadata_user_metadata_free(self.inner);
    }

    pub fn len(self: *const UserMetadata) usize {
        return c.opendal_metadata_user_metadata_len(self.inner);
    }

    /// Looks up an exact key in linear time. A missing key returns `null`.
    pub fn get(self: *const UserMetadata, key: []const u8) ?[:0]const u8 {
        var it = self.iterator();
        while (it.next()) |pair| {
            if (std.mem.eql(u8, pair.key, key)) return pair.value;
        }
        return null;
    }

    /// Iterates over borrowed pairs in unspecified order.
    pub fn iterator(self: *const UserMetadata) Iterator {
        const pairs = c.opendal_metadata_user_metadata_pairs(self.inner);
        return .{ .remaining = pairs[0..self.len()] };
    }

    pub const Pair = struct {
        key: [:0]const u8,
        value: [:0]const u8,
    };

    pub const Iterator = struct {
        remaining: []const c.opendal_metadata_user_metadata_pair,

        pub fn next(self: *Iterator) ?Pair {
            if (self.remaining.len == 0) return null;
            const pair = self.remaining[0];
            self.remaining = self.remaining[1..];
            return .{ .key = std.mem.span(pair.key), .value = std.mem.span(pair.value) };
        }
    };
};

/// A full-file checksum that can outlive its metadata. The library owns the
/// algorithm name. Call `deinit()` to release the raw digest bytes.
pub const Checksum = struct {
    algorithm: [:0]const u8,
    digest: Bytes,

    fn fromC(algorithm: [*c]const u8, digest: c.opendal_bytes) ?Checksum {
        if (algorithm == null) return null;
        return .{ .algorithm = std.mem.span(algorithm), .digest = .{ .inner = digest } };
    }

    pub fn deinit(self: *Checksum) void {
        self.digest.deinit();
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
    testing.refAllDecls(Writer);
    testing.refAllDecls(OperatorInfo);
    testing.refAllDecls(Reader);
    testing.refAllDecls(Lister);
    testing.refAllDecls(Copier);
    testing.refAllDecls(Entry);
    testing.refAllDecls(Deleter);
    testing.refAllDecls(Metadata);
    testing.refAllDecls(UserMetadata);
    testing.refAllDecls(Checksum);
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

test "operator URI options override matching query keys and preserve the rest" {
    const uri = "memory:///?root=docs&layers=unknown";
    try testing.expectError(error.OperatorInitFailed, Operator.fromUri(uri, null));

    var op = blk: {
        const options = c.opendal_operator_options_new() orelse return error.OutOfMemory;
        defer c.opendal_operator_options_free(options);
        c.opendal_operator_options_set(options, "LAYERS", "");
        break :blk try Operator.fromUri(uri, options);
    };
    defer op.deinit();

    var info = try op.info();
    defer info.deinit();
    var root = info.root();
    defer root.deinit();
    try testing.expectEqualStrings("/docs/", root.slice());
}

test "operator rejects invalid URI strings before C and malformed URIs during construction" {
    try testing.expectError(error.ConfigInvalid, Operator.fromUri("memory:///\x00ignored", null));
    try testing.expectError(error.ConfigInvalid, Operator.fromUri("memory:///\xff", null));
    try testing.expectError(error.OperatorInitFailed, Operator.fromUri("memory://[", null));
}

test "operator basic operations" {
    // Initialize a operator for "memory" backend, with no options
    var op = try Operator.init("memory", null);
    defer op.deinit();

    try testing.expectError(error.NotFound, op.read("/testpath", .{}));

    // Prepare some data to be written
    const data = "this_string_length_is_24";

    // Write this into path "/testpath"
    try op.write("/testpath", data, .{});
    defer op.delete("/testpath", .{}) catch |err| {
        std.debug.panic("Error deleting file: {}\n", .{err});
    };

    // We can read it out, make sure the data is the same
    var read_bytes = try op.read("/testpath", .{});
    defer read_bytes.deinit();
    try testing.expectEqual(read_bytes.slice().len, 24);
    try testing.expectEqualStrings(read_bytes.slice(), data);
}

test "read applies the limit from the start of the suffix" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    try op.write("data.parquet", "body\x04\x00\x00\x00PAR1", .{});

    var opts = ReadOptions{ .range = .{ .suffix = 8 } };
    var footer = try op.read("data.parquet", opts);
    defer footer.deinit();
    try testing.expectEqualStrings("\x04\x00\x00\x00PAR1", footer.slice());

    opts.limit = 4;
    var length = try op.read("data.parquet", opts);
    defer length.deinit();
    try testing.expectEqualStrings("\x04\x00\x00\x00", length.slice());

    opts.chunk = 2;
    try testing.expectError(error.ConfigInvalid, op.read("data.parquet", opts));
}

test "read distinguishes offsets, bounded ranges and an explicit zero limit" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    try op.write("file", "abcdef", .{});

    var rest = try op.read("file", .{ .range = .{ .from = 2 } });
    defer rest.deinit();
    try testing.expectEqualStrings("cdef", rest.slice());
    var part = try op.read("file", .{ .range = .{ .bounded = .{ .offset = 1, .length = 3 } } });
    defer part.deinit();
    try testing.expectEqualStrings("bcd", part.slice());
    var empty = try op.read("missing", .{ .limit = 0 });
    defer empty.deinit();
    try testing.expectEqual(0, empty.slice().len);
}

test "reader streams into a reusable buffer and seeks after EOF" {
    var stream = blk: {
        var op = try Operator.init("memory", null);
        defer op.deinit();
        try op.write("file", "ab\x00de", .{});
        break :blk try op.reader("file", .{});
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
    try op.write("empty", "", .{});
    var empty = try op.reader("empty", .{});
    defer empty.deinit();
    var buf: [1]u8 = undefined;
    try testing.expectEqual(0, try empty.read(&buf));

    var missing = try op.reader("missing", .{});
    defer missing.deinit();
    try testing.expectEqual(0, try missing.read(buf[0..0]));
    try testing.expectError(error.NotFound, missing.seek(0, .end));
    try testing.expectError(error.NotFound, missing.read(&buf));
}

test "reader snapshots the length hint and checks chunked reads at open" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    var stream = blk: {
        var opts = ReaderOptions{ .chunk = 4 };
        try testing.expectError(error.NotFound, op.reader("missing", opts));

        opts.content_length_hint = 12;
        const result = try op.reader("missing", opts);
        opts.content_length_hint = 20;
        break :blk result;
    };
    defer stream.deinit();

    try testing.expectEqual(4, try stream.seek(-8, .end));
    var buf: [8]u8 = undefined;
    try testing.expectError(error.NotFound, stream.read(&buf));
}

test "rename respects the destination condition and rename overwrites by default" {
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

    var opts = RenameOptions{};

    try op.write("src", "original", .{});
    opts.if_not_exists = supports_condition;
    try op.rename("src", "dest", opts);
    try testing.expect(!try op.exists("src"));

    try op.write("src", "replacement", .{});
    opts.if_not_exists = true;
    const expected_error = if (supports_condition) error.ConditionNotMatch else error.Unsupported;
    try testing.expectError(expected_error, op.rename("src", "dest", opts));
    var dest = try op.read("dest", .{});
    defer dest.deinit();
    try testing.expectEqualStrings("original", dest.slice());

    try op.rename("src", "dest", .{});
    try testing.expect(!try op.exists("src"));
    var replaced = try op.read("dest", .{});
    defer replaced.deinit();
    try testing.expectEqualStrings("replacement", replaced.slice());
}

test "copy protects the destination and copy overwrites by default" {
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

    var opts = CopyOptions{};
    try op.write("src", "original", .{});
    opts.if_not_exists = supports_condition;
    try op.copy("src", "dest", opts);
    try testing.expect(try op.exists("src"));

    try op.write("src", "replacement", .{});
    opts.if_not_exists = true;
    const expected_error = if (supports_condition) error.ConditionNotMatch else error.Unsupported;
    try testing.expectError(expected_error, op.copy("src", "dest", opts));
    var dest = try op.read("dest", .{});
    defer dest.deinit();
    try testing.expectEqualStrings("original", dest.slice());

    // Even an empty metadata map requires replace_metadata.
    try testing.expectError(error.ConfigInvalid, op.copy("src", "dest", .{ .user_metadata = &.{} }));
    try op.copy("src", "dest", .{});
    var replaced = try op.read("dest", .{});
    defer replaced.deinit();
    try testing.expectEqualStrings("replacement", replaced.slice());
}

test "copier validates options and completes a filesystem copy on the first step" {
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
    try op.write("src", "payload", .{});

    var job = blk: {
        var opts = CopyOptions{};
        // Setting a content type requires replace_metadata.
        opts.content_type = "text/plain";
        try testing.expectError(error.ConfigInvalid, op.copier("src", "dest", opts));
        opts.content_type = null;
        opts.chunk = 2;
        break :blk try op.copier("src", "dest", opts);
    };
    defer job.deinit();
    try testing.expect(!try op.exists("dest"));
    try testing.expect(try job.next() == null);
    try testing.expect(try job.next() == null);
    var dest = try op.read("dest", .{});
    defer dest.deinit();
    try testing.expectEqualStrings("payload", dest.slice());

    var pending = try op.copier("src", "cancelled", .{});
    defer pending.deinit();
    try pending.abort();
    try testing.expect(try pending.next() == null);
    try testing.expect(!try op.exists("cancelled"));

    var missing = try op.copier("missing", "dest", .{});
    defer missing.deinit();
    try testing.expectError(error.NotFound, missing.next());
    try missing.abort();
    try testing.expect(try missing.next() == null);
}

test "operator advanced operations" {
    var op = try Operator.init("memory", null);
    defer op.deinit();

    // Test directory creation
    try op.createDir("/testdir/");
    try testing.expect(try op.exists("/testdir/"));

    // Test file operations in directory
    const data = "hello world";
    try op.write("/testdir/file.txt", data, .{});
    try testing.expect(try op.exists("/testdir/file.txt"));

    // Test metadata
    var meta = try op.stat("/testdir/file.txt", .{});
    defer meta.deinit();
    try testing.expect(meta.isFile());
    try testing.expect(!meta.isDir());
    try testing.expectEqual(meta.contentLength(), data.len);

    // Test list operation
    var lister = try op.list("/testdir/", .{});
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

    try op.delete("/testdir/file.txt", .{});
    try testing.expect(!try op.exists("/testdir/file.txt"));
    try testing.expect(!try op.exists("/testdir/renamed.txt"));
}

test "restore requires a version to protect the current file" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    const path = "report.csv";
    try op.write(path, "recreated", .{});
    try testing.expectError(error.Unsupported, op.restore(path, .{}));
    try testing.expectError(error.IsDirectory, op.restore("reports/", .{}));

    var opts = RestoreOptions{ .if_not_exists = true };
    try testing.expectError(error.ConfigInvalid, op.restore(path, opts));

    // Core validates the condition before checking Memory's restore capability.
    opts.version = "v1";
    try testing.expectError(error.Unsupported, op.restore(path, opts));
    var current = try op.read(path, .{});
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

test "list snapshots recursive and glob options before iteration" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    try op.write("docs/sub/a.log", "a", .{});
    try op.write("docs/sub/b.txt", "b", .{});

    var opts = ListOptions{
        .recursive = true,
        .start_after = "docs/sub/a.log",
    };
    var recursive = try op.list("docs/", opts);
    defer recursive.deinit();

    opts.recursive = false;
    opts.start_after = null;
    opts.glob = "**/*.log";
    var filtered = try op.list("docs/", opts);
    defer filtered.deinit();

    try expectOnlyPath(&recursive, "docs/sub/b.txt");
    try expectOnlyPath(&filtered, "docs/sub/a.log");
}

test "listed metadata outlives the entry and lister" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    const data = "report";
    try op.write("docs/report.csv", data, .{});

    var meta = blk: {
        var lister = try op.list("docs/", .{});
        defer lister.deinit();
        var entry = (try lister.next()) orelse return error.TestExpectedEntry;
        defer entry.deinit();
        break :blk entry.metadata();
    };
    defer meta.deinit();
    try testing.expect(meta.isFile());
    try testing.expectEqual(@as(u64, data.len), meta.contentLength());
    try testing.expect(meta.version() == null);
    try testing.expect(meta.isCurrent() == null);
    try testing.expect(!meta.isDeleted());
}

test "version strings outlive their metadata" {
    var version = blk: {
        const inner = c.opendal_metadata_new_for_condition("v1", null) orelse return error.TestExpectedMetadata;
        var meta = Metadata{ .inner = inner };
        defer meta.deinit();
        break :blk meta.version() orelse return error.TestExpectedVersion;
    };
    defer version.deinit();
    try testing.expectEqualStrings("v1", version.slice());
}

test "list reports unsupported versions and delete markers independently" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    var opts = ListOptions{ .versions = true };
    try testing.expectError(error.Unsupported, op.list("docs/", opts));
    opts.versions = false;
    opts.deleted = true;
    try testing.expectError(error.Unsupported, op.list("docs/", opts));
}

test "list propagates invalid glob errors" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    const opts = ListOptions{ .glob = "[" };
    try testing.expectError(error.ConfigInvalid, op.list("docs/", opts));
}

test "delete scopes recursive deletion to the directory" {
    var op = try Operator.init("memory", null);
    defer op.deinit();

    try op.write("logs/nested/file.txt", "remove", .{});
    try op.write("logs-archive/file.txt", "keep", .{});
    try testing.expectError(error.Unexpected, op.delete("logs/", .{}));
    try testing.expect(try op.exists("logs/nested/file.txt"));

    const options = DeleteOptions{ .recursive = true };
    try op.delete("logs/", options);

    try testing.expect(!try op.exists("logs/nested/file.txt"));
    try testing.expect(try op.exists("logs-archive/file.txt"));
}

test "if_not_changed borrows metadata and rejects a missing identity" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    try op.write("file", "keep", .{});
    var meta = try op.stat("file", .{});
    defer meta.deinit();
    try testing.expectError(error.ConfigInvalid, op.write("file", "changed", .{ .if_not_changed = &meta }));
    try testing.expectError(error.ConfigInvalid, op.delete("file", .{ .if_not_changed = &meta }));
    try testing.expectError(error.ConfigInvalid, op.copy("file", "dest", .{ .if_not_changed = &meta }));
    try testing.expectEqual(4, meta.contentLength());
    var data = try op.read("file", .{});
    defer data.deinit();
    try testing.expectEqualStrings("keep", data.slice());
}

test "delete preserves the file when a condition is unsupported" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    try op.write("file.txt", "keep", .{});

    const options = DeleteOptions{ .if_match = "\"etag\"" };
    try testing.expectError(error.Unsupported, op.delete("file.txt", options));
    try testing.expect(try op.exists("file.txt"));
}

test "deleter applies per-path options and stays usable after flush" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    try op.write("logs/old.txt", "remove", .{});
    try op.write("logs-archive/keep.txt", "keep", .{});
    try op.write("temp.txt", "remove", .{});

    var cleanup = try op.deleter(.{});
    defer cleanup.deinit();
    try testing.expectError(error.Unexpected, cleanup.delete("logs/", .{}));

    const opts = DeleteOptions{ .recursive = true };
    try cleanup.delete("logs/", opts);
    try cleanup.flush();
    try testing.expect(!try op.exists("logs/old.txt"));
    try testing.expect(try op.exists("logs-archive/keep.txt"));

    try cleanup.delete("temp.txt", .{});
    try cleanup.flush();
    try testing.expect(!try op.exists("temp.txt"));
}

test "deleter reports a concurrent deletion failure at flush and retries it" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    try op.createDir("logs/");
    try op.write("logs/file.txt", "keep", .{});

    var cleanup = blk: {
        const opts = DeleterOptions{ .concurrent = 2 };
        break :blk try op.deleter(opts);
    };
    defer cleanup.deinit();

    // Memory rejects a non-empty directory in the backend task.
    try cleanup.delete("logs/", .{});
    try testing.expectError(error.Unexpected, cleanup.flush());
    try testing.expect(try op.exists("logs/file.txt"));

    try op.delete("logs/file.txt", .{});
    try testing.expect(try op.exists("logs/"));
    try cleanup.flush();
    try testing.expect(!try op.exists("logs/"));
}

test "presign reports unsupported operations" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    try testing.expectError(error.Unsupported, op.presignRead("report.csv", 60, .{}));
    try testing.expectError(error.Unsupported, op.presignWrite("report.csv", 60, .{}));
    try testing.expectError(error.Unsupported, op.presignStat("report.csv", 60, .{}));
    try testing.expectError(error.Unsupported, op.presignDelete("report.csv", 60, .{}));
    try testing.expect(!@hasField(PresignReadOptions, "limit"));
    try testing.expect(!@hasField(PresignWriteOptions, "append"));
    try testing.expect(!@hasField(PresignWriteOptions, "expires"));
    try testing.expect(!@hasField(PresignDeleteOptions, "recursive"));
}

fn expectPresignError(expected: c.opendal_code, err: [*c]c.opendal_error, req: [*c]c.opendal_presigned_request) !void {
    if (req != null) c.opendal_presigned_request_free(req);
    try testing.expect(err != null);
    defer c.opendal_error_free(err);
    try testing.expectEqual(expected, err.*.code);
    try testing.expect(req == null);
}

fn signedQueryValue(request: *const PresignedRequest, key: []const u8) ![]const u8 {
    const uri = try std.Uri.parse(request.uri());
    const query = uri.query orelse return error.TestExpectedQuery;
    var params = std.mem.splitScalar(u8, query.percent_encoded, '&');
    while (params.next()) |param| {
        const eq = std.mem.indexOfScalar(u8, param, '=') orelse continue;
        if (std.mem.eql(u8, param[0..eq], key)) return param[eq + 1 ..];
    }
    return error.TestExpectedParameter;
}

fn expectHeader(request: *const PresignedRequest, name: []const u8, value: []const u8) !void {
    var headers = request.headers();
    while (headers.next()) |header| {
        if (std.ascii.eqlIgnoreCase(name, header.name)) {
            return testing.expectEqualStrings(value, header.value);
        }
    }
    return error.TestExpectedHeader;
}

test "presign forwards options to the S3 signer offline" {
    const config = c.opendal_operator_options_new() orelse return error.OutOfMemory;
    defer c.opendal_operator_options_free(config);
    c.opendal_operator_options_set(config, "bucket", "reports");
    c.opendal_operator_options_set(config, "endpoint", "https://s3.example.invalid");
    c.opendal_operator_options_set(config, "region", "us-east-1");
    c.opendal_operator_options_set(config, "access_key_id", "test-key");
    c.opendal_operator_options_set(config, "secret_access_key", "test-secret");
    c.opendal_operator_options_set(config, "disable_config_load", "true");
    c.opendal_operator_options_set(config, "disable_ec2_metadata", "true");
    var op = try Operator.init("s3", config);
    defer op.deinit();

    // C shares options with direct operations. Exercise the inputs Zig excludes.
    var req: [*c]c.opendal_presigned_request = null;
    const read = try makeOptions("read", ReadOptions{ .limit = 0 });
    defer c.opendal_read_options_free(read);
    const read_err = c.opendal_operator_presign_read_with(op.inner, "report.csv", 60, read, &req);
    try expectPresignError(c.OPENDAL_CONFIG_INVALID, read_err, req);

    const write = try makeOptions("write", WriteOptions{ .expires = 0 });
    defer c.opendal_write_options_free(write);
    const write_err = c.opendal_operator_presign_write_with(op.inner, "report.csv", 60, write, &req);
    try expectPresignError(c.OPENDAL_UNSUPPORTED, write_err, req);
    const append = try makeOptions("write", WriteOptions{ .append = true });
    defer c.opendal_write_options_free(append);
    const append_err = c.opendal_operator_presign_write_with(op.inner, "report.csv", 60, append, &req);
    try expectPresignError(c.OPENDAL_UNSUPPORTED, append_err, req);

    const delete = try makeOptions("delete", DeleteOptions{ .recursive = true });
    defer c.opendal_delete_options_free(delete);
    const delete_err = c.opendal_operator_presign_delete_with(op.inner, "report.csv", 60, delete, &req);
    try expectPresignError(c.OPENDAL_UNSUPPORTED, delete_err, req);

    try testing.expectError(error.ConfigInvalid, op.presignStat("report.csv", 60, .{ .if_unmodified_since = std.math.minInt(i64) }));
    var read_req = try op.presignRead("report.csv", 300, .{
        .version = "v1",
        .range = .{ .from = 3 },
        .if_modified_since = 12_345,
    });
    defer read_req.deinit();
    try testing.expectEqualStrings("GET", read_req.method());
    try expectHeader(&read_req, "range", "bytes=3-");
    try expectHeader(&read_req, "if-modified-since", "Thu, 01 Jan 1970 00:00:12 GMT");
    try testing.expect(std.mem.indexOf(u8, read_req.uri(), "/report.csv?") != null);
    try testing.expectEqualStrings("v1", try signedQueryValue(&read_req, "versionId"));
    try testing.expectEqualStrings("300", try signedQueryValue(&read_req, "X-Amz-Expires"));
    try testing.expect((try signedQueryValue(&read_req, "X-Amz-Signature")).len > 0);

    const write_opts = PresignWriteOptions{
        .content_type = "text/csv",
        .user_metadata = &.{.{ .key = "owner", .value = "reports" }},
    };
    var write_req = try op.presignWrite("report.csv", 60, write_opts);
    defer write_req.deinit();
    try testing.expectEqualStrings("PUT", write_req.method());
    try expectHeader(&write_req, "content-type", "text/csv");
    try expectHeader(&write_req, "x-amz-meta-owner", "reports");

    const stat_opts = StatOptions{ .if_match = "\"etag\"" };
    var stat_req = try op.presignStat("report.csv", 60, stat_opts);
    defer stat_req.deinit();
    try testing.expectEqualStrings("HEAD", stat_req.method());
    try expectHeader(&stat_req, "if-match", "\"etag\"");

    const delete_opts = PresignDeleteOptions{ .version = "v2" };
    var delete_req = try op.presignDelete("report.csv", 60, delete_opts);
    defer delete_req.deinit();
    try testing.expectEqualStrings("DELETE", delete_req.method());
    try testing.expectEqualStrings("v2", try signedQueryValue(&delete_req, "versionId"));
}

test "presigned headers preserve repeated names and non-UTF-8 values" {
    var headers = PresignedRequest.HeaderIterator{ .remaining = &.{
        .{ .key = "x-example", .value = "\xff\x80" },
        .{ .key = "x-example", .value = "" },
    } };
    const first = headers.next().?;
    try testing.expectEqualStrings("x-example", first.name);
    try testing.expectEqualSlices(u8, "\xff\x80", first.value);
    const second = headers.next().?;
    try testing.expectEqualStrings("x-example", second.name);
    try testing.expectEqualStrings("", second.value);
    try testing.expect(headers.next() == null);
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

test "stat validates conditions and accepts a checksum hint" {
    var op = try Operator.init("memory", null);
    defer op.deinit();

    const path = "/stat.txt";
    const data = "metadata";
    try op.write(path, data, .{});

    var opts = StatOptions{};

    // Memory does not support conditional stat by ETag.
    opts.if_match = "\"v1\"";
    try testing.expectError(error.Unsupported, op.stat(path, opts));

    opts.if_match = null;
    opts.checksum = true;
    var meta = try op.stat(path, opts);
    defer meta.deinit();
    try testing.expect(meta.isFile());
    try testing.expectEqual(@as(u64, data.len), meta.contentLength());
    try testing.expect(meta.checksum() == null);
    try testing.expectError(error.NotFound, op.stat("/missing.txt", opts));
}

test "checksum borrows the algorithm and owns the binary digest" {
    var op = try Operator.init("memory", null);
    defer op.deinit();

    // Memory omits checksums. Read a Rust-owned buffer to exercise the C result conversion.
    const digest = "\xff\x00\x80\x01";
    try op.write("/digest", digest, .{});
    const bytes = try op.read("/digest", .{});
    var sum = Checksum.fromC("crc32c", bytes.inner) orelse return error.TestExpectedChecksum;
    defer sum.deinit();
    try testing.expectEqualStrings("crc32c", sum.algorithm);
    try testing.expectEqualSlices(u8, digest, sum.digest.slice());
    sum.deinit();
    try testing.expectEqual(@as(usize, 0), sum.digest.slice().len);
}

test "invalid option strings fail before the operation reaches storage" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    try op.write("file", "keep", .{});

    for ([_][:0]const u8{ "bad\xff", "before\x00after" }) |bad| {
        try testing.expectError(error.ConfigInvalid, op.write("file", "changed", .{ .content_type = bad }));
        try testing.expectError(error.ConfigInvalid, op.reader("file", .{ .version = bad }));
        try testing.expectError(error.ConfigInvalid, op.delete("file", .{ .if_match = bad }));
        const bad_key = [_]KeyValue{.{ .key = bad, .value = "value" }};
        const bad_value = [_]KeyValue{.{ .key = "key", .value = bad }};
        try testing.expectError(error.ConfigInvalid, op.writeWithMetadata("file", "changed", .{ .user_metadata = &bad_key }));
        try testing.expectError(error.ConfigInvalid, op.write("file", "changed", .{ .user_metadata = &bad_value }));
        try testing.expectError(error.ConfigInvalid, op.copy("file", "dest", .{ .replace_metadata = true, .user_metadata = &bad_key }));
        try testing.expectError(error.ConfigInvalid, op.presignWrite("file", 60, .{ .user_metadata = &bad_value }));
    }
    var data = try op.read("file", .{});
    defer data.deinit();
    try testing.expectEqualStrings("keep", data.slice());
    try testing.expect(!try op.exists("dest"));
}

test "user metadata pairs outlive the stat result" {
    var op = try Operator.init("memory", null);
    defer op.deinit();

    var tags = blk: {
        const pairs = [_]KeyValue{
            .{ .key = "owner", .value = "Zoë" },
            .{ .key = "note", .value = "" },
        };
        try op.write("/report", "data", .{ .user_metadata = &pairs });
        var meta = try op.stat("/report", .{});
        defer meta.deinit();
        break :blk meta.userMetadata() orelse return error.TestExpectedUserMetadata;
    };
    defer tags.deinit();

    try testing.expectEqual(@as(usize, 2), tags.len());
    try testing.expectEqualStrings("Zoë", tags.get("owner").?);
    try testing.expectEqualStrings("", tags.get("note").?);
    try testing.expect(tags.get("missing") == null);

    var it = tags.iterator();
    const first = it.next().?;
    const second = it.next().?;
    try testing.expect(!std.mem.eql(u8, first.key, second.key));
    try testing.expectEqualStrings(tags.get(first.key).?, first.value);
    try testing.expectEqualStrings(tags.get(second.key).?, second.value);
    try testing.expect(it.next() == null);
}

test "user metadata distinguishes an empty map from an omitted field" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    const opts = c.opendal_write_options_new() orelse return error.OutOfMemory;
    defer c.opendal_write_options_free(opts);
    // Zig's empty write slice omits metadata. Use the C setter's skipped null
    // key to exercise a present but empty map in the metadata getter.
    const skipped = c.opendal_write_user_metadata_pair{ .key = null, .value = "ignored" };
    c.opendal_write_options_set_user_metadata(opts, &skipped, 1);
    const bytes = c.opendal_bytes{ .data = null, .len = 0, .capacity = 0 };
    if (c.opendal_operator_write_with(op.inner, "/report", &bytes, opts)) |err| {
        defer c.opendal_error_free(err);
        return errorFromCode(err.*.code);
    }
    var meta = try op.stat("/report", .{});
    defer meta.deinit();
    var tags = meta.userMetadata() orelse return error.TestExpectedUserMetadata;
    defer tags.deinit();
    try testing.expectEqual(@as(usize, 0), tags.len());
    var it = tags.iterator();
    try testing.expect(it.next() == null);

    try op.write("/report", "replacement", .{});
    var replaced = try op.stat("/report", .{});
    defer replaced.deinit();
    try testing.expect(replaced.userMetadata() == null);
}

test "metadata optional fields" {
    var op = try Operator.init("memory", null);
    defer op.deinit();

    try op.write("/meta.txt", "metadata test", .{});
    defer op.delete("/meta.txt", .{}) catch {};

    var meta = try op.stat("/meta.txt", .{});
    defer meta.deinit();
    try testing.expect(meta.checksum() == null);
    try testing.expect(meta.contentType() == null);
    try testing.expect(meta.cacheControl() == null);
    try testing.expect(meta.contentDisposition() == null);
    try testing.expect(meta.contentEncoding() == null);
    try testing.expect(meta.contentLanguage() == null);
    try testing.expect(meta.etag() == null);
    try testing.expectEqual(@as(i64, -1), meta.lastModified());

    const opts = WriteOptions{
        .content_type = "text/plain",
        .cache_control = "public, max-age=3600",
        .content_disposition = "attachment; filename=\"typed.txt\"",
        .content_encoding = "identity",
        .content_language = "en-US",
    };
    const payload: []const u8 = "typed payload";
    try op.write("/typed.txt", payload, opts);
    defer op.delete("/typed.txt", .{}) catch {};

    var typed_meta = try op.stat("/typed.txt", .{});
    defer typed_meta.deinit();
    try testing.expect(typed_meta.isFile());
    try testing.expectEqual(@as(u64, payload.len), typed_meta.contentLength());
    var typed_data = try op.read("/typed.txt", .{});
    defer typed_data.deinit();
    try testing.expectEqualStrings(payload, typed_data.slice());
    var content_type = typed_meta.contentType() orelse return error.TestExpectedContentType;
    defer content_type.deinit();
    try testing.expectEqualStrings("text/plain", content_type.slice());

    var cache_control = typed_meta.cacheControl() orelse return error.TestExpectedCacheControl;
    defer cache_control.deinit();
    try testing.expectEqualStrings("public, max-age=3600", cache_control.slice());

    var disposition = typed_meta.contentDisposition() orelse return error.TestExpectedContentDisposition;
    defer disposition.deinit();
    try testing.expectEqualStrings("attachment; filename=\"typed.txt\"", disposition.slice());

    var encoding = typed_meta.contentEncoding() orelse return error.TestExpectedContentEncoding;
    defer encoding.deinit();
    try testing.expectEqualStrings("identity", encoding.slice());

    var language = typed_meta.contentLanguage() orelse return error.TestExpectedContentLanguage;
    defer language.deinit();
    try testing.expectEqualStrings("en-US", language.slice());
}

test "write protects an existing file and write overwrites by default" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    const opts = WriteOptions{ .if_not_exists = true };

    const path = "/report.csv";
    try op.write(path, "original", opts);
    try testing.expectError(error.ConditionNotMatch, op.write(path, "replacement", opts));
    var original = try op.read(path, .{});
    defer original.deinit();
    try testing.expectEqualStrings("original", original.slice());

    try op.write(path, "replacement", .{});
    var replaced = try op.read(path, .{});
    defer replaced.deinit();
    try testing.expectEqualStrings("replacement", replaced.slice());
}

test "writeWithMetadata honors write options and preserves metadata across overwrites" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    const path = "data.bin";
    const opts = WriteOptions{
        .content_type = "application/octet-stream",
        .if_not_exists = true,
    };

    const payload = "a\x00b";
    var original = try op.writeWithMetadata(path, payload, opts);
    defer original.deinit();
    try testing.expectError(error.ConditionNotMatch, op.writeWithMetadata(path, "new", opts));
    var data = try op.read(path, .{});
    defer data.deinit();
    try testing.expectEqualStrings(payload, data.slice());

    var empty = try op.writeWithMetadata(path, "", .{});
    defer empty.deinit();
    try testing.expectEqual(0, empty.contentLength());
    try testing.expect(original.isFile());
    try testing.expectEqual(payload.len, original.contentLength());
    try testing.expect(original.checksum() == null);
    var content_type = original.contentType() orelse return error.TestExpectedContentType;
    defer content_type.deinit();
    try testing.expectEqualStrings("application/octet-stream", content_type.slice());
}

test "writer commits chunks in order on close" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    try testing.expectError(error.IsDirectory, op.writer("dir/", .{}));

    var writer = try op.writer("data.bin", .{});
    defer writer.deinit();
    var chunk = [_]u8{ 'a', 0 };
    try testing.expectEqual(chunk.len, try writer.write(&chunk));
    chunk[0] = 'b';
    try testing.expectEqual(0, try writer.write(""));
    try testing.expectEqual(chunk.len, try writer.write(&chunk));
    try testing.expect(!try op.exists("data.bin"));
    try writer.close();

    var data = try op.read("data.bin", .{});
    defer data.deinit();
    try testing.expectEqualStrings("a\x00b\x00", data.slice());
    try testing.expectError(error.Unexpected, writer.abort());
}

test "writer snapshots write options and checks the condition on close" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    const path = "report.csv";
    var report = open: {
        var mime = "text/csv".*;
        const result = try op.writer(path, .{ .content_type = &mime });
        @memset(&mime, 'x');
        break :open result;
    };
    defer report.deinit();
    _ = try report.write("id,total\n");
    _ = try report.write("1,42\n");
    try report.close();

    var meta = try op.stat(path, .{});
    defer meta.deinit();
    var content_type = meta.contentType() orelse return error.TestExpectedContentType;
    defer content_type.deinit();
    try testing.expectEqualStrings("text/csv", content_type.slice());

    const opts = WriteOptions{ .if_not_exists = true };
    var replacement = try op.writer(path, opts);
    defer replacement.deinit();
    _ = try replacement.write("replacement");
    try testing.expectError(error.ConditionNotMatch, replacement.close());
    try replacement.abort();
    var data = try op.read(path, .{});
    defer data.deinit();
    try testing.expectEqualStrings("id,total\n1,42\n", data.slice());
}

test "closeWithMetadata returns metadata that outlives the writer" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    var meta = write: {
        var writer = try op.writer("report.csv", .{});
        defer writer.deinit();
        _ = try writer.write("id,total\n");
        _ = try writer.write("1,42\n");
        break :write try writer.closeWithMetadata();
    };
    defer meta.deinit();
    var data = try op.read("report.csv", .{});
    defer data.deinit();
    try testing.expectEqualStrings("id,total\n1,42\n", data.slice());
    try testing.expect(meta.isFile());
    try testing.expectEqual(data.slice().len, meta.contentLength());
    try testing.expect(meta.checksum() == null);
}

test "closeWithMetadata reports a conflict if another writer creates the file first" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    const opts = WriteOptions{ .if_not_exists = true };
    var writer = try op.writer("file", opts);
    defer writer.deinit();
    _ = try writer.write("pending");
    try op.write("file", "first", .{});
    try testing.expectError(error.ConditionNotMatch, writer.closeWithMetadata());
    try writer.abort();
    var data = try op.read("file", .{});
    defer data.deinit();
    try testing.expectEqualStrings("first", data.slice());
}

test "writer abort discards buffered data and prevents further writes" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    var writer = try op.writer("cancelled", .{});
    defer writer.deinit();
    _ = try writer.write("partial");
    try writer.abort();
    try testing.expectError(error.Unexpected, writer.write("more"));
    try testing.expectError(error.Unexpected, writer.closeWithMetadata());
    try testing.expectError(error.Unexpected, writer.close());
    try testing.expect(!try op.exists("cancelled"));
}

test "writer deinit releases an unfinished writer without committing" {
    var op = try Operator.init("memory", null);
    defer op.deinit();
    var writer = try op.writer("unfinished", .{});
    defer writer.deinit();
    _ = try writer.write("partial");
    writer.deinit();
    try testing.expect(!try op.exists("unfinished"));
    try testing.expectError(error.Unexpected, writer.write("more"));
    try testing.expectError(error.Unexpected, writer.closeWithMetadata());
    try testing.expectError(error.Unexpected, writer.close());
    try testing.expectError(error.Unexpected, writer.abort());
}

test "empty write and read" {
    var op = try Operator.init("memory", null);
    defer op.deinit();

    try op.write("/empty.txt", "", .{});
    defer op.delete("/empty.txt", .{}) catch {};

    var read_bytes = try op.read("/empty.txt", .{});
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
    try op.write(path, payload, .{});
    defer op.delete(path, .{}) catch {};

    var read_bytes = try op.read(path, .{});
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

    try op.write("test_path", &data, .{});
    var read_bytes = try op.read("test_path", .{});
    defer read_bytes.deinit();
    try testing.expectEqualSlices(u8, &data, read_bytes.slice());
}
