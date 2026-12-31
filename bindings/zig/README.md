# Apache OpenDAL™ Zig Binding

[![Status: Unreleased](https://img.shields.io/badge/status-unreleased-red)](https://opendal.apache.org/docs/bindings/zig)

A Zig binding for [Apache OpenDAL](https://opendal.apache.org) — blocking access to
S3, the local filesystem, and in-memory storage through the C binding.

> **Early-stage / Experimental.** The API is a work in progress and may change
> between releases. There are no pre-built packages; you must build from source.

## User Guide

Full documentation is at
**<https://opendal.apache.org/docs/bindings/zig>**

The guide covers installation, building, operator construction, read/write/stat/delete,
listing directories, and error handling.

## Build

Use Zig 0.14.0, a C/C++ compiler, CMake 3.24 or later, Make, and Rust.
On Linux, install the UUID development library (`uuid-dev` on Debian and
Ubuntu). `zig build libopendal_c` builds the C tests as well.

```shell
# From bindings/zig/

# Build the underlying C library
zig build libopendal_c

# Build and run the tests
zig build test --summary all
```

The build pulls the C binding header from `../c/include/opendal.h` and links against
`libopendal_c` produced by the C binding's CMake build.

## Quickstart with S3

`zig build libopendal_c` enables both S3 and the local filesystem (`fs`).

In a fresh checkout, put the S3 example below in `bindings/zig/examples/getting_started.zig`
in place of the bundled example. From `bindings/zig/`, run

```shell
zig build run-example
```

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For MinIO, use your server's keys and signing region and add its S3 API
endpoint. For example, add `c.opendal_operator_options_set(options, "endpoint", "https://minio.example.com");`
before `Operator.fromUri`.

Bindings built with the upcoming Rust 0.61 also support the `provider` option.
See [Compatible providers](https://opendal.apache.org/services/s3#compatible-providers).

```zig
const std = @import("std");
const opendal = @import("opendal");
const c = opendal.c;

pub fn main() !void {
    const options = c.opendal_operator_options_new() orelse return error.OutOfMemory;
    defer c.opendal_operator_options_free(options);
    c.opendal_operator_options_set(options, "region", "us-east-1");

    var op = try opendal.Operator.fromUri("s3://my-bucket/opendal-quickstart/", options);
    defer op.deinit();

    const path = "hello.txt";
    try op.write(path, "Hello, OpenDAL!", .{});
    var data = try op.read(path, .{});
    defer data.deinit();
    std.debug.print("{s}\n", .{data.slice()});
}
```

For tests without credentials, use `try opendal.Operator.fromUri("memory:///", null)`.

`Operator.fromUri` accepts a NUL-terminated URI and borrows the C options
until it returns. Pass `null` to use the URI alone. Use only trusted URIs
and options. Explicit options override matching query keys regardless of ASCII
case. Other query settings, including layers and endpoints, still apply.
Keep credentials out of the URI. For S3, the URI bucket and path take
precedence over `bucket` and `root` options.

Pass options by value as in Zig 0.14's
[`std.fs.Dir.openFile`](https://github.com/ziglang/zig/blob/0.14.0/lib/std/fs/Dir.zig#L800).
Use `.{}` for defaults or set individual fields, for example
`try op.delete("logs/", .{ .recursive = true })`. The binding borrows option
values until the call returns and manages the C option handles internally.
`Operator.init` still accepts C service options through `opendal.c`.

Recursive deletion of `"a"` now removes the exact entry and the `"a/"` tree.
Use `"a/"` to keep a coexisting file `"a"`. Both forms preserve `"ab/"`.
Clearing `"/"` requires list access and preserves the configured root.

For literal prefix cleanup, collect matching paths from a recursive listing.
Delete files first, then directories deepest first, waiting for each level to
finish. Skip the root and pass paths without version IDs to avoid permanently
deleting specific versions.

Use `std.fmt.allocPrintZ` or `allocator.dupeZ` for paths, schemes, and URIs
you build at runtime. The operator accepts `[:0]const u8` for these inputs.

See the [User Guide](https://opendal.apache.org/docs/bindings/zig) for more. If you
already use the binding, see the [Zig migration notes](../../rust/core/src/docs/upgrade.md#zig-operation-options)
and the [C binding ABI migration](../c/upgrade.md#c-abi-3).

Rebuild with the ABI 3 header and library. If you use `opendal.c` directly,
remove calls to `opendal_read_options_set_gap` and `opendal_reader_options_set_gap`.
The Zig `Operator` wrapper needs no change for this removal.

Query operation flags with
`info.capability().has(opendal.c.OPENDAL_CAP_READ)`. The six size limits are
`u64` fields on `info.capability().snapshot` and are zero when unset. Query
behavioral hints with `info.hints().has(opendal.c.OPENDAL_HINT_SHARED)`.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for local setup, build steps, and how to run
the test suite.

## License and Trademarks

Licensed under the Apache License, Version 2.0:
<http://www.apache.org/licenses/LICENSE-2.0>

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or trademarks of
the Apache Software Foundation.
