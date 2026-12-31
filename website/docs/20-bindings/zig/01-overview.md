---
sidebar_label: Zig
slug: /bindings/zig
description: Build an operator, write and read data, inspect metadata, and list a directory with the OpenDAL Zig binding.
---

# Apache OpenDAL™ for Zig

Access S3, local files, and in-memory storage from Zig through a blocking API.

## Building

Use Zig 0.14.0, a C/C++ compiler, CMake 3.24 or later, Make, and Rust.
On Linux, install the UUID development library (`uuid-dev` on Debian and
Ubuntu). `zig build libopendal_c` builds the C tests as well.

```shell
# From bindings/zig/
zig build libopendal_c
```

## Write and read an S3 object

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
See [Compatible providers](/services/s3/#compatible-providers).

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

<details>
<summary>Test without credentials using the built-in <code>memory</code> service</summary>

```zig file=bindings/zig/examples/getting_started.zig region=quickstart
```

</details>

`Operator.fromUri` accepts a NUL-terminated URI and borrows the C options
until it returns. Pass `null` to use the URI alone. Use only trusted URIs
and options. Explicit options override matching query keys regardless of ASCII
case. Other query settings, including layers and endpoints, still apply.
Keep credentials out of the URI. For S3, the URI bucket and path take
precedence over `bucket` and `root` options.

`read` returns a `Bytes` owner. Use `slice()` to borrow the data, then call
`deinit()` when you are done. Keep a single owner for each allocation.

## Operation options

Pass `.{}` for defaults or set individual fields in the final argument.
For example, to read the four-byte length at the start of a Parquet footer,
select the last eight bytes and limit the result to four.

```zig
var tail = try op.read("data.parquet", .{
    .range = .{ .suffix = 8 },
    .limit = 4,
});
defer tail.deinit();
```

On a service that supports conditional rename, publish a report only if the
destination is absent.

```zig
try op.rename("report.tmp", "report.csv", .{ .if_not_exists = true });
```

Option strings and user metadata keys and values must be valid UTF-8 without
embedded NUL bytes. Invalid strings return `error.ConfigInvalid`.
Keep option strings, metadata pairs and any `if_not_changed` metadata alive
until the call returns. Streams and listers keep their own snapshots.
`write` returns void. Use `writeWithMetadata` with the same options, or
`Writer.closeWithMetadata` for a stream, to receive the metadata from the
write itself. Call `deinit()` on the result.

## Runtime paths and schemes

Scheme and path parameters use `[:0]const u8`. String literals work directly.
Use UTF-8 text without embedded NUL bytes. This example copies a scheme
name from a `[]const u8` with `allocator.dupeZ` and formats a path from `id`
with `std.fmt.allocPrintZ`. Free both strings with the allocator that created
them.

```zig
const scheme = try allocator.dupeZ(u8, scheme_name);
defer allocator.free(scheme);
var op = try opendal.Operator.init(scheme, null);
defer op.deinit();

const path = try std.fmt.allocPrintZ(allocator, "/object-{d}.txt", .{id});
defer allocator.free(path);
try op.write(path, "Hello, World!", .{});
var data = try op.read(path, .{});
defer data.deinit();
std.debug.print("{s}\n", .{data.slice()});
```

## Listing a directory

`list` returns a `Lister`. Call `next` in a loop until it returns `null`.

```zig
var op = try opendal.Operator.init("memory", null);
defer op.deinit();

try op.createDir("/testdir/");
try op.write("/testdir/a.txt", "aaa", .{});
try op.write("/testdir/b.txt", "bbb", .{});

var lister = try op.list("/testdir/", .{});
defer lister.deinit();

while (try lister.next()) |entry| {
    var e = entry;
    defer e.deinit();
    var name = e.name();
    defer name.deinit();
    var path = e.path();
    defer path.deinit();
    std.debug.print("name={s}  path={s}\n", .{ name.slice(), path.slice() });
}
```

`Entry.name()` and `Entry.path()` return `OwnedString` values. Keep each owner
alive while using its slice. You can pass `path.slice()` directly to operations
such as `read` or `stat`. The same ownership rules apply to strings from
`OperatorInfo` and to any value returned by `contentType()` or `etag()`.

## Passing service options

The Zig binding exposes the C API through `opendal.c`. To use the local
filesystem, replace the region setting and operator construction with the
following scheme-based call.

```zig
c.opendal_operator_options_set(options, "root", "/tmp/opendal");
var op = try opendal.Operator.init("fs", options);
defer op.deinit();
```

## Error handling

`Operator.fromUri` returns `error.ConfigInvalid` for invalid UTF-8 or embedded
NUL bytes in the URI. Both constructors return `error.OperatorInitFailed`
when native construction fails, including for a malformed URI.
Storage operations map C error codes to named Zig errors in the
`OpendalError` set. The table below shows common variants. The full set, including
`error.IsDirectory`, `error.IsNotDirectory`, `error.RateLimited`,
`error.IsSameFile`, `error.ConditionNotMatch`, and `error.RangeNotSatisfied`, is
defined in `src/opendal.zig`.

| Zig error | Meaning |
|---|---|
| `error.NotFound` | Path does not exist |
| `error.PermissionDenied` | Access denied |
| `error.AlreadyExists` | Path already exists |
| `error.Unsupported` | Backend does not support the operation |
| `error.ConfigInvalid` | Invalid backend or operation configuration |
| `error.Unexpected` | Unclassified error from the backend |

Handle them with a standard `catch` or `try`:

```zig
var data = op.read("/missing.txt", .{}) catch |err| {
    if (err == error.NotFound) {
        std.debug.print("file not found\n", .{});
        return;
    }
    return err;
};
defer data.deinit();
```

## Using the module in your project

Add the module to your `build.zig`:

```zig
const opendal_dep = b.dependency("opendal", .{
    .target = target,
    .optimize = optimize,
});
exe.root_module.addImport("opendal", opendal_dep.module("opendal"));
```

Then import it:

```zig
const opendal = @import("opendal");
```

## Run tests {#running-the-bindings-own-tests}

```shell
# From bindings/zig/

# 1. Build the underlying C library (runs cmake + make under bindings/c)
zig build libopendal_c

# 2. Build and run the unit tests
zig build test --summary all
```

The header is at `bindings/c/include/opendal.h`. By default, CMake writes
the C library to `bindings/c/target/debug/`. Zig looks in `target/release/`
for optimized builds. Configure the C build type separately before switching
to `ReleaseSafe`, and set it back to `Debug` before returning to debug builds.

```shell
cmake -S ../c -B ../c/build -DCMAKE_BUILD_TYPE=Release
zig build libopendal_c -Doptimize=ReleaseSafe
zig build test -Doptimize=ReleaseSafe --summary all
```

With the original `examples/getting_started.zig`, `zig build run-example` uses memory.

## Reference

- [C library](https://github.com/apache/opendal/tree/main/bindings/c)
- [Source and examples](https://github.com/apache/opendal/tree/main/bindings/zig)
