---
sidebar_label: D
slug: /bindings/d
description: Build the OpenDAL D binding with S3 support, read and write objects, and list a directory.
---

# Apache OpenDAL™ for D

Use an `Operator` in D to read, write, and list objects with the OpenDAL C library.

<a id="build-the-binding"></a>

## Building from source

Install a [D compiler](https://dlang.org/download), DUB, and Rust. From `bindings/d/`, run

```shell
dub build -b release
```

This checkout includes `memory` and `services-s3` (covering S3, Cloudflare R2,
OCI, and Supabase) by default.
`OPENDAL_TEST` enables an additional service when building the C library.

## Write and read an S3 object

Use a test bucket and an unused prefix. The example writes, reads, inspects,
and deletes `hello.txt` under that prefix, overwriting any existing object.
Replace `my-bucket`, `opendal-quickstart`, and `us-east-1` with your values.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.
Only use trusted URIs because they can select a storage endpoint. Keep
credentials out of URIs and command-line arguments.

From `bindings/d/`, run the example with a storage URI.

```shell
cd examples/getting-started
dub run -b release -- 's3://my-bucket/opendal-quickstart/?region=us-east-1'
```

Run `dub run -b release` without arguments to try the same code in memory
without credentials.

```d file=bindings/d/examples/getting-started/source/app.d region=quickstart
```

`Operator.fromUri` accepts optional `OperatorOptions`. Explicit options
override matching URI query keys. For MinIO, use your server's keys,
endpoint and signing region.

```d
auto options = new OperatorOptions();
options.set("region", "us-east-1");
options.set("endpoint", "https://minio.example.com");
auto op = Operator.fromUri("s3://my-bucket/opendal-quickstart/", options);
```

Bindings built with the upcoming Rust 0.61 also support the `provider` option.
See [Compatible providers](/services/s3/#compatible-providers).

## Use the local filesystem

Build with `OPENDAL_TEST=fs dub build -b release` from `bindings/d/`.
Replace the `Operator.fromUri` call in the example with the following code. Set `root` to a writable
directory.

```d
auto options = new OperatorOptions();
options.set("root", "/tmp/opendal");
auto op = Operator("fs", options);
```

## Listing a directory

`createDir` and `list` work together:

```d
import opendal;
import std.stdio : writeln;

void main() @safe
{
    auto options = new OperatorOptions();
    auto op = Operator("memory", options);

    op.createDir("logs/");
    op.write("logs/a.txt", cast(ubyte[]) "first".dup);
    op.write("logs/b.txt", cast(ubyte[]) "second".dup);

    Entry[] entries = op.list("logs/");
    foreach (e; entries)
        writeln(e.path(), "  name=", e.name());
}
```

## Parallel operations

Pass `useParallel = true` to spawn a `TaskPool` and use `writeParallel`,
`readParallel`, and `listParallel`:

```d
import opendal;

void main() @safe
{
    auto options = new OperatorOptions();
    auto op = Operator("memory", options, true /* useParallel */);

    op.writeParallel("hello.txt", cast(ubyte[]) "data".dup);
    ubyte[] result = op.readParallel("hello.txt");
}
```

## Operator methods

| Method | Description |
|---|---|
| `write(path, data)` | Write `ubyte[]` to `path` |
| `read(path)` | Return `ubyte[]` from `path` |
| `remove(path)` | Delete the object at `path` |
| `exists(path)` | Return `bool` indicating whether `path` exists |
| `stat(path)` | Return a `Metadata` struct for `path` |
| `list(path)` | Return an `Entry[]` listing the directory at `path` |
| `createDir(path)` | Create a directory at `path` |
| `rename(src, dest)` | Rename / move `src` to `dest` |
| `copy(src, dest)` | Copy `src` to `dest` |

`Metadata` exposes `contentLength()`, `isFile()`, `isDir()`, and
`lastModified()`. `Entry` exposes `path()` and `name()`.

Most methods are `@trusted` wrappers around the underlying C binding.
`writeParallel` is `@safe`. `Entry.path()` and `Entry.name()` carry no
safety attribute (default `@system`) because they call into the C binding
without a `@trusted` annotation. There is no async API at this stage.

## Build and run tests

```shell
# From the bindings/d/ directory

# Build libopendal_c and the D library (release mode)
OPENDAL_TEST=s3 dub build -b release

# Build and run unit tests against the memory backend
OPENDAL_TEST=memory dub test
```

The pre-build script (`build.d`) adds the service named by `OPENDAL_TEST`
to the C library’s default services. In this checkout, those defaults are
`memory`, S3, and Cloudflare R2. The script copies the static library into
`lib/` before `dub` links the D code.

At runtime the test suite also reads `OPENDAL_TEST` to select which backend
scheme to pass to `Operator(...)`. The runtime backend is constructed with
`Operator(scheme, options)` where `options` holds service-specific keys such
as `root`.

To test against a service other than `memory`, set `OPENDAL_TEST` and the
matching `OPENDAL_{SERVICE}_*` configuration variables:

```shell
OPENDAL_TEST=fs OPENDAL_FS_ROOT=/tmp/test dub test
```

## Reference

- [Source and examples](https://github.com/apache/opendal/tree/main/bindings/d)
