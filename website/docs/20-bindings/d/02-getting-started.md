---
title: Getting started
sidebar_label: Getting started
description: Build the OpenDAL D binding with S3 support, read and write objects, and list a directory.
---

# Getting started

## Build the binding

Install a D compiler, DUB, and Rust. See [Overview](./01-overview.md)
for the full build requirements. From `bindings/d/`, build the binding.

```shell
OPENDAL_TEST=s3 dub build -b release
```

`OPENDAL_TEST` adds a service to the C library’s defaults. The explicit S3
setting is optional in this checkout, which includes `memory`, S3, and
Cloudflare R2 by default.
At runtime, pass the scheme to `Operator` and its settings to `OperatorOptions`.

## Write and read an S3 object

From `bindings/d/`, copy the example project to a sibling directory so its
relative dependency still points to the binding.

```shell
cp -R examples/getting-started examples/quickstart
cd examples/quickstart
```

Replace the copy of `source/app.d` with the example below and run
`OPENDAL_TEST=s3 dub run -b release`.

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For S3-compatible storage such as MinIO, use your provider's keys, region,
and S3 API URL. For example, add
`options.set("endpoint", "https://minio.example.com");` before creating the operator.

```d
import opendal;
import std.stdio : writeln;

void main() @safe
{
    auto options = new OperatorOptions();
    options.set("bucket", "my-bucket");
    options.set("region", "us-east-1");
    auto op = Operator("s3", options);

    string path = "opendal-quickstart/hello.txt";
    op.write(path, cast(ubyte[]) "Hello, OpenDAL!".dup);
    ubyte[] result = op.read(path);
    writeln("read ", result.length, " bytes");
    auto meta = op.stat(path);
    writeln("size = ", meta.contentLength(), " bytes");
}
```

<details>
<summary>Test without credentials using the built-in <code>memory</code> service</summary>

```d file=bindings/d/examples/getting-started/source/app.d region=quickstart
```

</details>

## Use the local filesystem

Build with `OPENDAL_TEST=fs dub build -b release` and replace the S3
configuration and constructor with the following. Set `root` to a writable
directory. See [Services](/services) for other service options.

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
