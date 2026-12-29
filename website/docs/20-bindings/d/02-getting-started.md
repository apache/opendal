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
dub run -b release -- 's3://{{BUCKET_esw21l6r}}/opendal-quickstart/?region=us-east-1'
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
auto op = Operator.fromUri("s3://{{BUCKET_esw21l6r}}/opendal-quickstart/", options);
```

Bindings built with the upcoming Rust 0.61 also support the `provider` option.
See [Compatible providers](/services/s3/#compatible-providers).

## Use the local filesystem

Build with `OPENDAL_TEST=fs dub build -b release` from `bindings/d/`.
Replace the `Operator.fromUri` call in the example with the following code. Set `root` to a writable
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
