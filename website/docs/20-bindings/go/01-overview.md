---
title: Go
sidebar_label: Overview
slug: /bindings/go
description: Install the OpenDAL Go binding and check its platform requirements.
---

# Apache OpenDAL™ Go Binding

Access S3, GCS, Azure Blob, the local filesystem, and [many more services](/services)
through one Go API. The binding loads `opendal-c` through
[purego](https://github.com/ebitengine/purego), with no CGO or `libffi` required.

Use Go 1.26 or newer. This guide uses Go binding v0.2.0,
which has its own version independent of Rust core.

## Installation

Go v0.2.0 uses C ABI 2. The current source checkout requires C ABI 3.
When building from source, use the Go binding and C library from the same
checkout. The [source build instructions](https://github.com/apache/opendal/blob/main/bindings/go/CONTRIBUTING.md#run-the-guide) run the guide with that library.

Add the binding to your Go module.

```shell
go get github.com/apache/opendal/bindings/go@v0.2.0
```

On supported targets, `CGO_ENABLED=0 go build` embeds the matching native
library. The first operator opens it automatically, so the application needs
no separate OpenDAL library installation. See the
[first companion release](https://github.com/apache/opendal/issues/9507).

## Platforms

The Go executable and the native library each have platform requirements.

| Bundled target | Go 1.26 executable | OpenDAL C library |
| --- | --- | --- |
| Linux amd64 and arm64 | glibc dynamic loader, including with `CGO_ENABLED=0` | glibc 2.28 or newer |
| macOS arm64 | macOS 12 or newer | macOS 11 or newer |
| Windows amd64 and arm64 | [Go's Windows system requirements](https://go.dev/wiki/MinimumRequirements#windows) | Windows DLL for the selected architecture |

On Linux, use a system or container image with glibc and its dynamic loader.
Musl-only Alpine and static distroless images lack the required loader.

On macOS, a host with Hardened Runtime and library validation can load a
compatible dylib signed with the same Team ID. Supply it through
`OPENDAL_C_LIB_PATH`, or configure the host to disable library validation.

A normal build selects one platform's companion. Both `go mod tidy` and
`go mod vendor` resolve all five. Vendoring includes about 70 MiB of compressed
native libraries across those platforms, in addition to the Go sources and
license files. [Measured companion libraries](https://github.com/apache/opendal/issues/9508#issuecomment-7343458835)

### Custom native libraries

Set `OPENDAL_C_LIB_PATH` to a matching shared library to use it ahead of any
bundle. Build with `-tags opendal_external_lib` to leave the companion payload
and decompressor out of the executable. When neither a bundle nor an override
is present, the system dynamic loader searches for `libopendal_c.so` on Linux,
`libopendal_c.dylib` on macOS, or `opendal_c.dll` on Windows.

Set the override before creating an operator. Restart the process to select a
new library or retry a failed load. For bundled builds, `OPENDAL_CACHE_DIR`
can place the extracted library on a filesystem that allows it to be loaded.

## Capabilities

- Use synchronous methods with `context.Context` for cancellation and deadlines.
- Stream reads through `io.ReadSeekCloser` and `io.WriterTo`, and writes through
  `io.Writer` and `io.ReaderFrom`. `Writer.Close(ctx)` returns object metadata.
- Get presigned operations as `*net/http.Request` values from services that support them.

## Useful links

- [API reference](https://pkg.go.dev/github.com/apache/opendal/bindings/go)
- [Services and configuration](/services)
- [Upgrade guide](https://github.com/apache/opendal/blob/main/bindings/go/upgrade.md)
- [Shared storage concepts](../../03-concepts.mdx)

## Next steps

1. [Getting started](./02-getting-started.md) runs a program against the memory service.
2. [Connecting to your storage](./03-connecting.md) configures an operator for a service.
3. [Common tasks](./04-tasks.md) shows how to read, write, stream, list, copy, rename, and presign.
4. [Going to production](./05-production.md) covers retries, timeouts, errors, and capability checks.
