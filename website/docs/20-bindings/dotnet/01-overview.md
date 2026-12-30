---
title: .NET
sidebar_label: Overview
slug: /bindings/dotnet
description: The OpenDAL .NET binding — install it, see what it supports, and where to go next.
---

# Apache OpenDAL™ .NET Binding

The .NET binding provides a common API for S3, GCS, Azure Blob, the local
filesystem, and other storage services.

New to the model behind the API? Read [Concepts](../../03-concepts.mdx) first —
the shared storage semantics and path and operation concepts every binding
expresses through its own native API.

:::note
This binding has its own version number, independent of the Rust core. Check
compatibility against the binding's version, not the core's.
:::

## Capabilities

- **Sync and async** — every operation has a blocking method and an
  `…Async` (`Task`-based) counterpart with `CancellationToken` support.
- **`Stream` wrappers** — `OpenReadStream` / `OpenWriteStream` return ordinary
  .NET `Stream`s you can pipe through.
  [Complete a write stream](./04-tasks.md#stream-a-large-upload) to commit the object.
- **Services** depend on the features compiled into the native library. See the
  [binding manifest](https://github.com/apache/opendal/blob/main/bindings/dotnet/Cargo.toml) for the current source build.
- **Composable layers** for retry, timeout, and concurrency limits.
- **Presigned URLs** for services that support them (async API).

## Installation

[Apache.OpenDAL 0.4.0](https://www.nuget.org/packages/Apache.OpenDAL/0.4.0)
targets .NET 8 and 10. It includes native libraries for Linux x64 and Arm64,
macOS Arm64, and Windows x64. With the .NET 8 or 10 SDK, run

```shell
dotnet new console -o S3Quickstart
cd S3Quickstart
dotnet add package Apache.OpenDAL --version 0.4.0
```

Replace the generated `Program.cs` with the [S3 example](./02-getting-started.md)
and run `dotnet run`.

### Build from source

Install the .NET 10 SDK, Rust, and the Protocol Buffers compiler (`protoc`).
From `bindings/dotnet/`, run

```bash
cargo build
dotnet build
```

For a source build, reference `OpenDAL/OpenDAL.csproj` in your app instead of
adding the NuGet package.

## Useful Links

- **Services & configuration**: [/services](/services)
- **OpenDAL service reference**: [opendal::services](https://opendal.apache.org/docs/rust/opendal/services/index.html)
- **Source & examples**: [`bindings/dotnet/`](https://github.com/apache/opendal/tree/main/bindings/dotnet)

## Next steps

1. [Getting started](./02-getting-started.md) — write and read an S3 object.
2. [Connecting to your storage](./03-connecting.md) — configure a storage service.
3. [Common tasks](./04-tasks.md) — read, write, stream, list, presign, and more.
4. [Going to production](./05-production.md) — layers, errors, and capability checks.
