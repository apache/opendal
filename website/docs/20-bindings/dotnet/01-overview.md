---
sidebar_label: .NET
slug: /bindings/dotnet
description: Write, read, and inspect an S3 object with the OpenDAL .NET binding.
---

# Apache OpenDAL™ for .NET

Read and write objects from .NET with synchronous methods or cancellable async tasks.

## Installation

[Apache.OpenDAL 0.4.0](https://www.nuget.org/packages/Apache.OpenDAL/0.4.0)
targets .NET 8 and 10. It includes native libraries for Linux x64 and Arm64,
macOS Arm64, and Windows x64. On Linux, it requires glibc 2.38 or newer on x64
and glibc 2.39 or newer on Arm64. It does not support musl-based distributions
such as Alpine. With the .NET 8 or 10 SDK, run

```shell
dotnet new console -o S3Quickstart
cd S3Quickstart
dotnet add package Apache.OpenDAL --version 0.4.0
```

The next release, which is not published yet, targets .NET 10 and 11. On Linux, it
requires glibc 2.28 or newer, or a musl-based distribution such as Alpine.

## Write and read an S3 object

Replace the generated `Program.cs` with the example below and run `dotnet run`.

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For MinIO, use your server's keys and signing region and add its S3 API
endpoint. For example, add `["endpoint"] = "https://minio.example.com"` to `options`.

Bindings built with the upcoming Rust 0.61 also support the `provider` option.
See [Compatible providers](/services/s3/#compatible-providers).

```csharp
using System;
using System.Collections.Generic;
using System.Text;
using OpenDAL;

var options = new Dictionary<string, string>
{
    ["bucket"] = "my-bucket",
    ["region"] = "us-east-1",
};
using var op = new Operator("s3", options);

const string path = "opendal-quickstart/hello.txt";
op.Write(path, Encoding.UTF8.GetBytes("Hello, OpenDAL!"));
Console.WriteLine(Encoding.UTF8.GetString(op.Read(path)));
Console.WriteLine(op.Stat(path).ContentLength);
```

`Write` takes a `byte[]`, and `Read` returns a `byte[]`. The `using` declaration
disposes the operator and frees its native handle when it goes out of scope.

<details>
<summary>Test without credentials using the built-in <code>memory</code> service</summary>

```csharp file=bindings/dotnet/examples/GettingStarted/Program.cs region=quickstart
```

</details>

## Async usage {#blocking-vs-async}

Each `…Async` method returns a `Task` and accepts a `CancellationToken`.
With the same operator and path, replace the synchronous calls with these:

```csharp
await op.WriteAsync(path, Encoding.UTF8.GetBytes("Hello, OpenDAL!"));
var bytes = await op.ReadAsync(path);
Console.WriteLine(Encoding.UTF8.GetString(bytes));
```

## Executors {#executors}

Every operation runs on a native Tokio runtime. By default OpenDAL uses a shared
executor, so you can call any method without configuring anything. To control
the worker-thread count, create an [`Executor`] and pass it alongside the
S3 options above when constructing the operator.

```csharp
using var executor = new Executor(2); // two Tokio worker threads
using var op = new Operator("s3", options, executor);
```

The operator keeps its runtime alive on the native side, so disposing the
`Executor` handle never affects operators already bound to it — it only makes
constructing new operators with it throw `ObjectDisposedException`. See
[Going to production](./05-production.md#executor-and-lifetime) for the lifetime
rules.

One operator binds one executor, but an executor doesn't give the operator its
own HTTP connection pool. By default, operators for services such as S3 share
HTTP connections, even across executors. A connection depends on the executor
that opened it. That executor shuts down once nothing uses it anymore, for example
after you dispose its handle and every operator bound to it. Requests from other
operators that reuse the connection can then fail. Bind all operators that share
connections to the same long-lived executor, or let them all use the shared
default.

If you need several executors, give each operator its own HTTP connections. Set
at least one supported `context.http.*` option when you construct it, for example
`["context.http.connect_timeout"] = "10s"`.

## Build from source

Install the .NET 11 SDK, the .NET 10 runtime, Rust, and the Protocol Buffers
compiler (`protoc`).
From `bindings/dotnet/`, run

```bash
cargo build
dotnet build
```

For a source build, reference `OpenDAL/OpenDAL.csproj` in your app instead of
adding the NuGet package.

[`Executor`]: https://github.com/apache/opendal/blob/main/bindings/dotnet/OpenDAL/Executor.cs

## Next steps

- [Connecting to your storage](./03-connecting.md)
- [Common tasks](./04-tasks.md)
- [Going to production](./05-production.md)

## Reference

- [Upgrade guide](https://github.com/apache/opendal/blob/main/bindings/dotnet/upgrade.md)
- [Source and examples](https://github.com/apache/opendal/tree/main/bindings/dotnet)
