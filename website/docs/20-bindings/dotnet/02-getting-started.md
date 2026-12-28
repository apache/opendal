---
title: Getting started
sidebar_label: Getting started
description: Write, read, and inspect an S3 object with the OpenDAL .NET binding.
---

# Getting started

## Write and read an S3 object

[Apache.OpenDAL 0.4.0](https://www.nuget.org/packages/Apache.OpenDAL/0.4.0)
targets .NET 8 and 10. It includes native libraries for Linux x64 and Arm64,
macOS Arm64, and Windows x64. With the .NET 8 or 10 SDK, run

```shell
dotnet new console -o S3Quickstart
cd S3Quickstart
dotnet add package Apache.OpenDAL --version 0.4.0
```

Replace the generated `Program.cs` with the example below and run `dotnet run`.

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For S3-compatible storage such as MinIO, use your provider's keys and set
`provider` and `endpoint` (or `provider` and `region` for regional providers).
For example, add `["provider"] = "minio"` and
`["endpoint"] = "https://minio.example.com"` to `options`. See
[Compatible providers](/services/s3/#compatible-providers).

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

See [Connecting to your storage](./03-connecting.md) for typed configuration,
URIs, and credentials, and [Services](/services) for service options.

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
constructing new operators with it throw `ObjectDisposedException`. One
operator binds one executor; to spread work across two runtimes, construct two
operators. See [Going to production](./05-production.md#executor-and-lifetime)
for the lifetime rules.

[`Executor`]: https://github.com/apache/opendal/blob/main/bindings/dotnet/OpenDAL/Executor.cs
