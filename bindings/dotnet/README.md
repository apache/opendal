# Apache OpenDAL™ .NET Binding

[![NuGet](https://img.shields.io/nuget/v/Apache.OpenDAL)](https://www.nuget.org/packages/Apache.OpenDAL)

This package provides a native .NET binding for **Apache OpenDAL™**, a data access
layer that allows you to access various storage services in a unified way.

We release the OpenDAL .NET binding independently of the
[`opendal` crate](https://crates.io/crates/opendal) (Rust core). For updates
and compatibility, use the .NET binding version instead of the `opendal` crate
version.

## Useful Links

- **User guide**: [opendal.apache.org/docs/bindings/dotnet](https://opendal.apache.org/docs/bindings/dotnet) — install, connect, common tasks, and going to production.
- **Services & configuration**: [opendal.apache.org/services](https://opendal.apache.org/services)
- **OpenDAL service reference**: [opendal::services](https://opendal.apache.org/docs/rust/opendal/services/index.html)

## Installation

[Apache.OpenDAL 0.4.0](https://www.nuget.org/packages/Apache.OpenDAL/0.4.0)
targets .NET 8 and 10. It includes native libraries for Linux x64 and Arm64,
macOS Arm64, and Windows x64. With the .NET 8 or 10 SDK, run

```shell
dotnet new console -o S3Quickstart
cd S3Quickstart
dotnet add package Apache.OpenDAL --version 0.4.0
```

## Quickstart with S3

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
[Compatible providers](https://opendal.apache.org/services/s3#compatible-providers).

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

For tests without credentials, use `new Operator("memory")`.

Leave optional string properties such as `WriteOptions.IfMatch` unset or set them
to `null` to omit the option. An empty string is passed as an explicit value.
Convert empty placeholders to `null` if they mean the option was omitted.
The binding throws `ArgumentException` if a path, option, or other string
passed to native code contains a NUL character (`U+0000`).

OpenDAL also has a first-class async API — every operation has an `…Async`
counterpart. See
[Getting started](https://opendal.apache.org/docs/bindings/dotnet/getting-started)
and [Connecting to your storage](https://opendal.apache.org/docs/bindings/dotnet/connecting)
for the full guide.

## Contributing

Install the .NET 10 SDK, Rust, and the Protocol Buffers compiler (`protoc`).
From `bindings/dotnet/`, run

```bash
cargo build
dotnet build
dotnet test
```

`NativePanicTest` needs a panicking operator that regular builds leave out. Build
the native library with `cargo build --features test-native-panics` to run it.

For a complete guide on building, testing, and contributing, see the project's
[CONTRIBUTING](https://github.com/apache/opendal/blob/main/CONTRIBUTING.md) guide.

## License and Trademarks

Licensed under the Apache License, Version 2.0: http://www.apache.org/licenses/LICENSE-2.0

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or trademarks of the Apache Software Foundation.

### Third-party software

Compiled distributions include the following Mozilla Public License 2.0
components. Their source code is available from the linked project pages:

- `colored` 3.1.1 ([source](https://crates.io/crates/colored/3.1.1), [homepage](https://github.com/mackwic/colored)), licensed under MPL-2.0.
- `option-ext` 0.2.0 ([source](https://crates.io/crates/option-ext/0.2.0), [homepage](https://github.com/soc/option-ext)), licensed under MPL-2.0.
- `persy` 1.8.1 ([source](https://crates.io/crates/persy/1.8.1), [homepage](https://persy.rs)), licensed under MPL-2.0.

The distribution includes the MPL-2.0 text in `LICENSE-MPL-2.0.txt`.

The source distribution includes `.gitignore`, derived from
[`VisualStudio.gitignore`](https://github.com/github/gitignore) and dedicated to
the public domain under CC0-1.0. The distribution includes the CC0-1.0 text in
`LICENSE-CC0-1.0.txt`.
