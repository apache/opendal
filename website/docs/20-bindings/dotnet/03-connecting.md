---
title: Connecting to your storage
sidebar_label: Connecting to your storage
description: Configure S3 and local filesystem operators in .NET with dictionaries, typed configuration, or URIs.
---

# Connecting to your storage

The .NET binding includes S3 and the local filesystem. See the
[binding manifest](https://github.com/apache/opendal/blob/main/bindings/dotnet/Cargo.toml)
for the services it builds and [Services](/services) for their configuration keys.

## Build an operator

### From a scheme and dictionary

Pass the service scheme and its configuration to `Operator`. For Amazon S3,
replace the bucket and region below. OpenDAL can load credentials from
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` or an AWS profile. Set
`AWS_SESSION_TOKEN` as well when using temporary credentials in the environment.

```csharp
using System.Collections.Generic;
using OpenDAL;

var options = new Dictionary<string, string>
{
    ["bucket"] = "my-bucket",
    ["region"] = "us-east-1",
};
using var op = new Operator("s3", options);
```

For MinIO, use your server's credentials and signing region and set
`options["endpoint"] = "https://minio.example.com";` before constructing the
operator. NuGet 0.4.0 requires an explicit endpoint and region for this example.
The [`provider` option](/services/s3/#compatible-providers) requires a binding
built with the upcoming Rust 0.61.

A local filesystem operator roots every path under one directory:

```csharp
using var fs = new Operator("fs", new Dictionary<string, string>
{
    ["root"] = "/tmp/opendal",
});
```

### From a typed service config

Each service also has a strongly typed config class in `OpenDAL.ServiceConfig`.
It is converted to the same key/value options internally, so the result is
identical — pick this form for compile-time-checked, discoverable properties:

```csharp
using OpenDAL;
using OpenDAL.ServiceConfig;

using var fs = new Operator(new FsServiceConfig
{
    Root = "/tmp/opendal",
});
```

### From a URI

`Operator.FromUri` requires a [build from source](./01-overview.md#build-from-source)
on `main`. NuGet 0.4.0 users can use the scheme and dictionary constructor above.

`Operator.FromUri` reads the service from the URI scheme, and the root and
options from the rest of the URI. A dictionary adds to or overrides what the
URI carries:

```csharp
using var op = Operator.FromUri("s3://my-bucket/data?region=us-east-1");

using var fs = Operator.FromUri("fs:///tmp/opendal");
```

Available scheme names and their keys are defined by OpenDAL; see the
[service reference](https://opendal.apache.org/docs/rust/opendal/services/index.html) and
[Services](/services).

### With a dedicated executor

Both constructors accept an optional `Executor` that binds the operator to a
dedicated Tokio runtime, for example to isolate a heavy workload. Leaving it
out keeps the shared default:

```csharp
using var executor = new Executor(4);
using var op = new Operator("s3", options, executor);
```

See [Getting started — Executors](./02-getting-started.md#executors).

## Credentials

If you manage credentials yourself, read them from a secret manager and set
`access_key_id` and `secret_access_key` in the S3 options before constructing
the operator. Include `session_token` for temporary credentials. Keep secrets
out of source code and URIs.

## Verify the connection

`Check` and `CheckAsync` try to list the service root. On S3, this requires
`s3:ListBucket`. If your credentials only allow object access, verify the
connection by reading a known object instead.

```csharp
await op.CheckAsync();
```

## One operator per service and root

An operator maps to one service, one root path, and one executor. To work with
two buckets, two roots, or two runtimes, build two operators — they are
lightweight handles. Use `Duplicate()` to create another handle to the same
backend configuration. Always dispose operators with `using` or an explicit
`Dispose()`.
