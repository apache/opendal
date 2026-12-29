---
title: Connecting to your storage
sidebar_label: Connecting to your storage
description: Build an OpenDAL operator in Node.js for any backend — URIs, schemes, configuration, and credentials.
---

# Connecting to your storage

The URI scheme selects the storage service. See [Services](/services) for
the configuration keys each service accepts.

See [Build with additional services](#build-with-additional-services)
for the services included in the release and how to enable others.

## From a URI

Pass the URI to `Operator.fromUri` with an optional object of extra options:

```javascript
import { Operator } from "opendal";

const reports = Operator.fromUri("s3://my-bucket/", { region: "us-east-1" });
```

In tests, pass `memory://` instead of the S3 URI and omit the S3 options.
Each call creates a fresh store. Reuse the operator to share files within a test.

Only pass trusted URIs and options. Extra options override matching query keys
but leave other keys active. Keep secrets out of URIs that may appear in logs.

## Build an operator from a scheme {#build-an-operator}

The first argument is the service scheme; configuration follows as an options
object. Option keys are `snake_case`, matching each service's documented keys:

```javascript
import { Operator } from "opendal";

const op = new Operator("s3", {
  bucket: "my-bucket",
  region: "us-east-1",
  endpoint: "https://s3.amazonaws.com",
});
```

A local filesystem operator roots every path under one directory:

```javascript
const op = new Operator("fs", { root: "/tmp/opendal" });
```

## Credentials

For AWS S3, OpenDAL automatically looks for credentials in the environment,
shared AWS profiles, and IAM roles on EC2. Set `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY` together. Temporary credentials also need
`AWS_SESSION_TOKEN`.

For other providers, pass access keys as options.
The [R2 example](./02-getting-started.md#cloudflare-r2-and-other-s3-compatible-stores)
reads them from the environment and sets the provider's endpoint.
Only use endpoints you trust.

## One operator per service and root

An operator maps to one service and one root path. To work with two buckets or
two roots, build two operators — they are lightweight handles.

## Build with additional services

The npm native packages enable `services-all` on Linux and macOS and
`default` on Windows. Both groups are listed in the binding's
[Cargo.toml](https://github.com/apache/opendal/blob/main/bindings/nodejs/Cargo.toml).

To add FTP to the Linux or macOS release service set, run these commands
from `bindings/nodejs` in a POSIX shell:

```shell
pnpm install --frozen-lockfile
NAPI_FEATURES=services-all,services-ftp pnpm build
```

On Windows, set `$env:NAPI_FEATURES = "services-ftp"` in PowerShell before
running `pnpm build` to add FTP to the default services.

The [Node.js layers](./05-production.md#layers) are built in. Exposing a new
Rust layer requires Node.js binding code.
