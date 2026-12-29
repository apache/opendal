---
title: Connecting to your storage
sidebar_label: Connecting to your storage
description: Build an OpenDAL operator in Python for any backend — URIs, schemes, configuration, and credentials.
---

# Connecting to your storage

The URI scheme selects the storage service. See [Services](/services) for
the configuration keys each service accepts.

See [Build with additional services](#build-with-additional-services)
for the services included in the release and how to enable others.

## Build from a URI

Use `from_uri` for both synchronous and asynchronous operators. For S3,
the host names the bucket and the path sets the operator's root. Pass
service options in the query string or as string keyword arguments.

```python
import opendal

reports = opendal.Operator.from_uri("s3://my-bucket/reports?region=us-east-1")
async_op = opendal.AsyncOperator.from_uri("s3://my-bucket/reports", region="us-east-1")
```

`reports` and `async_op` resolve `summary.csv` to `reports/summary.csv` in `my-bucket`.

In tests, pass `memory://` instead of the S3 URI and omit the S3 options.
Each call creates a fresh store. Reuse the operator to share files within a test.

Only pass trusted URIs and options. Extra options override matching query keys
but leave other keys active. Keep secrets out of URIs that may appear in logs.

## Build an operator from a scheme {#build-an-operator}

The first argument is the service scheme; configuration follows as keyword
arguments:

```python
import opendal

op = opendal.Operator(
    "s3",
    bucket="my-bucket",
    region="us-east-1",
    endpoint="https://s3.amazonaws.com",
)
```

A local filesystem operator roots every path under one directory:

```python
op = opendal.Operator("fs", root="/tmp/opendal")
```

Use `opendal.AsyncOperator` with the same arguments for the async API.

## Credentials

For AWS S3, OpenDAL automatically looks for credentials in the environment,
shared AWS profiles, and IAM roles on EC2. Set `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY` together. Temporary credentials also need
`AWS_SESSION_TOKEN`.

For other providers, pass access keys as keyword arguments.
The [R2 example](./02-getting-started.md#cloudflare-r2-and-other-s3-compatible-stores)
reads them from the environment and sets the provider's endpoint.
Only use endpoints you trust.

## One operator per service and root

An operator maps to one service and one root path. To work with two buckets or
two roots, build two operators — they are lightweight and safe to share.

## Build with additional services

PyPI wheels ship the largest verified service set for each target. Every wheel
includes the common `services-all` group. The 64-bit Linux, macOS, and Windows
wheels also include Foyer. See the
[wheel service matrix](https://github.com/apache/opendal/blob/main/bindings/python/README.md#services-in-pypi-wheels)
for target architectures.

To add D1 to the common service set, run this from `bindings/python` in
an active virtual environment with Maturin installed:

```shell
maturin develop --release --features services-all,services-d1
```

The [Python layers](./05-production.md#layers) are built in. Exposing a new Rust
layer requires Python binding code.
