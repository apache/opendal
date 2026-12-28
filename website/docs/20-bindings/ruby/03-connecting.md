---
title: Connecting to your storage
sidebar_label: Connecting to your storage
description: Build an OpenDAL operator in Ruby for any backend — schemes, configuration, and credentials.
---

# Connecting to your storage

## Build an operator

Pass the service scheme and a hash of string keys and values to
`OpenDal::Operator.new`. The `root` option makes paths relative to a prefix.
This example reads `s3://my-bucket/reports/2025.csv`.

```ruby
require "opendal"

op = OpenDal::Operator.new("s3", {
  "bucket" => "my-bucket",
  "region" => "us-west-2",
  "root" => "/reports/",
})
data = op.read("2025.csv")
```

Use a separate operator for each bucket or root. See [Services](/services)
for the configuration keys each service accepts.

## Credentials

S3 can use an EC2 instance role or `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY` from the environment. Include `AWS_SESSION_TOKEN`
for temporary credentials. Keep credentials out of source code.

For S3-compatible services, set the endpoint and signing region and pass the
service's access keys. For example, to connect to a local MinIO server, set
`MINIO_ACCESS_KEY` and `MINIO_SECRET_KEY` in your environment.

```ruby
op = OpenDal::Operator.new("s3", {
  "bucket" => "my-bucket",
  "endpoint" => "http://127.0.0.1:9000",
  "region" => "us-east-1",
  "access_key_id" => ENV.fetch("MINIO_ACCESS_KEY"),
  "secret_access_key" => ENV.fetch("MINIO_SECRET_KEY"),
})
```

For Cloudflare R2, use the [account endpoint and signing region](./02-getting-started.md#cloudflare-r2-and-s3-compatible-storage).
For Google Cloud Storage, use Application Default Credentials or pass the
path to a credentials file explicitly.

```ruby
op = OpenDal::Operator.new("gcs", {
  "bucket" => "my-bucket",
  "credential_path" => "/path/to/credentials.json",
})
```

## Local development and tests

Use `fs` for a directory on disk or `memory` for an isolated store that
lasts only as long as the operator.

```ruby
disk = OpenDal::Operator.new("fs", {"root" => "/tmp/opendal"})
memory = OpenDal::Operator.new("memory", {})
```
