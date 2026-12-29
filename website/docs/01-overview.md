---
sidebar_label: Overview
slug: /
description: Read byte ranges, stream large files, and upload large objects to S3 in parts with Apache OpenDAL.
---

# Welcome to Apache OpenDAL™

Use one API to write and read objects in cloud storage or files on local
disk. An operator connects to a bucket or directory. Paths are relative to
its root, so `hello.txt` under `s3://my-bucket/reports` maps to
`reports/hello.txt` in `my-bucket`.

Write your first object with [Rust](./10-core/02-getting-started.md),
[Python](./20-bindings/python/02-getting-started.md),
[Node.js](./20-bindings/nodejs/02-getting-started.md),
[Java](./20-bindings/java/02-getting-started.md), or
[Go](./20-bindings/go/02-getting-started.md).

## Connect to your storage

| Storage | How to connect |
| --- | --- |
| [Amazon S3](/services/s3/) | Use `s3://my-bucket/reports?region=us-west-2` with AWS environment credentials or an EC2 IAM role. |
| [Cloudflare R2](/services/r2/) | Use `r2://my-bucket/reports?account_id=ACCOUNT_ID` with R2 S3 credentials (Rust 0.60 requires `services-r2`, upcoming 0.61 includes it in `services-s3`). |
| [S3-compatible stores](/services/s3/#compatible-providers) | Use `s3://` with the store's credentials, `endpoint` and signing `region`. The `provider` option requires Rust 0.61 (upcoming) or a binding built with it. |
| [Google Cloud Storage](/services/gcs/) | Use `gcs://my-bucket/reports` with Application Default Credentials. |
| [Alibaba Cloud OSS](/services/oss/) | Use `oss://my-bucket/reports` with the bucket's regional `endpoint`, `access_key_id`, and `access_key_secret`. |
| [Local disk](/services/fs/) | Use an absolute directory URI such as `fs:///tmp/opendal`. |

## Common storage tasks

- **Read part of a file.** Request a byte range to inspect a header without
  downloading the whole object. Stream the file in chunks when you need it all.
- **Upload a large file.** Stream data into a writer. For S3 multipart uploads
  in Rust or Python, set `chunk` for the part size and `concurrent` to limit
  how many parts upload at once. Larger parts and more parallel uploads can
  increase memory use. Check your service's part size limits.
- **Handle temporary failures.** Opt in to retry and timeout layers on the
  operator to share policies across calls. Available layers and transfer
  options vary by language.
- **Test application logic.** Create an operator with `memory://` and reuse it
  within a test. Verify permissions, multipart uploads, and other provider
  behavior against the service you deploy to.

## Explore 50+ storage services

Browse the [service catalog](/services/) for configuration and supported
operations. Use your provider's SDK for account administration and
provider-specific APIs.

OpenDAL stands for **Open** **D**ata **A**ccess **L**ayer. Our vision is [**One Layer, All Storage.**](./02-vision.md)

![OpenDAL Architecture](/img/architectural.png)

New to OpenDAL? Start with [Concepts](./03-concepts.mdx) — the model behind
every OpenDAL API: shared storage semantics and consistent path and operation
concepts, expressed through each binding's native API.
