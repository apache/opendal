---
title: Choose between OpenDAL and the AWS SDK for S3
sidebar_label: Choose an S3 client
description: Compare S3 transfer tools in Python, Node.js, Go, Java and Rust and decide where to use OpenDAL alongside an AWS SDK.
---

# Choose between OpenDAL and the AWS SDK for S3

If your job copies files to S3 and already uses an AWS SDK, start with its
managed transfers. They can handle multipart uploads and parallelism for you.
Adding a second client means another dependency to deploy and another client
configuration to check for credential loading, retries and diagnostics.

Consider OpenDAL even if S3 is your only store when one application needs to
[read selected ranges](./02-range-reads.md), [stream large exports](./03-streaming-uploads.md)
and update a small manifest [conditionally](../04-specifications/02-conditional-operations.mdx).
You can use one operator for those tasks and ordinary reads and writes, and
apply retry and timeout policies where the binding supports them.

## Compare the transfer APIs in your language

| Language | AWS SDK workflow | OpenDAL workflow |
| --- | --- | --- |
| Python | Pass [Boto3 `TransferConfig`][boto] as `Config` to `upload_file` or `download_file`. The classic transfer client lets you tune multipart threshold, part size and worker count. | Use a [file-like object](../20-bindings/python/04-tasks.md) to read, seek or write incrementally, or use the async operator. |
| Node.js | Pass a stream of unknown length to [`Upload` from `@aws-sdk/lib-storage`][node], set `partSize` and `queueSize`, then await `done()`. | Connect [readers and writers](../20-bindings/nodejs/04-tasks.md) to Node.js streams. |
| Go | The [Go v2 `feature/s3/transfermanager`][go] package offers `UploadObject`, `DownloadObject` for `io.WriterAt` destinations and `GetObject` for sequential consumption. | Use a [seekable reader or streaming writer](../20-bindings/go/04-tasks.md) with a Go context. |
| Java | Use [S3 Transfer Manager][java] for file or directory transfers with progress reporting. For parallel transfers, use the CRT client or [enable multipart on the Java async S3 client][async]. | Use [Java streams](../20-bindings/java/04-tasks.md) for blocking I/O or `CompletableFuture` for asynchronous operations. |
| Rust | [`aws-sdk-s3-transfer-manager` 0.4.0][rust] provides parallel `upload()` and `download()`. AWS labels this version Developer Preview and advises against production use. | Use async [`Reader::fetch`](./02-range-reads.md) for scattered reads and a [`Writer`](./03-streaming-uploads.md) for incremental output. |

A parallel download splits a contiguous transfer. For a few isolated fields,
first decide which bytes you need. For example, use [Boto3 `get_object`][get]
with `Range="bytes=0-3"` or [Rust `aws-sdk-s3`][range] with `.range("bytes=0-3")`
for a four-byte header. For several nearby fields, compare the cost of extra
requests with the cost of downloading the bytes between them.

## Check what your application must ship

- **Python.** Check for a [native wheel](../20-bindings/python/01-overview.md#installation)
  for your interpreter and platform. After OpenDAL initializes Tokio, use
  `multiprocessing.get_context("spawn")`. A Unix child cannot reuse the
  inherited runtime. If you need `fork`, fork before creating a blocking
  operator or running async OpenDAL operations and initialize in each child.
- **Node.js.** Ship the native addon for the target OS, CPU and libc.
  Preserve the matching optional npm package when bundling or building a
  container on another platform.
- **Go.** Even with `CGO_ENABLED=0`, OpenDAL loads a native C library.
  Use the [matching bundled companion or an ABI-compatible shared library](../20-bindings/go/01-overview.md#platforms).
- **Java.** Budget for JNI. The `all` JAR for `org.apache.opendal:opendal`
  0.51.0 is about 232 MiB. Use the [default JAR and one platform classifier](../20-bindings/java/01-overview.md#installation)
  to ship fewer binaries. The standard AWS Java async client can run without CRT.
- **Rust.** Run `cargo add opendal@0.60.0 --features services-s3`. S3 is
  optional. If you disable default features, check your HTTP transport,
  executor, [service registration](../10-core/03-connecting.md) and layer
  features. Enabling a layer feature makes it available to apply.

## Use both clients in one application

Use the AWS SDK to create buckets, manage bucket policies, configure IAM and
set lifecycle rules. Keep it for any provider-specific APIs OpenDAL does not
expose. For example, a provisioning
job can set a lifecycle rule for incomplete uploads while a worker uses OpenDAL
to write reports. If your workers already depend on SDK credential providers,
interceptors or transfer listeners, keeping the SDK there can simplify operations.

To test a worker's object naming and serialization, inject a single in-memory
operator and read back what the worker wrote. Where your binding supports
[operator URIs](../04-specifications/04-operator-configuration.mdx), use
`memory://` for that test. Each new memory operator starts empty. Verify IAM,
conditional writes, multipart cleanup and failure handling against your actual
S3 configuration. Operations, options and layers vary by binding and release.

[boto]: https://docs.aws.amazon.com/boto3/latest/guide/s3.html
[node]: https://github.com/aws/aws-sdk-js-v3/tree/main/lib/lib-storage
[go]: https://pkg.go.dev/github.com/aws/aws-sdk-go-v2/feature/s3/transfermanager
[java]: https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/transfer-manager.html
[async]: https://docs.aws.amazon.com/sdk-for-java/latest/developer-guide/s3-async-client-multipart.html
[rust]: https://docs.rs/crate/aws-sdk-s3-transfer-manager/0.4.0
[get]: https://docs.aws.amazon.com/boto3/latest/reference/services/s3/client/get_object.html
[range]: https://docs.rs/aws-sdk-s3/latest/aws_sdk_s3/operation/get_object/builders/struct.GetObjectFluentBuilder.html#method.range
