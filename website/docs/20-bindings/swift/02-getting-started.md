---
title: Getting started
sidebar_label: Getting started
description: Create an OpenDAL Swift operator, write data, and read it back.
---

# Getting started

:::warning Experimental
The Swift binding is unreleased and experimental. Install Swift 5.7 or later,
Make, and Rust. See [Overview](./01-overview.md) to use the package in your own app.
:::

## Build with S3 support {#pointing-at-a-real-backend}

From the repository root, run

```shell
make -C bindings/swift build-c
```

The C library in this checkout includes `memory` and `services-s3` (covering S3,
Cloudflare R2, OCI, and Supabase) by default. To add the local filesystem,
append `OPENDAL_FEATURES=opendal/services-fs` to the command above.

In a fresh checkout, put the S3 example below in `bindings/swift/OpenDAL/Sources/GettingStarted/main.swift`
in place of the bundled example. From `bindings/swift/`, run

```shell
cd OpenDAL
swift run GettingStarted
```

If you change the staged C library, run `swift package clean` in `OpenDAL/`
before rebuilding.

## Write and read an S3 object

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

Use only trusted URIs and options. Options override matching query keys,
but other query settings, including endpoints and layers, still apply.
Keep credentials out of the URI.

For S3-compatible storage such as MinIO, use your provider's keys and set
`provider` and `endpoint` (or `provider` and `region` for regional providers).
For example, add `"provider": "minio"` and
`"endpoint": "https://minio.example.com"` to `options`. See
[Compatible providers](/services/s3/#compatible-providers).

```swift
import Foundation
import OpenDAL

let op = try Operator(
    uri: "s3://my-bucket/opendal-quickstart/",
    options: ["region": "us-east-1"]
)

let path = "hello.txt"
var data = Data([1, 2, 3, 4])
let metadata = try op.blockingWriteWithMetadata(&data, to: path)
print(metadata.contentLength)

let result = try op.blockingRead(path)
print(Array(result)) // [1, 2, 3, 4]
```

Pass [service options](/services) as a `[String: String]` dictionary.
`blockingWriteWithMetadata` returns metadata from the write itself.

<details>
<summary>Test without credentials using the built-in <code>memory</code> service</summary>

```swift file=bindings/swift/OpenDAL/Sources/GettingStarted/main.swift region=quickstart
```

</details>

## Passing operation options

Pass operation options at the call site. For example, read two bytes from
the start of the four-byte object you just wrote.

```swift
let selection: BytesRange = .suffix(4)
let part = try op.blockingRead(path, options: .init(range: selection, limit: 2))
print(Array(part)) // [1, 2]
```

## Error handling

Both `Operator.init` and the blocking operations throw `OperatorError`:

```swift
do {
    let _ = try op.blockingRead("does-not-exist")
} catch let err as OperatorError {
    print("OpenDAL operation failed: \(err)")
} catch {
    print("unexpected error: \(error)")
}
```

> **Note:** `OperatorError` has `code` (UInt32) and `message` (Data) fields
> internally, but they are not declared `public` and cannot be accessed from
> consuming packages. Until they are exposed, use the error's string
> representation via `\(err)` or `err.localizedDescription`.
