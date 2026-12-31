---
sidebar_label: Swift
slug: /bindings/swift
description: Create an OpenDAL Swift operator, write data, and read it back.
---

# Apache OpenDAL™ for Swift

Use a Swift `Operator` to read and write objects with blocking calls that throw `OperatorError` on failure.

## Installation

Install Swift 5.7 or later, Make, and Rust.

Build the C library from source and use the local Swift package.

### Build with S3 support {#pointing-at-a-real-backend}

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

For MinIO, use your server's keys and signing region and add its S3 API
endpoint. For example, add `"endpoint": "https://minio.example.com"` to `options`.

Bindings built with the upcoming Rust 0.61 also support the `provider` option.
See [Compatible providers](/services/s3/#compatible-providers).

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

Pass service options as a `[String: String]` dictionary.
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

## Use OpenDAL in your own app

The C library builds in debug mode by default. To build an optimized C library,
set `OPENDAL_C_PROFILE=release`.

```shell
make -C bindings/swift build-c OPENDAL_C_PROFILE=release
```

You can combine this option with `OPENDAL_FEATURES` to [enable additional
services](#pointing-at-a-real-backend). SwiftPM's
`-c release` selects the Swift build configuration separately. If you already
built your app, run `swift package clean` in the app directory before rebuilding
to link against the newly staged library.

### Add a local path dependency

In your project's `Package.swift`, use the local path to `bindings/swift/OpenDAL`
in the checkout where you ran `make build-c`.

```swift
// swift-tools-version:5.7
import PackageDescription

let package = Package(
    name: "MyTool",
    dependencies: [
        .package(path: "/path/to/opendal/bindings/swift/OpenDAL"),
    ],
    targets: [
        .target(name: "MyTool", dependencies: [
            .product(name: "OpenDAL", package: "OpenDAL"),
        ]),
    ]
)
```

Replace `/path/to/opendal` with the absolute path to your local checkout.

## Capabilities

| Capability | Status |
|---|---|
| Blocking read | Ranges, limits, and service-dependent conditions via `ReadOptions` |
| Blocking write | Supported |
| Blocking existence check (`blockingExists`) | Supported |
| Blocking delete (`blockingDelete`) | Supported |
| Blocking directory creation (`blockingCreateDirectory`) | Supported on services with directory creation |
| Blocking object copy (`blockingCopy`) | Supported on services with copy |
| Blocking object rename (`blockingRename`) | Pass `ifNotExists: true` on services with conditional rename |
| Blocking stat (`blockingStat`) | Entry type, content length, and modification date when available |
| Blocking list (`blockingLister`) | Nonrecursive by default, with traversal and filtering via `ListOptions` |
| Async read/write | Not yet |
| Presigned requests | Read, write, stat, and delete on services that support signing the requested operation |

## Reference

- [Source and examples](https://github.com/apache/opendal/tree/main/bindings/swift)
