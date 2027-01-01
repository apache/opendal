# Apache OpenDAL™ Swift Binding (WIP)

[![status: unreleased](https://img.shields.io/badge/status-unreleased-red)](https://opendal.apache.org/docs/bindings/swift)

A Swift binding for OpenDAL. Access storage services through one consistent
API backed by the Rust core. **Experimental — not suitable for production use.**

We release the OpenDAL Swift binding independently of the
[`opendal` crate](https://crates.io/crates/opendal) (Rust core). For updates
and compatibility, use the Swift binding version instead of the `opendal` crate
version.

## Useful Links

- **User guide**: https://opendal.apache.org/docs/bindings/swift
- **Services & configuration**: https://opendal.apache.org/services

## Build

Install Swift 5.7 or later, Make, and Rust.

Build the C library and stage it alongside its matching header from the same
checkout as the Swift package. From the repository root, run

```shell
make -C bindings/swift build-c
```

The C library in this checkout includes `memory` and `services-s3` (covering S3,
Cloudflare R2, OCI, and Supabase) by default. To add the local filesystem,
append `OPENDAL_FEATURES=opendal/services-fs` to the command above.

## Quickstart with S3

In a fresh checkout, put the S3 example below in `bindings/swift/OpenDAL/Sources/GettingStarted/main.swift`
in place of the bundled example. From `bindings/swift/`, run

```shell
cd OpenDAL
swift run GettingStarted
```

If you change the staged C library, run `swift package clean` in `OpenDAL/`
before rebuilding.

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
See [Compatible providers](https://opendal.apache.org/services/s3#compatible-providers).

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

`blockingWrite`, `blockingWriteWithMetadata`, and `blockingRead` throw
`OperatorError` on failure. `blockingWriteWithMetadata` returns metadata from
the write operation without issuing a separate stat request.

For tests without credentials, use `try Operator(uri: "memory:///")`.

## Build profiles and tests

The C library builds in debug mode by default. Add `OPENDAL_C_PROFILE=release`
to the command above for an optimized C library. SwiftPM's `-c release`
selects the Swift configuration separately.

The `test` target stages the C library before running the Swift tests.
Replace `build-c` with `test` in your build command and keep the same
`OPENDAL_C_PROFILE` and `OPENDAL_FEATURES` options. If switching builds,
first run `swift package clean` in `bindings/swift/OpenDAL`.

## Installation

Build the matching ABI 3 C library before using `op.capability()` and `op.hints()`.
For example, `op.capability().read` reports read support and
`op.hints().shared` reports shared backing storage. Capability limits are
`UInt64?` properties with `nil` for an unset limit. See the
[C ABI upgrade guide](../c/upgrade.md#c-abi-3).

The package is not published to any registry. In your project's `Package.swift`,
use the local path to `bindings/swift/OpenDAL` in the checkout where you ran
`make build-c`.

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

## Presign a read

With signing credentials configured, use `blockingPresignRead` to let an HTTP
client read a file. The expiration interval is in seconds. Use
`PresignReadOptions` to sign a range, version, conditions, or response header
overrides. Only `blockingRead` accepts byte limits and chunk scheduling.

```swift
let request = try op.blockingPresignRead(
    "reports/june.csv", expiresInSeconds: 300, options: .init(range: .from(1024))
)
```

Send the returned `method` and `uri` with every field in `headers`. Each field
has a `name` and a raw `Data` value. Preserve repeated names and keep the signed
URI private. `blockingPresignWrite`, `blockingPresignStat`, and
`blockingPresignDelete` also return a `PresignedRequest`.

See the [user guide](https://opendal.apache.org/docs/bindings/swift) for more
examples, and [Services](https://opendal.apache.org/services) for the full list
of backends and their configuration keys.

## Operation options

Small operations use labeled arguments with defaults, as in Foundation's
[FileManager.createDirectory](https://developer.apple.com/documentation/foundation/filemanager/createdirectory(at:withintermediatedirectories:attributes:)).
Reads, listings, stat calls, and presigned reads and stats group arguments in value types,
similar to the AWS SDK for Swift's
[GetObjectInput](https://docs.aws.amazon.com/sdk-for-swift/latest/api/awss3/documentation/awss3/getobjectinput/).
Omit `options` to use the defaults.

`ReadOptions.limit` counts bytes from the start of the selected `BytesRange`.
This example reads up to four bytes from the beginning of the last 4096 bytes.

```swift
let tail = try op.blockingRead("events.log", options: .init(range: .suffix(4096), limit: 4))
```

On services with `readWithIfModifiedSince`, pass a saved `Metadata.lastModified`
as `ifModifiedSince`. Both date conditions accept Foundation `Date` values and
round to the nearest millisecond. A failed condition throws `OperatorError`
with `OPENDAL_CONDITION_NOT_MATCH`.

## Check a stored version

A catalog can check that a report still has the generation it recorded before
using the report's size. On a service with `statWithIfVersionMatch`, pass that
generation to `blockingStat`. A mismatch throws `OperatorError`.

```swift
let options = StatOptions(ifVersionMatch: savedGeneration, checksum: true)
let info = try op.blockingStat("reports/june.csv", options: options)
if let sum = info.checksum {
    print(sum.algorithm, sum.digest.base64EncodedString())
}
```

The checksum hint requests full-file metadata when available. A service may
ignore it or return a checksum by default. The digest contains raw bytes.
To inspect a specific historical version, use `version` instead of a condition.

`blockingPresignStat` also accepts `StatOptions`. The service evaluates
conditions when the client sends the request. Both methods still accept calls
without options. When storing a method reference, include the options argument
in its function type or use a closure such as `{ try op.blockingStat($0) }`.

## Write in chunks

Use `blockingWriter` to write a file as data arrives. If the service
reports `writeCanMulti` as `false`, send the whole file in one call.

```swift
import Foundation

let writer = try op.blockingWriter("greeting.txt")
do {
    if op.capability().writeCanMulti {
        try writer.write(Data("Hello, ".utf8))
        try writer.write(Data("World!".utf8))
    } else {
        try writer.write(Data("Hello, World!".utf8))
    }
    let metadata = try writer.close()
    print(metadata.contentLength)
} catch {
    try? writer.abort()
    throw error
}
```

Call `close()` to commit the file and get its metadata. `abort()` discards
buffered data and requests cleanup. Some services cannot abort a write once
data becomes visible. After either call succeeds, further calls throw
`OperatorError`.

## Read into a reusable buffer

Use `blockingReader` to process a file one chunk at a time. Process only the
bytes returned by each read and stop when a read into a nonempty buffer returns
zero.

```swift
let reader = try op.blockingReader(path)
var buffer = [UInt8](repeating: 0, count: 8192)
while true {
    let count = try buffer.withUnsafeMutableBytes { try reader.read(into: $0) }
    if count == 0 { break }
    print(buffer.prefix(count))
}
```

An archive reader can fetch chunks concurrently and require
the generation recorded in a catalog. On a service with
`readWithIfVersionMatch`, pass the saved version and length together.

```swift
let options = ReaderOptions(
    ifVersionMatch: savedGeneration, contentLengthHint: savedLength,
    concurrent: 2, chunk: 1_048_576, prefetch: 1
)
let archive = try op.blockingReader("archive.tar", options: options)
```

A positive `chunk` without `contentLengthHint` triggers a stat when opening
the reader. This stat carries the version and conditions and requires the
corresponding stat capabilities. A length hint skips that lookup. Use a
condition to guard against changes even when the length stays the same.

Use `seek(_:from:)` to move relative to `.start`, `.current`, or `.end`.
It returns the new byte position from the start of the file. Seeking from
`.end` may require a stat request to determine the file size.

```swift
// Read the last two bytes of the four-byte object from the quickstart.
let position = try reader.seek(-2, from: .end)
let count = try buffer.withUnsafeMutableBytes { try reader.read(into: $0) }
print(position, buffer.prefix(count))  // 2 [3, 4]
```

Opening, reading, and seeking can throw `OperatorError`. Release the reader when
you finish or stop early.

## Copy a file in steps

On services with `op.capability().copy`, use `blockingCopy(_:to:)` to copy a
file in one call or `blockingCopier(_:to:)` to advance the copy yourself.

```swift
let copier = try op.blockingCopier("report.csv", to: "archive/report.csv")
do {
    while let bytes = try copier.next() {
        print(bytes)
    }
} catch {
    try copier.abort()
    throw error
}
```

Each step reports a best-effort byte count, which can be zero. A service can
finish on the first call and return `nil` immediately. Call `abort()` if you
stop early or a step fails. Releasing the copier only frees its handle.

## Rename without replacing a destination

Use `ifNotExists: true` when a rename must leave an existing destination
untouched. Check `op.capability().renameWithIfNotExists` before using the
conditional form.

```swift
try op.blockingRename("report.csv", to: "archive/report.csv", ifNotExists: true)
```

`blockingRename` overwrites the destination by default. A conditional rename
throws `OperatorError` with `OPENDAL_CONDITION_NOT_MATCH` when the destination
already exists.

## List entries

Use `blockingLister` to open a nonrecursive listing. Use a trailing slash
for a named directory. Pass `options: .init(recursive: true)` to include
nested files on services that support recursive listing.

```swift
let lister = try op.blockingLister("logs/")
while let entry = try lister.next() {
    print(entry.path)
}
```

Opening the cursor and reading its next entry can both throw `OperatorError`.
After `next()` returns `nil` or throws, later calls return `nil`. You can break
out of the loop early. Releasing the cursor closes the listing, and entries
remain usable after releasing the cursor and operator.

## Delete an unchanged file

A cleanup job can inspect a file and delete it only if it still has the
identity returned by `blockingStat`. Pass the snapshot for the same path.

```swift
let path = "logs/yesterday.log"
let snapshot = try op.blockingStat(path)
let options = DeleteOptions(ifNotChanged: snapshot)
try op.blockingDelete(path, options: options)
```

OpenDAL uses the saved version on services with `deleteWithIfVersionMatch`
and otherwise uses a strong ETag when available. A changed file fails the
condition. When neither identity is available, the call fails without
deleting the file.

To delete a directory tree, pass `options: .init(recursive: true)` and a
path ending in `/`. The default is a single, nonrecursive delete.
`blockingPresignDelete` accepts the same options but rejects recursive
deletion. The service evaluates conditions when the signed request is used.

## Delete multiple paths

`blockingDeleter()` runs one backend task at a time. To let a log cleanup
job run up to four tasks concurrently, pass `concurrent: 4`.
Each task deletes one path or one batch on services that support batching.
Call the deleter's methods serially even when backend tasks run concurrently.

```swift
let deleter = try op.blockingDeleter(concurrent: 4)
try deleter.delete("logs/first.log")
try deleter.delete("logs/second.log")
try deleter.flush()
```

Each `delete` accepts its own `DeleteOptions` and can take effect immediately.
A failed condition can surface on submission or during `flush()`. Call `flush()` to finish
pending deletions before reusing or releasing the deleter. Releasing it
discards any paths still queued. Opening the deleter, submitting a path,
and flushing can each throw `OperatorError`.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for how to set up the development
environment and submit patches.

## License and Trademarks

Licensed under the Apache License, Version 2.0: http://www.apache.org/licenses/LICENSE-2.0

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or
trademarks of the Apache Software Foundation.
