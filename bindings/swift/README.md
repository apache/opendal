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

Build and stage the C header and static library from the same checkout as the
Swift package. Run these commands from the repository root.

```shell
make -C bindings/swift build-c
```

The C library builds in debug mode by default. To build an optimized C library,
set `OPENDAL_C_PROFILE=release`.

```shell
make -C bindings/swift build-c OPENDAL_C_PROFILE=release
```

You can combine this option with `OPENDAL_FEATURES` to enable additional
services. SwiftPM's `-c release` selects the Swift build configuration
separately. If you already built your app, run `swift package clean` in the app
directory before rebuilding to link against the newly staged library.

The `test` target stages the C library before running the Swift tests.
Replace `build-c` with `test` in your build command and keep the same
`OPENDAL_C_PROFILE` and `OPENDAL_FEATURES` options. If switching builds,
first run `swift package clean` in `bindings/swift/OpenDAL`.

## Installation

Build the ABI 2 C library before using `op.capability()` and `op.hints()`.
For example, `op.capability().read` reports read support and
`op.hints().shared` reports shared backing storage. Capability limits are
`UInt64?` properties with `nil` for an unset limit. See the
[C ABI upgrade guide](../c/upgrade.md#opendal_capability-abi-change).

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

## Quickstart

```swift
import Foundation
import OpenDAL

// Create an operator backed by the in-memory service.
let op = try Operator(scheme: "memory")

// Write bytes to a path.
var data = Data([1, 2, 3, 4])
let metadata = try op.blockingWriteWithMetadata(&data, to: "/demo")
print(metadata.contentLength)

// Read them back.
let result = try op.blockingRead("/demo")
print(result)
```

`blockingWrite`, `blockingWriteWithMetadata`, and `blockingRead` throw
`OperatorError` on failure. `blockingWriteWithMetadata` returns metadata from
the write operation without issuing a separate stat request.

The default build includes only the Memory service. To enable S3, run the
following command from the repository root.

```shell
make -C bindings/swift build-c OPENDAL_FEATURES=opendal/services-s3
```

Then create an operator with the S3 scheme and options.

```swift
let op = try Operator(
    scheme: "s3",
    options: [
        "bucket": "my-bucket",
        "region": "us-east-1",
    ]
)
```

With signing credentials configured, use `blockingPresignRead` to let an HTTP
client read a file. The expiration interval is in seconds.

```swift
let request = try op.blockingPresignRead("reports/june.csv", expiresInSeconds: 300)
```

Send the returned `method` and `uri` with every field in `headers`. Each field
has a `name` and a raw `Data` value. Preserve repeated names and keep the signed
URI private. `blockingPresignWrite`, `blockingPresignStat`, and
`blockingPresignDelete` also return a `PresignedRequest`.
To sign a delete for a specific version, pass `options: DeleteOptions(version: "v2")`
to `blockingPresignDelete` on a service that supports versioned deletes.

See the [user guide](https://opendal.apache.org/docs/bindings/swift) for more
examples, and [Services](https://opendal.apache.org/services) for the full list
of backends and their configuration keys.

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
let reader = try op.blockingReader("/demo")
var buffer = [UInt8](repeating: 0, count: 8192)
while true {
    let count = try buffer.withUnsafeMutableBytes { try reader.read(into: $0) }
    if count == 0 { break }
    print(buffer.prefix(count))
}
```

Use `seek(_:from:)` to move relative to `.start`, `.current`, or `.end`.
It returns the new byte position from the start of the file. Seeking from
`.end` may require a stat request to determine the file size.

```swift
// Read the last two bytes of the four-byte demo file.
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

Use `RenameOptions.ifNotExists` when a rename must leave an existing destination
untouched. Check `op.capability().renameWithIfNotExists` before using the
conditional form.

```swift
var options = RenameOptions()
options.ifNotExists = true
try op.blockingRename("report.csv", to: "archive/report.csv", options: options)
```

The two-argument `blockingRename(_:to:)` method keeps the default overwrite
behavior. A conditional rename throws `OperatorError` with
`OPENDAL_CONDITION_NOT_MATCH` when the destination already exists.

## List entries

Use `blockingLister` to open a nonrecursive listing. Use a trailing slash
for a named directory.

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

## Delete a directory recursively

Pass `DeleteOptions` to `blockingDelete` or to individual calls on a
`BlockingDeleter`. Include the trailing slash to keep similarly named paths
such as `logs/old-backup/` outside the deletion.

```swift
if op.capability().deleteWithRecursive {
    let options = DeleteOptions(recursive: true)
    try op.blockingDelete("logs/old/", options: options)

    let deleter = try op.blockingDeleter()
    try deleter.delete("logs/expired/", options: options)
    try deleter.delete("logs/debug.log")
    try deleter.flush()
}
```

`version` selects a stored version. To guard a delete against concurrent
changes, pass `ifNotChanged` with metadata from `blockingStat` for that path.
The metadata must contain a version or a strong ETag, and the service must
support the corresponding condition.

## Delete multiple paths

`blockingDeleter()` runs one backend task at a time. To let a log cleanup
job run up to four tasks concurrently, pass `DeleterOptions(concurrent: 4)`.
Each task deletes one path or one batch on services that support batching.
Call the deleter's methods serially even when backend tasks run concurrently.

```swift
let deleter = try op.blockingDeleter(options: DeleterOptions(concurrent: 4))
try deleter.delete("logs/first.log")
try deleter.delete("logs/second.log")
try deleter.flush()
```

Each `delete(_:)` can take effect immediately. Call `flush()` to finish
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
