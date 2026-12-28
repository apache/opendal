---
title: Getting started
sidebar_label: Getting started
description: Build and run your first OpenDAL program in Dart — write a file and read it back.
---

# Getting started

## Prerequisites

Install Git, Rust, and Dart (3.9.2 or later in the 3.x series). Clone OpenDAL
and build the native library before running Dart code.

```shell
git clone https://github.com/apache/opendal.git
cd opendal/bindings/dart/rust
cargo build -r
cd ..
dart pub get
```

## Write and read an S3 object

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For S3-compatible storage such as MinIO, use your provider's keys and set
`provider` and `endpoint` (or `provider` and `region` for regional providers).
For example, add `"provider": "minio"` and
`"endpoint": "https://minio.example.com"` to `map`. See
[Compatible providers](/services/s3/#compatible-providers).

Save this as `quickstart.dart` in `bindings/dart/` and run
`dart run quickstart.dart` from that directory.

```dart
import 'dart:typed_data';

import 'package:opendal/opendal.dart';

Future<void> main() async {
  final storage = await Storage.init(
    schemeStr: "s3",
    map: {"bucket": "my-bucket", "region": "us-east-1"},
  );
  final File = storage.initFile();
  final file = File("opendal-quickstart/hello.txt");

  await file.write(Uint8List.fromList("Hello, OpenDAL!".codeUnits));
  print(String.fromCharCodes(await file.read()));
  final meta = await file.stat();
  print(meta.contentLength);
}
```

For a default Cargo build, `Storage.init()` loads the native library from
`rust/target/release/` relative to the working directory.

<details>
<summary>Test without credentials using the built-in <code>memory</code> service</summary>

Run `dart run examples/getting_started.dart` from `bindings/dart/`.

```dart file=bindings/dart/examples/getting_started.dart region=quickstart
```

</details>

`read()` returns `Uint8List`. `write()` takes `Uint8List`. Convert a plain
`List<int>` with `Uint8List.fromList(list)`.

`meta.contentLength` is a `BigInt?`. Use `?.toInt()` or `?.toString()`
to convert a non-null length.

## Use the local filesystem

To store files on disk, replace the `Storage.init` call with the following
and set `root` to a writable directory. See [Services](/services) for other
schemes and options.

```dart
final storage = await Storage.init(schemeStr: "fs", map: {"root": "/tmp/opendal"});
```

## Sync variants

Once you have initialized storage, you can also use blocking methods on
the files returned by the same factory.

```dart
final file = File("sync.txt");

file.writeSync(Uint8List.fromList([1, 2, 3]));
final data = file.readSync();
print(data); // [1, 2, 3]
```

## Working with directories

Reuse the same `Storage` for files and directories that use the same service
and configuration. `storage.initDir()` returns a factory for `Directory` objects.

```dart
final Directory = storage.initDir();

final dir = Directory("my-dir/");
await dir.create();
print(await dir.exists()); // true

final dirMeta = await dir.stat();
print("isDirectory: ${dirMeta.isDirectory}"); // true
```
