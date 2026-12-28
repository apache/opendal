# Apache OpenDAL™ Dart Binding (WIP)

A Dart binding for [Apache OpenDAL](https://opendal.apache.org/): access S3,
GCS, Azure Blob, the local filesystem, and other services through one API.
Built on the Rust core via [flutter_rust_bridge](https://github.com/fzyzcjy/flutter_rust_bridge).

We release the OpenDAL Dart binding independently of the
[`opendal` crate](https://crates.io/crates/opendal) (Rust core). For updates
and compatibility, use the Dart binding version instead of the `opendal` crate
version.

## Useful Links

- **User guide**: [opendal.apache.org/docs/bindings/dart](https://opendal.apache.org/docs/bindings/dart)
- **Examples**: [`examples/`](./examples)
- **Services & configuration**: [opendal.apache.org/services](https://opendal.apache.org/services)
- **Source**: [`bindings/dart/`](https://github.com/apache/opendal/tree/main/bindings/dart)

## Installation

This binding is not yet published to pub.dev. Clone the OpenDAL repository
and open `bindings/dart/`. Build the native library before running Dart code.

```shell
cd rust
cargo build -r
cd ..
dart pub get
```

## Quickstart with S3

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For S3-compatible storage such as MinIO, use your provider's keys and set
`provider` and `endpoint` (or `provider` and `region` for regional providers).
For example, add `"provider": "minio"` and
`"endpoint": "https://minio.example.com"` to `map`. See
[Compatible providers](https://opendal.apache.org/services/s3#compatible-providers).

Save this as `quickstart.dart` in `bindings/dart/` and run
`dart run quickstart.dart` from that directory.

```dart
import 'dart:typed_data';

import 'package:opendal/opendal.dart';

Future<void> main() async {
  final storage = await Storage.fromUri(
    's3://my-bucket',
    map: {'region': 'us-east-1'},
  );
  final File = storage.initFile();
  final file = File("opendal-quickstart/hello.txt");

  await file.write(Uint8List.fromList("Hello, OpenDAL!".codeUnits));
  print(String.fromCharCodes(await file.read()));
  final meta = await file.stat();
  print(meta.contentLength);
}
```

Use only trusted URIs and options. The optional `map` overrides matching query
keys, ignoring ASCII case. All other query options still apply. For example,
`Storage.fromUri('s3://my-bucket?region=us-east-1')` also sets the region.

For a test without credentials, run `dart run examples/getting_started.dart`.
That example uses the built-in `memory` service.

The API mirrors `dart:io` — `Storage.initFile()` and `Storage.initDir()` return
factory functions that behave like `dart:io`'s `File` and `Directory`.

Every method has a blocking `*Sync` variant alongside the async `Future<T>` form.

See the [user guide](https://opendal.apache.org/docs/bindings/dart/getting-started/)
for more file and directory examples.

## Use OpenDAL in another project

The loader resolves library paths from the working directory. It first checks
the platform-specific target directory (for example,
`rust/target/aarch64-apple-darwin/release/`), then falls back to
`rust/target/release/`. For cross-compiled targets, build with
`--target <triple>` so the library is placed in the matching target directory.

To use the binding from another Dart project, add the checkout to that app's
`pubspec.yaml`. Adjust the path to match your checkout.

```yaml
dependencies:
  opendal:
    path: ../opendal/bindings/dart
```

Run `dart pub get` in the app. Copy the native library from the checkout into
the same relative path under the app's working directory. For a default build,
use `rust/target/release/` relative to `bindings/dart/` and the app respectively.
For a build with `--target <triple>`, use `rust/target/<triple>/release/`
for a target triple recognized by the loader.

## Contributing

Run tests after building the native library:

```shell
dart test
```

Update generated code when upgrading `flutter_rust_bridge`:

1. Install the matching `flutter_rust_bridge_codegen` version.
2. Update `flutter_rust_bridge` in both `pubspec.yaml` and `rust/Cargo.toml`.
3. Run `flutter_rust_bridge_codegen generate`.
4. Run `cargo build -r` from `rust/`.
5. Run `dart test` to verify.

The codegen version recorded in generated files, `lib/src/rust/frb_generated.dart`,
and `rust/src/frb_generated.rs` must all match. Version drift causes startup
or test failures.

## License and Trademarks

Licensed under the Apache License, Version 2.0: http://www.apache.org/licenses/LICENSE-2.0

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or
trademarks of the Apache Software Foundation.
