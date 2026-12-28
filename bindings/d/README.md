# Apache OpenDAL™ D Binding

[![Status: unreleased](https://img.shields.io/badge/status-unreleased-red)](https://opendal.apache.org/docs/bindings/d)

An early-stage D binding for [Apache OpenDAL](https://opendal.apache.org), built
on top of the C binding. Access S3, the local filesystem, and
[other storage services](https://opendal.apache.org/services) through one API.

**User guide**: https://opendal.apache.org/docs/bindings/d

## Build

Requirements:

- A [D compiler](https://dlang.org/download) and DUB
- Rust and Cargo (to build the underlying C library)

From `bindings/d/`, build the binding.

```shell
dub build -b release
```

This checkout includes `memory` and `services-s3` (covering S3, Cloudflare R2,
OCI, and Supabase) by default.
`OPENDAL_TEST` enables an additional service when building the C library.

## Quickstart with S3

Use a test bucket and an unused prefix. The example writes, reads, inspects,
and deletes `hello.txt` under that prefix, overwriting any existing object.
Replace `my-bucket`, `opendal-quickstart`, and `us-east-1` with your values.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.
Only use trusted URIs because they can select a storage endpoint. Keep
credentials out of URIs and command-line arguments.

From `bindings/d/`, run the [example](examples/getting-started/source/app.d) with a storage URI.

```shell
cd examples/getting-started
dub run -b release -- 's3://{{BUCKET_esw21l6r}}/opendal-quickstart/?region=us-east-1'
```

Run `dub run -b release` without arguments to try the same code in memory
without credentials.

`Operator.fromUri` accepts optional `OperatorOptions`. Explicit options
override matching URI query keys. For MinIO, use your server's keys,
endpoint and signing region.

```d
auto options = new OperatorOptions();
options.set("region", "us-east-1");
options.set("endpoint", "https://minio.example.com");
auto op = Operator.fromUri("s3://{{BUCKET_esw21l6r}}/opendal-quickstart/", options);
```

Bindings built with the upcoming Rust 0.61 also support the `provider` option.
See [Compatible providers](https://opendal.apache.org/services/s3#compatible-providers).

From `bindings/d/`, run `dub test` to test the memory service.
To exercise local storage, run `OPENDAL_TEST=fs OPENDAL_FS_ROOT=/tmp/test dub test`.

See the [user guide](https://opendal.apache.org/docs/bindings/d) for a
full example and API reference.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for setup, build, and test instructions.
All contributions are welcome — this binding is at an early stage and there is
plenty of room to help.

## License and Trademarks

Licensed under the Apache License, Version 2.0:
http://www.apache.org/licenses/LICENSE-2.0

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or
trademarks of the Apache Software Foundation.
