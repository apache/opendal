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
OPENDAL_TEST=s3 dub build -b release
```

`OPENDAL_TEST` adds a service to the C library’s defaults. The explicit S3
setting is optional in this checkout, which includes `memory`, S3, and
Cloudflare R2 by default.
At runtime, pass the scheme to `Operator` and its settings to `OperatorOptions`.

## Quickstart with S3

From `bindings/d/`, copy the example project to a sibling directory so its
relative dependency still points to the binding.

```shell
cp -R examples/getting-started examples/quickstart
cd examples/quickstart
```

Replace the copy of `source/app.d` with the example below and run
`OPENDAL_TEST=s3 dub run -b release`.

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For S3-compatible storage such as MinIO, use your provider's keys, region,
and S3 API URL. For example, add
`options.set("endpoint", "https://minio.example.com");` before creating the operator.

```d
import opendal;
import std.stdio : writeln;

void main() @safe
{
    auto options = new OperatorOptions();
    options.set("bucket", "my-bucket");
    options.set("region", "us-east-1");
    auto op = Operator("s3", options);

    string path = "opendal-quickstart/hello.txt";
    op.write(path, cast(ubyte[]) "Hello, OpenDAL!".dup);
    ubyte[] result = op.read(path);
    writeln("read ", result.length, " bytes");
    auto meta = op.stat(path);
    writeln("size = ", meta.contentLength(), " bytes");
}
```

For a test without credentials, run `OPENDAL_TEST=memory dub test`.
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
