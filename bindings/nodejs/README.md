# Apache OpenDAL™ Node.js Binding

[![](https://img.shields.io/badge/status-released-blue)](https://www.npmjs.com/package/opendal)
[![npm](https://img.shields.io/npm/v/opendal.svg?logo=npm)](https://www.npmjs.com/package/opendal)
[![Website](https://img.shields.io/badge/opendal-OpenDAL_Website-red?logo=Apache&logoColor=red)](https://opendal.apache.org/docs/nodejs/)

![OpenDAL Architecture](https://opendal.apache.org/img/architectural.png)

A native Node.js binding for Apache OpenDAL: access S3, GCS, Azure Blob, the local filesystem, and other storage services through one API.

We release the OpenDAL Node.js binding independently of the
[`opendal` crate](https://crates.io/crates/opendal) (Rust core). For updates
and compatibility, use the Node.js binding version instead of the `opendal`
crate version.

## Useful Links

- [User guide](https://opendal.apache.org/docs/bindings/nodejs)
- [API documentation](https://opendal.apache.org/docs/nodejs/)
- [Services & configuration](https://opendal.apache.org/services)
- [Upgrade Guide](./upgrade.md)

## Installation

```shell
npm install opendal
```

## Build with additional services

The npm native packages enable `services-all` on Linux and macOS and
`default` on Windows. Both groups are listed in the binding's
[Cargo.toml](https://github.com/apache/opendal/blob/main/bindings/nodejs/Cargo.toml).

To add FTP to the Linux or macOS release service set, run these commands
from `bindings/nodejs` in a POSIX shell:

```shell
pnpm install --frozen-lockfile
NAPI_FEATURES=services-all,services-ftp pnpm build
```

On Windows, set `$env:NAPI_FEATURES = "services-ftp"` in PowerShell before
running `pnpm build` to add FTP to the default services.

Layers such as `RetryLayer` and `ThrottleLayer` are built in. Exposing a
new Rust layer requires Node.js binding code.

## Quickstart

Each `memory://` operator starts with an empty, private store. Reuse the operator
within a test to share data without credentials or mocks.

```javascript
import { Operator } from "opendal";

async function main() {
  const op = Operator.fromUri("memory://");

  await op.write("hello.txt", "Hello, World!");

  const bs = await op.read("hello.txt"); // returns a Buffer
  console.log(new TextDecoder().decode(bs));

  const meta = await op.stat("hello.txt");
  console.log(`size = ${meta.contentLength} bytes`);

  await op.delete("hello.txt");
}

main();
```

To use S3, replace `memory://` with a trusted URI such as
`s3://my-bucket/reports?region=us-west-2` and configure credentials separately.

Most operations also have blocking variants such as `readSync` and `writeSync`.
`presignRead`, `presignWrite`, `presignStat`, and `presignDelete` return promises only.
For configuring backends, streaming, layers (retry, timeout, logging, throttle,
concurrency limits), presigned URLs, and Next.js usage, see the full
[user guide](https://opendal.apache.org/docs/bindings/nodejs).

## Byte views

`write`, `writeSync` and both writers accept strings and `Uint8Array` views,
including Node.js `Buffer`s. They copy the selected bytes before returning.
Both readers can fill a `Uint8Array` view. Keep the destination and its backing
storage available exclusively to the read until it completes.

## Incremental listing

```javascript
const lister = await op.lister("reports/");
for await (const entry of lister) {
  console.log(entry.path());
}
```

Use `for (const entry of op.listerSync("reports/"))` for blocking iteration.
Both loops share the cursor with `next()`. After a `break`, resume with another
loop or call `next()` to get the next entry. At the end, `next()` still returns
`null` (a promise resolving to `null` for the asynchronous lister).

## Incremental deletion

Use a deleter when paths arrive incrementally. Pass per-path conditions or a
version as the second argument to `delete()`, just as for `op.delete()`.

```javascript
const deleter = await op.deleter({ concurrent: 4 });
for await (const path of paths) {
  await deleter.delete(path);
}
await deleter.close();
```

Await each call in order. A successful `delete()` accepts a path. Only
`close()` confirms completion of all accepted deletions. Errors can surface
at either step and earlier deletions may already have taken effect.
Use `op.deleterSync()` for the same sequence without promises.

## Web Streams

On runtimes with global Web Streams, pipe bytes directly between storage and
Web APIs such as `Response`:

```javascript
const { signal } = new AbortController();
const reader = await op.reader("source.txt");
const response = new Response(reader.createReadableStream());
const writer = await op.writer("copy.txt");
await response.body.pipeTo(writer.createWritableStream(), { signal });
```

Use each handle exclusively through its stream. The readable stream pulls up
to 64 KiB at a time and closes the reader on EOF, cancellation or error. The
writable stream accepts `Uint8Array` chunks, including Node.js buffers. Keep
each chunk unchanged until its write settles. The stream waits for each
write and commits on close. Await `pipeTo()` to observe commit failures.

Aborting the pipe waits for in-flight writes and attempts to abort the upload.
Write and commit failures also trigger cleanup and preserve the original error.
An abort cannot undo a successful commit or guarantee removal of partial data.

## Resource disposal

On runtimes with explicit resource management, use `await using` for readers,
listers and writers, and `using` for their blocking counterparts.

```javascript
await using writer = await op.writer("report.txt");
await writer.write("complete report");
await writer.close();
```

Disposing a reader or lister closes its cursor and interrupts pending I/O.
Disposing an unfinished writer attempts to abort it. Always await each write
and explicitly close the writer to commit. Cleanup depends on the service and
may leave partial data. On older runtimes, call `close()` on readers and
listers, and `dispose()` on writers in a `finally` block.

## Contributing

- Start with the [Contributing Guide](CONTRIBUTING.md).
- Submit [Issues](https://github.com/apache/opendal/issues/new) for bug reports or feature requests.
- Ask questions in the [Discussions](https://github.com/apache/opendal/discussions/new?category=q-a).
- Talk to the community on [Discord](https://opendal.apache.org/discord).

## License and Trademarks

Licensed under the Apache License, Version 2.0: http://www.apache.org/licenses/LICENSE-2.0

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or trademarks of the Apache Software Foundation.

### Third-party software

Compiled distributions include the following Mozilla Public License 2.0
components. Their source code is available from the linked project pages:

- `colored` 3.1.1 ([source](https://crates.io/crates/colored/3.1.1), [homepage](https://github.com/mackwic/colored)), licensed under MPL-2.0.
- `option-ext` 0.2.0 ([source](https://crates.io/crates/option-ext/0.2.0), [homepage](https://github.com/soc/option-ext)), licensed under MPL-2.0.
- `persy` 1.8.1 ([source](https://crates.io/crates/persy/1.8.1), [homepage](https://persy.rs)), licensed under MPL-2.0.

The distribution includes the MPL-2.0 text in `LICENSE-MPL-2.0.txt`.
