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

## Quickstart

Use an existing S3 bucket and replace `my-bucket` and `us-west-2` with its
name and region. OpenDAL automatically loads credentials from
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` (also set `AWS_SESSION_TOKEN`
for temporary credentials) or from an IAM role attached to your EC2 instance.

Choose a prefix where you can write and read objects. The example creates or
overwrites `reports/hello.txt` and prints `Hello from OpenDAL!`.

Save this as `example.mjs` and run `node example.mjs`.

```javascript
import { Operator } from "opendal";

const op = Operator.fromUri("s3://my-bucket/reports?region=us-west-2");
await op.write("hello.txt", "Hello from OpenDAL!");
console.log((await op.read("hello.txt")).toString("utf8"));
```

For Cloudflare R2, use the `r2` scheme and replace `ACCOUNT_ID` and `my-bucket`
with your account ID and bucket name. Set `R2_ACCESS_KEY_ID` and
`R2_SECRET_ACCESS_KEY` to your
[R2 S3 credentials](https://developers.cloudflare.com/r2/api/tokens/).
Replace the operator definition above and keep the same write and read calls.

```javascript
const op = Operator.fromUri("r2://my-bucket/reports", {
  account_id: "ACCOUNT_ID",
  access_key_id: process.env.R2_ACCESS_KEY_ID,
  secret_access_key: process.env.R2_SECRET_ACCESS_KEY,
});
```

For MinIO, use `s3` with your server's access keys, `endpoint` (for example,
`https://minio.example.com`) and signing `region` (often `us-east-1`). Keep the
bucket name out of the endpoint.

Bindings built with the upcoming Rust 0.61 also support the `provider` option.
See [Compatible providers](https://opendal.apache.org/services/s3#compatible-providers).

For tests, use `Operator.fromUri("memory://")` and reuse the
same operator to share data without credentials.

Most operations also have blocking variants such as `readSync` and `writeSync`.
`presignRead`, `presignWrite`, `presignStat`, and `presignDelete` return promises only.
For configuring backends, streaming, layers (retry, timeout, logging, throttle,
concurrency limits), presigned URLs, and Next.js usage, see the full
[user guide](https://opendal.apache.org/docs/bindings/nodejs).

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

## Byte views

`write`, `writeSync` and both writers accept strings and `Uint8Array` views,
including Node.js `Buffer`s. They copy the selected bytes before returning.
Both readers can fill a `Uint8Array` view. Keep the destination and its backing
storage available exclusively to the read until it completes.

Pass precomputed checksum bytes as a `Uint8Array` or `Buffer` in
`checksum.value` for writes and `presignWrite`. Checksums returned in metadata
still contain a `Buffer`.

## Web Streams

With npm `opendal@0.50.0`, use `Readable.toWeb()` and `Writable.toWeb()` to
connect OpenDAL's Node.js streams to Web APIs such as `Response` and `pipeTo()`.

```javascript
import { Readable, Writable } from "node:stream";

const reader = await op.reader("hello.txt");
const writer = await op.writer("copy.txt");
await Readable.toWeb(reader.createReadStream()).pipeTo(
  Writable.toWeb(writer.createWriteStream()),
);
```

Build the binding from `main` to use `createReadableStream()` and
`createWritableStream()` directly. Both adapters use `Uint8Array` chunks.

```javascript
const reader = await op.reader("hello.txt");
const writer = await op.writer("copy.txt");
await reader.createReadableStream().pipeTo(writer.createWritableStream());
```

The stream reads on demand from the reader's current cursor. Cancelling stops
further reads, but a pending read can still advance the cursor.

By default, `pipeTo()` closes the destination and waits for the write to
commit. Aborting the stream or failing a write or close triggers an abort
attempt. Some services can leave partial data. When writing chunks manually,
keep each chunk unchanged until its write promise settles.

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

## Explicit resource management

On runtimes with explicit resource management, use `await using` for readers,
writers and listers, or `using` for their blocking counterparts.

```javascript
async function upload(op, path, source) {
  await using writer = await op.writer(path);
  for await (const chunk of source) {
    await writer.write(chunk);
  }
  await writer.close();
}
```

Call `close()` to commit. On scope exit, the writer discards uncommitted
local buffers without contacting the service, even if `close()` failed.
Call `abort()` before leaving the scope to request cleanup of an unfinished
upload. You can retry a failed abort while the writer is still in scope.
Services that write directly to the destination may leave partial data.
After disposal, `write()` and `close()` fail with code `Cancelled` and
`abort()` does nothing.

Disposing an async reader calls `close()` and cancels pending reads.
Later reads on either kind of disposed reader fail with code `Cancelled`.
Disposing a lister releases its cursor and makes `next()` return `null`.
Repeated disposal is safe. Async writers and listers wait for active I/O.
Await each operation before leaving the scope.

## Incremental deletion

Use `op.deleter()` when paths arrive over time or need different
`DeleteOptions`. Use `op.deleterSync()` for blocking calls.

```javascript
const deleter = await op.deleter({ concurrent: 4 });
for await (const path of paths) {
  await deleter.delete(path);
}
await deleter.close();
```

Await each call in order. `concurrent` limits backend tasks. A successful
`delete()` accepts a path, and `close()` waits for all accepted deletions.
Either call can report an error. With `concurrent` greater than one, calling
`close()` again can retry failed deletions. Completed deletions are not rolled back.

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
