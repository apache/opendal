---
title: Common tasks
sidebar_label: Common tasks
description: Task-oriented recipes for OpenDAL in Node.js — read, write, stream, list, delete, copy, rename, and presign.
---

# Common tasks

These recipes assume an `op` built as in
the [S3 example](./01-overview.md#amazon-s3). For full signatures, see the
[API reference](https://opendal.apache.org/docs/nodejs/).

A few conventions used throughout:

- Paths are relative to the operator's root; a trailing `/` means a directory
  (`logs/app/` is a directory, `logs/app` is a file).
- `read` returns a `Buffer`; `write` takes a `string` or a `Buffer`.
- Most operations have blocking variants such as `readSync` and `writeSync`.
  The `presign*` methods return promises only.

## Read a whole file

```javascript
const bs = await op.read("path/to/file");   // Buffer
const text = bs.toString();
```

## Read part of a file

Pass an `offset` and `size` (both `bigint`):

```javascript
const bs = await op.read("path/to/file", { offset: 0n, size: 1024n });
```

## Stream a large file

Use `pipeline` to stream a Node.js `Readable` to disk without buffering the
whole file in memory. Writing directly to the destination can truncate an
existing file or leave a partial download if the transfer fails.

Create a temporary directory in the destination's parent so the download
stays on the same filesystem. Rename the file only after `pipeline` finishes
and closes the output stream.

```javascript
import { createWriteStream } from "node:fs";
import { mkdtemp, rename, rm } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { pipeline } from "node:stream/promises";

const destination = resolve("download.bin");
const reader = await op.reader("big.bin");
const dir = await mkdtemp(join(dirname(destination), ".download-"));
const temp = join(dir, "big.bin");
try {
  await pipeline(
    reader.createReadStream(),
    createWriteStream(temp, { flags: "wx", mode: 0o600 }),
  );
  await rename(temp, destination);
} finally {
  await rm(dir, { recursive: true }).catch((err) => console.warn(err));
}
```

Allow enough disk space for the whole download alongside the existing file.
On success, the new file replaces the old one with its own permissions.

## Stream a download in Next.js

Use the Node.js runtime for an App Router Route Handler. In Next.js 15
and later, add `opendal` to `serverExternalPackages` in `next.config.mjs`
so Node.js loads the native addon directly.

```javascript
export default {
  serverExternalPackages: ["opendal"],
};
```

With npm `opendal@0.50.0`, convert the reader's Node.js stream using
`Readable.toWeb()` before passing it to `Response`.

For example, put a public file at `downloads/report.csv` under your project
root and create `app/api/report/route.js`.

```javascript
import { Operator } from "opendal";
import { Readable } from "node:stream";

export const runtime = "nodejs";

export async function GET() {
  const op = new Operator("fs", { root: process.cwd() });
  const reader = await op.reader("downloads/report.csv");
  return new Response(Readable.toWeb(reader.createReadStream()), {
    headers: { "Content-Type": "text/csv" },
  });
}
```

With a binding built from `main`, you can pass `reader.createReadableStream()`
directly to `Response`. Cancelling that stream stops further reads. A pending
read can still advance the reader's cursor.

Make sure your deployment includes the file. For a direct browser upload,
authorize the destination in a server-side handler, call
[`presignWrite`](#generate-a-presigned-url) on a service that supports it,
and return the short-lived request with `Response.json(upload)`. The browser
sends the file to `upload.url` with the returned method and headers. Configure
storage CORS to allow your origin, method, and headers.

## Write a whole file

```javascript
await op.write("path/to/file", "Hello, World!");
await op.write("path/to/file", Buffer.from([0, 1, 2, 3]));
```

Pass write options as a third argument, for example a content type:

```javascript
await op.write("path/to/file", data, { contentType: "application/json" });
```

## Stream a large upload

Pipe the local file into the writer's `Writable` stream. Wait for `pipeline` to
resolve before treating the upload as successful. The stream can emit `close`
even when the upload fails.

```javascript
import { pipeline } from "node:stream/promises";
import { createReadStream } from "node:fs";

const writer = await op.writer("big.bin");
const ws = writer.createWriteStream();
await pipeline(createReadStream("/tmp/big.bin"), ws);
```

By default, when the stream is destroyed, it waits for pending I/O and tries
to abort any uncommitted upload. Depending on the service, partial data may
remain at the destination.

For a Web Stream such as a Fetch response body, use `Writable.toWeb()` with
the writer's Node.js stream. By default, `pipeTo()` closes the destination
and waits for the upload to commit.

```javascript
import { Writable } from "node:stream";

if (!response.ok || !response.body) throw new Error("Download failed");
const writer = await op.writer("big.bin");
await response.body.pipeTo(Writable.toWeb(writer.createWriteStream()));
```

With a binding built from `main`, you can pass `writer.createWritableStream()`
directly to `pipeTo()`. If the source fails or the writer fails to write or
close, that stream attempts to abort the upload.

## Upload concurrently

Use an S3 operator with your bucket, region, and AWS credentials.
Set `chunk` to split a single 32 MiB buffer into four 8 MiB parts.
`concurrent` limits how many parts can upload in parallel. On S3,
setting only the concurrency limit sends this buffer in a single PUT.

```javascript
const chunk = 8 * 1024 * 1024;
const data = Buffer.alloc(4 * chunk);
await op.write("big.bin", data, { chunk: BigInt(chunk), concurrent: 4 });
```

## Check existence and metadata

```javascript
if (await op.exists("path/to/file")) {
  const meta = await op.stat("path/to/file");
  console.log(meta.contentLength, meta.isDirectory());
}
```

`Metadata` exposes getters like `contentLength`, `contentType`, `etag`, and
`lastModified`, plus `isFile()` and `isDirectory()`.

## List a directory

`list` returns an array of entries under a path. The path must end with `/`:

```javascript
const entries = await op.list("dir/");
for (const entry of entries) {
  console.log(entry.path(), entry.metadata().isFile());
}
```

For large directories, stream entries with a lister instead of collecting them
into an array:

```javascript
const lister = await op.lister("dir/");
let entry;
while ((entry = await lister.next()) !== null) {
  console.log(entry.path());
}
```

## Walk a tree recursively

```javascript
const entries = await op.list("dir/", { recursive: true });
```

`op.lister("dir/", { recursive: true })` gives the streaming equivalent.

## Delete a file or a whole tree

```javascript
await op.delete("path/to/file");      // single path; succeeds even if missing
await op.remove(["a.txt", "b.txt"]);  // a batch of paths
await op.delete("a/", { recursive: true });
```

`delete` succeeds even if the path does not exist.

Recursive deletion of `"a"` removes the exact entry and the entire `"a/"` tree.
Use `"a/"` to keep a coexisting file `"a"`. Both forms preserve `"ab/"`.

## Create a directory

```javascript
await op.createDir("path/to/dir/");   // the trailing slash is optional
```

## Copy and rename

```javascript
await op.copy("from.txt", "to.txt");
await op.rename("old.txt", "new.txt");
```

Both require a service that supports them; see
[capability checks](./05-production.md#capability-checks).

## Generate a presigned URL

Give a third party temporary access to an object without sharing your
credentials. In npm version 0.50.0, `presignRead`, `presignWrite`, `presignStat`,
and `presignDelete` take two arguments, the path and the lifetime in seconds.

```javascript
const req = await op.presignRead("reports/latest", 3600);
```

### Request options in source builds

Build from `main` to pass an optional third argument with the corresponding
operation's request options. On services that support response header overrides,
you can suggest a download filename without changing the stored object:

```javascript
const req = await op.presignRead("reports/latest", 3600, {
  contentDisposition: 'attachment; filename="report.csv"',
});
```

Support varies by service. Local transfer settings such as `chunk` and
`concurrent` do not apply. Presigned requests cannot use a read `limit`,
append data, set the object's expiration, or delete recursively.

Send the returned method and headers along with the URL. For example, to
upload a CSV file:

```javascript
const upload = await op.presignWrite("reports/latest", 3600, {
  contentType: "text/csv",
});
await fetch(upload.url, {
  method: upload.method,
  headers: upload.headers,
  body: csv,
});
```
