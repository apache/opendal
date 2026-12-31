---
title: Common tasks
sidebar_label: Common tasks
description: Task-oriented recipes for OpenDAL in Java — read, write, stream, list, delete, copy, and presign.
---

# Common tasks

Recipes for the things you actually do with storage. Each works on every
service. They assume an `Operator op` built as in
the [S3 example](./01-overview.md#amazon-s3). For full signatures, see the
[API reference](https://opendal.apache.org/docs/java/).

A few conventions used throughout:

- Paths are relative to the operator's root; a trailing `/` means a directory
  (`logs/app/` is a directory, `logs/app` is a file).
- `read` returns `byte[]`; `write` takes a `String` or `byte[]`.
- The synchronous `Operator` is shown here. `AsyncOperator` mirrors these verbs,
  returning a `CompletableFuture` from each call.

## Read a whole file

```java
byte[] data = op.read("path/to/file");
String text = new String(data);
```

## Read part of a file

`read(path, offset, length)` reads a range:

```java
byte[] data = op.read("path/to/file", 0, 1024);
```

Pass `ReadOptions` to `op.read(path, options)` or
`op.createInputStream(path, options)` to configure a single read. Async reads accept
the same options:

```java
import org.apache.opendal.ReadOptions;

ReadOptions options = ReadOptions.builder()
        .offset(1024)
        .length(4096)
        .ifMatch("\"etag\"")
        .chunk(2048)
        .concurrent(2)
        .build();
byte[] data = op.read("path/to/file", options);
```

`ReadOptions` supports the version and condition fields described below for
`ReaderOptions`. Use `chunk` to set the size of each read request and
`concurrent` to limit parallel requests.

`contentLengthHint` specifies the total object size in bytes, not the length of
the requested range. It can avoid a metadata request when OpenDAL needs the
object length to plan a read. An incorrect hint may cause incomplete reads or
errors.

For repeated reads from the same file, create an `OperatorReader`. It uses a
Rust core reader and lets each call select an independent byte range:

```java
import org.apache.opendal.OperatorReader;
import org.apache.opendal.ReaderOptions;

ReaderOptions options = ReaderOptions.builder()
        .chunk(8 * 1024 * 1024L)
        .concurrent(4)
        .prefetch(2)
        .build();
try (OperatorReader reader = op.createReader("path/to/file", options)) {
    byte[] first = reader.read(0, 1024);
    byte[] next = reader.read(1024, 1024);
}
```

A positive `chunk` enables internal range requests, and `concurrent` limits
how many run in parallel. Setting `concurrent` alone keeps unchunked streaming.

During concurrent chunked reads, `prefetch` lets up to that many finished
reads free slots for additional requests before OpenDAL collects their
results. The default, `0`, disables these extra slots. Reads already
submitted can still finish and wait to be collected. Serial reads collect
each result before starting the next read. Higher values can increase memory
use.

A reader does not snapshot the file, so subsequent reads may observe changes.

`ReaderOptions` also supports `version`, `ifMatch`, `ifNoneMatch`,
`ifVersionMatch`, `ifVersionNotMatch`, `ifModifiedSince`, and
`ifUnmodifiedSince`. The time conditions accept `java.time.Instant`.
Version selection and conditions require service support. Unsupported options
fail with `Unsupported`; a failed condition on an existing file fails with
`ConditionNotMatch`. Conditions apply to all requests through the reader,
including its streams. Errors may surface when creating the reader
or while reading from it.

## Stream a large file

Don't load gigabytes into memory — read through an `InputStream` in chunks:

```java
import java.io.InputStream;

try (InputStream in = op.createInputStream("big.bin")) {
    byte[] buffer = new byte[8192];
    int n;
    while ((n = in.read(buffer)) != -1) {
        // process buffer[0..n]
    }
}
```

For a configured reader, use `reader.createInputStream()` for the whole file
or `reader.createInputStream(offset, length)` for a range. A length of `-1`
reads to the end; zero selects an empty range. Each stream has its own cursor.
Close each reader and stream separately: closing a reader does not close its
streams, and closing the operator does not close its readers.

## Write a whole file

```java
op.write("path/to/file", "Hello, World!");
op.write("path/to/file", new byte[] {0, 1, 2, 3});
```

## Stream a large upload

Write incrementally through an `OutputStream`; closing it commits the upload:

```java
import java.io.OutputStream;

try (OutputStream out = op.createOutputStream("big.bin")) {
    out.write(firstChunk);
    out.write(secondChunk);
}
```

When copying from an input stream, a source failure still leaves the output
stream open. Try-with-resources then closes it and can commit the prefix
already written. To abandon the upload, catch the failure inside the resource
block and call `OperatorOutputStream.abort()` before automatic close. Keep the
original failure, including unchecked cancellation exceptions, and attach any
abort failure as a suppressed exception. This example uses `transferTo` from
JDK 9.

```java
import java.io.InputStream;
import java.nio.file.Files;
import org.apache.opendal.OperatorOutputStream;

try (InputStream in = Files.newInputStream(source);
        OperatorOutputStream out = op.createOutputStream("big.bin")) {
    try {
        in.transferTo(out);
    } catch (Throwable failure) {
        try {
            out.abort();
        } catch (Throwable cleanupFailure) {
            if (cleanupFailure != failure) {
                failure.addSuppressed(cleanupFailure);
            }
        }
        throw failure;
    }
}
```

`abort()` discards Java-side buffered bytes and asks the storage backend to
clean up the unfinished write. The stream closes even if cleanup fails, so
automatic `close()` never commits after abort. Inspect suppressed exceptions
for cleanup failures. Cleanup depends on the backend and can leave already
visible data in place. Restoring a previous object requires backend-specific
support.

## Check metadata

```java
import org.apache.opendal.Metadata;

Metadata meta = op.stat("path/to/file");
System.out.println(meta.getContentLength() + " bytes, dir = " + meta.isDir());
```

## List a directory

`list` returns the entries under a path:

```java
import org.apache.opendal.Entry;

for (Entry entry : op.list("dir/")) {
    System.out.println(entry.getPath() + " " + entry.getMetadata().getMode());
}
```

## List entries incrementally

`Operator.list` and `AsyncOperator.list` collect the full result. With a source build,
use `Operator.createLister("dir/")` for a blocking iterator, or pass the same
`ListOptions` as for `list`. For example, print up to ten paths from a tree.

```java
import org.apache.opendal.ListOptions;
import org.apache.opendal.OperatorLister;

ListOptions options = ListOptions.builder().recursive(true).limit(100).build();
try (OperatorLister lister = op.createLister("dir/", options)) {
    for (int i = 0; i < 10 && lister.hasNext(); i++) {
        System.out.println(lister.next().getPath());
    }
}
```

The loop sets the total cap. `limit` hints at the page size and services may
ignore it. The iterator buffers one Java entry, so repeated `hasNext()` calls
leave the same entry ready for `next()`. The service may buffer more entries.
Closing the lister stops further pulls. Close it even after reaching the end,
independently of the operator that created it. Closing the operator leaves the
lister usable.

## Walk a tree recursively

Pass a `ListOptions` with `recursive(true)`:

```java
import org.apache.opendal.Entry;
import org.apache.opendal.ListOptions;

ListOptions options = ListOptions.builder().recursive(true).build();
for (Entry entry : op.list("dir/", options)) {
    System.out.println(entry.getPath());
}
```

## Delete a file or a whole tree

```java
import org.apache.opendal.DeleteOptions;

op.delete("path/to/file");   // single path; succeeds even if missing
op.delete("a/", DeleteOptions.builder().recursive(true).build());
```

Both `Operator` and `AsyncOperator` accept `DeleteOptions`. Use the builder to
select a stored version or set conditions based on the current file's ETag,
version, or previously returned metadata. Option support depends on the service.
A failed condition returns `ConditionNotMatch` and an unsupported option returns
`Unsupported`.

Recursive deletion of `"a"` removes the exact entry and the entire `"a/"` tree.
Use `"a/"` to keep a coexisting file `"a"`. Both forms preserve `"ab/"`.

## Restore a file

On services with `op.info.capability.restore`, `op.restore("report.csv")`
recovers the latest deletion. It succeeds if the file is already live.

To recover a specific version and protect a file recreated at the same path,
check `restoreWithVersion` and `restoreWithIfNotExists` first.

```java
import org.apache.opendal.RestoreOptions;

RestoreOptions options = RestoreOptions.builder()
        .version(versionId)
        .ifNotExists(true)
        .build();
op.restore("report.csv", options);
```

`ifNotExists(true)` requires a version. A live file at the restore path
causes `ConditionNotMatch`. `AsyncOperator.restore` accepts the same options
and returns a `CompletableFuture<Void>`.

## Create a directory

```java
op.createDir("path/to/dir/");   // the trailing slash is optional
```

## Copy and rename

```java
op.copy("from.txt", "to.txt");
op.rename("old.txt", "new.txt");
```

Both require a service that supports them; see
[capability checks](./05-production.md#capability-checks).

Pass `CopyOptions` to `Operator.copy` or `AsyncOperator.copy` to guard the
destination, select a source version, or replace destination metadata.

```java
import java.util.Collections;
import org.apache.opendal.CopyOptions;

CopyOptions options = CopyOptions.builder()
        .ifNotExists(true)
        .replaceMetadata(true)
        .contentType("text/csv")
        .contentDisposition("attachment")
        .cacheControl("no-store")
        .userMetadata(Collections.singletonMap("owner", "analytics"))
        .build();
op.copy("staging/report.csv", "published/report.csv", options);
```

Conditions check the destination file, never the source. An existing destination
with `ifNotExists(true)` fails with `ConditionNotMatch`, and unsupported options
fail with `Unsupported`. Supplying `userMetadata` or any presentation header without
`replaceMetadata(true)` fails with `ConfigInvalid`. Replacement resets omitted
fields, so include all metadata you want to keep. The service applies
`contentType`, `contentLanguage`, `contentDisposition`, `contentEncoding` and
`cacheControl` on a best-effort basis. Copy preserves the bytes. Set
`contentEncoding` only to describe the existing encoding and use `stat` to
verify the stored headers.

To publish a staged file only if the destination is free, pass `RenameOptions`
to `Operator.rename` or `AsyncOperator.rename`.

```java
import org.apache.opendal.RenameOptions;

RenameOptions options = RenameOptions.builder().ifNotExists(true).build();
op.rename("report.tmp", "report.csv", options);
```

An existing `report.csv` causes `ConditionNotMatch`. If
`op.info.capability.renameWithIfNotExists` is false, the request fails with
`Unsupported`. The two-argument call and the default options allow replacement.

## Compose objects

On services that advertise `op.info.capability.compose` (such as GCS),
`Operator.compose` and `Operator.composeSources` concatenate complete source
objects server-side into a single destination object and return its `Metadata`.
`AsyncOperator.compose` and `AsyncOperator.composeSources` accept the same
arguments and return `CompletableFuture<Metadata>`:

```java
import java.util.Arrays;
import java.util.Collections;
import org.apache.opendal.ComposeOptions;
import org.apache.opendal.ComposeSource;
import org.apache.opendal.ComposeSourceOptions;
import org.apache.opendal.Metadata;

ComposeOptions options = ComposeOptions.builder()
        .ifNotExists(true)
        .contentType("application/x-ndjson")
        .userMetadata(Collections.singletonMap("pipeline", "daily-rollup"))
        .concurrent(4)
        .build();
Metadata composed = op.compose(
        Arrays.asList("staging/part-0.ndjson", "staging/part-1.ndjson"),
        "published/2026-12-30.ndjson",
        options);
```

When individual source objects need pinned versions or preconditions, use
`composeSources` with `ComposeSource` and `ComposeSourceOptions`:

```java
Metadata firstMeta = op.stat("staging/part-0.ndjson");
Metadata composed = op.composeSources(
        Arrays.asList(
                ComposeSource.of(
                        "staging/part-0.ndjson",
                        ComposeSourceOptions.builder().ifNotChanged(firstMeta).build()),
                ComposeSource.of("staging/part-1.ndjson")),
        "published/2026-12-30.ndjson",
        options);
```

Destination metadata fields and conditions on `ComposeOptions` apply only to
the target object. Source options on `ComposeSourceOptions` apply only to that
source object. Unsupported composition, conditions, or `userMetadata` fail with
`Unsupported`. Presentation headers (`cacheControl`, `contentType`,
`contentDisposition`, and `contentEncoding`) are best-effort metadata that
services may ignore; stat the destination to verify stored values. Failed
conditions fail with `ConditionNotMatch`, and invalid options (such as
`concurrent <= 0` or `ifNotChanged` without a version or non-weak ETag) fail
with `ConfigInvalid`.

## Generate a presigned URL

Hand a time-limited URL to a third party so they can access an object without
your credentials. Presigning is part of the **async** API. Configure AWS
credentials and use your bucket and region in `conf`.

```java
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.PresignedRequest;

Map<String, String> conf = new HashMap<>();
conf.put("bucket", "my-bucket");
conf.put("region", "us-west-2");
try (AsyncOperator op = AsyncOperator.of("s3", conf)) {
    PresignedRequest req =
        op.presignRead("path/to/file", Duration.ofHours(1)).join();
    System.out.println(req.getMethod() + " " + req.getUri());
    System.out.println(req.getHeaders());
}
```

`presignWrite` and `presignStat` produce presigned requests for the matching
operations.

Pass `ReadOptions` to set response headers, for example to give a download a
filename:

```java
import org.apache.opendal.ReadOptions;

try (AsyncOperator op = AsyncOperator.of("s3", conf)) {
    ReadOptions options = ReadOptions.builder()
        .overrideContentDisposition("attachment; filename=\"report.csv\"")
        .overrideContentType("text/csv")
        .overrideCacheControl("private, max-age=60")
        .build();
    PresignedRequest req =
        op.presignRead("reports/latest.csv", Duration.ofHours(1), options).join();
}
```

`presignStat` accepts `StatOptions`, and `presignWrite` accepts `WriteOptions`.
The overloads without options retain their existing behavior. Support for each
option depends on the storage service. Send the returned method and headers
along with the URI when using the presigned request.
