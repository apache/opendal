---
title: Common tasks
sidebar_label: Common tasks
description: Task-oriented recipes for OpenDAL in .NET — read, write, stream, list, delete, copy, and presign.
---

# Common tasks

Recipes for the things you actually do with storage. Each works on every
service. They assume an `op` built as in
the [S3 example](./01-overview.md#write-and-read-an-s3-object).

A few conventions used throughout:

- Paths are relative to the operator's root; a trailing `/` means a directory
  (`logs/app/` is a directory, `logs/app` is a file).
- `Read` returns `byte[]`; `Write` takes `byte[]`.
- Every method has an `…Async` counterpart that returns a `Task` and accepts a
  `CancellationToken`. The recipes below show the sync form; add `Async`/`await`
  for the async API.
- Option types live in `OpenDAL.Options`.

## Read a whole file

```csharp
using System.Text;

byte[] bytes = op.Read("path/to/file");
string text = Encoding.UTF8.GetString(bytes);
```

When you only consume the payload, `Read<T>` skips the array: your callback
gets a `ReadOnlySequence<byte>` over native memory and parses in place. The
memory is only valid inside the callback:

```csharp
using System.Text;

string text = op.Read("notes.txt", sequence => Encoding.UTF8.GetString(sequence));
```

Pick `byte[]` when you need to keep the bytes, and the callback form when you
only parse them — it works with `Utf8JsonReader` and any other
`ReadOnlySequence`-aware parser. `ReadAsync<T>` is the async counterpart.

## Read part of a file

Pass a `ReadOptions` with an offset and length:

```csharp
using OpenDAL.Options;

byte[] head = op.Read("path/to/file", new ReadOptions { Offset = 0, Length = 1024 });
```

`SuffixLength` reads the end of a file instead, on services that report
`Capability.ReadWithSuffix`:

```csharp
byte[] tail = op.Read("path/to/file", new ReadOptions { SuffixLength = 1024 });
```

## Write a whole file

```csharp
using System.Text;

op.Write("path/to/file", Encoding.UTF8.GetBytes("Hello, World!"));
```

`Write` returns the metadata of the new object, so its size or ETag is
available without a follow-up `Stat`.

When you are producing the payload rather than holding it, the fill callback
serializes straight into native memory with no intermediate `byte[]` — the
callback receives a native-backed `IBufferWriter<byte>`:

```csharp
using System.Text.Json;

op.Write("data/config.json", writer =>
{
    using var json = new Utf8JsonWriter(writer);
    JsonSerializer.Serialize(json, config);
});
```

Pick `byte[]` when you already hold the bytes, and the fill callback when a
serializer produces them. An optional `sizeHint` pre-sizes the buffer, and
`WriteAsync` accepts the same callback.

`WriteOptions` carry content headers, conditions, append mode, and concurrency:

```csharp
using OpenDAL.Options;

await op.WriteAsync("docs/readme.txt", content, new WriteOptions
{
    ContentType = "text/plain",
    CacheControl = "no-cache",
    IfNotExists = true,
});
```

## Stream a large file

Don't buffer gigabytes in memory — open a `Stream` and read in chunks.
`OpenReadStream` returns an `OperatorInputStream`:

```csharp
using var reader = op.OpenReadStream("big.bin");
using var ms = new MemoryStream();
reader.CopyTo(ms);
```

`OpenReadStream` accepts but ignores three response header overrides in
`ReadOptions` — `OverrideContentType`, `OverrideCacheControl`, and
`OverrideContentDisposition`. `Read` and `ReadAsync` forward these options to
OpenDAL. Support depends on the storage service.

## Stream a large upload

`OpenWriteStream` returns an `OperatorOutputStream`. Write incrementally, then
call `CompleteAsync` (or `Complete`) to commit the upload:

```csharp
using System.Text;

await using (var writer = op.OpenWriteStream("big.bin"))
{
    var chunk = Encoding.UTF8.GetBytes("stream-data");
    await writer.WriteAsync(chunk, 0, chunk.Length);
    await writer.CompleteAsync();
}
```

Only these two methods commit. If you dispose or close the stream without calling
one of them, OpenDAL discards the upload without an error, even if nothing went
wrong. A call that fails or is canceled may still commit, so dispose the stream and
check the object before you retry. Cancellation does not stop the native operation.
Without `abortOnDispose: true`, described below, disposal does not wait for it, so it
can still commit after your check. To handle exceptions, open the stream inside the
`try` block, as in the example under [Native panics](./05-production.md#native-panics).

NuGet 0.4.0 still commits on disposal and has no `abortOnDispose` argument. With that
version, open the stream before the `try` block, and call `AbortAsync` (or `Abort`)
when an upload fails or is canceled.

After a discarded upload, the service may keep what it received, such as a
multipart upload or a staged file. With `abortOnDispose: true`, disposal also asks
the service to remove it:

```csharp
await using var source = File.OpenRead("big.bin");
await using var writer = op.OpenWriteStream("big.bin", abortOnDispose: true);
await source.CopyToAsync(writer);
await writer.CompleteAsync();
```

Disposal ignores errors from this cleanup, so that they cannot replace the
exception that ended the upload. To handle them, open the stream before the `try` block,
and call `AbortAsync` (or `Abort`) in the `catch` block. The cleanup also waits for a
native operation that is still running. Apply a
[`TimeoutLayer`](./05-production.md#layers) after the other layers to limit the wait.

Appends, and writes to services such as `sftp` or `fs` without `atomic_write_dir`,
change the object in place. Nothing undoes this, so a discarded upload can leave a
partial object.

Wrappers such as `StreamWriter` and `GZipStream` write their last bytes when you
dispose them, and then dispose the stream that they wrap. Pass `leaveOpen: true` to
the wrapper around the write stream to keep it open, and dispose every wrapper before
you complete the stream. If you complete it first, the committed object can lack the
last bytes.

```csharp
using System.IO.Compression;

await using var source = File.OpenRead("big.bin");
await using var writer = op.OpenWriteStream("big.bin.gz");
await using (var gzip = new GZipStream(writer, CompressionMode.Compress, leaveOpen: true))
{
    await source.CopyToAsync(gzip);
}

await writer.CompleteAsync();
```

Handle errors outside the inner scope. If a write to the service fails or is canceled,
disposing the wrapper can throw an `InvalidOperationException`, which replaces the
original exception and keeps it as its `InnerException`. A handler for
`OpenDALException` does not catch it. To handle the storage error, add
`catch (InvalidOperationException e) when (e.InnerException is OpenDALException)`.

If you call `AbortAsync` (or `Abort`) yourself, do that outside the scope, too.
Otherwise, the wrapper can write to an aborted stream, and the resulting exception
replaces even an error from the source.

NuGet 0.4.0 does not set `InnerException`. With that version, catch the original
exception inside the scope, and rethrow it.

`OpenWriteStream` also accepts a `bufferSize` argument that controls how much is
buffered before flushing to the backend.

## Check existence and metadata

`Exists` returns `false` instead of throwing when the path is missing:

```csharp
if (op.Exists("path/to/file"))
{
    Console.WriteLine("found");
}
```

`Stat` returns the metadata:

```csharp
var meta = op.Stat("path/to/file");
Console.WriteLine($"{meta.ContentLength} bytes, dir = {meta.IsDir}");
```

`UserMetadata` holds the pairs written through `WriteOptions.UserMetadata`
on services that support it. `IsDeleted` and `IsCurrent` describe entries
returned by listings that include deleted objects or old versions.

A missing path throws `OpenDALException` with `ErrorCode.NotFound`; see
[error handling](./05-production.md#error-handling).

## Read a full-file checksum

Request checksum metadata when statting an object:

```csharp
using OpenDAL.Options;

var meta = op.Stat("path/to/file", new StatOptions { Checksum = true });
if (meta.Checksum is { } checksum)
{
    Console.WriteLine($"{checksum.Algorithm}: {Convert.ToHexString(checksum.Value)}");
}
```

`Checksum` is `null` when the service does not report a full-file digest.
Its algorithm names are `crc32c`, `crc64nvme`, `crc64ecma`, `md5`, `sha1`,
and `sha256`. `Value` holds raw digest bytes, with CRCs in big-endian order.
Requesting metadata does not verify the object's contents.

## Verify a write

Pass `WriteOptions.Checksum` to `Write`, `WriteAsync`, or `OpenWriteStream`.
For example, use a trusted CRC32C digest to check an upload before commit.

```csharp
using OpenDAL.Options;

byte[] content = "123456789"u8.ToArray();
byte[] digest = Convert.FromHexString("E3069283");
var result = await op.WriteAsync("data.bin", content, new WriteOptions
{
    Checksum = WriteChecksum.Expected("crc32c", digest)
});
```

`WriteChecksum.Expected(checksum)` also accepts the tuple from
`Metadata.Checksum`. To have OpenDAL compute and verify the full-file digest,
use `WriteChecksum.Algorithm("crc32c")`. Both forms require a non-append write.
`WriteChecksum.Any` lets OpenDAL choose an algorithm and allows per-part
verification, so the result may have a `null` checksum.

An unsupported request fails with `ErrorCode.Unsupported` before I/O.
A recognized checksum rejection before commit raises `ErrorCode.ChecksumMismatch`
and preserves the previous contents. If verification fails after commit,
`ErrorCode.Unexpected` can mean that the new contents are already visible.

## List a directory

`List` returns the entries under a path:

```csharp
foreach (var entry in op.List("dir/"))
{
    Console.WriteLine($"{entry.Path} ({entry.Metadata.Mode})");
}
```

## Walk a tree recursively

```csharp
using OpenDAL.Options;

var entries = op.List("dir/", new ListOptions { Recursive = true });
```

`List` collects every entry before it returns. For a large tree,
`EnumerateEntries` and `EnumerateEntriesAsync` fetch entries in batches while
you iterate, so memory stays bounded:

```csharp
await foreach (var entry in op.EnumerateEntriesAsync("dir/", new ListOptions { Recursive = true }))
{
    Console.WriteLine(entry.Path);
}
```

## Delete a file or a whole tree

```csharp
op.Delete("path/to/file");   // single path
op.Delete("a/", new DeleteOptions { Recursive = true });
```

Recursive deletion of `"a"` removes the exact entry and the entire `"a/"` tree.
Use `"a/"` to keep a coexisting file `"a"`. Both forms preserve `"ab/"`.

`DeleteMany` deletes several paths and batches the requests on services that
support batch deletion. It consumes the sequence lazily and deletes it chunk
by chunk, so a large sequence is never held in memory at once:

```csharp
op.DeleteMany(["a.txt", "b.txt"]);
```

A `DeleteInput` can carry `DeleteOptions`, for example to delete one version.
A listed `Entry` converts to a `DeleteInput` that keeps the entry's version.
`EnumerateEntries` can feed `DeleteMany` directly, and neither side collects
the listing first:

```csharp
op.DeleteMany(op.EnumerateEntries("logs/")
    .Where(e => e.Metadata.IsFile)
    .Select(e => (DeleteInput)e));
```

## Create a directory

```csharp
op.CreateDir("path/to/dir/");   // the trailing slash is optional
```

## Copy and rename

```csharp
op.Copy("from.txt", "to.txt");
op.Rename("old.txt", "new.txt");
```

`Copy` returns the metadata of the new object.
Both operate within a single operator and require a service that supports them;
see [capability checks](./05-production.md#capability-checks).

`CopyOptions` and `RenameOptions` add conditions, such as refusing to replace
an existing target. A failed condition throws `OpenDALException` with
`ErrorCode.ConditionNotMatch`:

```csharp
op.Rename("old.txt", "new.txt", new RenameOptions { IfNotExists = true });
```

## Write only if a file is unchanged

Pass metadata from an earlier `Stat` as `IfNotChanged` to make a write,
delete, or copy fail with `ErrorCode.ConditionNotMatch` when someone else
changed the file in between:

```csharp
var meta = op.Stat("config.json");
// ... compute the new content ...
op.Write("config.json", content, new WriteOptions { IfNotChanged = meta });
```

The condition compares the version or the ETag, whichever the service
supports.

## Restore a deleted file

On services with object versioning, `Restore` brings back the latest deleted
state of a path, or a chosen version through `RestoreOptions`:

```csharp
op.Restore("path/to/file");
```

## Compose files

On services that report `Capability.Compose`, `Compose` concatenates complete
source files into a target in order without reading them through the client:

```csharp
var meta = op.Compose(["parts/0", "parts/1", "parts/2"], "result");
```

Each `ComposeInput` can carry `ComposeSourceOptions` to pin a version or guard
a source.

## Generate a presigned URL

Hand a time-limited URL to a third party so they can access an object without
your credentials. Presigning is part of the **async** API:

```csharp
var request = await op.PresignReadAsync("data/file.txt", TimeSpan.FromMinutes(10));

Console.WriteLine(request.Method);
Console.WriteLine(request.Uri);
foreach (var header in request.Headers)
{
    Console.WriteLine($"{header.Key}: {header.Value}");
}
```

The available presign methods are `PresignReadAsync`, `PresignWriteAsync`,
`PresignStatAsync`, and `PresignDeleteAsync`.
