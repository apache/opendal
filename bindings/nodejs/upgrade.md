# Unreleased

## Breaking change

### Metadata from `Writer.close()`

The return type of `Writer.close()` changed from `Promise<void>` to `Promise<Metadata>`.
Use `const metadata = await writer.close()` to access the committed object's
metadata. Existing calls that only `await writer.close()` still work.

TypeScript wrappers that implement `Writer` must forward the new result.
To keep a separate `Promise<void>` API, await the close inside the wrapper
and discard the result.

```ts
async function finish(writer: Writer): Promise<void> {
  await writer.close();
}
```

### Consolidate S3 providers

Use the `s3` scheme and `S3Config` with `provider` in place of the removed
preset schemes and config interfaces (for example,
`new Operator("s3", { provider: "minio", bucket: "bucket", endpoint: "https://minio.example.com" })`).
Custom builds need `services-s3`, which also enables `r2`, `oci`, and
`supabase` without separate `services-r2`, `services-oci`, or
`services-supabase` Cargo features. See the
[provider migration table](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#consolidate-s3-providers-in-061)
for the complete mapping.

### Remove the unused read gap

Remove `gap` from `ReadOptions` and `ReaderOptions` objects. The option had
no effect on single-range reads in either the sync or async API.

### Recursive deletion

Replace `await op.removeAll(path)` with `await op.delete(path, { recursive: true })`
and `op.removeAllSync(path)` with `op.deleteSync(path, { recursive: true })`.
Deletion remains non-recursive by default.

Recursive deletion of `"a"` now removes the exact entry and the `"a/"` tree.
Use `"a/"` to keep a coexisting file `"a"`. Both forms preserve `"ab/"`.
Clearing `"/"` requires list access and preserves the configured root.

For literal prefix cleanup, collect matching paths from a recursive listing.
Delete files first, then directories deepest first, waiting for each level to
finish. Skip the root and pass paths without version IDs to avoid permanently
deleting specific versions.

### Capabilities and storage hints

Read `op.hints().shared` in place of `op.capability().shared`. The `Hints`
snapshot also exposes `fileAndDirCoexist` and `dirStat`. Wrappers that
implement `Operator` structurally can forward `hints()` to the wrapped
operator.

Capability size limits are `bigint | null` and preserve the full unsigned
64-bit range. Submit presentation headers, response overrides, and listing
page limits directly through their options. Services can ignore these options,
and their capability getters have been removed. A write with `userMetadata`,
including an empty map, requires `writeWithUserMetadata`.

### Native TiKV service removal

Custom builds can no longer enable `services-tikv`. If you enabled it,
replace operators that use the `tikv` scheme.
See the [TiKV migration guide](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-tikv-service-removal).

### Native monoiofs service removal

Custom builds can no longer enable `services-monoiofs`. Use `fs` for
ordinary local file I/O.
See the [monoiofs migration guide](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-monoiofs-service-removal).

### Native IPFS and IPMFS service removal

The Node.js binding drops the `ipfs` and `ipmfs` schemes. Remove
`services-ipfs` and `services-ipmfs` from custom Cargo builds.
See the [IPFS and IPMFS migration guide](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-ipfs-and-ipmfs-service-removal).

### Structural `Metadata` and `Capability` implementations

`Metadata` and `Capability` are now generated from OpenDAL core and gain
members that the hand-written classes lacked. Callers can read the new members
from the objects returned by `await op.stat(path)` and `op.capability()`.

TypeScript classes and test doubles that implement these classes structurally,
such as `class CachedMetadata implements Metadata`, fail to compile (`TS2720`)
until they declare the new members.

`Metadata` gains `contentLanguage`, `isCurrent()`, and `checksum`. Each can
return `null` when the value is unknown:

```diff
 import type { Metadata } from 'opendal'

 class CachedMetadata implements Metadata {
   // ... existing members ...
+  get contentLanguage(): string | null {
+    return null
+  }
+  isCurrent(): boolean | null {
+    return null
+  }
+  get checksum(): null {
+    return null
+  }
 }
```

A class that reports checksums declares `get checksum(): Checksum | null`
instead. The binding now exports `Checksum`.

`Metadata.mode` and `Metadata.contentLength` now have the non-nullable types
`EntryMode` and `bigint`. Wrappers can forward both properties directly.
Test doubles should use `EntryMode.Unknown` and `0n` for an unknown entry.
An empty file and a directory also report `0n`, with modes `EntryMode.FILE`
and `EntryMode.DIR` respectively.

`Capability` gains getters for the core capabilities it did not expose before,
such as `restore`, `deleteWithRecursive`, and `writeWithChecksum`. Declare each
one with the type from `generated.d.ts`: capability flags are `boolean`, so
return `false` for an unsupported operation, and the size limits
`deleteMaxSize`, `copyMultiMaxSize`, and `copyMultiMinSize` are
`bigint | null`.

### Structural `Operator` implementations

`Operator` gains `compose()` and `composeSync()`. Code that only calls an
`Operator` it created needs no change.

TypeScript classes and test doubles that implement `Operator` structurally,
such as `class CustomOperator implements Operator`, fail to compile (`TS2720`)
until they declare both methods. A wrapper can forward them to the operator it
wraps:

```diff
 import type { ComposeOptions, ComposeSource, Metadata, Operator } from 'opendal'

 class CustomOperator implements Operator {
   constructor(private readonly inner: Operator) {}
   // ... existing members ...
+  compose(sources: Array<string | ComposeSource>, to: string, options?: ComposeOptions | null): Promise<Metadata> {
+    return this.inner.compose(sources, to, options)
+  }
+  composeSync(sources: Array<string | ComposeSource>, to: string, options?: ComposeOptions | null): Metadata {
+    return this.inner.composeSync(sources, to, options)
+  }
 }
```

Wrappers that implement the full `Operator` also need to forward
`restore()` and `restoreSync()`.

A test double can instead share a narrower type with the code under test, such
as `Pick<Operator, 'read' | 'write'>` when that code only calls those methods.

### Structural `BlockingWriter` implementations

`BlockingWriter` gains `abort()`, as `Writer` has. Call it after a failed
`close()` to release an unfinished upload, such as an S3 multipart upload.

If a stream from `createWriteStream()` fails to commit, it reports the original
commit error. By default, the stream destroys itself and attempts to abort the
writer. With `autoDestroy: false`, call `destroy()` on the failed stream to
trigger the abort attempt.

Classes and test doubles that implement `BlockingWriter` structurally fail to
compile (`TS2720`) until they declare `abort(): void`. A wrapper can forward it
to the writer it wraps:

```diff
 import type { BlockingWriter } from 'opendal'

 class CountingWriter implements BlockingWriter {
   constructor(private readonly inner: BlockingWriter) {}
   // ... existing members ...
+  abort(): void {
+    this.inner.abort()
+  }
 }
```

### Throttled reads

With `ThrottleLayer`, exact range requests from chunked `read()` or
`readSync()` calls acquire quota before dispatch. A request larger than
`burst` fails with an error whose message includes `RateLimited`. Set
`chunk` to at most `burst` bytes or increase `burst`.

For sequential reads, omit `chunk`. The layer acquires quota as it delivers
bytes and can stream ranges larger than `burst`.
See the [core throttle migration](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#throttlelayer-read-admission).

# Upgrade to v0.48

## Breaking change

### Public API

Now, nodejs binding `op.is_exist` changed to `op.exists` to align with nodejs API style.

# Upgrade to v0.47

## Breaking change

### Public API

Now, the `append` operation has been removed. You can use below code instead.

```js
op.write("path/to/file", Buffer.from("hello world"), { append: true });
```

# Upgrade to v0.44

## Breaking change

### Services

Because of [a TLS lib issue](https://github.com/apache/opendal/issues/3650), we temporarily disable the `services-ftp` feature.

### Public API

Now, the `list` operation returns `Array<Entry>` instead of a lister.
Also, we removed `scan`, you can use `list('some/path', {recursive: true})`/`listSync('some/path', {recursive: true})` instead of `scan('some/path')`/`scanSync('some/path')`.
