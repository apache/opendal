# Upgrade Guide

## Unreleased

### Breaking Changes

#### Recursive deletion

Recursive deletion of `"a"` now removes the exact entry and the `"a/"` tree.
Use `"a/"` to keep a coexisting file `"a"`. Both forms preserve `"ab/"`.
Clearing `"/"` requires list access and preserves the configured root.

For literal prefix cleanup, collect matching paths from a recursive listing.
Delete files first, then directories deepest first, waiting for each level to
finish. Skip the root and pass paths without version IDs to avoid permanently
deleting specific versions.

#### Consolidate S3 providers

Use the `s3` scheme with `"provider"` in `OperatorOptions` (or `?provider=...`
in `NewOperatorFromURI`) in place of removed S3-compatible schemes such as
`minio` or `wasabi`. `r2`, `oci`, and `supabase` keep their own schemes and are
enabled automatically by `opendal/services-s3` without separate Cargo features.
See the
[provider migration table](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#consolidate-s3-providers-in-061)
for the complete mapping.

#### Upgrade the native library to C ABI 3

Remove `ReadWithGap` and `ReaderWithGap` from option lists. Neither changed
which bytes the binding read. Rebuild external libraries from the matching
source. The loader requires ABI 3 and a capability snapshot of at least
72 bytes. It rejects ABI 2 before resolving operation symbols.

#### Construct operators from a scheme or URI

Remove imports and module dependencies from `github.com/apache/opendal-go-services`.
Pass the service name directly to `NewOperator`, or pass a full URI to
`NewOperatorFromURI`. Both constructors accept operator options and layers.
`NewOperator` converts underscores in the scheme to hyphens.
`NewOperatorFromURI` preserves the entire URI, including underscores.

```go
op, err := opendal.NewOperator("memory", nil)
uriOp, err := opendal.NewOperatorFromURI("memory:///my_root/", nil)
```

When building from this checkout, build the matching native library and set
`OPENDAL_C_LIB_PATH` to its path or install it for the system dynamic loader.
Once v0.2.0 and the first platform companion modules ship, default builds on
supported targets embed the library. A custom library can take priority through
`OPENDAL_C_LIB_PATH`. Add the `opendal_external_lib` build tag to omit the bundle.
The first operator initializes the library for the process. Restart the process
to change the library or retry a failed load.
See the [source build instructions](CONTRIBUTING.md#run-the-guide).

Use `op.Read(ctx, path, opendal.ReadWithRangeSuffix(8))` to read the last
8 bytes of a file, or the whole file if it is shorter.

The first operator resolves `opendal_read_options_set_range_suffix` and the
native setters for `ReadWithLimit`, `ReadWithIfVersionMatch`, and
`ReadWithIfVersionNotMatch` even if you omit these options. Rebuild or
upgrade any externally supplied `libopendal_c` to match the Go binding,
whether you set `OPENDAL_C_LIB_PATH` or use the system loader.

The first operator also resolves `opendal_operator_rename_with_options_and_cancel`
and the `opendal_rename_options_*` functions, even for callers that only use
`Operator.Rename`. Upgrade your external `libopendal_c` with the Go binding.
Bundled releases already pair the two.

#### Rename, deleter and restore options

Calls to `Rename`, `Deleter` and `Restore` without options need no changes.
Replace `RenameWithOptions` and `DeleterWithOptions` with `RenameWith` and
`DeleterWith`. Move optional arguments on `Restore` to `RestoreWith`.
Each method takes a pointer to an options struct. Passing `nil` selects
the defaults.

| Previous call | New call |
| --- | --- |
| `op.RenameWithOptions(ctx, src, dst, opendal.RenameWithIfNotExists(true))` | `op.RenameWith(ctx, src, dst, &opendal.RenameOptions{IfNotExists: true})` |
| `op.DeleterWithOptions(ctx, opendal.DeleterWithConcurrent(4))` | `op.DeleterWith(ctx, &opendal.DeleterOptions{Concurrent: 4})` |
| `op.Restore(ctx, path, opendal.RestoreWithVersion(id), opendal.RestoreWithIfNotExists(true))` | `op.RestoreWith(ctx, path, &opendal.RestoreOptions{Version: &id, IfNotExists: true})` |

Replace slices of `WithRenameFn`, `WithDeleterFn` and `WithRestoreFn` with
the corresponding structs. A nil `RestoreOptions.Version` omits the version,
while `new("")` forwards an explicit empty string.

#### Native IPFS, IPMFS, TiKV, and monoiofs service removal

The bundled C libraries no longer include `ipfs` or `ipmfs`. Replace these
schemes in operator configuration and URIs before upgrading the library.
See the [IPFS and IPMFS migration guide](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-ipfs-and-ipmfs-service-removal).

If you load a custom C library, including through `OPENDAL_C_LIB_PATH` or
a build with `-tags opendal_external_lib`, follow the
[C upgrade guide](https://github.com/apache/opendal/blob/main/bindings/c/upgrade.md#native-ipfs-ipmfs-tikv-and-monoiofs-service-removal)
to remove any of the four retired features and rebuild the library.

#### Full-file checksum metadata

Rebuild or upgrade an external `libopendal_c` with the Go binding. The first
operator resolves both `opendal_stat_options_set_checksum` and
`opendal_metadata_checksum` even if you never request a checksum.
Bundled releases include the matching library.

Use `op.Stat(ctx, path, opendal.StatWithChecksum(true))` to request a stored
full-file checksum. The hint defaults to `false`. Services can ignore it or
return a checksum by default. After a successful stat, call
`algorithm, digest, ok := meta.Checksum()`.
When `ok` is true, `digest` is a Go-owned copy of the raw bytes.

#### Deleter concurrency

Set `DeleterOptions.Concurrent` to 4 to allow up to four in-flight backend
tasks. Existing `Deleter` and `WithDeleter` calls keep their signatures and
run one backend task at a time.

The first operator resolves `opendal_operator_deleter_with_options` and the
`opendal_deleter_options_*` symbols even if you omit the option. Rebuild or
upgrade an external `libopendal_c` to match the Go binding. Bundled releases
include the matching library.

#### `opendal_capability` layout

Go v0.2.0 and its v0.60.0 companions use ABI 2. Keep that release paired
with an ABI 2 library. The v0.2.0 loader requires both gap setters even
if your application never calls them. It rejects ABI 3 before trying to
resolve those symbols.

When upgrading from v0.1.16, replace `info.GetFullCapability()` with
`info.GetCapability()` to query the operations supported by the operator and
its layers. Go v0.2.0 removes `info.GetNativeCapability()` and exposes only
the effective capabilities. To check whether operators share storage, replace
`info.GetFullCapability().Shared()` with `info.GetHints().Shared()`.
`GetHints()` also exposes `DirStat()` and `FileAndDirCoexist()`.

Capability limit methods now return `uint64`. A zero value indicates an unset
limit. Compare limits as `uint64` and convert to `uint` or `int` only after checking
the range required by the allocation or option.

Pass best-effort options such as `WriteOptions.ContentType`,
`StatWithOverrideContentType`, and `ListWithLimit` directly. Services may
ignore them. See the [C upgrade guide](../c/upgrade.md#opendal_capability-abi-change)
for the native snapshot layout.

#### Restore a file

Use `Operator.Restore(ctx, path)` to recover a deleted file. To recover a
specific version only while the path is empty, set `RestoreOptions.Version`
and `RestoreOptions.IfNotExists` together on `RestoreWith`.

The first operator resolves `opendal_operator_restore_with_cancel` and the
`opendal_restore_options_*` functions even if you never call `Restore`.
Upgrade or rebuild an external `libopendal_c` alongside the Go binding.
Bundled releases include the matching library.

#### Native operation options

The C list, stat, delete, read, reader, write, and copy options are now opaque
handles that own their strings and write metadata. For the new Go APIs,
see [Write options](#write-options) and [Copy options](#copy-options).

`StatWithIfVersionMatch` and `StatWithIfVersionNotMatch` condition `Stat` on
an object's version. For `Reader`, use `ReaderWithIfVersionMatch` or
`ReaderWithIfVersionNotMatch`. The first operator resolves all four native
setters even if you never call `Stat` or `Reader`. Rebuild or upgrade an
external `libopendal_c` to match the Go binding. Bundled releases include
the matching library.

Use `DeleteWithIfMatch` and `DeleteWithIfNoneMatch` to check the current
ETag before deleting an object. Rebuild or upgrade an external `libopendal_c`
with the Go binding. The first operator resolves both setters even when you
omit these options.

`DeleteWithIfVersionMatch` and `DeleteWithIfVersionNotMatch` check the
current version at deletion time. `DeleteWithVersion` selects a stored version.
The first operator resolves both new setters even for unconditional deletes.
Rebuild or upgrade an external `libopendal_c` to match the Go binding.

Pass a previous `Stat` result to `DeleteWithIfNotChanged` to guard a delete
with the object's version or ETag. Rebuild or upgrade an external `libopendal_c`
to match the Go binding. The first operator resolves `opendal_metadata_new_for_condition`
and `opendal_delete_options_set_if_not_changed` even if you omit the option.

If you supply your own `libopendal_c`, rebuild or upgrade it to match the Go
binding. The first operator loads `opendal_list_options_set_glob` even if you
never call `ListWithGlob`. Bundled releases include the matching library.

#### Write options

Calls without options need no changes. Replace
`WithWriteFn` and the package-level `WriteWith*` constructors with
`WriteOptions` fields of the same name after dropping the prefix. Pass
the options to `WriteWith`, `WriterWith` or `PresignWriteWith`.
Passing `nil` selects the defaults. This upload checks the bytes
against a CRC32C digest from a trusted manifest.

```go
meta, err := op.WriteWith(ctx, path, data, &opendal.WriteOptions{
    ContentType: new("text/plain"),
    IfNotExists: true,
    Checksum:    &opendal.WriteChecksum{Algorithm: "crc32c", Digest: digest},
})
```

Supply raw bytes in the algorithm's byte order (big-endian for CRCs).
An empty digest is invalid. Omit `Digest` to request full-file verification
with the named algorithm, or specify `Algorithm: "any"` to allow part-level
verification. The latter may succeed without a full-file checksum in
`meta.Checksum()`. Presigned S3 writes require an expected digest when
requesting verification.

Use `*string` for headers, version conditions and ETags. A nil pointer
omits the field and `new("")` explicitly sets an empty string. Pass a
previous `Stat` result as `IfNotChanged`. Set `Expires: &ttl` to override
the service's default lifetime. A pointer to zero still sends zero.
A zero `Chunk` or `Concurrent` and an empty `UserMetadata` map are omitted.

Rebuild or upgrade an external `libopendal_c` alongside the Go binding.
The first operator resolves all write setters, including
`opendal_write_options_set_checksum`, even when you omit the options.
Bundled releases include the matching library.

#### Copy options

Calls to `Copy(ctx, src, dest)` and `Copier(ctx, src, dest)` without options
stay the same. Replace `WithCopyFn` and the package-level `CopyWith*`
constructors with fields on `CopyOptions`. Pass a pointer to `CopyWith` or
`CopierWith`. Both methods accept `nil` for the defaults. For example,
`opendal.CopyWithIfNotExists(true)` becomes `IfNotExists: true`.

```go
err := op.CopyWith(ctx, src, dest, &opendal.CopyOptions{
    ReplaceMetadata:    true,
    ContentDisposition: new("attachment"),
    ContentEncoding:    new("gzip"),
    CacheControl:       new("max-age=60"),
})
```

All optional strings use `*string`. A nil pointer omits the option and
`new("")` passes an explicit empty string. Conditions apply to the destination.
Use `IfMatch: &etag` or pass the destination's `Stat` result as `IfNotChanged`.
Use `SourceContentLengthHint: new(uint64(0))` for a known empty source.

Check `op.Info().GetCapability().CopyWithReplaceMetadata()` before setting
`ReplaceMetadata`. Replacement resets omitted fields to service defaults or
leaves them unset, including on same-path copies. Supply every header you
want to keep, including `ContentType` and `ContentLanguage`. Services apply
headers on a best-effort basis. Use `Stat` to verify the result. A non-nil
`UserMetadata` map supplies the complete set and requires the
`CopyWithUserMetadata()` capability, even when empty.

Rebuild or upgrade an external `libopendal_c` alongside the Go binding. The
first operator resolves all copy option setters, including the three new
header setters, even if you never copy an object.

#### `context.Context` parameter on I/O operations

All `Operator` I/O methods and non-stdlib handle methods now accept `context.Context` as their first parameter to support cooperative cancellation and deadlines via `opendal_cancel_token`:

- `Operator`: `Read`, `Reader`, `Write`, `Writer`, `CreateDir`, `Delete`, `Stat`, `IsExist`, `List`, `Copy`, `CopyWith`, `Rename`, `Check`, `Copier`, `CopierWith`, `Deleter`, `WithDeleter`, `Remove`, `PresignRead`, `PresignWrite`, `PresignDelete`, `PresignStat`
- `Writer`: `Close(ctx)`
- `Lister`: `Next(ctx)`
- `Copier`: `Next(ctx)`, `Abort(ctx)`
- `Deleter`: `Delete(ctx, path, opts...)`, `Flush(ctx)`, `Close(ctx)`

Standard Go `io` interface methods keep their existing signatures (`Reader.Read`, `Reader.Seek`, `Reader.WriteTo`, `Reader.Close`, `Writer.Write`, `Writer.ReadFrom`, `Lister.Close`, `Copier.Close`). Use the new `Reader.ReadContext`, `Reader.SeekContext`, and `Writer.WriteContext` methods when you need per-call cancellation on streaming reads, seeks, or writes.

Cancellation returns an `*opendal.Error` with `CodeCancelled` whose `Unwrap()` returns `context.Canceled` or `context.DeadlineExceeded`, matching both `errors.Is(err, context.Canceled)` / `errors.Is(err, context.DeadlineExceeded)` and `errors.As(err, &opErr)`.

**Migration:**

Pass a `context.Context` (such as your request context or `context.Background()`) as the first argument to each updated method:

```go
// Before
_, err := op.Write("hello.txt", []byte("Hello, OpenDAL!"))
data, err := op.Read("hello.txt")
for lister.Next() { ... }
_, err = w.Close()

// After
_, err := op.Write(ctx, "hello.txt", []byte("Hello, OpenDAL!"))
data, err := op.Read(ctx, "hello.txt")
for lister.Next(ctx) { ... }
_, err = w.Close(ctx)
```

Custom native builds must provide the `opendal_cancel_token_*` and
`*_with_cancel` symbols. The Go binding requires
`opendal_writer_abort_with_cancel` at load time. Rebuild the native library
from the matching OpenDAL sources before using it with this binding.

#### Empty string options

String options such as `WriteOptions.IfMatch`, `ReadWithVersion`, and
`WriteOptions.ContentType` now pass `""` as an explicit value. For example,
`WriteOptions{IfMatch: new("")}` requests a conditional write. A service without
conditional writes returns `CodeUnsupported`.

Omit the option to leave it unset. When building an option list dynamically,
add the option only when the caller supplied a value.
