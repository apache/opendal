# Unreleased

## Write checksum verification

Set `WriteOptions.Checksum` to `WriteChecksum.Any` for native verification,
`WriteChecksum.Algorithm("crc32c")` for full-file verification, or
`WriteChecksum.Expected("crc32c", digest)` to require a particular digest
before commit. `WriteChecksum.Expected` also accepts a non-null
`Metadata.Checksum` tuple. The option defaults to `null`.

Rebuild and deploy the managed assembly and native library together because
the native write options layout now includes checksum fields.

## Consolidate S3 providers

Use the `s3` scheme and `S3ServiceConfig` with `Provider` in place of the
removed preset schemes and config classes (for example, `Provider = "minio"`
with `Endpoint`). `r2`, `oci`, and `supabase` retain their own schemes and
config classes (`R2ServiceConfig`, `OciServiceConfig`, `SupabaseServiceConfig`)
and are enabled automatically with `services-s3`. See the
[provider migration table](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#consolidate-s3-providers-in-061)
for the complete mapping.

## Remove the unused read gap

Remove `ReadOptions.Gap` from object initializers. It had no effect on reads.
Deploy the managed assembly and native library together because the native
read options layout changed.

## Native panics

A native panic that reaches the binding now throws `OpenDALPanicException`.
Release builds previously terminated the process. The exception derives from
`Exception`, not from `OpenDALException`, and has no `Code`.

Handlers for `OpenDALException` do not receive this exception, so code that
retries storage errors does not repeat an operation that panicked. That operation
may have already taken effect.
Do not retry `OpenDALPanicException` in handlers that catch every exception.

Cleanup that catches only `OpenDALException` does not run after a panic. For
example, if reading the source of a copy panics, disposing the write stream commits
a partial object unless you abort the stream first. Run such cleanup for
`OpenDALPanicException` too. See
[Native panics](https://opendal.apache.org/docs/bindings/dotnet/production#native-panics)
for an example, for how to continue after a panic, and for the panics that do not
throw this exception.

Rebuild and deploy the managed assembly and native library together: the native
functions that read a buffer now return a result that carries an error.

## Recursive deletion

Replace `op.RemoveAll(path)` with `op.Delete(path, new DeleteOptions { Recursive = true })`.
Replace `op.RemoveAllAsync(path, token)` with
`op.DeleteAsync(path, new DeleteOptions { Recursive = true }, token)`.
Deletion remains non-recursive by default.

Recursive deletion of `"a"` now removes the exact entry and the `"a/"` tree.
Use `"a/"` to keep a coexisting file `"a"`. Both forms preserve `"ab/"`.
Clearing `"/"` requires list access and preserves the configured root.

For literal prefix cleanup, collect matching paths from a recursive listing.
Delete files first, then directories deepest first, waiting for each level to
finish. Skip the root and pass paths without version IDs to avoid permanently
deleting specific versions.

## Full-file checksum metadata

`Metadata.Checksum` returns an optional `(string Algorithm, byte[] Value)`
tuple. `Algorithm` uses the names `crc32c`, `crc64nvme`, `crc64ecma`, `md5`,
`sha1`, and `sha256`. `Value` contains raw digest bytes, with big-endian CRCs.
Use `StatOptions.Checksum = true` to request a checksum from the service.
The tuple is `null` when the service does not report a full-file checksum.

Rebuild and deploy the managed assembly and native library together: the
native metadata payload now includes checksum fields.

## Native TiKV service removal

The default .NET build drops the `tikv` scheme and removes
`OpenDAL.ServiceConfig.TikvServiceConfig`.
See the [TiKV migration guide](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-tikv-service-removal).

## Native monoiofs service removal

The .NET binding removes `OpenDAL.ServiceConfig.MonoiofsServiceConfig`.
Unix builds also lose the `monoiofs` scheme. Use `FsServiceConfig` for
ordinary local file I/O.
See the [monoiofs migration guide](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-monoiofs-service-removal).

## Native IPFS and IPMFS service removal

The .NET binding removes `IpfsServiceConfig` and `IpmfsServiceConfig` from
`OpenDAL.ServiceConfig` and drops the `ipfs` and `ipmfs` schemes.
See the [IPFS and IPMFS migration guide](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-ipfs-and-ipmfs-service-removal).

## Capabilities and storage hints

Read `op.Info.Hints.Shared` in place of `op.Info.Capability.Shared`.
`Hints` also reports `FileAndDirCoexist` and `DirStat`. Capability limits
remain `ulong?` and preserve their full unsigned range on all targets.

Pass best-effort options such as presentation headers, response overrides,
and page-size hints directly. Their capability flags have been removed. A
write with `UserMetadata`, including an empty dictionary, requires
`WriteWithUserMetadata`.

## Replacing metadata during copy

Use `CopyOptions.ReplaceMetadata = true` with `Copy` or `CopyAsync` to replace
the entire metadata set. Leave the metadata options unset to clear the copied
metadata. Check `Capability.CopyWithReplaceMetadata` and, when supplying a
user metadata map, `Capability.CopyWithUserMetadata`.

`ContentType`, `ContentLanguage`, `ContentDisposition`, `ContentEncoding` and
`CacheControl` are best effort. Stat the destination to verify their values.
The native copy options layout has changed. Upgrade the managed assembly and
native library together.

## Operation options

`Operator.Copy` and `Operator.CopyAsync` now take an optional `CopyOptions`
argument. `Operator.Rename` and `Operator.RenameAsync` take an optional
`RenameOptions` argument. Rebuild callers against the updated binding.

On the async methods, the new argument comes before the cancellation token.
Use the `cancellationToken` named argument in calls that previously supplied
the token as the third argument.

```diff
-await op.CopyAsync(source, destination, ct);
-await op.RenameAsync(source, destination, ct);
+await op.CopyAsync(source, destination, cancellationToken: ct);
+await op.RenameAsync(source, destination, cancellationToken: ct);
```

`IOptions` is now internal, and `NativeOptionsHandle` and
`BuildNativeOptionsHandle()` have been removed. Pass the public classes in
`OpenDAL.Options` directly to operator methods without building native handles.

## Native operation results

`OpenDAL.Interop.Result.OpenDALResult` is now internal. If you reference
this struct directly, remove those references and rebuild. Use public
`Operator` methods such as `Check` or `DeleteAsync` and catch
`OpenDALException` for storage errors. The binding releases native results
for you.

## Throttled reads

With `ThrottleLayer`, exact range requests from a chunked `Read` or
`ReadAsync` acquire quota before dispatch. A request larger than `Burst`
fails with `ErrorCode.RateLimited`. Set `ReadOptions.Chunk` to at most `Burst`
bytes or increase `Burst`.

For sequential reads, leave `ReadOptions.Chunk` unset. The layer acquires
quota as it delivers bytes and can stream ranges larger than `Burst`.
See the [core throttle migration](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#throttlelayer-read-admission).

## Native Alluxio service removal

The .NET binding removes `OpenDAL.ServiceConfig.AlluxioServiceConfig` and
the `alluxio` scheme. If you use this service, see the
[Alluxio service migration guidance](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-alluxio-service-removal).
