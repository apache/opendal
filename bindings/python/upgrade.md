# Unreleased

## Unicode operation paths

Pass `str` or `os.PathLike[str]` to synchronous and asynchronous operations.
Byte paths raise `TypeError` and lone surrogates raise `UnicodeEncodeError`.
For local files with non-UTF-8 names, use native filesystem tools to rename
or copy them to UTF-8 names before accessing them through OpenDAL.

Older versions could replace invalid bytes with U+FFFD (`�`) or change a
valid name through the local filesystem encoding. List existing objects and
check their contents before copying or renaming them to the intended names.
Use the exact listed path, including any literal `�`. Multiple inputs may
have mapped to the same object. Upgrading does not restore overwritten data.

## File writes on exceptional exit

Previously, leaving `with` or `async with` after an exception could commit
a partial write. OpenDAL now drops the unfinished writer and closes the
handle when an exception escapes, including on task cancellation. To keep
a partial result intentionally, call `close()` or `await file.close()`
before the exception leaves the block.

Use `open(..., abort_on_error=True)` to request cleanup of staged files
and multipart uploads on exceptional exit. Call `file.abort()` or
`await file.abort()` to request cleanup explicitly and handle errors.
Services can retain bytes that were already visible.

## SFTP timeouts

Remove `acquire_timeout` and `connect_timeout` from `SftpConfig` and SFTP
operator arguments. To set operation and I/O deadlines, apply
`opendal.layers.TimeoutLayer(timeout=..., io_timeout=...)` with values in seconds.

## S3 providers in 0.49.0

Use `Scheme.S3` and `S3Config` in place of the removed preset variants and
config classes. For example, use
`Operator("s3", provider="minio", bucket="bucket", endpoint="https://minio.example.com")`.
Custom builds need `services-s3`, which also enables `Scheme.R2`, `Scheme.Oci`,
and `Scheme.Supabase` without separate `services-r2`, `services-oci`, or
`services-supabase` Cargo features. See the
[provider migration table](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#consolidate-s3-providers-in-061)
for the complete mapping, including explicit endpoint and region settings.

The synchronous and asynchronous operator pickle reconstructors translate
legacy preset names and URIs when S3 is enabled. They preserve explicit
options and replay layers. Re-pickle restored operators to store the new
configuration. Update source code, external configuration and jobs that
reference removed enum members or config classes directly. The migration
only applies to operator pickle reconstruction.

## Pickling and copying layered operators in 0.49.0

Starting in 0.49.0, `pickle`, `copy.copy` and `copy.deepcopy` preserve layers
added with `.layer()` on `Operator` and `AsyncOperator`. Remove code that
reapplies these layers to new payloads. Otherwise you stack the same policies
twice, which can change retries, timeouts and concurrency limits.

Upgrade consumers before producers. Readers can still load 0.48.x pickles,
which contain only the base configuration, including any declared layers.
Reapply dynamic layers only for known old jobs. If you cannot distinguish
formats, drain or separate the old queue before switching producers. Retire
the workaround once those jobs finish. Keep new layered payloads away from
old readers, including during rollback.

## Recursive deletion

Replace `op.remove_all(path)` with `op.delete(path, recursive=True)`.
For `AsyncOperator`, use `await op.delete(path, recursive=True)`.
Deletion remains non-recursive by default.

Recursive deletion of `"a"` now removes the exact entry and the `"a/"` tree.
Use `"a/"` to keep a coexisting file `"a"`. Both forms preserve `"ab/"`.
Clearing `"/"` requires list access and preserves the configured root.

For literal prefix cleanup, collect matching paths from a recursive listing.
Delete files first, then directories deepest first, waiting for each level to
finish. Skip the root and pass paths without version IDs to avoid permanently
deleting specific versions.

## Remove the unused read gap

Remove the `gap` keyword from `read()` and `open()` and from any option
dictionaries passed to them. It had no effect on single-range reads. This
applies to both `Operator` and `AsyncOperator`.

## Capabilities and storage hints

Use `op.hints().shared` in place of `op.capability().shared` on both
`Operator` and `AsyncOperator`. `Hints` also reports
`file_and_dir_coexist` and `dir_stat` and is importable from
`opendal.capability`.

Capability size limits remain `int | None` and cover the full unsigned
64-bit range. Submit presentation headers, response overrides, and listing
page limits directly through their options. Services can ignore these options,
and their capability properties have been removed. A write with
`user_metadata`, including an empty dictionary, requires
`op.capability().write_with_user_metadata`.

## Native TiKV service removal

Custom builds can no longer enable `services-tikv`. If you enabled it,
replace operators that use the `tikv` scheme.
See the [TiKV migration guide](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-tikv-service-removal).

## Native monoiofs service removal

Custom builds can no longer enable `services-monoiofs`. Use `fs` for
ordinary local file I/O.
See the [monoiofs migration guide](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-monoiofs-service-removal).

## Native IPFS and IPMFS service removal

The Python binding removes the `ipfs` and `ipmfs` schemes, `Scheme.Ipfs` and
`Scheme.Ipmfs` from `opendal.services`, and `IpfsConfig` and `IpmfsConfig`
from `opendal.config`. Remove `services-ipfs` and `services-ipmfs` from custom
Cargo builds.

Removing enum members shifts the integer values of later members in builds
that included them. Before upgrading, use the same version and feature set
that wrote any stored integers to map `int(member)` to `member.value`. Store
the scheme strings and compare named members instead of integer literals.
See the [IPFS and IPMFS migration guide](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-ipfs-and-ipmfs-service-removal).

## Python 3.11 minimum version

Upgrade to Python 3.11 or later before installing the new binding. If you
need to stay on Python 3.10, pin `opendal==0.47.12`.

## Native Alluxio service removal

The `alluxio` scheme, `opendal.services.Scheme.Alluxio`, and
`opendal.config.AlluxioConfig` have been removed.

Removing `Scheme.Alluxio` shifts the integer values of later members in builds
that included it. These integers depend on the binding version and enabled
Cargo features. Replace comparisons to integer literals with named comparisons
such as `scheme == Scheme.Azblob`. Persist the service name from `scheme.value`,
such as `"azblob"`.

Before upgrading, use the original binding version and feature set that wrote
your data to map `int(member)` to `member.value` for each member. Rewrite stored
integers as service-name strings using that mapping. The upgraded binding
rejects operator construction for entries that map to `"alluxio"`. For those
entries, follow the [Alluxio service migration guidance](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-alluxio-service-removal).

## Checksum mismatch exception

`Operator.write`, `AsyncOperator.write`, `File.close`, and `AsyncFile.close`
raise `opendal.exceptions.ChecksumMismatch` when OpenDAL reports a checksum
mismatch. `ChecksumMismatch` inherits directly from Python's `Exception`.

`File.write`, `AsyncFile.write`, and `File.flush` raise a subtype of both
`ChecksumMismatch` and `OSError`. Existing `except OSError` handlers still catch
checksum failures from those three methods. Use `except ChecksumMismatch` to
handle checksum failures from any of the methods above.

In development builds where `ChecksumMismatch` inherited from `Unexpected`,
`except Unexpected` also caught checksum failures. To keep one handler for both
errors, use `except (ChecksumMismatch, Unexpected)`.

## Moka and MiniMoka configuration durations

`MokaConfig` and `MiniMokaConfig` accept `datetime.timedelta` or a duration
string such as `"5s"` for `time_to_live` and `time_to_idle`. Pass these typed
configs to `Operator.from_config` or `AsyncOperator.from_config`. String
configuration still accepts duration strings, and `timedelta` values retain
microsecond precision.

# Upgrade to v0.47

## Breaking change: Hugging Face config requires `repo_type`

The `hf` service no longer relies on the backend's implicit `model` default. Set `repo_type` explicitly when creating Hugging Face operators:

```diff
-op = opendal.Operator("hf", repo_id="username/repo")
+op = opendal.Operator("hf", repo_type="model", repo_id="username/repo")
```

Use the appropriate value for the repository: `model`, `dataset`, `space`, or `bucket`.

## Breaking change: Module exports are explicit

`opendal.__init__` now only re-exports the `capability`, `exceptions`, `file`, `layers`, `services`, `types`, `Operator`, and `AsyncOperator` symbols. Imports such as:

```python
from opendal import Metadata, Layer
```

no longer work. Update them to use the dedicated submodules:

```python
from opendal.types import Metadata
from opendal.layers import Layer
```

The legacy helper module `opendal.__base` has also been removed together with `_Base`.

## Breaking change: Capability accessors renamed

Both `Operator.full_capability()` and `AsyncOperator.full_capability()` have been renamed to `capability()`. Adjust your code accordingly:

```diff
-caps = op.full_capability()
+caps = op.capability()
```

## Breaking change: Service identifiers now have typed enums

The constructors for `Operator` / `AsyncOperator` provide overloads that accept `opendal.services.Scheme` members. While plain strings are still accepted at runtime, type checkers (ty/mypy) expect the new enum values. Migrate code bases that relied on importing the old `Scheme` enum from `opendal` to `from opendal import services` and use `services.Scheme.<NAME>`.

# Upgrade to v0.46

## Breaking change: Native blocking API removed

OpenDAL has removed the native blocking API in the core. The Python binding's blocking API now uses an async runtime internally. This is a transparent change and should not affect most users, but:

- The blocking API now requires an async runtime to be available
- Performance characteristics may be slightly different
- All blocking operations are now implemented as async operations running in a tokio runtime

## Breaking change: Removed services

The following services have been removed due to lack of maintainers and users:

- `atomicserver` - This service is no longer supported
- `icloud` - This service is no longer supported
- `nebula-graph` - This service is no longer supported

If you were using any of these services, you'll need to migrate to an alternative storage backend.

## Breaking change: Chainsafe service removed

The Chainsafe service has been sunset and is no longer available.

# Upgrade to v0.44

## Breaking change

Because of [a TLS lib issue](https://github.com/apache/opendal/issues/3650), we temporarily disable the `services-ftp` feature.

# Upgrade to v0.42

## Breaking change for layers

Operator and BlockingOperator won't accept `layers` anymore. Instead, we provide a `layer` API:

```python
op = opendal.Operator("memory").layer(opendal.layers.RetryLayer())
```

We removed not used layers `ConcurrentLimitLayer` and `ImmutableIndexLayer` along with this change.

## File and AsyncFile

OpenDAL removes `Reader` and `AsyncReader` classes, instead, we provide file-like object `File` and `AsyncFile`.

Open a file for reading in blocking way:

```python
with op.open(filename, "rb") as r:
    content = r.read()

# With read options
with op.open(filename, "rb", offset=1024, size=2048) as r:
    content = r.read()
```

Open a file for reading in async way:

```python
async with await op.open(filename, "rb") as r:
    content = await r.read()

# With read options
async with await op.open(filename, "rb", offset=1024, size=2048) as r:
    content = await r.read()
```

Open a file for writing:

```python
# Blocking write
with op.open(filename, "wb") as w:
    w.write(b"hello world")

# With write options
with op.open(filename, "wb", content_type="text/plain", if_not_exists=True) as w:
    w.write(b"hello world")

# Async write
async with await op.open(filename, "wb") as w:
    await w.write(b"hello world")
```

## Breaking change for Errors

We remove the old error classes and provide a couple of Exception based class for the error handling.

1. `opendal.Error` is based class for all the exceptions now.
2. `opendal.exceptions.Unexpected` is added.
3. `opendal.exceptions.Unsupported` is added.
4. `opendal.exceptions.ConfigInvalid` is added.
5. `opendal.exceptions.NotFound` is added.
6. `opendal.exceptions.PermissionDenied` is added.
7. `opendal.exceptions.IsADirectory` is added.
8. `opendal.exceptions.NotADirectory` is added.
9. `opendal.exceptions.AlreadyExists` is added.
10. `opendal.exceptions.IsSameFile` is added.
11. `opendal.exceptions.ConditionNotMatch` is added.
12. `opendal.exceptions.ContentTruncated` is added.
13. `opendal.exceptions.ContentIncomplete` is added.
14. `opendal.exceptions.InvalidInput` is added.
