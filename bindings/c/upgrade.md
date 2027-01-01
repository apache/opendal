# Unreleased

## Recursive deletion

Recursive deletion of `"a"` now removes the exact entry and the `"a/"` tree.
Use `"a/"` to keep a coexisting file `"a"`. Both forms preserve `"ab/"`.
Clearing `"/"` requires list access and preserves the configured root.

For literal prefix cleanup, collect matching paths from a recursive listing.
Delete files first, then directories deepest first, waiting for each level to
finish. Skip the root and pass paths without version IDs to avoid permanently
deleting specific versions.

## Default services

Cargo now enables `opendal/services-s3` by default (covering S3, Cloudflare R2,
OCI, and Supabase; the separate `services-r2`, `services-oci`, and
`services-supabase` features have been removed). To keep the previous
memory-only build, run `cargo build --no-default-features`.

CMake now defaults to `-DFEATURES=default,opendal/services-fs`. An explicit
or cached `FEATURES` list still replaces the defaults. Include `default` to
enable S3 (including R2, OCI, and Supabase) in an existing build, or use
`-DFEATURES=opendal/services-fs` to keep only memory and the local filesystem.

For S3-compatible services that previously used standalone schemes (such as
`minio` or `wasabi`), use the `s3` scheme with the `provider` option. See the
[provider migration table](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#consolidate-s3-providers-in-061).

## C ABI 3

Remove calls to `opendal_read_options_set_gap` and
`opendal_reader_options_set_gap`. Neither affected single-range reads.
Rebuild with matching ABI 3 headers and libraries. Dynamic loaders must
check that `opendal_c_abi_version()` returns 3 before resolving operation
symbols and remove both setters from their symbol tables. The 72-byte
capability snapshot introduced in ABI 2 is unchanged.

## Write verification

Use a matching header and library for `opendal_write_options_set_checksum`.
The existing opaque write options handle and its entry points are unchanged.
To verify a write against raw CRC32C bytes from a trusted manifest, call
`opendal_write_options_set_checksum(opts, "crc32c", digest, 4)`. CRCs use
big-endian order. Check the return value before writing. Invalid arguments
return an error to free with `opendal_error_free` and keep the previous
setting. The setter copies the digest.

Pass `NULL, 0` for the last two arguments to ask the service to compute a
full-file checksum with a named algorithm. The name `"any"` also allows
part-level verification. To clear the option, pass `NULL, NULL, 0` after
`opts`. Use `opendal_operator_write_with_metadata` to retrieve the result.
A service that verifies each part separately may omit the full-file digest.

## Full-file checksum metadata

Use a matching header and library for the checksum functions. To request a
stored checksum, allocate `opts` with `opendal_stat_options_new()`, call
`opendal_stat_options_set_checksum(opts, true)` and pass `opts` to
`opendal_operator_stat_with()`. Release it with `opendal_stat_options_free(opts)`.
The hint defaults to `false`. Services can ignore it or return a checksum by default.

`opendal_metadata_checksum(meta, &digest)` returns a library-owned algorithm
name and writes raw bytes to `digest`. Free the bytes with
`opendal_bytes_free(&digest)` after use, including before reusing the output.
If the checksum is absent, the function returns `NULL` and clears the output.

## Native IPFS, IPMFS, TiKV, and monoiofs service removal

Libraries built with `services-go-common` or its platform features no longer
include `ipfs` or `ipmfs`. The default CMake build is unchanged.

Remove `opendal/services-ipfs`, `opendal/services-ipmfs`, `opendal/services-tikv`,
and `opendal/services-monoiofs` from CMake `FEATURES` or Cargo `--features`
and rebuild the library. Swift users building the C library with `make build-c`
should remove the same entries from `OPENDAL_FEATURES`. For ordinary local
file I/O, replace `opendal/services-monoiofs` with `opendal/services-fs`.

See the migration guides for [IPFS and IPMFS](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-ipfs-and-ipmfs-service-removal),
[TiKV](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-tikv-service-removal),
and [monoiofs](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-monoiofs-service-removal).

## Conditional rename

Use `opendal_operator_rename_with` or `opendal_operator_rename_with_options_and_cancel`
with an `opendal_rename_options` handle from `opendal_rename_options_new`.
Set `opendal_rename_options_set_if_not_exists(opts, true)` to require an absent
destination, then release the handle with `opendal_rename_options_free`.
The new symbols extend the ABI. Existing callers can keep using
`opendal_operator_rename` and `opendal_operator_rename_with_cancel`.

## Restore a file

`opendal_operator_restore` recovers a deleted file. To select a version,
allocate an opaque handle with `opendal_restore_options_new()`, set the
version with `opendal_restore_options_set_version()` and pass the handle to
`opendal_operator_restore_with()` or `opendal_operator_restore_with_cancel()`.
Set `opendal_restore_options_set_if_not_exists(opts, true)` to protect a
recreated file. Release the handle with `opendal_restore_options_free()`.

Use a matching header and library when calling these functions.

## Output parameters replace result structs

Functions that returned an `opendal_result_*` struct now return an
`opendal_error *` and write the result to caller-provided storage. A `NULL`
return value indicates success. Free any non-`NULL` error with
`opendal_error_free`.

```diff
-opendal_result_read result = opendal_operator_read(op, path);
-if (result.error != NULL) {
-    opendal_error_free(result.error);
+opendal_bytes data;
+opendal_error *error = opendal_operator_read(op, path, &data);
+if (error != NULL) {
+    opendal_error_free(error);
 } else {
-    opendal_bytes_free(&result.data);
+    opendal_bytes_free(&data);
 }
```

For a handle result, pass the address of a pointer of the corresponding type.
For example, `opendal_operator_stat` takes an `opendal_metadata **` output.
See [Output parameters](README.md#output-parameters) for output storage and
ownership rules. Update FFI declarations and rebuild callers with `opendal.h`
and `libopendal_c` from the same OpenDAL version.

## `opendal_capability` ABI change

C ABI 2 replaces the capability fields with a 72-byte snapshot. Pass the
buffer capacity in bytes as the third argument. Use `OPENDAL_CAP_*` with
`opendal_capability_has()` to query boolean capabilities.

```c
opendal_capability cap;
size_t required = opendal_operator_info_get_capability(info, &cap, sizeof(cap));
if (opendal_capability_has(&cap, OPENDAL_CAP_WRITE_CAN_MULTI)) {
    uint64_t max_part_size = cap.write_multi_max_size;
}

uint64_t hints = opendal_operator_info_get_hints(info);
bool shared = opendal_hints_has(hints, OPENDAL_HINT_SHARED);
```

The function returns the full snapshot size. Pass `NULL` or a capacity of zero
to query that size. `cap.struct_size` records the bytes written when the output
has space for this field. Read a limit only if the complete field is inside the
written prefix. The flag helper checks the prefix before reading a flag word.
The six limit fields are `uint64_t`, with zero for an unset limit.

Use `opendal_operator_info_get_hints()` for `shared`, `dir_stat`, and
`file_and_dir_coexist`. List limits, write presentation headers, and
response overrides are best-effort options. Pass them through their existing
setters when needed.

When moving on from ABI 2, follow the [ABI 3 migration](#c-abi-3) above.

## Deleter concurrency

Use the opaque `opendal_deleter_options` handle to set concurrency. Callers of
`opendal_operator_deleter` and `opendal_operator_deleter_with_cancel` keep
one backend task at a time. To set a higher limit, use a matching header and
library, call `opendal_deleter_options_set_concurrent` on a handle from
`opendal_deleter_options_new`, and pass it to
`opendal_operator_deleter_with_options`. You can free the options with
`opendal_deleter_options_free` immediately after creation.

## Opaque operation options

The list, stat, delete, read, reader, write, and copy option types are now
opaque. Replace stack allocation, struct literals, and field assignments
with calls to `*_new`, `*_set_*`, and `*_free` functions. Pass `NULL`
when an operation should use its defaults. Allocate a fresh handle to reset
an optional scalar that has no clear setter.

```diff
-opendal_read_options opts = {0};
-opts.offset = 10;
-opts.has_length = true;
-opts.length = 20;
-opendal_error *error = opendal_operator_read_with(op, path, &opts, &data);
+opendal_read_options *opts = opendal_read_options_new();
+opendal_read_options_set_range(opts, 10, 20);
+opendal_error *error = opendal_operator_read_with(op, path, opts, &data);
+opendal_read_options_free(opts);
```

String and write metadata setters copy their inputs before returning.

Use `opendal_copy_options_set_replace_metadata(opts, true)` to clear the
copied metadata with `opendal_operator_copy_with()` or
`opendal_operator_copier_with()`. Check `OPENDAL_CAP_COPY_WITH_REPLACE_METADATA`
before enabling it. The capability also allows copying onto the same path.
Changing an input buffer later leaves the option value unchanged. Call the
setter again to replace it. Pass `NULL` to a string setter to clear that
option or `""` to set it to an empty string.

Update native callers and any FFI declarations that expose the old structs,
including callers through Zig's C imports.

# Upgrade to v0.45

Change to use `Cmake` to build the C binding.

# Upgrade to v0.42

The naming convention for C binding has been altered.

## Struct Naming

Renaming certain struct names for consistency.

- `opendal_operator_ptr` => `opendal_operator`
- `opendal_blocking_lister` => `opendal_lister`
- `opendal_list_entry` => `opendal_entry`

## API Naming

We've eliminated the `blocking_` prefix from our API because C binding doesn't currently support async. In the future, we plan to introduce APIs such as `opendal_operator_async_write`.

- `opendal_operator_blocking_write` => `opendal_operator_write`
- `opendal_operator_blocking_read` => `opendal_operator_read`
