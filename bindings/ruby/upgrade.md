# Unreleased

## `OpenDal::IO` follows Ruby `IO` default encodings and globals

`OpenDal::IO` now follows Ruby's `IO` encoding, conversion-option, and global-variable semantics instead of returning `ASCII-8BIT` unconditionally:

- Opening a reader in text mode (`op.open(path, "r")`) now uses `Encoding.default_external` (typically `UTF-8`) and `Encoding.default_internal` instead of `ASCII-8BIT`. Open binary data with `"rb"` (or call `io.binmode`) to read `ASCII-8BIT` bytes without encoding conversion.
- `OpenDal::IO#gets` and `#readline` update `$_` and `$.`; `#print` with no arguments writes `$_` and respects `$,` and `$\`.
- Encoding conversion options (`invalid:`, `undef:`, `replace:`, `fallback:`, `xml:`, `universal_newline:`, `cr_newline:`, `crlf_newline:`, `newline:`) match Ruby `IO` on both reads and writes, including rejecting newline decorators in binary mode.

## Consolidate S3 providers

Use the `s3` scheme with `"provider"` in place of removed S3-compatible schemes
such as `minio` or `wasabi`. `r2`, `oci`, and `supabase` retain their own
schemes and are enabled automatically by `services-s3`. See the
[provider migration table](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#consolidate-s3-providers-in-061)
for the complete mapping.

## Native IPMFS service removal

The Ruby binding drops the `ipmfs` scheme for Kubo's mutable file system.
See the [IPFS and IPMFS migration guide](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-ipfs-and-ipmfs-service-removal).

## Recursive deletion

Replace `op.remove_all(path)` with `op.delete(path, recursive: true)`.
`op.delete(path)` still deletes only the specified path.

Recursive deletion of `"a"` now removes the exact entry and the `"a/"` tree.
Use `"a/"` to keep a coexisting file `"a"`. Both forms preserve `"ab/"`.
Clearing `"/"` requires list access and preserves the configured root.

For literal prefix cleanup, collect matching paths from a recursive listing.
Delete files first, then directories deepest first, waiting for each level to
finish. Skip the root and pass paths without version IDs to avoid permanently
deleting specific versions.

## Capabilities and storage hints

Use `op.hints.shared` in place of `op.capability.shared`. The same hints
are available through `op.info.hints`, which reports `shared`,
`file_and_dir_coexist`, and `dir_stat`.

Capability limits remain Ruby integers and preserve the full unsigned 64-bit
range. Unset limits return `nil`. Capability predicates for best-effort
options, including presentation headers and list page limits, have been removed.
