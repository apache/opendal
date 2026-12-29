# Unreleased

## `OpenDal::IO` follows Ruby `IO` default encodings and globals

`OpenDal::IO` now follows Ruby's `IO` default encoding and global-variable semantics instead of returning `ASCII-8BIT` unconditionally:

- Opening streams in text mode (`"r"`, `"w"`) now follows Ruby's defaults (`Encoding.default_external` and `Encoding.default_internal`), and writes are transcoded when an external encoding or conversion option is configured. Use binary modes (`"rb"`, `"wb"`) or call `io.binmode` to preserve raw `ASCII-8BIT` bytes without encoding conversion.
- `OpenDal::IO#gets` and `#readline` update `$_` and `$.`; `#print` with no arguments writes `$_` and respects `$,` and `$\`.
- Conversion options (`invalid:`, `undef:`, `replace:`, `fallback:`, `xml:`, `universal_newline:`, `cr_newline:`, `crlf_newline:`, `newline:`) are currently applied per call and reject newline decorators in binary mode. Persistent streaming conversion state across separate calls (such as single-BOM `UTF-16` writes or multi-write `xml: :attr`) is planned for a follow-up.
- `Operator#open` with a block closes and commits on normal completion and `break` (propagating close errors), and drops uncommitted writes on block exceptions without calling backend `abort`. Rollback is not guaranteed if writes are already visible on the backend.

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
