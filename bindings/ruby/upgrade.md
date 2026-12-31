# Unreleased

## `OpenDal::IO` uses Ruby's record separators and line variables

`gets`, `readline`, `readlines`, and `each_line` now use `$/` as the default
record separator. Pass `"\n"` explicitly to keep reading newline-delimited
records when your application changes `$/`. Each completed record updates `$.`.
`gets` and `readline` also set `$_` to the returned string or `nil` at EOF.

`print` uses `$_` when called without arguments. It honors Ruby's output
field separator (`$,`) and output record separator (`$\`).

## `OpenDal::IO` follows Ruby `IO` default encodings

`OpenDal::IO` now follows Ruby's `IO` default external encoding instead of returning `ASCII-8BIT` unconditionally:

- Opening streams in text mode (`"r"`, `"w"`) now follows Ruby's default external encoding (`Encoding.default_external` for text reads; raw bytes for `"rb"`, `"wb"`, and `io.binmode`). Explicit `:ENCODING` modes and encoding conversion options are rejected with `ArgumentError` until streaming transcoding is implemented.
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
