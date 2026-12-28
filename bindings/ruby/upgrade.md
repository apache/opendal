# Unreleased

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
