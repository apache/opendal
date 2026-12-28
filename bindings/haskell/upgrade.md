# Upgrade Guide

## Unreleased

### Breaking Changes

#### Consolidate S3 providers

Use the `s3` scheme with `"provider"` in place of removed S3-compatible schemes
such as `minio` or `wasabi`. `r2`, `oci`, and `supabase` retain their own
schemes and are enabled automatically with `services-s3`. See the
[provider migration table](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#consolidate-s3-providers-in-061)
for the complete mapping.

#### Recursive deletion

Replace `removeAllOp path` with `deleteOpWith path recursiveDeleteOption`.
For raw calls, replace `removeAllOpRaw op path` with
`deleteOpWithRaw op path recursiveDeleteOption`.

Recursive deletion of `"a"` now removes the exact entry and the `"a/"` tree.
Use `"a/"` to keep a coexisting file `"a"`. Both forms preserve `"ab/"`.
Clearing `"/"` requires list access and preserves the configured root.

For literal prefix cleanup, collect matching paths with `scanOp` or `scanOpRaw`.
Delete files first, then directories deepest first, waiting for each level to
finish. Skip the root and pass paths without version IDs to avoid permanently
deleting specific versions.

`deleteOp` and `deleteOpRaw` use `defaultDeleteOption`, which disables
recursion. If you implement `MonadOperation`, replace the `removeAllOp` method
with `deleteOpWith` and honor `doRecursive`. The class provides a default
implementation of `deleteOp`.
