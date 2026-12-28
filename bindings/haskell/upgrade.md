# Upgrade Guide

## Unreleased

### Breaking Changes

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
