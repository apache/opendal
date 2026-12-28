# Upgrade Guide

## Unreleased

### Breaking Changes

#### Recursive deletion

Replace `removeAllOp path` with `deleteOpWith path recursiveDeleteOption`.
For raw calls, replace `removeAllOpRaw op path` with
`deleteOpWithRaw op path recursiveDeleteOption`. Pass the same path, including
any trailing slash.

`deleteOp` and `deleteOpRaw` use `defaultDeleteOption`, which disables
recursion. If you implement `MonadOperation`, replace the `removeAllOp` method
with `deleteOpWith` and honor `doRecursive`. The class provides a default
implementation of `deleteOp`.
