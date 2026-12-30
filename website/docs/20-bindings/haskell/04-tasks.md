---
title: Common tasks
sidebar_label: Common tasks
description: Delete a single path or recursively delete a directory with OpenDAL in Haskell.
---

# Common tasks

## Delete a path or directory

With an operator from the [S3 example](./01-overview.md#write-and-read-an-s3-object), use
`deleteOp` to delete a single path. To delete a directory and its contents,
pass `recursiveDeleteOption` to `deleteOpWith`. Keep the trailing slash on
directory paths.

```haskell
runOp op $ do
  deleteOp "old.txt"
  deleteOpWith "archive/" recursiveDeleteOption
```

The raw API returns an `Either OpenDALError ()` for each call in `IO`.

```haskell
deleteOpRaw op "old.txt"
deleteOpWithRaw op "archive/" recursiveDeleteOption
```
