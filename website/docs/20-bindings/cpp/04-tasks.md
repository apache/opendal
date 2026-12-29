---
title: Common tasks
sidebar_label: Common tasks
description: Delete one object, a batch of explicit paths, or a directory tree with OpenDAL in C++.
---

# Common tasks

These examples use an `opendal::Operator` named `op` as in
[Getting started](./02-getting-started.md).

## Delete one object

`Remove` deletes a single path by default.

```cpp
op.Remove("logs/app.log");
```

## Delete a batch of paths

Use one deleter for the paths you want to delete. Call `Close()` to flush
pending deletions and surface errors. Other objects under `logs/` remain intact.

```cpp
auto deleter = op.GetDeleter();
deleter.Remove("logs/app.log");
deleter.Remove("logs/debug.log");
deleter.Close();
```

## Delete a directory recursively

When `op.Info().delete_with_recursive` is true, set `recursive` to delete the
directory and its descendants. Include the trailing slash to scope the deletion
to `logs/`. Without it, matching depends on the service. For example, the
memory service also matches `logs-old/` when given `"logs"`.

```cpp
opendal::DeleteOptions options;
options.recursive = true;
op.Remove("logs/", options);
```
