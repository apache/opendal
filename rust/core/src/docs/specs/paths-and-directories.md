# Paths and directories

OpenDAL addresses storage entries using `/`-separated paths relative to an
operator's configured `root`. This specification defines the portable path
normalization, file and directory semantics, and cross-operation contracts
promised across supporting services.

## Normalization and root

`Operator` normalizes every input path before dispatch:

- Strip leading `/` characters, collapse consecutive `/` characters, and remove
  `.` components.
- Normalize `""`, `"/"`, and `"."` to the root path `"/"`.
- Preserve a trailing `/` and preserve all other components verbatim, including
  whitespace and `..`.

Local filesystem services reject paths that would escape the configured `root`
through parent-directory (`..`), root, or platform-prefix components with
`ErrorKind::NotFound`.

## Files, directories, and storage hints

Storage backends differ in how they represent directories:

- **Explicit and implicit directories:** A directory exists explicitly when
  created via `create_dir` (such as a directory inode or a zero-byte
  trailing-`/` marker object) or implicitly when at least one entry exists
  beneath `d/`.
- **File and directory coexistence:** On backends where
  `Hints::file_and_dir_coexist()` is `true` (such as flat object stores, KV
  stores, and `memory`), a file `d` and a directory `d/` (or children `d/x`)
  can exist at the same time. On hierarchical backends where it is `false`
  (such as `fs`, `hdfs`, `azdls`, and `webdav`), they cannot coexist.
- **Directory stat support:** When `Hints::dir_stat()` is `true` (natively or
  through `Fallbacks::dir_stat`), an unconditional, unversioned
  `stat("d/")` resolves both explicit and implicit directories to
  `EntryMode::DIR` and returns `ErrorKind::NotFound` for absent directories.

OpenDAL preserves the underlying store's full addressability and does not
enforce cross-request POSIX tree invariants over flat storage.

## Per-operation contract

### File operations

File operations (`read`, `write`, `copy`, `rename`, `restore`, and `compose`)
accept only non-trailing-slash paths. Passing `"/"` or any path ending with `/`
fails before dispatch with `ErrorKind::IsADirectory`. OpenDAL does not define
portable directory `copy` or `rename`.

When `copy` or `rename` targets a non-trailing-slash path `p` and a directory
`p/` already exists, the operation must never modify or delete entries under
`p/`:

- When `Hints::file_and_dir_coexist()` is `true`, the operation creates or
  overwrites file `p` independently of `p/`.
- When `Hints::file_and_dir_coexist()` is `false`, the operation must fail and
  leave `p/` untouched, returning `ErrorKind::IsADirectory` when the backend
  can identify the target as a directory (all services with `Hints::dir_stat()`
  set to `true`).

### `create_dir`

`create_dir(path)` accepts a path with or without a trailing `/`. For any
non-root path without a trailing `/`, `Operator::create_dir` appends `/` before
dispatching to the service stack.

- Creation is recursive (equivalent to `mkdir -p`) and succeeds when the
  directory already exists.
- Services that do not advertise `Capability::create_dir` return
  `ErrorKind::Unsupported`, including for `"/"`.
- Returned directory entries from `list` continue to end with `/`.

### `stat` and `exists`

- **`stat("d/")` (trailing `/`):** Queries directory `d/`. When
  `Hints::dir_stat()` is `true`, resolves existing explicit and implicit
  directories to `EntryMode::DIR` and absent directories to
  `ErrorKind::NotFound`.
- **`stat("p")` (no trailing `/`):** Queries exact path `p` without adding a
  hidden fallback listing on flat stores. Hierarchical services may return
  `EntryMode::DIR` when `p` is a directory, while flat services return
  `ErrorKind::NotFound` when no file `p` exists.

Callers that need portable directory metadata pass a trailing `/`.

### `list` and `lister`

`list` uses literal string prefix matching:

- Without `recursive(true)`, `list(prefix)` folds entries at the next `/`
  delimiter after `prefix`.
- With `recursive(true)`, `list_with(prefix).recursive(true)` returns all
  entries whose paths start with `prefix`.
- Passing a directory path `d/` lists entries under `d/`.
- Listing a missing directory or unmatched prefix returns an empty listing
  rather than `ErrorKind::NotFound`.
- An existing target matching `prefix` (including an explicit directory marker
  `d/` or an exact file `p`) may appear in the listing results. Callers that
  want only strict children filter the target entry themselves.

### `delete` (non-recursive)

Non-recursive `delete(path)` removes a single target and succeeds as a no-op
when the target does not exist, unless an explicit condition fails first.

- **`delete("d/")`:** Scoped to a directory or directory marker. It does not
  delete a coexisting file `d` (on `fs`, passing `"f/"` for a file returns
  `ErrorKind::NotADirectory`). It does not traverse descendants.
- **`delete("p")`:** Removes the exact entry `p`. On flat stores this deletes
  only file `p`; on native hierarchical stores it may remove an empty directory
  named `p`.

### `delete_with(path).recursive(true)`

Recursive deletion requires `Capability::delete_with_recursive` (natively or
through `Fallbacks::recursive_delete`) and is scoped to path-segment
boundaries. It never deletes sibling prefixes such as `d0/`, `dd/`, or
`d-foo`. Simulated recursive deletion rejects version selectors and conditional
preconditions (`version`, `if_match`, `if_none_match`, `if_version_match`,
`if_version_not_match`) with `ErrorKind::Unsupported`.

- **`delete_with("d/").recursive(true)`:** Deletes directory `d/` and all
  descendants under `d/` (`k.starts_with("d/")`). When
  `Hints::file_and_dir_coexist()` is `true`, a coexisting file `d` is
  preserved.
- **`delete_with("d").recursive(true)`:** Deletes the exact entry `d` (if
  present) and all descendants under `d/` (`k == "d" || k.starts_with("d/")`).
- **`delete_with("/").recursive(true)`:** Deletes all entries inside the
  configured `root` while preserving `root` itself. Clearing the root returns
  `ErrorKind::Unsupported` if the service cannot preserve the root, lacks list
  support, or receives a condition or version selector. OpenDAL never applies
  a root condition or version to its children. Named targets do not have these
  extra restrictions.

Callers that want to delete objects matching a non-segment literal prefix
(such as `"events/2026-12-"`) first collect paths from a recursive listing of
that prefix. Delete files first, then directories in descending depth order,
waiting for each level to finish. Skip the root itself. When deleting current objects on
versioned stores, map each `Entry` to its path string rather than passing
`Entry` directly so `IntoDeleteInput` does not forward `meta.version()` into a
version-specific hard delete.

## Outside the portable contract

Callers must not rely on the following properties holding across all services:

- Automatic directory detection on `stat("d")` without a trailing `/`.
- Distinguishing an empty directory, a missing directory, and a file from an
  empty `list("d/")` result, or automatic omission of `"d/"` from `list("d/")`.
- Atomic prevention of coexisting file `d` and directory `d/` on flat stores
  (`Hints::file_and_dir_coexist() == true`), or a built-in conflict-resolution
  policy between them.
- Consistent non-empty directory rejection across all services on non-recursive
  `delete("d/")`.
