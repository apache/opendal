## Capabilities

Depending on its configuration and the backing system, this service can expose:

- [x] create_dir
- [x] stat
- [x] read
- [x] write
- [x] delete
- [x] list
- [x] copy
- [x] rename
- [ ] ~~presign~~

Inspect the effective capability set with [`opendal_core::Operator::info`] and
[`opendal_core::OperatorInfo::capability`] after building an operator.

## Read

Conditional reads compare `if_modified_since` and `if_unmodified_since` with
the modification time reported by the opened file's metadata, including
subsecond precision when available. When both conditions are set, both must
match.

## Write

Filesystem writes accept a reader and an exact byte range. The writer streams
each range to consecutive file offsets. Use `atomic_write_dir` to keep the
destination unchanged if the source fails. Without staging, opening the
destination creates or truncates it, and an error can leave a partial file.
Keep the source stable and avoid writing in place over the source file.

Reader input with `append`, `direct_io` or a write checksum returns
[`opendal_core::ErrorKind::Unsupported`] before opening the destination.

By default, one `write_source` call covers the entire reader range.
`TimeoutLayer` applies a separate deadline to each `write_source` and
`close` call. For large transfers, set `chunk` to limit the bytes per range
or increase the deadline with
`with_operation_timeout(TimeoutOperation::Write, duration)`. Allow time for
`close` to finish pending writes and sync the file.

With `atomic_write_dir` configured, unconditional writes with `append(true)`
bypass staging and open the target file directly in append mode. Writes with
`if_not_exists(true)` check for an existing destination when committing the
staged file. If the destination exists, the write returns
[`opendal_core::ErrorKind::ConditionNotMatch`] and preserves the existing file.
This also applies when `append(true)` is set alongside `if_not_exists(true)`.

On Linux, the conditional commit uses `RENAME_NOREPLACE` and returns
[`opendal_core::ErrorKind::Unsupported`] when the kernel or filesystem lacks
it. Other platforms publish the staged file through a hard link that
atomically fails on an existing destination. The staging directory and the
destination must be on the same filesystem. Without `atomic_write_dir`,
conditional writes use exclusive file creation on all supported platforms.

If a filesystem write fails during an append, the writer rejects further
writes and `close()`. Check the file before retrying with a new writer because
an in-place append can leave part of the data in the file.

## List

When set, `start_after` returns entries in lexicographic order and excludes
paths at or before the marker in both non-recursive and recursive listings.
Pass a path relative to the operator root, including the trailing `/` for a
directory entry. Pass an empty marker to start a sorted listing from the
beginning.

With `start_after`, the service reads and sorts each visited directory before
yielding its entries. This can increase latency and memory usage for large
directories. With `start_after` unset, the traversal follows the order of
entries from the filesystem.

When `glob` is set, the service evaluates the pattern natively during directory
traversal, entering leading literal directories directly and skipping
subdirectories that cannot match. Discovered subdirectories that become
unreadable or disappear during traversal are skipped, while errors on the
starting and leading literal directories are returned.

Symbolic links are not traversed during recursive or `glob` directory scans, so
discovered directory symlinks do not cause duplicate traversal or cycles.
Symbolic links in the starting path (such as `list_with("alias/")`) or in a
leading literal `glob` prefix that the service opens directly as the scan root
(such as `alias/*` or `alias/**/*.jpg`) are followed. Patterns that can match
the link entry itself (such as `alias/**` or `alias/**/`) start scanning in its
parent directory, where `alias` is encountered as a discovered symlink rather
than opened as the scan root.

When `start_after` is unset, discovered symlinks are read without resolving
their targets during scanning. Streaming directory-only globs (patterns ending
with `/`, such as `*/` or `**/`) therefore match only real directories and do
not match or descend into discovered symlinks, while emitted symlink entries
have their target mode and trailing `/` resolved afterward (links whose target
lookup returns [`opendal_core::ErrorKind::NotFound`] keep
[`opendal_core::EntryMode::Unknown`], whereas other target lookup errors such as
[`opendal_core::ErrorKind::NotADirectory`] are returned). When `start_after` is
set, the service resolves discovered symlinks before cursor filtering and
sorting so directory symlinks carry their trailing `/` in lexicographic order;
a directory-only glob can therefore match a discovered directory symlink entry
itself when `start_after` is set, while traversal still skips its children in
both modes.

## Delete

Recursive deletion targets the named filesystem entry. Deleting `a/`
recursively removes that directory and its descendants and leaves siblings
such as `ab/` intact. Use the trailing slash for portable directory deletion.

For the configured root (`/`), a non-recursive delete succeeds and leaves the
root and its contents intact. A recursive delete of `/` removes all children
inside the configured root and preserves the root directory itself.

Deleting a symbolic link removes the link and preserves its target, even with
recursive deletion enabled. Use a path without a trailing `/` to delete a
dangling link.

A trailing `/` requires a directory target. A symbolic link to a file returns
[`opendal_core::ErrorKind::NotADirectory`] when addressed this way. If the link
target is missing, deletion through a directory path succeeds and leaves the
link in place.

## Copy

`copy` operates on a single regular file. It rejects directory sources and
directory targets with [`opendal_core::ErrorKind::IsADirectory`], rejects
non-regular sources (such as device files) without modifying the destination,
and rejects same-file aliases (including hard links and symbolic links) with
[`opendal_core::ErrorKind::IsSameFile`] before truncating the destination.

On Linux, `copy` attempts a copy-on-write reflink when supported by the
filesystem and falls back to kernel-assisted or buffered copying. It preserves
file permissions and supported user metadata (on Unix).

## Rename

On Linux, `rename_with(...).if_not_exists(true)` atomically moves the source
only when the destination is absent. If the destination exists, the operation
returns [`opendal_core::ErrorKind::ConditionNotMatch`] and preserves both files.
The option requires kernel and filesystem support for `RENAME_NOREPLACE`.
Otherwise, the operation returns [`opendal_core::ErrorKind::Unsupported`].

## Configuration

Use [`crate::FsConfig`] for serializable configuration and this builder's
methods for direct construction. The field and method documentation defines
accepted values, defaults, and environment interaction.

### Direct I/O

Enable `direct_io` on Linux to bypass the kernel page cache for file reads and
writes. The service handles the alignment of buffers, offsets, and lengths.
Opening a file for direct I/O returns [`opendal_core::ErrorKind::Unsupported`]
if the backing filesystem or file does not support it. `copy` still uses
reflink or buffered copying rather than `O_DIRECT`. Append and streaming reader
writes are unsupported when `direct_io` is enabled.

On Linux, finish all direct I/O before calling `fork()`. The service uses
heap-allocated buffers, and running `O_DIRECT` operations concurrently with
`fork()` can corrupt data.

## Example

### Via Builder

```rust,ignore
use std::sync::Arc;

use anyhow::Result;
use opendal::services::Fs;
use opendal::Operator;

#[tokio::main]
async fn main() -> Result<()> {
    // Create fs backend builder.
    let mut builder = Fs::default()
        // Set the root for fs, all operations will happen under this root.
        //
        // NOTE: the root must be absolute path.
        .root("/tmp");

    let op: Operator = Operator::new(builder)?;

    Ok(())
}
```
