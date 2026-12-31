---
title: Common tasks
sidebar_label: Common tasks
description: Task-oriented recipes for OpenDAL in Python — read, write, stream, list, delete, copy, and presign.
---

# Common tasks

These examples assume an `op = opendal.Operator(...)` built as in
the [S3 example](./01-overview.md#amazon-s3). For full signatures, see the
[API reference](https://opendal.apache.org/docs/python/).

A few conventions used throughout:

- Paths are relative to the operator's root; a trailing `/` means a directory
  (`logs/app/` is a directory, `logs/app` is a file).
- `read` returns `bytes`; `write` takes `bytes`.
- The async API mirrors these — use `opendal.AsyncOperator` and `await` each call.

## Read a whole file

```python
data = op.read("path/to/file")     # bytes
text = data.decode()
```

## Read part of a file

```python
data = op.read("path/to/file", offset=0, size=1024)
```

## Stream a large file

Don't load gigabytes into memory — open a file-like object and read in chunks:

```python
with op.open("big.bin", "rb") as f:
    while chunk := f.read(8192):
        ...  # process chunk (bytes)
```

## Write a whole file

```python
op.write("path/to/file", b"Hello, World!")
```

## Stream a large upload

Use `shutil.copyfileobj` to stream a local file to a service that supports
incremental writes. Use the same chunk size for local reads and OpenDAL writes.

```python
import shutil

chunk_size = 8 * 1024 * 1024  # 8 MiB

with open("big.bin", "rb") as src:
    with op.open(
        "uploads/big.bin", "wb", chunk=chunk_size, concurrent=8, abort_on_error=True
    ) as dst:
        shutil.copyfileobj(src, dst, length=chunk_size)
```

`length` controls how many bytes `copyfileobj` reads at a time. `chunk` sets the
OpenDAL write chunk size, subject to service limits. On services that support
parallel uploads, lowering `concurrent` reduces the number of chunks in flight
and can lower peak memory use at the cost of throughput.

Normal exit commits the upload. If the source raises or an async task is
cancelled, OpenDAL closes the handle and discards pending buffers. By default,
the service may retain unfinished multipart uploads or staged files.

`abort_on_error=True` also requests cleanup on exceptional exit. OpenDAL
ignores `Unsupported` during this cleanup and adds other cleanup errors as
notes to the original exception. To handle cleanup errors yourself, call
`dst.abort()` or `await dst.abort()` explicitly. An aborted handle stays
closed even if cleanup fails. An explicit `close()` commits the write, and
bytes already visible on a service can remain visible after an abort.

## Upload concurrently

Use an S3 operator with your bucket, region, and AWS credentials.
Set `chunk` to split a single 32 MiB buffer into four 8 MiB parts.
`concurrent` limits how many parts can upload in parallel. On S3,
setting only the concurrency limit sends this buffer in a single PUT.

```python
chunk = 8 * 1024 * 1024
data = bytes(4 * chunk)
op.write("big.bin", data, chunk=chunk, concurrent=4)
```

## Check existence and metadata

```python
if op.exists("path/to/file"):
    meta = op.stat("path/to/file")
    print(meta.content_length, meta.is_dir)
```

## List a directory

`list` yields the entries under a path:

```python
for entry in op.list("dir/"):
    print(entry.path, entry.metadata.mode)
```

## Walk a tree recursively

```python
for entry in op.list("dir/", recursive=True):
    print(entry.path)
```

## Delete a file or a whole tree

```python
op.delete("path/to/file")    # single path; succeeds even if missing
op.delete("a/", recursive=True)
```

Recursive deletion of `"a"` removes the exact entry and the entire `"a/"` tree.
Use `"a/"` to keep a coexisting file `"a"`. Both forms preserve `"ab/"`.

## Create a directory

```python
op.create_dir("path/to/dir/")   # the trailing slash is optional
```

## Copy and rename

```python
op.copy("from.txt", "to.txt")
op.rename("old.txt", "new.txt")
```

Both require a service that supports them; see
[capability checks](./05-production.md#capability-checks).

## Read data with fsspec

On Python 3.12 or newer, install the separate
[opendalfs](https://github.com/fsspec/opendalfs) adapter with
`pip install opendalfs`. It registers protocols such as `opendal+s3://`
with fsspec. You can also select a service by passing `scheme` to the
generic `opendal` protocol. This example uses pandas and in-memory storage.

```python
import fsspec
import pandas as pd

fs = fsspec.filesystem("opendal", scheme="memory")
fs.pipe("summary.csv", b"year,total\n2025,42\n")
with fs.open("summary.csv", "rb") as f:
    df = pd.read_csv(f)
```

You can pass the same kind of file to `polars.read_csv` or
`pyarrow.csv.read_csv`. For DuckDB, call `con.register_filesystem(fs)` on
your connection before querying `opendal:///summary.csv`. See the
[opendalfs integration examples](https://opendalfs.readthedocs.io/en/latest/integrations/index.html).

## Generate a presigned URL

Hand a time-limited URL to a third party so they can access an object without
your credentials. For S3, configure AWS credentials and use your bucket and region.

Call `presign_read` on `opendal.Operator` to get the request directly.

```python
import opendal

op = opendal.Operator("s3", bucket="my-bucket", region="us-east-1")
req = op.presign_read("path/to/file", 3600)  # expires in 3600s
print(req.method, req.url)
print(req.headers)
```

With `opendal.AsyncOperator`, await `presign_read` to get the request.

```python
import asyncio
import opendal

async def main():
    op = opendal.AsyncOperator("s3", bucket="my-bucket", region="us-east-1")
    req = await op.presign_read("path/to/file", 3600)  # expires in 3600s
    print(req.method, req.url)
    print(req.headers)

asyncio.run(main())
```
