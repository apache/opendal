# Apache OpenDAL for Python · 0.48.0

Install `opendal` in the interpreter that runs your application. Use the
blocking `Operator` in synchronous code and `AsyncOperator` in an event loop.
Each new `memory://` operator starts empty. Pass one instance into the code
under test so writes and reads share the same store.

## Test a complete operation

```python
import opendal
from opendal.exceptions import NotFound

op = opendal.Operator.from_uri("memory://")
op.write("hello.txt", b"Hello")
data = op.read("hello.txt")
assert data.decode("utf-8") == "Hello"
assert op.stat("hello.txt").content_length == len(data)
with op.open("hello.txt", "rb") as source:
    assert source.read(2) == b"He"
op.delete("hello.txt")
try:
    op.read("hello.txt")
except NotFound:
    pass
else:
    raise AssertionError("expected a missing object")
```

Catch `NotFound` only where absence is expected. Let permission, configuration
and transport errors propagate. A successful delete alone cannot tell you
whether the object existed.

## Connect and transfer

- Start with a trusted URI. For example,
  `opendal.Operator.from_uri("s3://my-bucket/reports", region="us-west-2")`
  roots paths under `reports/`. Supply credentials separately. Pass extra
  options as string keyword arguments. Use `**options` for a dictionary
  with dotted keys. A matching keyword overrides the query value.
- Use `op.read(path, offset=0, size=1024)` for a byte range. Whole reads
  return `bytes`. Decode only when the encoding is known. For larger objects,
  read from `op.open(path, "rb")` until `read(n)` returns empty bytes. Write
  chunks under `with op.open(path, "wb") as out:` and handle errors from
  leaving the block as well as from `out.write(chunk)`.
- Iterate `op.list("daily/", recursive=True)` and use each `entry.path` as
  returned. Keep directory slashes. Check `op.capability()` for optional
  operations before relying on them.
- For pandas or other fsspec clients install `opendalfs` separately. It
  registers protocols such as `opendal+s3://` with fsspec. Pass `s3://` to
  OpenDAL itself. Reopening a memory URI through another client creates a
  separate store.

## Use async I/O

```python
import asyncio
import opendal


async def main():
    op = opendal.AsyncOperator.from_uri("memory://")
    await op.write("hello.txt", b"Hello")
    async with await op.open("hello.txt", "rb") as source:
        assert await source.read() == b"Hello"
    await op.delete("hello.txt")


asyncio.run(main())
```

In an existing event loop use `await main()`. Construct the operator before
awaiting its I/O methods. The factory itself is synchronous.
