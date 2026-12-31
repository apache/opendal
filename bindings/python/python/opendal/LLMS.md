# Apache OpenDAL for Python · 0.48.0

Run `pip install opendal` in the interpreter that runs your application.
Use `Operator` for synchronous calls and `AsyncOperator` in an event loop.

## Connect to Amazon S3

Use an existing S3 bucket and replace `my-bucket` and `us-west-2` with its
name and region. OpenDAL automatically loads credentials from
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` (also set `AWS_SESSION_TOKEN`
for temporary credentials) or from an IAM role attached to your EC2 instance.

Choose a prefix where you can write and read objects. The example creates or
overwrites `reports/hello.txt` and prints `Hello from OpenDAL!`.

Save this as `example.py` and run `python example.py`.

```python
import opendal

op = opendal.Operator.from_uri("s3://my-bucket/reports?region=us-west-2")
op.write("hello.txt", b"Hello from OpenDAL!")
print(op.read("hello.txt").decode("utf-8"))
```

Catch `opendal.exceptions.NotFound` only where absence is expected. Let
permission, configuration and transport errors propagate. A successful
delete alone cannot tell you whether the object existed.

## Connect to Cloudflare R2

Set `R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY` to your R2 access keys.
Replace the operator definition in the S3 example with the following,
using your account ID and bucket name. Only use trusted endpoints.
Keep credentials out of the URI.

```python
import os

op = opendal.Operator.from_uri(
    "s3://my-bucket/reports",
    region="auto",
    endpoint="https://ACCOUNT_ID.r2.cloudflarestorage.com",
    access_key_id=os.environ["R2_ACCESS_KEY_ID"],
    secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
)
```

## Transfer data

- Pass options as string keyword arguments. Use `**options` for a dictionary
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
  OpenDAL itself.

## Use async I/O

```python
import asyncio
import opendal


async def main():
    op = opendal.AsyncOperator.from_uri("s3://my-bucket/reports?region=us-west-2")
    await op.write("hello.txt", b"Hello")
    async with await op.open("hello.txt", "rb") as source:
        assert await source.read() == b"Hello"


asyncio.run(main())
```

In an existing event loop use `await main()`. Construct the operator before
awaiting its I/O methods. The factory itself is synchronous.

For isolated tests, use `memory://` without credentials. Reuse the same
operator within a test because each new connection has its own store.
