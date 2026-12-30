---
sidebar_label: Python
slug: /bindings/python
description: Write and read an S3 object in Python, then connect to Cloudflare R2, Google Cloud Storage, or local disk.
---

# Apache OpenDAL™ for Python

Read and write objects in Python with `Operator` for synchronous code or `AsyncOperator` for asyncio.

## Installation

With Python 3.11 or later, install OpenDAL from [PyPI](https://pypi.org/project/opendal/).

```shell
pip install opendal
```

For free-threaded CPython 3.14, run `python3.14t -m pip install opendal`.
Pip selects a wheel with the `cp314t` ABI tag when one is available for your
platform. Check the [files on PyPI](https://pypi.org/project/opendal/#files)
for supported targets. OpenDAL drops support for a Python version in the first
release line after that version reaches [end of life](https://devguide.python.org/versions/).

<details>
<summary>Install with Conda</summary>

From Anaconda main

```shell
conda install opendal
```

From conda-forge

```shell
conda install conda-forge::opendal
```

</details>

## Amazon S3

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

`write` takes bytes and `read` returns bytes. Decode the result only for text.

## Cloudflare R2 and other S3-compatible stores

For Cloudflare R2, use the [`r2`](/services/r2/) scheme and replace
`ACCOUNT_ID` and `my-bucket` with your account ID and bucket name. Set
`R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY` to your
[R2 S3 credentials](https://developers.cloudflare.com/r2/api/tokens/).
Replace the operator definition above and keep the same write and read calls.

```python
import os

op = opendal.Operator.from_uri(
    "r2://my-bucket/reports",
    account_id="ACCOUNT_ID",
    access_key_id=os.environ["R2_ACCESS_KEY_ID"],
    secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
)
```

For MinIO, use `s3` with your server's access keys, `endpoint` (for example,
`https://minio.example.com`) and signing `region` (often `us-east-1`). Keep the
bucket name out of the endpoint.

Bindings built with the upcoming Rust 0.61 also support the `provider` option.
See [Compatible providers](/services/s3/#compatible-providers).

## Google Cloud Storage

Use [Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials).
For example, set `GOOGLE_APPLICATION_CREDENTIALS` to the path of your
service account JSON file. Replace the operator definition with the following
line and use your GCS bucket name.

```python
op = opendal.Operator.from_uri("gcs://my-bucket/reports")
```

## Async usage {#blocking-vs-async}

Use `AsyncOperator` in an event loop. Its constructor is synchronous.
Await each I/O operation.

```python
import asyncio
import opendal


async def main():
    op = opendal.AsyncOperator.from_uri("s3://my-bucket/reports?region=us-west-2")
    await op.write("hello.txt", b"Hello from OpenDAL!")
    print((await op.read("hello.txt")).decode("utf-8"))


asyncio.run(main())
```

Use `op.to_async_operator()` to convert a synchronous operator and
`op.to_operator()` to convert an asynchronous one.

## Local disk and tests

To keep files on disk, replace the S3 operator with one rooted at a
writable directory. Use an absolute path.

```python
op = opendal.Operator.from_uri("fs:///tmp/opendal")
```

For a test without credentials, reuse one `memory://` operator.
Each instance has its own store.

```python file=bindings/python/examples/getting_started.py region=quickstart
```

## Next steps

- [Connecting to your storage](./03-connecting.md)
- [Common tasks](./04-tasks.md)
- [Going to production](./05-production.md)

## Reference

- [API reference](https://opendal.apache.org/docs/python/)
- [Upgrade guide](https://github.com/apache/opendal/blob/main/bindings/python/upgrade.md)
- [Source and examples](https://github.com/apache/opendal/tree/main/bindings/python)
- [Community integrations for Python](/ecosystem/?language=python)
