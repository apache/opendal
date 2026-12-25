---
title: Getting started
sidebar_label: Getting started
description: Run your first OpenDAL program in Python, then point it at a real storage backend.
---

# Getting started

## Your first program

This program writes a file, reads it back, checks its size, and deletes it.
Each call that opens `memory://` creates a fresh store. Reuse the operator
within a test to exercise your storage code without credentials or mocks.

Use Python 3.11 or later and install from PyPI:

```shell
pip install opendal
```

For free-threaded CPython 3.14, run `python3.14t -m pip install opendal`.
Pip selects a wheel with the `cp314t` ABI tag when one is available for your
platform. Check the [files on PyPI](https://pypi.org/project/opendal/#files)
for supported targets.

Or install from Anaconda main:

```shell
conda install opendal
```

Or install from conda-forge:

```shell
conda install conda-forge::opendal
```

```python file=bindings/python/examples/getting_started.py region=quickstart
```

Note that `write` takes `bytes` and `read` returns `bytes`.

## Point it at a real backend

Replace `memory://` with a trusted S3 URI and configure credentials separately.
The path in the URI puts `hello.txt` under `reports/` in the bucket.

```python
import opendal

op = opendal.Operator.from_uri("s3://my-bucket/reports?region=us-west-2")

op.write("hello.txt", b"Hello from S3!")
print(op.read("hello.txt"))
```

[Connecting to your storage](./03-connecting.md) covers configuration and
credentials. [Services](/services) lists the backends and their configuration keys.

## Build with additional services

PyPI wheels ship the largest verified service set for each target. Every wheel
includes the common `services-all` group. The 64-bit Linux, macOS, and Windows
wheels also include Foyer. See the
[wheel service matrix](https://github.com/apache/opendal/blob/main/bindings/python/README.md#services-in-pypi-wheels)
for target architectures.

To add D1 to the common service set, run this from `bindings/python` in
an active virtual environment with Maturin installed:

```shell
maturin develop --release --features services-all,services-d1
```

The [Python layers](./05-production.md#layers) are built in. Exposing a new Rust
layer requires Python binding code.

## Async usage {#blocking-vs-async}

OpenDAL has a first-class async API. Use [`AsyncOperator`] with the same verbs,
awaiting each call:

```python
import asyncio
import opendal

async def main():
    op = opendal.AsyncOperator.from_uri("s3://my-bucket/reports?region=us-west-2")
    await op.write("hello.txt", b"Hello, World!")
    data = await op.read("hello.txt")
    print(data.decode())

asyncio.run(main())
```

Both operators expose the same operations. Convert between them with
`op.to_async_operator()` and `op.to_operator()` when you need the other form.

[`AsyncOperator`]: https://opendal.apache.org/docs/python/api/async_operator/#opendal.AsyncOperator
