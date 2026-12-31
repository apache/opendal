# Apache OpenDAL™ Python Binding

[![Status](https://img.shields.io/badge/status-released-blue)](https://pypi.org/project/opendal/)
[![PyPI](https://img.shields.io/pypi/v/opendal.svg?logo=PyPI)](https://pypi.org/project/opendal/)
[![Website](https://img.shields.io/badge/opendal-OpenDAL_Website-red?logo=Apache&logoColor=red)](https://opendal.apache.org/docs/bindings/python)

This package provides a native Python binding for **Apache OpenDAL™**, a data access
layer that allows you to access various storage services in a unified way.

![OpenDAL Architecture](https://opendal.apache.org/img/architectural.png)

We release the OpenDAL Python binding independently of the
[`opendal` crate](https://crates.io/crates/opendal) (Rust core). For updates
and compatibility, use the Python binding version instead of the `opendal` crate
version.

## Useful Links

- **User guide**: [opendal.apache.org/docs/bindings/python](https://opendal.apache.org/docs/bindings/python) — install, connect, common tasks, and going to production.
- **API reference**: [opendal.apache.org/docs/python](https://opendal.apache.org/docs/python/)
- **Services & configuration**: [opendal.apache.org/services](https://opendal.apache.org/services)
- **Upgrade guide**: [`upgrade.md`](./upgrade.md)
- **Examples**: [`docs/examples`](./docs/examples)

## Installation

The OpenDAL Python binding requires Python 3.11 or later. We retire each Python
version in the first binding release line after that Python version reaches
[upstream end of life](https://devguide.python.org/versions/).

Install from PyPI:

```bash
pip install opendal
```

Or install from [Anaconda main](https://anaconda.org/main/opendal):

```bash
conda install opendal
```

Or install from [conda-forge](https://anaconda.org/conda-forge/opendal):

```bash
conda install conda-forge::opendal
```

## Quickstart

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

For Cloudflare R2, use the `r2` scheme and replace `ACCOUNT_ID` and `my-bucket`
with your account ID and bucket name. Set `R2_ACCESS_KEY_ID` and
`R2_SECRET_ACCESS_KEY` to your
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
See [Compatible providers](https://opendal.apache.org/services/s3#compatible-providers).

For tests, use `opendal.Operator.from_uri("memory://")` and reuse the
same operator to share data without credentials.

OpenDAL also has a first-class async API via `opendal.AsyncOperator`. See
[Getting started](https://opendal.apache.org/docs/bindings/python/getting-started)
and [Connecting to your storage](https://opendal.apache.org/docs/bindings/python/connecting)
for the full guide.

## Services in PyPI wheels

Official PyPI wheels ship the largest verified service set for each target.
Every wheel enables the common `services-all` group plus one of the
`services-platform-*` sets in the binding's
[Cargo.toml](https://github.com/apache/opendal/blob/main/bindings/python/Cargo.toml).
The [release workflow](https://github.com/apache/opendal/blob/main/.github/workflows/release_python.yml)
selects the set for each target and builds both standard and free-threaded CPython.

| Wheel platform | Architecture | Feature set | Additional services |
| --- | --- | --- | --- |
| Linux (manylinux) | x86_64, aarch64 | `services-platform-linux` | Foyer |
| Linux (musllinux) | x86_64, aarch64 | `services-platform-linux` | Foyer |
| Linux (manylinux and musllinux) | ARMv7 (32-bit) | `services-platform-linux-armv7` | None |
| macOS | x86_64, arm64 | `services-platform-macos` | Foyer |
| Windows | x86_64 | `services-platform-windows` | Foyer |

Foyer's Linux dependency `io-uring` lacks prebuilt ARMv7 bindings.

## Build with additional services

To add FTP to the common service set, run this from `bindings/python` in
an active virtual environment with Maturin installed:

```shell
maturin develop --release --features services-all,services-ftp
```

Python layers such as `RetryLayer` and `MimeGuessLayer` are built in.
Exposing a new Rust layer requires Python binding code.

## Multiprocessing

Use `multiprocessing.get_context("spawn")` when starting workers after OpenDAL
has initialized its Tokio runtime. On Unix, OpenDAL raises `RuntimeError` if a
child tries to use a runtime inherited through `fork()`. If you use `fork`,
start workers before creating a blocking `Operator` or running an async
OpenDAL operation, and initialize OpenDAL in each child.

## Contributing

This project uses [`just`](https://github.com/casey/just) as a command runner.
For a complete guide on building, testing, and contributing, see
**[CONTRIBUTING.md](./CONTRIBUTING.md)**.

## Used By

Check out the [users list](./users.md) for more details on who is using OpenDAL.

## License and Trademarks

Licensed under the Apache License, Version 2.0:
http://www.apache.org/licenses/LICENSE-2.0

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or trademarks of
the Apache Software Foundation.

### Third-party software

Compiled distributions include the following Mozilla Public License 2.0
components. Their source code is available from the linked project pages:

- `colored` 3.1.1 ([source](https://crates.io/crates/colored/3.1.1), [homepage](https://github.com/mackwic/colored)), licensed under MPL-2.0.
- `option-ext` 0.2.0 ([source](https://crates.io/crates/option-ext/0.2.0), [homepage](https://github.com/soc/option-ext)), licensed under MPL-2.0.
- `persy` 1.8.1 ([source](https://crates.io/crates/persy/1.8.1), [homepage](https://persy.rs)), licensed under MPL-2.0.

The distribution includes the MPL-2.0 text in `LICENSE-MPL-2.0.txt`.

Musllinux wheels also bundle `libgcc_s`, the [GCC runtime library](https://gcc.gnu.org/),
licensed under `GPL-3.0-or-later WITH GCC-exception-3.1`. The complete license and
exception texts are included in `LICENSE-libgcc.txt`.
