# opendalfs — fsspec filesystem

> Maintained by fsspec outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

An fsspec filesystem backed by OpenDAL for pandas, Polars, DuckDB, Dask, and other fsspec consumers.

- Kind: Integration
- Language: Python
- Package: PyPI `opendalfs` 0.4.0
- Installation and quickstart verified with: 0.4.0
- OpenDAL requirement for 0.4.0: Python binding 0.48
- Maintainer: fsspec
- Repository: https://github.com/fsspec/opendalfs
- Links: [HTML](https://opendal.apache.org/ecosystem/opendalfs/), [README](https://github.com/fsspec/opendalfs/blob/main/README.md), [Package](https://pypi.org/project/opendalfs/), [API docs](https://opendalfs.readthedocs.io/), [Releases](https://github.com/fsspec/opendalfs/releases), [Issues](https://github.com/fsspec/opendalfs/issues)
- Upstream files: [opendalfs/_fs.py](https://github.com/fsspec/opendalfs/blob/main/opendalfs/_fs.py), [docs/user-guide/quickstart.md](https://github.com/fsspec/opendalfs/blob/main/docs/user-guide/quickstart.md), [docs/reference/protocols.md](https://github.com/fsspec/opendalfs/blob/main/docs/reference/protocols.md), [examples/duckdb_parquet.py](https://github.com/fsspec/opendalfs/blob/main/examples/duckdb_parquet.py)

## Installation

Requires Python 3.12 or newer. `opendalfs` 0.4.0 pulls in `opendal` 0.48.x.

```shell
pip install opendalfs
```

## Quickstart

OpenDAL's `memory` service runs locally with no credentials or disk state. Use `opendal+<service>://` URLs to reach S3, GCS, Azure Blob, and other backends from any fsspec-aware library.

```python
from opendalfs import OpendalFileSystem

fs = OpendalFileSystem("memory")
fs.pipe_file("demo/hello.txt", b"hello from opendalfs\n")

assert fs.cat_file("demo/hello.txt") == b"hello from opendalfs\n"
assert fs.ls("demo", detail=False) == ["demo/hello.txt"]

with fs.open("demo/notes.txt", "wt") as stream:
    stream.write("written through fsspec\n")
```
