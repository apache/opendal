/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

// Listed at /ecosystem/opendalfs/. See README.md in this directory for the format.
module.exports = {
  name: "opendalfs",
  title: "fsspec filesystem",
  kind: "integration",
  language: "python",
  maintainer: "fsspec",
  status: "community",
  summary: "An fsspec filesystem backed by OpenDAL for pandas, Polars, DuckDB, Dask, and other fsspec consumers.",
  verifiedVersion: "0.4.0",
  compatibleOpendal: "Python binding 0.48",
  package: {
    ecosystem: "pypi",
    coordinate: "opendalfs",
    version: "0.4.0",
    published: true,
  },
  links: {
    repo: "https://github.com/fsspec/opendalfs",
    readme: "https://github.com/fsspec/opendalfs/blob/main/README.md",
    registry: "https://pypi.org/project/opendalfs/",
    docs: "https://opendalfs.readthedocs.io/",
    releases: "https://github.com/fsspec/opendalfs/releases",
    issues: "https://github.com/fsspec/opendalfs/issues",
    files: [
      {
        label: "opendalfs/_fs.py",
        url: "https://github.com/fsspec/opendalfs/blob/main/opendalfs/_fs.py",
      },
      {
        label: "docs/user-guide/quickstart.md",
        url: "https://github.com/fsspec/opendalfs/blob/main/docs/user-guide/quickstart.md",
      },
      {
        label: "docs/reference/protocols.md",
        url: "https://github.com/fsspec/opendalfs/blob/main/docs/reference/protocols.md",
      },
      {
        label: "examples/duckdb_parquet.py",
        url: "https://github.com/fsspec/opendalfs/blob/main/examples/duckdb_parquet.py",
      },
    ],
  },
  installation: [
    "Requires Python 3.12 or newer. `opendalfs` 0.4.0 pulls in `opendal` 0.48.x.",
    {
      language: "shell",
      code: `pip install opendalfs`,
    },
  ],
  quickstart: [
    "OpenDAL's `memory` service runs locally with no credentials or disk state. Use `opendal+<service>://` URLs to reach S3, GCS, Azure Blob, and other backends from any fsspec-aware library.",
    {
      language: "python",
      code: `from opendalfs import OpendalFileSystem

fs = OpendalFileSystem("memory")
fs.pipe_file("demo/hello.txt", b"hello from opendalfs\\n")

assert fs.cat_file("demo/hello.txt") == b"hello from opendalfs\\n"
assert fs.ls("demo", detail=False) == ["demo/hello.txt"]

with fs.open("demo/notes.txt", "wt") as stream:
    stream.write("written through fsspec\\n")`,
    },
  ],
};
