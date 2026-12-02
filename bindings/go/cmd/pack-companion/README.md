<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Package a Go companion module

Run the packager from `bindings/go` with a compressed native library and the
license files for that exact build. The input directory must contain `LICENSE`,
`LICENSE-MPL-2.0.txt`, `NOTICE`, and `THIRD_PARTY_LICENSES`. Include the
MPL-2.0 source-availability notice in the supplied license materials.

```sh
go run ./cmd/pack-companion \
  -target linux-amd64 -version v0.59.5 -time 2026-11-01T00:00:00Z \
  -library /path/to/libopendal_c.so.zst -licenses /path/to/linux-amd64/licenses \
  -proxy-dir /path/to/proxy
```

The tool writes versioned `.zip`, `.info`, and `.mod` files under
`opendal.apache.org/go/artifacts/<target>/@v/`. The same directory contains an
updated cumulative `list` and `identity.json` for this invocation. For a
separate release staging directory, seed `list` with the previous release's
list before packaging. `identity.json` records the Go module sums along with
the ZIP and library SHA-256 digests.

A development checkout uses the system loader when no override is set. Weekly
release preparation renders `internal/bundled/companion.go.tmpl` for each
target and pins all five companions in `go.mod` to the candidate core version.
