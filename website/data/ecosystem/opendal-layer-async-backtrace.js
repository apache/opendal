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

// Listed at /ecosystem/opendal-layer-async-backtrace/. See README.md in this directory for the format.
module.exports = {
  name: "opendal-layer-async-backtrace",
  title: "Async backtrace layer",
  kind: "extension",
  language: "rust",
  maintainer: "opendal-contrib",
  status: "community",
  summary:
    "Records logical async-backtrace stack frames for OpenDAL operations, HTTP requests, and executor tasks.",
  verifiedVersion: "0.60.0",
  compatibleOpendal: "opendal-core 0.60",
  package: {
    ecosystem: "crates.io",
    coordinate: "opendal-layer-async-backtrace",
    version: "0.60.0",
    published: true,
    note: "Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.",
  },
  links: {
    repo: "https://github.com/opendal-contrib/opendal-layer-async-backtrace",
    readme:
      "https://github.com/opendal-contrib/opendal-layer-async-backtrace/blob/main/README.md",
    registry: "https://crates.io/crates/opendal-layer-async-backtrace",
    docs: "https://docs.rs/opendal-layer-async-backtrace",
    issues:
      "https://github.com/opendal-contrib/opendal-layer-async-backtrace/issues",
    files: [
      {
        label: "src/lib.rs",
        url: "https://github.com/opendal-contrib/opendal-layer-async-backtrace/blob/main/src/lib.rs",
      },
    ],
  },
  installation: [
    "Depend on `opendal-layer-async-backtrace` alongside `opendal-core`:",
    {
      language: "toml",
      title: "Cargo.toml",
      code: `[dependencies]
opendal-core = "0.60"
opendal-layer-async-backtrace = "0.60"`,
    },
  ],
  quickstart: [
    "Compose `AsyncBacktraceLayer` onto any `Operator`:",
    {
      language: "rust",
      code: `use opendal_core::Operator;
use opendal_layer_async_backtrace::AsyncBacktraceLayer;

fn add_layer(operator: Operator, layer: AsyncBacktraceLayer) -> Operator {
    operator.layer(layer)
}`,
    },
  ],
};
