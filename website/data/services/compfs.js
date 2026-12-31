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

// Listed at /services/compfs/. See README.md in this directory for the format.
module.exports = {
  scheme: "compfs",
  title: "Local files with compio",
  category: "file",
  language: "rust",
  maintainer: "opendal-contrib",
  status: "community",
  summary: "Asynchronous local filesystem storage powered by the compio runtime.",
  verifiedVersion: "0.60.0",
  compatibleOpendal: "opendal-core 0.60",
  package: {
    ecosystem: "crates.io",
    coordinate: "opendal-service-compfs",
    version: "0.60.0",
    published: true,
    note: "Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.",
  },
  links: {
    repo: "https://github.com/opendal-contrib/opendal-compio",
    readme: "https://github.com/opendal-contrib/opendal-compio/blob/main/services/compfs/README.md",
    registry: "https://crates.io/crates/opendal-service-compfs",
    docs: "https://docs.rs/opendal-service-compfs",
    issues: "https://github.com/opendal-contrib/opendal-compio/issues",
    files: [
      {
        label: "services/compfs/src/backend.rs",
        url: "https://github.com/opendal-contrib/opendal-compio/blob/main/services/compfs/src/backend.rs",
      },
      {
        label: "services/compfs/src/config.rs",
        url: "https://github.com/opendal-contrib/opendal-compio/blob/main/services/compfs/src/config.rs",
      },
    ],
  },
  installation: [
    "Depend on `opendal-service-compfs` directly alongside `opendal-core`:",
    {
      language: "toml",
      title: "Cargo.toml",
      code: `[dependencies]
opendal-core = "0.60"
opendal-service-compfs = "0.60"`,
    },
  ],
  quickstart: [
    "Build an operator from `Compfs` or call `register_compfs_service(OperatorRegistry::get())` for URI construction:",
    {
      language: "rust",
      code: `use opendal_core::{Operator, Result};
use opendal_service_compfs::Compfs;

fn build_operator() -> Result<Operator> {
    let builder = Compfs::default().root("/tmp/opendal");
    Operator::new(builder)
}`,
    },
  ],
};
