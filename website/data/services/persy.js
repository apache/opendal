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

// Listed at /services/persy/. See README.md in this directory for the format.
module.exports = {
  scheme: "persy",
  title: "Persy",
  category: "kv",
  language: "rust",
  maintainer: "opendal-contrib",
  status: "community",
  summary: "Embedded single-file transactional storage backed by Persy.",
  verifiedVersion: "0.60.0",
  compatibleOpendal: "opendal-core 0.60",
  package: {
    ecosystem: "crates.io",
    coordinate: "opendal-service-persy",
    version: "0.60.0",
    published: true,
    note: "Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.",
  },
  links: {
    repo: "https://github.com/opendal-contrib/opendal-service-persy",
    readme: "https://github.com/opendal-contrib/opendal-service-persy/blob/main/README.md",
    registry: "https://crates.io/crates/opendal-service-persy",
    docs: "https://docs.rs/opendal-service-persy",
    issues: "https://github.com/opendal-contrib/opendal-service-persy/issues",
    files: [
      {
        label: "src/backend.rs",
        url: "https://github.com/opendal-contrib/opendal-service-persy/blob/main/src/backend.rs",
      },
      {
        label: "src/config.rs",
        url: "https://github.com/opendal-contrib/opendal-service-persy/blob/main/src/config.rs",
      },
    ],
  },
  installation: [
    "Depend on `opendal-service-persy` directly alongside `opendal-core`:",
    {
      language: "toml",
      title: "Cargo.toml",
      code: `[dependencies]
opendal-core = "0.60"
opendal-service-persy = "0.60"`,
    },
  ],
  quickstart: [
    "Build an operator from `Persy` or call `register_persy_service(OperatorRegistry::get())` for URI construction:",
    {
      language: "rust",
      code: `use opendal_core::{Operator, Result};
use opendal_service_persy::Persy;

fn build_operator() -> Result<Operator> {
    let builder = Persy::default()
        .datafile("/tmp/opendal/persy.db")
        .segment("data")
        .index("index");
    Operator::new(builder)
}`,
    },
  ],
};
