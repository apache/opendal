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

// Listed at /services/lakefs/. See README.md in this directory for the format.
module.exports = {
  scheme: "lakefs",
  title: "lakeFS",
  category: "file",
  icon: "lakefs.ico",
  language: "rust",
  maintainer: "opendal-contrib",
  status: "community",
  summary: "Data version control storage backed by the lakeFS REST API.",
  verifiedVersion: "0.60.0",
  compatibleOpendal: "opendal-core 0.60",
  package: {
    ecosystem: "crates.io",
    coordinate: "opendal-service-lakefs",
    version: "0.60.0",
    published: true,
    note: "Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.",
  },
  links: {
    repo: "https://github.com/opendal-contrib/opendal-service-lakefs",
    readme: "https://github.com/opendal-contrib/opendal-service-lakefs/blob/main/README.md",
    registry: "https://crates.io/crates/opendal-service-lakefs",
    docs: "https://docs.rs/opendal-service-lakefs",
    issues: "https://github.com/opendal-contrib/opendal-service-lakefs/issues",
    files: [
      {
        label: "src/backend.rs",
        url: "https://github.com/opendal-contrib/opendal-service-lakefs/blob/main/src/backend.rs",
      },
      {
        label: "src/config.rs",
        url: "https://github.com/opendal-contrib/opendal-service-lakefs/blob/main/src/config.rs",
      },
    ],
  },
  installation: [
    "Depend on `opendal-service-lakefs` directly alongside `opendal-core`:",
    {
      language: "toml",
      title: "Cargo.toml",
      code: `[dependencies]
opendal-core = "0.60"
opendal-service-lakefs = "0.60"`,
    },
  ],
  quickstart: [
    "Build an operator from `Lakefs` or call `register_lakefs_service(OperatorRegistry::get())` for URI construction:",
    {
      language: "rust",
      code: `use opendal_core::{Operator, Result};
use opendal_service_lakefs::Lakefs;

fn build_operator() -> Result<Operator> {
    let builder = Lakefs::default()
        .endpoint("http://127.0.0.1:8000")
        .username("user")
        .password("secret")
        .repository("repo")
        .branch("main");
    Operator::new(builder)
}`,
    },
  ],
};
