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

// Listed at /services/d1/. See README.md in this directory for the format.
module.exports = {
  scheme: "d1",
  title: "Cloudflare D1",
  category: "db",
  icon: "cloudflare.ico",
  language: "rust",
  maintainer: "opendal-contrib",
  status: "community",
  summary: "Serverless SQL storage backed by Cloudflare D1.",
  verifiedVersion: "0.60.0",
  compatibleOpendal: "opendal-core 0.60",
  package: {
    ecosystem: "crates.io",
    coordinate: "opendal-service-d1",
    version: "0.60.0",
    published: true,
    note: "Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.",
  },
  links: {
    repo: "https://github.com/opendal-contrib/opendal-cloudflare",
    readme: "https://github.com/opendal-contrib/opendal-cloudflare/blob/main/d1/README.md",
    registry: "https://crates.io/crates/opendal-service-d1",
    docs: "https://docs.rs/opendal-service-d1",
    issues: "https://github.com/opendal-contrib/opendal-cloudflare/issues",
    files: [
      {
        label: "d1/src/backend.rs",
        url: "https://github.com/opendal-contrib/opendal-cloudflare/blob/main/d1/src/backend.rs",
      },
      {
        label: "d1/src/config.rs",
        url: "https://github.com/opendal-contrib/opendal-cloudflare/blob/main/d1/src/config.rs",
      },
    ],
  },
  installation: [
    "Depend on `opendal-service-d1` directly alongside `opendal-core`:",
    {
      language: "toml",
      title: "Cargo.toml",
      code: `[dependencies]
opendal-core = "0.60"
opendal-service-d1 = "0.60"`,
    },
  ],
  quickstart: [
    "Build an operator from `D1` or call `register_d1_service(OperatorRegistry::get())` for URI construction:",
    {
      language: "rust",
      code: `use opendal_core::{Operator, Result};
use opendal_service_d1::D1;

fn build_operator() -> Result<Operator> {
    let builder = D1::default()
        .token("token")
        .account_id("account_id")
        .database_id("database_id");
    Operator::new(builder)
}`,
    },
  ],
};
