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

// Listed at /services/cloudflare-kv/. See README.md in this directory for the format.
module.exports = {
  scheme: "cloudflare-kv",
  title: "Cloudflare Workers KV",
  category: "kv",
  icon: "cloudflare.ico",
  language: "rust",
  maintainer: "opendal-contrib",
  status: "community",
  summary: "Global low-latency key-value storage backed by Cloudflare Workers KV.",
  verifiedVersion: "0.60.0",
  compatibleOpendal: "opendal-core 0.60",
  package: {
    ecosystem: "crates.io",
    coordinate: "opendal-service-cloudflare-kv",
    version: "0.60.0",
    published: true,
    note: "Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.",
  },
  links: {
    repo: "https://github.com/opendal-contrib/opendal-cloudflare",
    readme: "https://github.com/opendal-contrib/opendal-cloudflare/blob/main/cloudflare-kv/README.md",
    registry: "https://crates.io/crates/opendal-service-cloudflare-kv",
    docs: "https://docs.rs/opendal-service-cloudflare-kv",
    issues: "https://github.com/opendal-contrib/opendal-cloudflare/issues",
    files: [
      {
        label: "cloudflare-kv/src/backend.rs",
        url: "https://github.com/opendal-contrib/opendal-cloudflare/blob/main/cloudflare-kv/src/backend.rs",
      },
      {
        label: "cloudflare-kv/src/config.rs",
        url: "https://github.com/opendal-contrib/opendal-cloudflare/blob/main/cloudflare-kv/src/config.rs",
      },
    ],
  },
  installation: [
    "Depend on `opendal-service-cloudflare-kv` directly alongside `opendal-core`:",
    {
      language: "toml",
      title: "Cargo.toml",
      code: `[dependencies]
opendal-core = "0.60"
opendal-service-cloudflare-kv = "0.60"`,
    },
  ],
  quickstart: [
    "Build an operator from `CloudflareKv` or call `register_cloudflare_kv_service(OperatorRegistry::get())` for URI construction:",
    {
      language: "rust",
      code: `use opendal_core::{Operator, Result};
use opendal_service_cloudflare_kv::CloudflareKv;

fn build_operator() -> Result<Operator> {
    let builder = CloudflareKv::default()
        .api_token("token")
        .account_id("account_id")
        .namespace_id("namespace_id");
    Operator::new(builder)
}`,
    },
  ],
};
