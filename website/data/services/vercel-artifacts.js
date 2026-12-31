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

// Listed at /services/vercel-artifacts/. See README.md in this directory for the format.
module.exports = {
  scheme: "vercel-artifacts",
  title: "Vercel Remote Cache",
  category: "saas",
  icon: "vercel.png",
  language: "rust",
  maintainer: "opendal-contrib",
  status: "community",
  summary: "Remote build cache storage backed by Vercel Remote Cache (Turborepo Artifacts).",
  verifiedVersion: "0.60.0",
  compatibleOpendal: "opendal-core 0.60",
  package: {
    ecosystem: "crates.io",
    coordinate: "opendal-service-vercel-artifacts",
    version: "0.60.0",
    published: true,
    note: "Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.",
  },
  links: {
    repo: "https://github.com/opendal-contrib/opendal-vercel",
    readme: "https://github.com/opendal-contrib/opendal-vercel/blob/main/vercel-artifacts/README.md",
    registry: "https://crates.io/crates/opendal-service-vercel-artifacts",
    docs: "https://docs.rs/opendal-service-vercel-artifacts",
    issues: "https://github.com/opendal-contrib/opendal-vercel/issues",
    files: [
      {
        label: "vercel-artifacts/src/backend.rs",
        url: "https://github.com/opendal-contrib/opendal-vercel/blob/main/vercel-artifacts/src/backend.rs",
      },
      {
        label: "vercel-artifacts/src/config.rs",
        url: "https://github.com/opendal-contrib/opendal-vercel/blob/main/vercel-artifacts/src/config.rs",
      },
    ],
  },
  installation: [
    "Depend on `opendal-service-vercel-artifacts` directly alongside `opendal-core`:",
    {
      language: "toml",
      title: "Cargo.toml",
      code: `[dependencies]
opendal-core = "0.60"
opendal-service-vercel-artifacts = "0.60"`,
    },
  ],
  quickstart: [
    "Build an operator from `VercelArtifacts` or call `register_vercel_artifacts_service(OperatorRegistry::get())` for URI construction:",
    {
      language: "rust",
      code: `use opendal_core::{Operator, Result};
use opendal_service_vercel_artifacts::VercelArtifacts;

fn build_operator() -> Result<Operator> {
    let builder = VercelArtifacts::default().access_token("token");
    Operator::new(builder)
}`,
    },
  ],
};
