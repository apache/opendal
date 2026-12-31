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

// Listed at /services/vercel-blob/. See README.md in this directory for the format.
module.exports = {
  scheme: "vercel-blob",
  title: "Vercel Blob",
  category: "object",
  icon: "vercel.png",
  language: "rust",
  maintainer: "opendal-contrib",
  status: "community",
  summary: "Object storage backed by Vercel Blob.",
  verifiedVersion: "0.60.0",
  compatibleOpendal: "opendal-core 0.60",
  package: {
    ecosystem: "crates.io",
    coordinate: "opendal-service-vercel-blob",
    version: "0.60.0",
    published: true,
    note: "Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.",
  },
  links: {
    repo: "https://github.com/opendal-contrib/opendal-vercel",
    readme: "https://github.com/opendal-contrib/opendal-vercel/blob/main/vercel-blob/README.md",
    registry: "https://crates.io/crates/opendal-service-vercel-blob",
    docs: "https://docs.rs/opendal-service-vercel-blob",
    issues: "https://github.com/opendal-contrib/opendal-vercel/issues",
    files: [
      {
        label: "vercel-blob/src/backend.rs",
        url: "https://github.com/opendal-contrib/opendal-vercel/blob/main/vercel-blob/src/backend.rs",
      },
      {
        label: "vercel-blob/src/config.rs",
        url: "https://github.com/opendal-contrib/opendal-vercel/blob/main/vercel-blob/src/config.rs",
      },
    ],
  },
  installation: [
    "Depend on `opendal-service-vercel-blob` directly alongside `opendal-core`:",
    {
      language: "toml",
      title: "Cargo.toml",
      code: `[dependencies]
opendal-core = "0.60"
opendal-service-vercel-blob = "0.60"`,
    },
  ],
  quickstart: [
    "Build an operator from `VercelBlob` or call `register_vercel_blob_service(OperatorRegistry::get())` for URI construction:",
    {
      language: "rust",
      code: `use opendal_core::{Operator, Result};
use opendal_service_vercel_blob::VercelBlob;

fn build_operator() -> Result<Operator> {
    let builder = VercelBlob::default().token("vercel_blob_rw_token");
    Operator::new(builder)
}`,
    },
  ],
};
