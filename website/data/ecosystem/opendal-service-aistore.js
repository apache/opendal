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

// Listed at /ecosystem/opendal-service-aistore/. See README.md in this directory for the format.
module.exports = {
  name: "opendal-service-aistore",
  title: "NVIDIA AIStore service",
  kind: "service",
  language: "rust",
  maintainer: "opendal-contrib",
  status: "community",
  summary: "Access NVIDIA AIStore clusters through the native HTTP REST API.",
  verifiedVersion: "unreleased",
  compatibleOpendal: "opendal-core 0.60",
  package: {
    ecosystem: "crates.io",
    coordinate: "opendal-service-aistore",
    published: false,
  },
  links: {
    repo: "https://github.com/opendal-contrib/opendal-service-aistore",
    readme: "https://github.com/opendal-contrib/opendal-service-aistore/blob/main/README.md",
    issues: "https://github.com/opendal-contrib/opendal-service-aistore/issues",
    files: [
      {
        label: "src/backend.rs",
        url: "https://github.com/opendal-contrib/opendal-service-aistore/blob/main/src/backend.rs",
      },
      {
        label: "src/config.rs",
        url: "https://github.com/opendal-contrib/opendal-service-aistore/blob/main/src/config.rs",
      },
      {
        label: "tests/behavior.rs",
        url: "https://github.com/opendal-contrib/opendal-service-aistore/blob/main/tests/behavior.rs",
      },
      {
        label: "fixtures/aistore/docker-compose.yml",
        url: "https://github.com/opendal-contrib/opendal-service-aistore/blob/main/fixtures/aistore/docker-compose.yml",
      },
    ],
  },
  installation: [
    "The crate is not on crates.io yet. Add it from Git together with an HTTP transport:",
    {
      language: "toml",
      title: "Cargo.toml",
      code: `[dependencies]
opendal-core = "0.60"
opendal-http-transport-reqwest = "0.60"
opendal-service-aistore = { git = "https://github.com/opendal-contrib/opendal-service-aistore" }`,
    },
  ],
  quickstart: [
    "Call `register_aistore_service(OperatorRegistry::get())` only when building operators from URIs such as `aistore://127.0.0.1:8080/datasets/train?provider=ais`.",
    {
      language: "rust",
      code: `use opendal_core::{HttpTransporter, OperationContext, Operator, Result};
use opendal_http_transport_reqwest::ReqwestTransport;
use opendal_service_aistore::Aistore;

fn build_operator() -> Result<Operator> {
    let builder = Aistore::default()
        .endpoint("http://127.0.0.1:8080")
        .bucket("datasets")
        .provider("ais")
        .root("/train/");

    let context = OperationContext::new()
        .with_http_transport(HttpTransporter::new(ReqwestTransport::default()));

    Ok(Operator::new(builder)?.with_context(context))
}`,
    },
  ],
};
