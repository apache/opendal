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

// Listed at /ecosystem/opendal-http-transport-cyper/. See README.md in this directory for the format.
module.exports = {
  name: "opendal-http-transport-cyper",
  title: "Cyper HTTP transport",
  kind: "extension",
  language: "rust",
  maintainer: "opendal-contrib",
  status: "community",
  summary:
    "HTTP transport for OpenDAL powered by Cyper on the Compio runtime.",
  verifiedVersion: "0.60.0",
  compatibleOpendal: "opendal-core 0.60",
  package: {
    ecosystem: "crates.io",
    coordinate: "opendal-http-transport-cyper",
    version: "0.60.0",
    published: true,
    note: "Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.",
  },
  links: {
    repo: "https://github.com/opendal-contrib/opendal-compio",
    readme:
      "https://github.com/opendal-contrib/opendal-compio/blob/main/http-transports/cyper/README.md",
    registry: "https://crates.io/crates/opendal-http-transport-cyper",
    docs: "https://docs.rs/opendal-http-transport-cyper",
    issues: "https://github.com/opendal-contrib/opendal-compio/issues",
    files: [
      {
        label: "http-transports/cyper/src/lib.rs",
        url: "https://github.com/opendal-contrib/opendal-compio/blob/main/http-transports/cyper/src/lib.rs",
      },
    ],
  },
  installation: [
    "Depend on `opendal-http-transport-cyper` alongside `opendal-core`:",
    {
      language: "toml",
      title: "Cargo.toml",
      code: `[dependencies]
opendal-core = "0.60"
opendal-service-http = "0.60"
opendal-http-transport-cyper = "0.60"`,
    },
  ],
  quickstart: [
    "Attach `CyperTransport` to an operator's `OperationContext` and run inside Compio:",
    {
      language: "rust",
      code: `use opendal_core::{HttpTransporter, Operator};
use opendal_http_transport_cyper::CyperTransport;
use opendal_service_http::Http;

fn build_operator() -> opendal_core::Result<Operator> {
    let op = Operator::new(Http::default().endpoint("https://example.com"))?;
    let transport = HttpTransporter::new(CyperTransport::new());
    let context = op.base_context().with_http_transport(transport);
    Ok(op.with_context(context))
}`,
    },
  ],
};
