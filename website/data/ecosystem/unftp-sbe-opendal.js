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

// Listed at /ecosystem/unftp-sbe-opendal/. See README.md in this directory for the format.
module.exports = {
  name: "unftp-sbe-opendal",
  title: "FTP server backend",
  kind: "integration",
  language: "rust",
  maintainer: "opendal-contrib",
  status: "community",
  summary: "A libunftp storage back-end that serves any OpenDAL service over FTP.",
  verifiedVersion: "0.5.0",
  compatibleOpendal: "opendal 0.60",
  package: {
    ecosystem: "crates.io",
    coordinate: "unftp-sbe-opendal",
    version: "0.5.0",
    published: true,
    note: "Released from apache/opendal before the crate moved to opendal-contrib. Later releases come from the community repository under the same crate name.",
  },
  links: {
    repo: "https://github.com/opendal-contrib/unftp-sbe-opendal",
    readme: "https://github.com/opendal-contrib/unftp-sbe-opendal/blob/main/README.md",
    registry: "https://crates.io/crates/unftp-sbe-opendal",
    docs: "https://docs.rs/unftp-sbe-opendal/",
    issues: "https://github.com/opendal-contrib/unftp-sbe-opendal/issues",
    files: [
      {
        label: "src/lib.rs",
        url: "https://github.com/opendal-contrib/unftp-sbe-opendal/blob/main/src/lib.rs",
      },
      {
        label: "examples/main.rs",
        url: "https://github.com/opendal-contrib/unftp-sbe-opendal/blob/main/examples/main.rs",
      },
      {
        label: "tests/ftp_loopback.rs",
        url: "https://github.com/opendal-contrib/unftp-sbe-opendal/blob/main/tests/ftp_loopback.rs",
      },
    ],
  },
  installation: [
    "Enable the `opendal` service features your server needs.",
    {
      language: "toml",
      title: "Cargo.toml",
      code: `[dependencies]
anyhow = "1"
libunftp = "0.27"
opendal = { version = "0.60", features = ["services-s3"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
unftp-sbe-opendal = "0.5"`,
    },
  ],
  quickstart: [
    "Run inside an async function that returns `Result<(), Box<dyn std::error::Error + Send + Sync>>`.",
    {
      language: "rust",
      code: `use opendal::Operator;
use unftp_sbe_opendal::OpendalStorage;

// Create any service desired
let op = Operator::new(opendal::services::Memory::default())?;

// Wrap the operator with \`OpendalStorage\`
let backend = OpendalStorage::new(op);

// Build the actual unftp server and start it
let server = libunftp::ServerBuilder::new(Box::new(move || backend.clone())).build()?;
server.listen("0.0.0.0:2121").await?;`,
    },
  ],
};
