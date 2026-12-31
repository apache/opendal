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

// Listed at /services/gridfs/. See README.md in this directory for the format.
module.exports = {
  scheme: "gridfs",
  title: "MongoDB GridFS",
  category: "db",
  icon: "mongodb.ico",
  language: "rust",
  maintainer: "opendal-contrib",
  status: "community",
  summary: "Large object storage backed by MongoDB GridFS.",
  verifiedVersion: "0.60.0",
  compatibleOpendal: "opendal-core 0.60",
  package: {
    ecosystem: "crates.io",
    coordinate: "opendal-service-gridfs",
    version: "0.60.0",
    published: true,
    note: "Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.",
  },
  links: {
    repo: "https://github.com/opendal-contrib/opendal-service-mongodb",
    readme: "https://github.com/opendal-contrib/opendal-service-mongodb/blob/main/gridfs/README.md",
    registry: "https://crates.io/crates/opendal-service-gridfs",
    docs: "https://docs.rs/opendal-service-gridfs",
    issues: "https://github.com/opendal-contrib/opendal-service-mongodb/issues",
    files: [
      {
        label: "gridfs/src/backend.rs",
        url: "https://github.com/opendal-contrib/opendal-service-mongodb/blob/main/gridfs/src/backend.rs",
      },
      {
        label: "gridfs/src/config.rs",
        url: "https://github.com/opendal-contrib/opendal-service-mongodb/blob/main/gridfs/src/config.rs",
      },
    ],
  },
  installation: [
    "Depend on `opendal-service-gridfs` directly alongside `opendal-core`:",
    {
      language: "toml",
      title: "Cargo.toml",
      code: `[dependencies]
opendal-core = "0.60"
opendal-service-gridfs = "0.60"`,
    },
  ],
  quickstart: [
    "Build an operator from `Gridfs` or call `register_gridfs_service(OperatorRegistry::get())` for URI construction:",
    {
      language: "rust",
      code: `use opendal_core::{Operator, Result};
use opendal_service_gridfs::Gridfs;

fn build_operator() -> Result<Operator> {
    let builder = Gridfs::default()
        .connection_string("mongodb://127.0.0.1:27017")
        .database("opendal");
    Operator::new(builder)
}`,
    },
  ],
};
