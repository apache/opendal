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

// Listed at /ecosystem/dav-server-opendalfs/. See README.md in this directory for the format.
module.exports = {
  name: "dav-server-opendalfs",
  title: "WebDAV server backend",
  kind: "integration",
  language: "rust",
  maintainer: "opendal-contrib",
  status: "community",
  summary: "A `dav-server` filesystem that serves any OpenDAL service over WebDAV.",
  verifiedVersion: "0.8.0",
  compatibleOpendal: "opendal-core 0.60",
  package: {
    ecosystem: "crates.io",
    coordinate: "dav-server-opendalfs",
    version: "0.8.0",
    published: true,
    note: "Released from apache/opendal before the crate moved to opendal-contrib. Later releases come from the community repository under the same crate name.",
  },
  links: {
    repo: "https://github.com/opendal-contrib/dav-server-opendalfs",
    readme: "https://github.com/opendal-contrib/dav-server-opendalfs/blob/main/README.md",
    registry: "https://crates.io/crates/dav-server-opendalfs",
    docs: "https://docs.rs/dav-server-opendalfs/",
    issues: "https://github.com/opendal-contrib/dav-server-opendalfs/issues",
    files: [
      {
        label: "src/fs.rs",
        url: "https://github.com/opendal-contrib/dav-server-opendalfs/blob/main/src/fs.rs",
      },
      {
        label: "tests/webdav_loopback.rs",
        url: "https://github.com/opendal-contrib/dav-server-opendalfs/blob/main/tests/webdav_loopback.rs",
      },
      {
        label: "upgrade.md",
        url: "https://github.com/opendal-contrib/dav-server-opendalfs/blob/main/upgrade.md",
      },
    ],
  },
  installation: [
    "The crate re-exports `dav_server`. Keep your direct `opendal` dependency on 0.60 so `OpendalFs::new` receives the matching `Operator` type.",
    {
      language: "toml",
      title: "Cargo.toml",
      code: `[dependencies]
dav-server-opendalfs = "0.8"
opendal = "0.60"`,
    },
  ],
  quickstart: [
    "Run inside an async function that returns `Result<(), Box<dyn std::error::Error>>`.",
    {
      language: "rust",
      code: `use dav_server_opendalfs::dav_server::davpath::DavPath;
use dav_server_opendalfs::dav_server::fs::DavFileSystem;
use dav_server_opendalfs::OpendalFs;
use opendal::services::Memory;
use opendal::Operator;

let op = Operator::new(Memory::default())?;
let webdavfs = OpendalFs::new(op);

let metadata = webdavfs.metadata(&DavPath::new("/").unwrap()).await.unwrap();
println!("{}", metadata.is_dir());`,
    },
  ],
};
