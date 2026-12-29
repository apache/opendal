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

// Listed at /ecosystem/object_store_opendal/. See README.md in this directory for the format.
module.exports = {
  name: "object_store_opendal",
  title: "object_store adapter",
  kind: "integration",
  language: "rust",
  maintainer: "opendal-contrib",
  status: "community",
  summary: "Use an OpenDAL operator wherever Rust code expects an `object_store::ObjectStore`.",
  verifiedVersion: "0.61.0",
  compatibleOpendal: "opendal 0.60",
  package: {
    ecosystem: "crates.io",
    coordinate: "object_store_opendal",
    version: "0.61.0",
    published: true,
    note: "Released from apache/opendal before the crate moved to opendal-contrib. Later releases come from the community repository under the same crate name.",
  },
  links: {
    repo: "https://github.com/opendal-contrib/object_store_opendal",
    readme: "https://github.com/opendal-contrib/object_store_opendal/blob/main/README.md",
    registry: "https://crates.io/crates/object_store_opendal",
    docs: "https://docs.rs/object_store_opendal/",
    issues: "https://github.com/opendal-contrib/object_store_opendal/issues",
    files: [
      {
        label: "src/store.rs",
        url: "https://github.com/opendal-contrib/object_store_opendal/blob/main/src/store.rs",
      },
      {
        label: "examples/basic.rs",
        url: "https://github.com/opendal-contrib/object_store_opendal/blob/main/examples/basic.rs",
      },
      {
        label: "upgrade.md",
        url: "https://github.com/opendal-contrib/object_store_opendal/blob/main/upgrade.md",
      },
      {
        label: "Cargo.toml",
        url: "https://github.com/opendal-contrib/object_store_opendal/blob/main/Cargo.toml",
      },
    ],
  },
  installation: [
    "`object_store_opendal` 0.61 depends on `opendal` 0.60. Use the same `opendal` version in your application so both crates share one `Operator` type.",
    {
      language: "toml",
      title: "Cargo.toml",
      code: `[dependencies]
bytes = "1"
object_store = "0.14.2"
object_store_opendal = "0.61"
opendal = { version = "0.60", features = ["services-s3"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }`,
    },
  ],
  quickstart: [
    "Run inside an async function that returns `Result<(), Box<dyn std::error::Error>>`.",
    {
      language: "rust",
      code: `use std::sync::Arc;

use bytes::Bytes;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode};
use object_store_opendal::OpendalStore;
use opendal::services::S3;
use opendal::Operator;

// Credentials are loaded from the standard AWS environment or profile chain.
let operator = Operator::new(S3::default().bucket("my-bucket").region("us-east-1"))?;
let object_store = Arc::new(OpendalStore::new(operator));

let path = Path::from("data/nested/test.txt");
let bytes = Bytes::from_static(b"hello, world! I am nested.");
object_store.put_opts(&path, bytes.clone().into(), PutMode::Create.into()).await?;
let content = object_store.get(&path).await?.bytes().await?;`,
    },
  ],
};
