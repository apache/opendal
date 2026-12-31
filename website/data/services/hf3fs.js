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

// Listed at /services/hf3fs/. See README.md in this directory for the format.
module.exports = {
  scheme: "hf3fs",
  title: "DeepSeek 3FS",
  category: "file",
  language: "rust",
  maintainer: "opendal-contrib",
  status: "community",
  summary:
    "Access DeepSeek 3FS through the Linux USRBIO shared-memory interface. For filesystem-only access without USRBIO, use the built-in fs service on a mounted 3FS path.",
  verifiedVersion: "0.60.0",
  compatibleOpendal: "opendal-core 0.60",
  package: {
    ecosystem: "crates.io",
    coordinate: "opendal-service-hf3fs",
    version: "0.60.0",
    published: true,
    note: "Maintained independently under opendal-contrib outside the ASF release process. Published 0.60.0 delegated root deletion to fs (clearing children under the configured root); the community main branch rejects deleting the configured root.",
  },
  links: {
    repo: "https://github.com/opendal-contrib/opendal-service-hf3fs",
    readme: "https://github.com/opendal-contrib/opendal-service-hf3fs/blob/main/README.md",
    registry: "https://crates.io/crates/opendal-service-hf3fs",
    docs: "https://docs.rs/opendal-service-hf3fs",
    issues: "https://github.com/opendal-contrib/opendal-service-hf3fs/issues",
    files: [
      {
        label: "src/backend.rs",
        url: "https://github.com/opendal-contrib/opendal-service-hf3fs/blob/main/src/backend.rs",
      },
      {
        label: "src/config.rs",
        url: "https://github.com/opendal-contrib/opendal-service-hf3fs/blob/main/src/config.rs",
      },
    ],
  },
  installation: [
    "Depend on `opendal-service-hf3fs` alongside `opendal-core` and `opendal-executor-tokio` (for filesystem-only access on a mounted 3FS directory, use the built-in `fs` service instead):",
    {
      language: "toml",
      title: "Cargo.toml",
      code: `[dependencies]
opendal-core = "0.60"
opendal-executor-tokio = "0.60"
opendal-service-hf3fs = "0.60"`,
    },
  ],
  quickstart: [
    "Configure `Hf3fs` with the mounted 3FS root and attach a Tokio executor:",
    {
      language: "rust",
      code: `use opendal_core::{Executor, OperationContext, Operator, Result};
use opendal_executor_tokio::TokioExecutor;
use opendal_service_hf3fs::Hf3fs;

fn build_operator() -> Result<Operator> {
    let builder = Hf3fs::default()
        .root("/mnt/3fs/data")
        .library_path("/opt/3fs/lib/libhf3fs_api_shared.so");
    let context = OperationContext::new()
        .with_executor(Executor::with(TokioExecutor::default()));
    Ok(Operator::new(builder)?.with_context(context))
}`,
    },
  ],
};
