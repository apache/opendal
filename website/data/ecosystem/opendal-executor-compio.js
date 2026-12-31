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

// Listed at /ecosystem/opendal-executor-compio/. See README.md in this directory for the format.
module.exports = {
  name: "opendal-executor-compio",
  title: "Compio executor",
  kind: "extension",
  language: "rust",
  maintainer: "opendal-contrib",
  status: "community",
  summary:
    "Runs OpenDAL background tasks and timers on a Compio dispatcher.",
  verifiedVersion: "0.60.0",
  compatibleOpendal: "opendal-core 0.60",
  package: {
    ecosystem: "crates.io",
    coordinate: "opendal-executor-compio",
    version: "0.60.0",
    published: true,
    note: "Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.",
  },
  links: {
    repo: "https://github.com/opendal-contrib/opendal-compio",
    readme:
      "https://github.com/opendal-contrib/opendal-compio/blob/main/executors/compio/README.md",
    registry: "https://crates.io/crates/opendal-executor-compio",
    docs: "https://docs.rs/opendal-executor-compio",
    issues: "https://github.com/opendal-contrib/opendal-compio/issues",
    files: [
      {
        label: "executors/compio/src/lib.rs",
        url: "https://github.com/opendal-contrib/opendal-compio/blob/main/executors/compio/src/lib.rs",
      },
    ],
  },
  installation: [
    "Depend on `opendal-executor-compio` alongside `opendal-core` and `compio` (`dispatcher` feature):",
    {
      language: "toml",
      title: "Cargo.toml",
      code: `[dependencies]
compio = { version = "0.19", features = ["dispatcher"] }
opendal-core = "0.60"
opendal-executor-compio = "0.60"`,
    },
  ],
  quickstart: [
    "Install `CompioExecutor` on an operator's `OperationContext`:",
    {
      language: "rust",
      code: `use std::sync::Arc;
use compio::dispatcher::Dispatcher;
use opendal_core::{Executor, Operator, services::Memory};
use opendal_executor_compio::CompioExecutor;

fn build_operator() -> std::io::Result<Operator> {
    let dispatcher = Arc::new(Dispatcher::new()?);
    let executor = Executor::with(CompioExecutor::new(dispatcher));
    let op = Operator::new(Memory::default()).expect("memory operator");
    let context = op.context().with_executor(executor);
    Ok(op.with_context(context))
}`,
    },
  ],
};
