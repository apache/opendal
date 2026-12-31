// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

mod c;
mod capabilities_docs;
mod capability;
mod checksum;
mod core_options;
mod cpp;
mod docs;
mod dotnet;
mod gcs_grpc;
mod java;
mod layer_parser;
mod layers_docs;
mod metadata;
mod nodejs;
mod ocaml;
mod parser;
mod python;
mod ruby;
mod rustdoc;

use crate::workspace_dir;
use anyhow::Result;

pub fn run(language: &str) -> Result<()> {
    let workspace_dir = workspace_dir();

    if language == "gcs-grpc" {
        return gcs_grpc::generate(workspace_dir);
    }
    if language == "ruby" || language == "rb" {
        return ruby::generate(&workspace_dir);
    }
    if language == "c" || language == "go" {
        return c::generate(&workspace_dir);
    }
    if language == "ocaml" {
        return ocaml::generate(&workspace_dir);
    }
    if language == "cpp" {
        return cpp::generate(&workspace_dir);
    }

    let mut services = parser::Services::new();
    for directory in ["rust/core/src/services", "rust/services"] {
        services.extend(parser::parse(
            &workspace_dir.join(directory).to_string_lossy(),
        )?);
    }

    match language {
        "java" => java::generate(workspace_dir, services),
        "nodejs" | "node" => nodejs::generate(&workspace_dir, services),
        "python" | "py" => python::generate(workspace_dir, services),
        "dotnet" | "cs" => dotnet::generate(workspace_dir, services),
        "docs" => {
            let layers = layer_parser::parse(&workspace_dir)?;
            capabilities_docs::generate(&workspace_dir, &services)?;
            layers_docs::generate(&workspace_dir, &layers)?;
            docs::generate(workspace_dir, services)
        }
        _ => anyhow::bail!("unsupported language: {}", language),
    }
}
