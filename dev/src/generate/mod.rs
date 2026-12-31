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
pub(crate) mod capability;
mod checksum;
mod core_options;
mod cpp;
mod docs;
mod dotnet;
mod facade;
pub(crate) mod gcs_grpc;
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

use anyhow::{Context, Result, ensure};
use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

pub(crate) enum Output {
    Write,
    Check(BTreeMap<PathBuf, String>),
}

impl Output {
    pub(crate) fn write(&mut self, path: impl AsRef<Path>, mut content: String) -> Result<()> {
        let path = path.as_ref();
        // Java's JNI templates are checked in as rendered. Other Rust bindings
        // commit cargo fmt output, including for newly generated files.
        let root = crate::workspace_dir();
        if path.extension().is_some_and(|ext| ext == "rs")
            && !path.starts_with(root.join("bindings/java"))
        {
            // cargo fmt uses the package's style edition. C still targets Rust 2021.
            let style = if path.starts_with(root.join("bindings/c")) {
                "2021"
            } else {
                "2024"
            };
            let mut child = Command::new("rustfmt")
                .current_dir(&root)
                .args([
                    "--edition",
                    "2024",
                    "--style-edition",
                    style,
                    "--emit",
                    "stdout",
                    "--config-path",
                ])
                .arg(root.join("rustfmt.toml"))
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .context("install rustfmt with rustup component add rustfmt")?;
            child.stdin.take().unwrap().write_all(content.as_bytes())?;
            let formatted = child.wait_with_output()?;
            ensure!(
                formatted.status.success(),
                "rustfmt failed for {}: {}",
                path.display(),
                String::from_utf8_lossy(&formatted.stderr)
            );
            content = String::from_utf8(formatted.stdout)?;
        }
        match self {
            Self::Write => {
                if let Some(parent) = path.parent() {
                    fs::create_dir_all(parent)?;
                }
                fs::write(path, content)
                    .with_context(|| format!("failed to write {}", path.display()))?;
            }
            Self::Check(files) => {
                files.insert(path.to_owned(), content);
            }
        }
        Ok(())
    }
}

pub fn run(language: &str) -> Result<()> {
    let root = crate::workspace_dir();
    if language == "gcs-grpc" {
        return gcs_grpc::generate(&root, &root.join(gcs_grpc::GENERATED));
    }
    bindings(root, language, &mut Output::Write)
}

pub(crate) fn bindings(workspace_dir: PathBuf, language: &str, out: &mut Output) -> Result<()> {
    if language == "ruby" || language == "rb" {
        return ruby::generate(out, &workspace_dir);
    }
    if language == "c" || language == "go" {
        return c::generate(out, &workspace_dir);
    }
    if language == "ocaml" {
        return ocaml::generate(out, &workspace_dir);
    }
    if language == "cpp" {
        return cpp::generate(out, &workspace_dir);
    }

    let mut services = parser::Services::new();
    for directory in ["rust/core/src/services", "rust/services"] {
        services.extend(parser::parse(
            &workspace_dir.join(directory).to_string_lossy(),
        )?);
    }

    match language {
        "java" => java::generate(out, workspace_dir, services),
        "nodejs" | "node" => nodejs::generate(out, &workspace_dir, services),
        "python" | "py" => python::generate(out, workspace_dir, services),
        "dotnet" | "cs" => dotnet::generate(out, workspace_dir, services),
        "docs" => {
            let layers = layer_parser::parse(&workspace_dir)?;
            capabilities_docs::generate(out, &workspace_dir, &services)?;
            layers_docs::generate(out, &workspace_dir, &layers)?;
            docs::generate(out, workspace_dir, services)
        }
        _ => anyhow::bail!("unsupported language: {}", language),
    }
}
