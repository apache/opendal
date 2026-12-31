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

use super::Output;
use crate::TempDir;
use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use std::fs;
use std::path::Path;
use std::process::Command;
use toml_edit::{DocumentMut, TableLike};

/// Subset of `cargo metadata --format-version 1` output consumed by config codegen.
#[derive(Deserialize)]
struct CargoMetadata {
    packages: Vec<MetadataPackage>,
    resolve: MetadataResolve,
}

#[derive(Deserialize)]
struct MetadataPackage {
    name: String,
    id: String,
}

#[derive(Deserialize)]
struct MetadataResolve {
    nodes: Vec<MetadataResolveNode>,
}

#[derive(Deserialize)]
struct MetadataResolveNode {
    id: String,
    features: Vec<String>,
}

impl Output {
    // Read the facade's resolved features, including those enabled transitively
    // by a binding's platform and aggregate feature sets.
    pub(super) fn facade_features(&self, binding: &Path, features: &str) -> Result<Vec<String>> {
        let tmp;
        let dir = match self {
            Self::Write => binding,
            Self::Check(_) => {
                tmp = TempDir::new()?;
                copy_manifest(binding, &tmp.0)?;
                &tmp.0
            }
        };
        let output = Command::new("cargo")
            .args(["metadata", "--format-version", "1", "--manifest-path"])
            .arg(dir.join("Cargo.toml"))
            .args(["--features", features])
            .output()
            .with_context(|| format!("failed to run `cargo metadata` for {}", binding.display()))?;
        ensure!(
            output.status.success(),
            "`cargo metadata` failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let metadata: CargoMetadata = serde_json::from_slice(&output.stdout)
            .context("failed to parse `cargo metadata` output")?;
        let package = metadata
            .packages
            .iter()
            .find(|package| package.name == "opendal")
            .context("package `opendal` not found in `cargo metadata` output")?;
        let node = metadata
            .resolve
            .nodes
            .into_iter()
            .find(|node| node.id == package.id)
            .context("resolve node for `opendal` not found in `cargo metadata` output")?;
        Ok(node.features)
    }
}

// Cargo 1.95 cannot redirect Cargo.lock. Give Cargo a private copy of the
// standalone binding manifest and lock, keeping paths rooted in the checkout.
fn copy_manifest(binding: &Path, dest: &Path) -> Result<()> {
    fn rebase_paths(table: &mut dyn TableLike, binding: &Path) -> Result<()> {
        for (key, item) in table.iter_mut() {
            if let Some(child) = item.as_table_like_mut() {
                rebase_paths(child, binding)?;
            } else if key == "path"
                && let Some(path) = item.as_str()
            {
                let absolute = binding.join(path);
                *item = toml_edit::value(absolute.to_str().context("non-UTF-8 Cargo path")?);
            }
        }
        Ok(())
    }
    let mut manifest = fs::read_to_string(binding.join("Cargo.toml"))?.parse::<DocumentMut>()?;
    if manifest
        .get("lib")
        .and_then(|lib| lib.get("path"))
        .is_none()
    {
        manifest["lib"]["path"] = toml_edit::value("src/lib.rs");
    }
    rebase_paths(manifest.as_table_mut(), binding)?;
    fs::write(dest.join("Cargo.toml"), manifest.to_string())?;
    let lock = binding.join("Cargo.lock");
    if lock.try_exists()? {
        fs::write(dest.join("Cargo.lock"), fs::read(lock)?)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn check_resolves_local_features_without_writing_locks() -> Result<()> {
        let tmp = TempDir::new()?;
        let binding = tmp.0.join("binding");
        let facade = tmp.0.join("opendal");
        for dir in [&binding, &facade] {
            fs::create_dir_all(dir.join("src"))?;
            fs::write(dir.join("src/lib.rs"), "")?;
        }
        fs::write(
            binding.join("Cargo.toml"),
            r#"
[package]
name = "binding"
version = "1.0.0"
[features]
platform = ["opendal/bundle"]
[dependencies]
opendal = { path = "../opendal" }
"#,
        )?;
        let check = Output::Check(Default::default());
        let lock = binding.join("Cargo.lock");
        let stale = "version = 4\n[[package]]\nname = 'binding'\nversion = '0.1.0'\n";
        let resolve = |service: &str| -> Result<Vec<String>> {
            fs::write(
                facade.join("Cargo.toml"),
                format!(
                    r#"
[package]
name = "opendal"
version = "1.0.0"
[features]
bundle = ["{service}"]
{service} = []
"#
                ),
            )?;
            check.facade_features(&binding, "platform")
        };
        assert!(resolve("services-fs")?.iter().any(|f| f == "services-fs"));
        assert!(!lock.try_exists()?);
        fs::write(&lock, stale)?;
        assert!(resolve("services-s3")?.iter().any(|f| f == "services-s3"));
        assert_eq!(fs::read_to_string(&lock)?, stale);
        fs::write(&lock, "invalid lockfile")?;
        let error = check.facade_features(&binding, "platform").unwrap_err();
        assert!(error.to_string().contains("Cargo.lock"));
        assert_eq!(fs::read_to_string(lock)?, "invalid lockfile");
        Ok(())
    }
}
