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

use anyhow::Result;
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use super::{Check, Lint, TempDir, Violation};
use crate::generate::{self, Output, gcs_grpc};

pub(super) const BINDINGS: Lint = Lint {
    name: "generated_bindings_up_to_date",
    summary: "Check generated bindings and website data against current inputs.",
    why: "Stale generated files expose inconsistent APIs and documentation.",
    how_to_fix: "Run the indicated just generate command for each affected target and commit the results.",
    check: Check::Single(bindings),
};

pub(super) const GCS_GRPC: Lint = Lint {
    name: "generated_gcs_grpc_up_to_date",
    summary: "Check the generated GCS gRPC client and protocol compatibility.",
    why: "The checked-in client must match the retained upstream protocol.",
    how_to_fix: "Install protoc (the Protocol Buffers compiler), resolve any descriptor incompatibility and run `just generate gcs-grpc`.",
    check: Check::Single(grpc),
};

fn compare(root: &Path, path: &Path, expected: &str, language: &str) -> Result<Option<Violation>> {
    let reason = match fs::read_to_string(path) {
        Ok(text) if text == expected => return Ok(None),
        Ok(_) => "out of date",
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => "missing",
        Err(e) => return Err(e.into()),
    };
    let relative = path
        .strip_prefix(root)?
        .to_string_lossy()
        .replace('\\', "/");
    Ok(Some(Violation::new(
        relative,
        format!("generated file is {reason}. Run `just generate {language}`"),
    )))
}

fn bindings(root: &Path) -> Result<Vec<Violation>> {
    let mut errors = Vec::new();
    for language in [
        "python", "java", "dotnet", "ruby", "c", "nodejs", "ocaml", "cpp", "docs",
    ] {
        let mut output = Output::Check(BTreeMap::new());
        if let Err(err) = generate::bindings(root.to_owned(), language, &mut output) {
            errors.push(Violation::new(
                format!("just generate {language}"),
                format!("{err:#}"),
            ));
            continue;
        }
        let Output::Check(files) = output else {
            unreachable!()
        };
        for (path, text) in files {
            errors.extend(compare(root, &path, &text, language)?);
        }
    }
    Ok(errors)
}

fn grpc(root: &Path) -> Result<Vec<Violation>> {
    if which::which("protoc").is_err() {
        return Ok(vec![Violation::new(
            "protoc",
            "install protoc (the Protocol Buffers compiler) to check the GCS gRPC client",
        )]);
    }
    let tmp = TempDir::new()?;
    gcs_grpc::generate(root, &tmp.0)?;
    compare_grpc(root, &tmp.0)
}

fn rust_files(dir: &Path) -> Result<BTreeSet<PathBuf>> {
    let mut names = BTreeSet::new();
    if dir.try_exists()? {
        for entry in fs::read_dir(dir)? {
            let name = PathBuf::from(entry?.file_name());
            if name != Path::new("mod.rs") && name.extension().is_some_and(|ext| ext == "rs") {
                names.insert(name);
            }
        }
    }
    Ok(names)
}

fn compare_grpc(root: &Path, generated: &Path) -> Result<Vec<Violation>> {
    let dir = root.join(gcs_grpc::GENERATED);
    let expected = rust_files(generated)?;
    let mut errors = Vec::new();
    for name in &expected {
        let text = fs::read_to_string(generated.join(name))?;
        errors.extend(compare(root, &dir.join(name), &text, "gcs-grpc")?);
    }
    for name in rust_files(&dir)?.difference(&expected) {
        errors.push(Violation::new(
            format!("{}/{}", gcs_grpc::GENERATED, name.display()),
            "unexpected generated file",
        ));
    }
    Ok(errors)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_only_stale_outputs_without_writing() -> Result<()> {
        let tmp = TempDir::new()?;
        let root = &tmp.0;
        let disk = root.join(gcs_grpc::GENERATED);
        let generated = root.join("expected");
        fs::create_dir_all(&disk)?;
        fs::create_dir(&generated)?;
        for name in ["current.rs", "changed.rs", "missing.rs"] {
            fs::write(generated.join(name), "new")?;
        }
        for name in ["mod.rs", "changed.rs", "extra.rs", "notes.txt"] {
            fs::write(disk.join(name), "old")?;
        }
        fs::write(disk.join("current.rs"), "new")?;
        let errors = compare_grpc(root, &generated)?;
        assert_eq!(errors.len(), 3);
        for (name, kind) in [
            ("missing.rs", "missing"),
            ("changed.rs", "out of date"),
            ("extra.rs", "unexpected"),
        ] {
            assert!(
                errors
                    .iter()
                    .any(|v| v.location.ends_with(name) && v.headline.contains(kind))
            );
        }
        assert_eq!(fs::read_to_string(disk.join("changed.rs"))?, "old");
        assert!(!disk.join("missing.rs").exists());
        let path = root.join("bindings/python/src/test.rs");
        let mut output = Output::Check(BTreeMap::new());
        output.write(&path, "fn main(){}".to_string())?;
        let Output::Check(files) = output else {
            unreachable!()
        };
        let error = compare(root, &path, &files[&path], "python")?.unwrap();
        assert!(error.headline.contains("just generate python"));
        assert_eq!(files[&path], "fn main() {}\n");
        assert!(!path.exists());
        Ok(())
    }
}
