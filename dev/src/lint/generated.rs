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
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use super::{Check, Lint, Violation};
use crate::generate::{self, Output};

pub(super) const BINDINGS: Lint = Lint {
    name: "generated_bindings_up_to_date",
    summary: "Check generated bindings and website data against current inputs.",
    why: "Stale generated files expose inconsistent APIs and documentation.",
    how_to_fix: "Run the indicated just generate command for each affected target and commit the results.",
    check: Check::Single(bindings),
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lint::TempDir;

    #[test]
    fn reports_only_stale_outputs_without_writing() -> Result<()> {
        let tmp = TempDir::new()?;
        let root = &tmp.0;
        let path = root.join("bindings/python/src/test.rs");
        let mut output = Output::Check(BTreeMap::new());
        output.write(&path, "fn main(){}".to_string())?;
        let Output::Check(files) = output else {
            unreachable!()
        };
        let error = compare(root, &path, &files[&path], "python")?.unwrap();
        assert!(error.headline.contains("missing"));
        assert!(error.headline.contains("just generate python"));
        assert_eq!(files[&path], "fn main() {}\n");
        assert!(!path.exists());

        fs::create_dir_all(path.parent().unwrap())?;
        fs::write(&path, "fn old() {}\n")?;
        let error = compare(root, &path, &files[&path], "python")?.unwrap();
        assert!(error.headline.contains("out of date"));
        assert_eq!(fs::read_to_string(&path)?, "fn old() {}\n");

        fs::write(&path, &files[&path])?;
        assert!(compare(root, &path, &files[&path], "python")?.is_none());
        Ok(())
    }
}
