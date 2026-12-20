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

//! Binding names for the checksum types of `core/core/src/types/checksum.rs`.
//!
//! Core `ChecksumAlgo` and `WriteChecksum` are `#[non_exhaustive]`, so a
//! binding cannot match them exhaustively. Bindings map them through the
//! tables here, and [`check_checksum_variants`] fails when core adds or
//! removes a variant.

use anyhow::{Context, Result, bail};
use std::fs;
use std::path::Path;
use syn::{Fields, Item};

use super::rustdoc::doc_lines;

/// The binding name of each core `ChecksumAlgo` variant, as `(name, variant)`.
pub const CHECKSUM_ALGORITHMS: &[(&str, &str)] = &[
    ("crc32c", "Crc32c"),
    ("crc64nvme", "Crc64Nvme"),
    ("crc64ecma", "Crc64Ecma"),
    ("md5", "Md5"),
    ("sha1", "Sha1"),
    ("sha256", "Sha256"),
];

/// How a binding's write `checksum` option selects a core `WriteChecksum`
/// variant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteChecksumForm {
    /// This string.
    Name(&'static str),
    /// A [`CHECKSUM_ALGORITHMS`] name.
    Algorithm,
    /// A [`CHECKSUM_ALGORITHMS`] name with the raw digest bytes.
    Digest,
    /// Bindings do not expose the variant.
    Deferred,
}

/// The binding form of each core `WriteChecksum` variant, as `(variant, form)`.
pub const WRITE_CHECKSUMS: &[(&str, WriteChecksumForm)] = &[
    ("Any", WriteChecksumForm::Name("any")),
    // Deferred in #9316, because `Fast` excludes B2.
    ("Fast", WriteChecksumForm::Deferred),
    ("Algo", WriteChecksumForm::Algorithm),
    ("Expected", WriteChecksumForm::Digest),
];

/// Fail when core `ChecksumAlgo` or `WriteChecksum`, parsed from the text of
/// `core/core/src/types/checksum.rs`, has a variant that
/// [`CHECKSUM_ALGORITHMS`] or [`WRITE_CHECKSUMS`] does not list, or lacks one
/// that they list.
pub fn check_checksum_variants(text: &str) -> Result<()> {
    check_file(&syn::parse_file(text).context("failed to parse core checksum types")?)
}

fn check_file(file: &syn::File) -> Result<()> {
    let listed = [
        (
            "ChecksumAlgo",
            "CHECKSUM_ALGORITHMS",
            CHECKSUM_ALGORITHMS
                .iter()
                .map(|&(_, variant)| variant)
                .collect::<Vec<_>>(),
        ),
        (
            "WriteChecksum",
            "WRITE_CHECKSUMS",
            WRITE_CHECKSUMS
                .iter()
                .map(|&(variant, _)| variant)
                .collect(),
        ),
    ];
    for (name, table, listed) in listed {
        let Some(core) = file.items.iter().find_map(|item| match item {
            Item::Enum(e) if e.ident == name => Some(e),
            _ => None,
        }) else {
            bail!("core has no enum `{name}`");
        };
        let variants: Vec<String> = core.variants.iter().map(|v| v.ident.to_string()).collect();
        if let Some(variant) = variants.iter().find(|v| !listed.contains(&v.as_str())) {
            bail!("core {name}::{variant} has no binding form; add it to {table}");
        }
        if let Some(variant) = listed.iter().find(|v| !variants.iter().any(|c| c == *v)) {
            bail!("{table} lists {name}::{variant}, which core does not define");
        }
    }
    Ok(())
}

/// Core `Checksum`, the value of `Metadata::checksum` and
/// `WriteChecksum::Expected`.
#[derive(Debug)]
pub struct CoreChecksum {
    /// The doc of `Checksum` before its `# Example` section, one entry per
    /// line.
    pub doc: Vec<String>,
    /// The fields of `Checksum` and their docs, in declaration order.
    pub fields: Vec<(String, Vec<String>)>,
}

/// Parse core `Checksum` from the given source file, after
/// [`check_checksum_variants`].
pub fn parse(path: &Path) -> Result<CoreChecksum> {
    let content =
        fs::read_to_string(path).with_context(|| format!("failed to read {}", path.display()))?;
    let file = syn::parse_file(&content).context("failed to parse core checksum types")?;
    check_file(&file)?;

    let Some(checksum) = file.items.iter().find_map(|item| match item {
        Item::Struct(s) if s.ident == "Checksum" => Some(s),
        _ => None,
    }) else {
        bail!("core has no struct `Checksum`");
    };
    let Fields::Named(named) = &checksum.fields else {
        bail!("core `Checksum` must have named fields");
    };
    let mut doc: Vec<String> = doc_lines(&checksum.attrs)
        .into_iter()
        .take_while(|line| line != "# Example")
        .collect();
    while doc.last().is_some_and(String::is_empty) {
        doc.pop();
    }
    let fields = named
        .named
        .iter()
        .map(|field| {
            let name = field.ident.as_ref().expect("named field").to_string();
            (name, doc_lines(&field.attrs))
        })
        .collect();
    Ok(CoreChecksum { doc, fields })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn core_path() -> std::path::PathBuf {
        crate::workspace_dir().join("core/core/src/types/checksum.rs")
    }

    #[test]
    fn test_parse_core_checksum() {
        let checksum = parse(&core_path()).expect("the tables map core");
        let names: Vec<&str> = checksum.fields.iter().map(|(n, _)| n.as_str()).collect();
        assert_eq!(names, ["algo", "value"]);
        assert_eq!(
            checksum.doc.first().map(String::as_str),
            Some("A full-file checksum: one algorithm and its raw digest bytes.")
        );
        assert!(
            !checksum
                .doc
                .iter()
                .any(|line| line.contains("use opendal_core"))
        );
    }

    /// A core `ChecksumAlgo` or `WriteChecksum` variant without a binding form
    /// fails generation, and so does a listed variant that core removes.
    #[test]
    fn test_checksum_variants_reject_core_drift() {
        let core = fs::read_to_string(core_path())
            .unwrap()
            .replace("\r\n", "\n");
        check_checksum_variants(&core).unwrap();
        let cases = [
            (
                core.replace("    Crc64Ecma,\n}", "    Crc64Ecma,\n    Blake3,\n}"),
                "core ChecksumAlgo::Blake3 has no binding form; add it to CHECKSUM_ALGORITHMS",
            ),
            (
                core.replace(
                    "    Expected(Checksum),\n}",
                    "    Expected(Checksum),\n    Strict(Checksum),\n}",
                ),
                "core WriteChecksum::Strict has no binding form; add it to WRITE_CHECKSUMS",
            ),
            (
                core.replace("    Md5,\n", ""),
                "CHECKSUM_ALGORITHMS lists ChecksumAlgo::Md5, which core does not define",
            ),
            (
                core.replace("    Fast,\n", ""),
                "WRITE_CHECKSUMS lists WriteChecksum::Fast, which core does not define",
            ),
            (
                core.replace("pub enum WriteChecksum {", "pub enum WriteIntent {"),
                "core has no enum `WriteChecksum`",
            ),
        ];
        for (text, error) in cases {
            assert_ne!(text, core, "{error}");
            assert_eq!(
                check_checksum_variants(&text).unwrap_err().to_string(),
                error
            );
        }
    }
}
