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
//! tables here, and [`parse`] fails when core adds or removes a variant.

use anyhow::{Context, Result, bail};
use std::collections::BTreeSet;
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

/// Parse core `Checksum` from the given source file.
///
/// Fails when [`CHECKSUM_ALGORITHMS`] or [`WRITE_CHECKSUMS`] does not list
/// exactly the variants of core `ChecksumAlgo` or `WriteChecksum`.
pub fn parse(path: &Path) -> Result<CoreChecksum> {
    let content =
        fs::read_to_string(path).with_context(|| format!("failed to read {}", path.display()))?;
    parse_file(&syn::parse_file(&content)?)
}

fn parse_file(file: &syn::File) -> Result<CoreChecksum> {
    check_variants(
        file,
        "ChecksumAlgo",
        CHECKSUM_ALGORITHMS.iter().map(|&(_, variant)| variant),
    )?;
    check_variants(
        file,
        "WriteChecksum",
        WRITE_CHECKSUMS.iter().map(|&(variant, _)| variant),
    )?;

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

/// Fail unless `listed` names exactly the variants of the core enum `name`.
fn check_variants<'a>(
    file: &syn::File,
    name: &str,
    listed: impl Iterator<Item = &'a str>,
) -> Result<()> {
    let Some(variants) = file.items.iter().find_map(|item| match item {
        Item::Enum(e) if e.ident == name => Some(&e.variants),
        _ => None,
    }) else {
        bail!("core has no enum `{name}`");
    };
    let core: BTreeSet<String> = variants.iter().map(|v| v.ident.to_string()).collect();
    let listed: BTreeSet<String> = listed.map(str::to_string).collect();
    if core != listed {
        bail!(
            "core `{name}` has the variants {core:?}, but dev/src/generate/checksum.rs maps \
             {listed:?}; map each core variant for the bindings before regenerating"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn core_file() -> syn::File {
        let path = crate::workspace_dir().join("core/core/src/types/checksum.rs");
        syn::parse_file(&fs::read_to_string(path).unwrap()).unwrap()
    }

    #[test]
    fn test_tables_map_every_core_variant() {
        let checksum = parse_file(&core_file()).expect("the tables map core");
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

    #[test]
    fn test_new_core_variant_fails() {
        for (name, variant) in [("ChecksumAlgo", "Blake3"), ("WriteChecksum", "Strong")] {
            let mut file = core_file();
            let added: syn::Variant = syn::parse_str(variant).unwrap();
            let Some(Item::Enum(e)) = file
                .items
                .iter_mut()
                .find(|item| matches!(item, Item::Enum(e) if e.ident == name))
            else {
                panic!("core has enum {name}");
            };
            e.variants.push(added);
            let err = parse_file(&file).expect_err("an unmapped variant fails");
            assert!(err.to_string().contains(variant), "{name}: {err}");
        }
    }

    #[test]
    fn test_removed_core_variant_fails() {
        let mut file = core_file();
        let Some(Item::Enum(e)) = file
            .items
            .iter_mut()
            .find(|item| matches!(item, Item::Enum(e) if e.ident == "ChecksumAlgo"))
        else {
            panic!("core has enum ChecksumAlgo");
        };
        e.variants = e
            .variants
            .iter()
            .filter(|v| v.ident != "Md5")
            .cloned()
            .collect();
        assert!(parse_file(&file).is_err());
    }
}
