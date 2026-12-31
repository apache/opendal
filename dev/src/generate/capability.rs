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

//! Read the capability and hint declarations that generate the Rust accessors.

use std::fs;
use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::Serialize;
use syn::parse::{Parse, ParseBuffer, ParseStream};
use syn::{Attribute, Ident, Item, LitInt, Token, braced, parenthesized};

use super::rustdoc::doc_lines;

#[derive(Debug, Serialize)]
pub struct CapabilityField {
    pub name: String,
    /// Boolean flags (including derived flags) and optional `u64` limits.
    pub is_bool: bool,
    pub doc: String,
}

impl From<ManifestEntry> for CapabilityField {
    fn from(entry: ManifestEntry) -> Self {
        Self {
            name: entry.name,
            is_bool: !matches!(entry.kind, ManifestKind::Limit { .. }),
            doc: entry.doc,
        }
    }
}

pub struct CapabilityManifest {
    pub fields: Vec<ManifestEntry>,
    pub hints: Vec<ManifestEntry>,
}

#[derive(Serialize)]
pub struct ManifestEntry {
    pub name: String,
    #[serde(skip)]
    pub line: usize,
    pub doc: String,
    #[serde(skip)]
    pub domain: String,
    #[serde(skip)]
    pub kind: ManifestKind,
}

pub enum ManifestKind {
    Bit { index: u16 },
    Limit { slot: u8 },
    Derived { index: u16, inputs: Vec<String> },
}

pub fn parse(path: &Path) -> Result<Vec<CapabilityField>> {
    Ok(parse_manifest(path)?
        .fields
        .into_iter()
        .map(CapabilityField::from)
        .collect())
}

pub fn parse_manifest(path: &Path) -> Result<CapabilityManifest> {
    let mut manifest = parse_core_manifest(path)?;
    // Binding handles cannot return list or write checkpoints yet.
    manifest.fields.retain(|entry| {
        !matches!(
            entry.name.as_str(),
            "list_with_resume_token" | "write_with_resume_token"
        )
    });
    Ok(manifest)
}

pub fn parse_core_manifest(path: &Path) -> Result<CapabilityManifest> {
    let content =
        fs::read_to_string(path).with_context(|| format!("failed to read {}", path.display()))?;
    for item in syn::parse_file(&content)?.items {
        if let Item::Macro(item) = item
            && item.mac.path.is_ident("capability_manifest")
        {
            return item
                .mac
                .parse_body()
                .with_context(|| format!("invalid capability manifest in {}", path.display()));
        }
    }
    bail!("capability manifest not found in {}", path.display())
}

impl Parse for CapabilityManifest {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let domains = section(input, "domains")?;
        let mut fields = Vec::new();
        while !domains.is_empty() {
            domains.call(Attribute::parse_outer)?;
            let mask: Ident = domains.parse()?;
            let domain = mask.to_string();
            let domain = domain
                .strip_prefix("without_")
                .ok_or_else(|| syn::Error::new(mask.span(), "expected a domain mask method"))?;
            parse_range(&domains)?;

            let declarations;
            braced!(declarations in domains);
            fields.extend(parse_setters(
                &section(&declarations, "bits")?,
                domain,
                false,
            )?);
            if !declarations.is_empty() {
                fields.extend(parse_setters(
                    &section(&declarations, "limits")?,
                    domain,
                    true,
                )?);
            }
            if !declarations.is_empty() {
                return Err(declarations.error("unexpected capability declarations"));
            }
        }

        expect_section(input, "dir")?;
        parse_range(input)?;
        let dir;
        braced!(dir in input);
        fields.extend(parse_setters(&dir, "dir", false)?);

        let derived = section(input, "derived")?;
        while !derived.is_empty() {
            let (name, index, doc) = parse_entry(&derived)?;
            derived.parse::<Token![=]>()?;
            let inputs = derived
                .call(syn::punctuated::Punctuated::<Ident, Token![|]>::parse_separated_nonempty)?
                .into_iter()
                .map(|name| name.to_string())
                .collect();
            derived.parse::<Token![;]>()?;
            fields.push(ManifestEntry {
                line: name.span().start().line,
                name: name.to_string(),
                doc,
                domain: "presign".to_string(),
                kind: ManifestKind::Derived { index, inputs },
            });
        }

        let hints = parse_setters(&section(input, "hints")?, "hints", false)?;
        Ok(Self { fields, hints })
    }
}

fn expect_section(input: ParseStream<'_>, expected: &str) -> syn::Result<()> {
    let name: Ident = input.parse()?;
    if name == expected {
        Ok(())
    } else {
        Err(syn::Error::new(
            name.span(),
            format!("expected `{expected}`"),
        ))
    }
}

fn section<'a>(input: ParseStream<'a>, name: &str) -> syn::Result<ParseBuffer<'a>> {
    expect_section(input, name)?;
    let content;
    braced!(content in input);
    Ok(content)
}

fn parse_range(input: ParseStream<'_>) -> syn::Result<()> {
    let range;
    parenthesized!(range in input);
    range.parse::<LitInt>()?;
    range.parse::<Token![..]>()?;
    range.parse::<LitInt>()?;
    if range.is_empty() {
        Ok(())
    } else {
        Err(range.error("expected a single bit range"))
    }
}

fn parse_entry(input: ParseStream<'_>) -> syn::Result<(Ident, u16, String)> {
    let attrs = input.call(Attribute::parse_outer)?;
    let index = input.parse::<LitInt>()?.base10_parse()?;
    input.parse::<Token![:]>()?;
    let name = input.parse::<Ident>()?;
    Ok((name, index, doc_lines(&attrs).join(" ").trim().to_string()))
}

fn parse_setters(
    input: ParseStream<'_>,
    domain: &str,
    limits: bool,
) -> syn::Result<Vec<ManifestEntry>> {
    let mut fields = Vec::new();
    while !input.is_empty() {
        let (name, index, doc) = parse_entry(input)?;
        input.parse::<Token![,]>()?;
        let setter = input.parse::<Ident>()?;
        if setter != format!("with_{name}") {
            return Err(syn::Error::new(
                setter.span(),
                format!("expected `with_{name}`"),
            ));
        }
        input.parse::<Token![;]>()?;
        let kind = if limits {
            let slot = u8::try_from(index).map_err(|_| input.error("limit slot exceeds u8"))?;
            ManifestKind::Limit { slot }
        } else {
            ManifestKind::Bit { index }
        };
        fields.push(ManifestEntry {
            line: name.span().start().line,
            name: name.to_string(),
            doc,
            domain: domain.to_string(),
            kind,
        });
    }
    Ok(fields)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_core_capability() {
        let path = crate::workspace_dir().join("rust/core/src/types/capability.rs");
        let manifest = parse_manifest(&path).expect("core capability manifest must parse");
        let find = |name| {
            manifest
                .fields
                .iter()
                .find(|entry| entry.name == name)
                .unwrap()
        };
        let stat = find("stat");
        assert!(matches!(stat.kind, ManifestKind::Bit { index: 0 }));
        assert_eq!(stat.domain, "stat");
        assert!(!stat.doc.is_empty());
        let copy_max = find("copy_multi_max_size");
        assert!(matches!(copy_max.kind, ManifestKind::Limit { slot: 4 }));
        assert_eq!(copy_max.domain, "copy");
        assert!(matches!(
            &find("presign").kind,
            ManifestKind::Derived { index: 114, inputs }
                if *inputs == ["presign_read", "presign_stat", "presign_write", "presign_delete"]
        ));
        let shared = &manifest.hints[0];
        assert_eq!(shared.name, "shared");
        assert!(matches!(shared.kind, ManifestKind::Bit { index: 0 }));
    }
}
