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

//! Generator for the C binding and the Go binding, which mirrors the C ABI.
//!
//! C bindings and the Go and Swift views of the C capability ABI.

mod options;
mod swift_options;

use super::capability::{self, ManifestKind};
use super::checksum;
use super::metadata::{self, MetadataKind};
use anyhow::{Context, Result, ensure};
use minijinja::value::Serde;
use minijinja::{Environment, context};
use serde::Serialize;
use std::fs;
use std::path::Path;

#[derive(Serialize)]
struct Flag {
    c_name: String,
    property: String,
    go_method: String,
    index: u16,
    doc: String,
}

impl Flag {
    fn new(prefix: &str, name: &str, index: u16, doc: String) -> Self {
        let go_method = to_pascal(name);
        Self {
            c_name: format!("{prefix}{}", name.to_ascii_uppercase()),
            property: lower_first(&go_method),
            go_method,
            index,
            doc,
        }
    }
}

#[derive(Serialize)]
struct Limit {
    name: String,
    property: String,
    go_method: String,
    slot: u8,
    doc: String,
}

/// Render model handed to the C and Go metadata templates.
#[derive(Serialize)]
struct MetadataAccessor {
    /// snake_case accessor name in core.
    name: String,
    /// Exported C function that returns this accessor's value.
    c_function: String,
    /// PascalCase method name on the Go `Metadata`.
    go_method: String,
    /// lowerCamelCase field name in the Go `Metadata`.
    go_field: String,
    /// `go_field` padded so that gofmt aligns the struct field types.
    go_field_padded: String,
    /// `go_field:` padded so that gofmt aligns the composite literal values.
    go_key_padded: String,
    /// The shape of the core return type, which picks the C and Go mapping.
    kind: MetadataKind,
    /// First paragraph of the core accessor doc.
    doc: String,
    /// The core doc rephrased to start with the Go method name.
    go_doc: String,
}

pub fn generate(workspace_dir: &Path) -> Result<()> {
    generate_capability(workspace_dir)?;
    generate_metadata(workspace_dir)?;
    swift_options::generate(
        workspace_dir,
        &[
            "DeleterOptions",
            "ListOptions",
            "ReadOptions",
            "ReaderOptions",
            "RenameOptions",
        ],
    )?;
    options::generate(workspace_dir)
}

fn generate_capability(workspace_dir: &Path) -> Result<()> {
    for (relative, rendered) in render_capability(workspace_dir)? {
        fs::write(workspace_dir.join(relative), format!("{rendered}\n"))?;
    }
    Ok(())
}

fn render_capability(workspace_dir: &Path) -> Result<Vec<(&'static str, String)>> {
    let source = workspace_dir.join("rust/core/src/types/capability.rs");
    let manifest = capability::parse_manifest(&source)?;
    let mut flags = Vec::new();
    let mut limits = Vec::new();
    for field in manifest.fields {
        match field.kind {
            ManifestKind::Bit { index } | ManifestKind::Derived { index, .. } => {
                flags.push(Flag::new("OPENDAL_CAP_", &field.name, index, field.doc));
            }
            ManifestKind::Limit { slot } => {
                let go_method = to_pascal(&field.name);
                limits.push(Limit {
                    name: field.name,
                    property: lower_first(&go_method),
                    go_method,
                    slot,
                    doc: field.doc,
                });
            }
        }
    }
    flags.sort_by_key(|flag| flag.index);
    limits.sort_by_key(|limit| limit.slot);
    let hints = manifest
        .hints
        .into_iter()
        .map(|hint| match hint.kind {
            ManifestKind::Bit { index } => {
                Ok(Flag::new("OPENDAL_HINT_", &hint.name, index, hint.doc))
            }
            _ => anyhow::bail!("hint `{}` must be a bit", hint.name),
        })
        .collect::<Result<Vec<_>>>()?;

    let env = Environment::new();
    let outputs = [
        (
            "bindings/c/src/capability.rs",
            include_str!("c/capability_rs.j2"),
        ),
        (
            "bindings/go/capability.go",
            include_str!("c/capability_go.j2"),
        ),
        (
            "bindings/swift/OpenDAL/Sources/OpenDAL/Capability.swift",
            include_str!("c/capability_swift.j2"),
        ),
    ];
    let go_width = limits
        .iter()
        .map(|limit| limit.property.len())
        .max()
        .unwrap_or_default();
    let context = context! {
        flags => Serde(&flags), limits => Serde(&limits), hints => Serde(&hints), go_width
    };
    outputs
        .into_iter()
        .map(|(path, template)| {
            Ok((
                path,
                env.render_str(&template.replace("\r\n", "\n"), &context)?,
            ))
        })
        .collect()
}

fn generate_metadata(workspace_dir: &Path) -> Result<()> {
    let source = workspace_dir.join("rust/core/src/types/metadata.rs");
    let mut fields = metadata::parse_accessors(&source)?;
    let index = fields
        .iter()
        .position(|f| f.name == "checksum")
        .context("core Metadata has no checksum accessor")?;
    let checksum_field = fields.remove(index);
    ensure!(
        checksum_field.output == syn::parse_quote!(-> Option<Checksum>),
        "core Metadata::checksum changed its return type; update the C and Go mapping"
    );
    checksum::check_checksum_variants(&fs::read_to_string(
        workspace_dir.join("rust/core/src/types/checksum.rs"),
    )?)?;
    let parsed = fields
        .into_iter()
        .map(metadata::MetadataAccessor::into_field)
        .collect::<Result<Vec<_>>>()?;

    let width = parsed
        .iter()
        .map(|f| go_field_name(&f.name).len())
        .max()
        .unwrap_or(0);
    let accessors: Vec<MetadataAccessor> = parsed
        .into_iter()
        .map(|f| {
            let go_field = go_field_name(&f.name);
            // Keep the released C function names.
            let c_function = match f.kind {
                MetadataKind::OptionTimestamp => format!("opendal_metadata_{}_ms", f.name),
                MetadataKind::OptionUserMetadata => format!("opendal_metadata_get_{}", f.name),
                _ => format!("opendal_metadata_{}", f.name),
            };
            let go_method = go_method_name(&f.name);
            let go_doc = match f.doc.strip_prefix("Return ") {
                Some(rest) => format!("{go_method} returns {rest}"),
                None => format!("{go_method} reports: {}", f.doc),
            };
            MetadataAccessor {
                c_function,
                go_method,
                go_doc,
                go_field_padded: format!("{go_field:<width$} "),
                go_key_padded: format!("{:<w$} ", format!("{go_field}:"), w = width + 1),
                go_field,
                name: f.name,
                kind: f.kind,
                doc: f.doc,
            }
        })
        .collect();

    let mut env = Environment::new();
    env.add_template_owned(
        "metadata_rs",
        include_str!("c/metadata_rs.j2").replace("\r\n", "\n"),
    )?;
    env.add_template_owned(
        "metadata_go",
        include_str!("c/metadata_go.j2").replace("\r\n", "\n"),
    )?;

    let go_ffi_width = accessors
        .iter()
        .map(|accessor| "cMeta".len() + accessor.go_method.len())
        .chain(["cMetaUserMetadataPairs".len()])
        .max()
        .unwrap_or_default();
    let outputs = [
        ("metadata_rs", "bindings/c/src/metadata.rs"),
        ("metadata_go", "bindings/go/metadata.go"),
    ];
    for (template, relative) in outputs {
        let rendered = env.get_template(template)?.render(context! {
            accessors => Serde(&accessors),
            go_ffi_width => go_ffi_width,
            checksum_doc => &checksum_field.doc,
            algorithms => Serde(checksum::CHECKSUM_ALGORITHMS),
        })?;
        fs::write(workspace_dir.join(relative), format!("{rendered}\n"))?;
    }
    Ok(())
}

/// Go spells these words as initialisms, for example `ContentMD5` and `ETag`.
const GO_INITIALISMS: &[(&str, &str)] = &[("md5", "MD5"), ("etag", "ETag")];

fn go_word(word: &str) -> String {
    match GO_INITIALISMS.iter().find(|(w, _)| *w == word) {
        Some((_, initialism)) => initialism.to_string(),
        None => to_pascal(word),
    }
}

fn go_method_name(snake: &str) -> String {
    snake.split('_').map(go_word).collect()
}

fn go_field_name(snake: &str) -> String {
    let mut words = snake.split('_');
    let first = words.next().unwrap_or_default().to_string();
    words.fold(first, |name, word| name + &go_word(word))
}

fn to_pascal(snake: &str) -> String {
    snake
        .split('_')
        .map(|part| {
            let mut chars = part.chars();
            match chars.next() {
                Some(first) => first.to_ascii_uppercase().to_string() + chars.as_str(),
                None => String::new(),
            }
        })
        .collect()
}

fn lower_first(s: &str) -> String {
    let mut chars = s.chars();
    match chars.next() {
        Some(first) => first.to_ascii_lowercase().to_string() + chars.as_str(),
        None => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_generated_capability_is_current() {
        let workspace = crate::workspace_dir();
        for (path, rendered) in render_capability(&workspace).expect("render capability snapshots")
        {
            let actual = fs::read_to_string(workspace.join(path))
                .expect("read generated snapshot")
                .replace("\r\n", "\n");
            assert_eq!(
                actual,
                format!("{rendered}\n"),
                "regenerate {path} with just generate c"
            );
        }
    }

    #[test]
    fn test_go_names() {
        assert_eq!(to_pascal("write_multi_max_size"), "WriteMultiMaxSize");
        assert_eq!(lower_first("WriteMultiMaxSize"), "writeMultiMaxSize");
        assert_eq!(to_pascal("stat"), "Stat");

        assert_eq!(go_method_name("content_md5"), "ContentMD5");
        assert_eq!(go_method_name("etag"), "ETag");
        assert_eq!(go_field_name("content_md5"), "contentMD5");
        assert_eq!(go_field_name("etag"), "etag");
        assert_eq!(go_field_name("last_modified"), "lastModified");
    }
}
