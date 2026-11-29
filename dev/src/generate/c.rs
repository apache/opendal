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

//! Generator for the C binding and the Go binding, which wraps the C ABI.
//!
//! The Go binding loads `libopendal_c` through purego, so each C function or
//! struct it calls is rendered from the same core list as its Go counterpart.
//! Each capability crosses the ABI as its own
//! `opendal_operator_info_capability_*` function, so no capability field order
//! is part of the ABI.

mod options;

use super::capability;
use super::metadata::{self, MetadataKind};
use anyhow::Result;
use minijinja::value::Serde;
use minijinja::{Environment, context};
use serde::Serialize;
use std::fs;
use std::path::Path;

/// Render model handed to the C and Go capability templates.
#[derive(Serialize)]
struct CapabilityField {
    /// snake_case field name in core.
    name: String,
    /// Exported C function that returns this capability.
    c_function: String,
    /// Signature line(s) of `c_function`, laid out as rustfmt does.
    c_signature: String,
    /// Body line(s) of `c_function`, laid out as rustfmt does.
    c_body: String,
    /// lowerCamelCase field name in the Go `Capability`.
    go_field: String,
    /// `go_field` padded so that gofmt aligns the struct field types.
    go_field_padded: String,
    /// `go_field:` padded so that gofmt aligns the composite literal values.
    go_key_padded: String,
    /// PascalCase accessor name on the Go `Capability`.
    go_method: String,
    /// Plain `bool` flag when true, `Option<usize>` limit when false.
    is_bool: bool,
    /// Single-line doc text from core.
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
    options::generate(workspace_dir)
}

/// rustfmt `max_width` for the generated Rust.
const RUSTFMT_MAX_WIDTH: usize = 100;
/// rustfmt `chain_width` for the generated Rust.
const RUSTFMT_CHAIN_WIDTH: usize = 60;

/// Lay out a capability function signature the way rustfmt does.
///
/// `ci_bindings_go.yml` regenerates `bindings/c/src/capability.rs` through
/// `generate -l go` and checks the diff without running rustfmt, so the
/// rendered file must already be format-stable.
fn c_signature(function: &str, ty: &str) -> String {
    let one_line = format!("    pub extern \"C\" fn {function}(&self) -> {ty} {{");
    if one_line.len() <= RUSTFMT_MAX_WIDTH {
        one_line
    } else {
        format!("    pub extern \"C\" fn {function}(\n        &self,\n    ) -> {ty} {{")
    }
}

/// Lay out the body of a capability function the way rustfmt does.
fn c_body(name: &str, is_bool: bool) -> String {
    let tail = if is_bool { "" } else { ".unwrap_or(0)" };
    let chain = format!("self.deref().capability().{name}{tail}");
    if chain.len() <= RUSTFMT_CHAIN_WIDTH {
        return format!("        {chain}");
    }
    let mut lines = vec![
        "        self.deref()".to_string(),
        "            .capability()".to_string(),
        format!("            .{name}"),
    ];
    if !is_bool {
        lines.push("            .unwrap_or(0)".to_string());
    }
    lines.join("\n")
}

fn generate_capability(workspace_dir: &Path) -> Result<()> {
    for (relative, rendered) in render_capability(workspace_dir)? {
        fs::write(workspace_dir.join(relative), format!("{rendered}\n"))?;
    }
    Ok(())
}

/// Render every capability output as `(path relative to workspace, content)`.
fn render_capability(workspace_dir: &Path) -> Result<Vec<(&'static str, String)>> {
    let source = workspace_dir.join("core/core/src/types/capability.rs");
    let parsed = capability::parse(&source)?;

    let width = parsed
        .iter()
        .map(|f| to_pascal(&f.name).len())
        .max()
        .unwrap_or(0);
    let fields: Vec<CapabilityField> = parsed
        .into_iter()
        .map(|f| {
            let go_method = to_pascal(&f.name);
            let go_field = lower_first(&go_method);
            let c_function = format!("opendal_operator_info_capability_{}", f.name);
            CapabilityField {
                c_signature: c_signature(&c_function, if f.is_bool { "bool" } else { "usize" }),
                c_body: c_body(&f.name, f.is_bool),
                c_function,
                go_field_padded: format!("{go_field:<width$} "),
                go_key_padded: format!("{:<w$} ", format!("{go_field}:"), w = width + 1),
                go_field,
                go_method,
                name: f.name,
                is_bool: f.is_bool,
                doc: f.doc,
            }
        })
        .collect();

    let mut env = Environment::new();
    env.add_template("capability_rs", include_str!("c/capability_rs.j2"))?;
    env.add_template("capability_go", include_str!("c/capability_go.j2"))?;
    env.add_template(
        "capability_fixture_go",
        include_str!("c/capability_fixture_go.j2"),
    )?;

    let outputs = [
        ("capability_rs", "bindings/c/src/capability.rs"),
        ("capability_go", "bindings/go/capability.go"),
        (
            "capability_fixture_go",
            "bindings/go/capability_fixture_test.go",
        ),
    ];
    let mut rendered = Vec::with_capacity(outputs.len());
    for (template, relative) in outputs {
        let content = env
            .get_template(template)?
            .render(context! { fields => Serde(&fields) })?;
        rendered.push((relative, content));
    }
    Ok(rendered)
}

fn generate_metadata(workspace_dir: &Path) -> Result<()> {
    let source = workspace_dir.join("core/core/src/types/metadata.rs");
    let parsed = metadata::parse(&source)?;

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
    env.add_template("metadata_rs", include_str!("c/metadata_rs.j2"))?;
    env.add_template("metadata_go", include_str!("c/metadata_go.j2"))?;

    let outputs = [
        ("metadata_rs", "bindings/c/src/metadata.rs"),
        ("metadata_go", "bindings/go/metadata.go"),
    ];
    for (template, relative) in outputs {
        let rendered = env
            .get_template(template)?
            .render(context! { accessors => Serde(&accessors) })?;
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

    fn core_fields() -> Vec<capability::CapabilityField> {
        capability::parse(&crate::workspace_dir().join("core/core/src/types/capability.rs"))
            .expect("parse core capability")
    }

    fn rendered(path: &str) -> String {
        render_capability(&crate::workspace_dir())
            .unwrap()
            .into_iter()
            .find(|(relative, _)| *relative == path)
            .map(|(_, content)| content)
            .expect("rendered output")
    }

    /// `source` with every run of whitespace collapsed to one space, so checks
    /// do not depend on gofmt or rustfmt alignment.
    fn squashed(source: &str) -> String {
        source.split_whitespace().collect::<Vec<_>>().join(" ")
    }

    #[test]
    fn test_rendered_c_reads_each_core_capability() {
        let c = squashed(&rendered("bindings/c/src/capability.rs"))
            .replace("( &self, )", "(&self)")
            .replace("self.deref() .capability() .", "self.deref().capability().");
        for f in core_fields() {
            let (ty, value) = if f.is_bool {
                ("bool", format!("self.deref().capability().{}", f.name))
            } else {
                (
                    "usize",
                    format!("self.deref().capability().{}.unwrap_or(0)", f.name),
                )
            };
            let function = format!(
                "pub extern \"C\" fn opendal_operator_info_capability_{}(&self) -> {ty} {{ {value} }}",
                f.name
            );
            assert_eq!(c.matches(&function).count(), 1, "C lacks `{function}`");
        }
        assert!(
            !c.contains("opendal_capability {"),
            "C still renders the struct"
        );
    }

    #[test]
    fn test_rendered_c_is_rustfmt_stable() {
        use std::io::Write;
        use std::process::{Command, Stdio};

        let source = format!("{}\n", rendered("bindings/c/src/capability.rs"));
        let mut child = Command::new("rustfmt")
            .arg("--emit=stdout")
            .arg("--config-path")
            .arg(crate::workspace_dir().join("rustfmt.toml"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("rustfmt must be installed to check generated Rust");
        child
            .stdin
            .take()
            .unwrap()
            .write_all(source.as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "rustfmt failed:\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(String::from_utf8(output.stdout).unwrap(), source);
    }

    #[test]
    fn test_rendered_go_reads_each_c_function() {
        let go = squashed(&rendered("bindings/go/capability.go"));
        let fixture = squashed(&rendered("bindings/go/capability_fixture_test.go"));
        for f in core_fields() {
            let method = to_pascal(&f.name);
            let field = lower_first(&method);
            let ty = if f.is_bool { "bool" } else { "uint" };
            for expected in [
                format!(
                    "var ffiCapability{method} = newDirectFFI[func(info *opendalOperatorInfo) {ty}](\"opendal_operator_info_capability_{}\")",
                    f.name
                ),
                format!("{field}: ffiCapability{method}.symbol(ctx)(info),"),
                format!("func (c *Capability) {method}() {ty} {{ return c.{field} }}"),
            ] {
                assert_eq!(go.matches(&expected).count(), 1, "Go lacks `{expected}`");
            }
            let mock = format!(
                "ctx = context.WithValue(ctx, ffiCapability{method}.sym, func(got *opendalOperatorInfo) {ty} {{ check(got) return want.{field} }})"
            );
            assert_eq!(fixture.matches(&mock).count(), 1, "fixture lacks `{mock}`");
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
