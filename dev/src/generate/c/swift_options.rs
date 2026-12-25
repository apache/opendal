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

//! Swift value types for operation options backed by the generated C setters.

use std::path::Path;

use anyhow::{Context, Result, ensure};
use minijinja::value::Serde;
use minijinja::{Environment, context};
use serde::Serialize;

use super::{lower_first, to_pascal};
use crate::generate::core_options::{self, OptionKind, OptionsStruct};
use crate::generate::rustdoc::rewrite_code_spans;

#[derive(Clone, Debug, Serialize)]
struct Field {
    name: String,
    ty: &'static str,
    default: &'static str,
    doc: Vec<String>,
}

pub(super) fn generate(workspace: &Path, names: &[&str]) -> Result<()> {
    let parsed = core_options::parse(&workspace.join("rust/core/src/types/options.rs"))?;
    let directory = workspace.join("bindings/swift/OpenDAL/Sources/OpenDAL");
    for name in names {
        let options = parsed
            .iter()
            .find(|item| item.name == *name)
            .with_context(|| format!("missing core {name}"))?;
        std::fs::write(directory.join(format!("{name}.swift")), render(options)?)?;
    }
    Ok(())
}

fn render(options: &OptionsStruct) -> Result<String> {
    ensure!(
        !options.has_unmirrored_fields,
        "unhandled field in {}",
        options.name
    );
    let mut fields = Vec::new();
    for field in &options.fields {
        let mut doc = swift_docs(&field.doc);
        let (ty, default) = match field.kind {
            OptionKind::Bool => ("Bool", "false"),
            OptionKind::Usize => ("UInt", "0"),
            OptionKind::OptionUsize => ("UInt?", "nil"),
            OptionKind::OptionString => ("String?", "nil"),
            OptionKind::OptionTimestamp => {
                doc.push(String::new());
                doc.push("Use milliseconds since the Unix epoch. An out-of-range value".into());
                doc.push("fails the operation with `OPENDAL_CONFIG_INVALID`.".into());
                ("Int64?", "nil")
            }
            kind => anyhow::bail!(
                "unsupported Swift option {}.{}: {kind:?}",
                options.name,
                field.name
            ),
        };
        fields.push(Field {
            name: lower_first(&to_pascal(&field.name)),
            ty,
            default,
            doc,
        });
    }
    let rendered = Environment::new().render_str(
        include_str!("options_swift.j2"),
        context!(
            name => &options.name,
            doc => swift_docs(&options.doc),
            fields => Serde(&fields)
        ),
    )?;
    Ok(format!("{rendered}\n"))
}

fn swift_docs(lines: &[String]) -> Vec<String> {
    lines
        .iter()
        .map(|line| {
            rewrite_code_spans(line, |span| {
                let path = span.strip_prefix("crate::").unwrap_or(span);
                if let Some(name) = path.strip_prefix("Capability::") {
                    return Some(format!("Capability.{}", lower_first(&to_pascal(name))));
                }
                Some(
                    match path {
                        "Deleter" => "BlockingDeleter",
                        "Self::recursive" => "recursive",
                        "start_after" => "startAfter",
                        "layers::SimulateLayer" => "SimulateLayer",
                        "ErrorKind::NotFound" => "OPENDAL_NOT_FOUND",
                        "ErrorKind::ConditionNotMatch" => "OPENDAL_CONDITION_NOT_MATCH",
                        "ErrorKind::Unsupported" => "OPENDAL_UNSUPPORTED",
                        "ErrorKind::ConfigInvalid" => "OPENDAL_CONFIG_INVALID",
                        _ => return None,
                    }
                    .to_owned(),
                )
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_deleter_options_surface_and_docs() {
        let workspace = crate::workspace_dir();
        let options = core_options::parse(&workspace.join("rust/core/src/types/options.rs"))
            .unwrap()
            .into_iter()
            .find(|item| item.name == "DeleterOptions")
            .unwrap();
        let swift = render(&options).unwrap();
        let members: Vec<_> = swift
            .lines()
            .filter_map(|line| line.trim().strip_prefix("public var "))
            .collect();
        assert_eq!(members, ["concurrent: UInt"]);
        assert!(swift.contains("concurrent: UInt = 0"));

        let docs: Vec<_> = swift
            .lines()
            .filter_map(|line| line.trim().strip_prefix("///"))
            .map(str::trim_start)
            .collect();
        let expected = options
            .doc
            .iter()
            .chain(&options.fields[0].doc)
            .map(|line| line.replace("[`crate::Deleter`]", "`BlockingDeleter`"))
            .collect::<Vec<_>>();
        assert_eq!(docs, expected);
    }

    #[test]
    fn test_list_options_surface_and_docs() {
        let workspace = crate::workspace_dir();
        let options = core_options::parse(&workspace.join("rust/core/src/types/options.rs"))
            .unwrap()
            .into_iter()
            .find(|item| item.name == "ListOptions")
            .unwrap();
        let swift = render(&options).unwrap();
        let members: Vec<_> = swift
            .lines()
            .filter_map(|line| line.trim().strip_prefix("public var "))
            .collect();
        assert_eq!(
            members,
            [
                "limit: UInt?",
                "startAfter: String?",
                "recursive: Bool",
                "versions: Bool",
                "deleted: Bool",
                "glob: String?"
            ]
        );
        let docs: Vec<_> = swift
            .lines()
            .filter_map(|line| line.trim().strip_prefix("///"))
            .map(str::trim_start)
            .collect();
        let expected = std::iter::once(&options.doc)
            .chain(options.fields.iter().map(|field| &field.doc))
            .flat_map(|lines| swift_docs(lines))
            .collect::<Vec<_>>();
        assert_eq!(docs, expected);
        for token in [
            "startAfter",
            "recursive",
            "Capability.listWithStartAfter",
            "Capability.listWithRecursive",
            "Capability.listWithGlob",
            "Capability.listWithVersions",
            "Capability.listWithDeleted",
            "OPENDAL_UNSUPPORTED",
            "OPENDAL_CONFIG_INVALID",
        ] {
            assert!(swift.contains(&format!("`{token}`")), "missing {token}");
        }
    }

    #[test]
    fn test_stat_options_surface_and_docs() {
        let workspace = crate::workspace_dir();
        let options = core_options::parse(&workspace.join("rust/core/src/types/options.rs"))
            .unwrap()
            .into_iter()
            .find(|item| item.name == "StatOptions")
            .unwrap();
        let swift = render(&options).unwrap();
        let members: Vec<_> = swift
            .lines()
            .filter_map(|line| line.trim().strip_prefix("public var "))
            .collect();
        assert_eq!(
            members,
            [
                "version: String?",
                "ifMatch: String?",
                "ifNoneMatch: String?",
                "ifVersionMatch: String?",
                "ifVersionNotMatch: String?",
                "ifModifiedSince: Int64?",
                "ifUnmodifiedSince: Int64?",
                "overrideContentType: String?",
                "overrideCacheControl: String?",
                "overrideContentDisposition: String?",
                "checksum: Bool",
            ]
        );
        let docs: Vec<_> = swift
            .lines()
            .filter_map(|line| line.trim().strip_prefix("///"))
            .map(str::trim_start)
            .collect();
        let mut expected = swift_docs(&options.doc);
        for field in &options.fields {
            expected.extend(swift_docs(&field.doc));
            if field.kind == OptionKind::OptionTimestamp {
                expected.push(String::new());
                expected
                    .push("Use milliseconds since the Unix epoch. An out-of-range value".into());
                expected.push("fails the operation with `OPENDAL_CONFIG_INVALID`.".into());
            }
        }
        assert_eq!(docs, expected);
        for token in [
            "Capability.statWithVersion",
            "Capability.statWithIfMatch",
            "Capability.statWithIfNoneMatch",
            "Capability.statWithIfVersionMatch",
            "Capability.statWithIfVersionNotMatch",
            "Capability.statWithIfModifiedSince",
            "Capability.statWithIfUnmodifiedSince",
            "OPENDAL_NOT_FOUND",
            "OPENDAL_CONDITION_NOT_MATCH",
            "OPENDAL_UNSUPPORTED",
        ] {
            assert!(swift.contains(&format!("`{token}`")), "missing {token}");
        }
    }
}
