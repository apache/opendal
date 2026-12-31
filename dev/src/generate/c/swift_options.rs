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

pub(super) fn generate(out: &mut crate::generate::Output, workspace: &Path) -> Result<()> {
    let parsed = core_options::parse(&workspace.join("rust/core/src/types/options.rs"))?;
    let directory = workspace.join("bindings/swift/OpenDAL/Sources/OpenDAL");
    for (name, source) in [
        ("ListOptions", "ListOptions"),
        ("StatOptions", "StatOptions"),
        ("ReadOptions", "ReadOptions"),
        ("PresignReadOptions", "ReadOptions"),
    ] {
        let options = parsed
            .iter()
            .find(|item| item.name == source)
            .with_context(|| format!("missing core {source}"))?;
        out.write(
            directory.join(format!("{name}.swift")),
            render(name, options)?,
        )?;
    }
    Ok(())
}

fn render(name: &str, options: &OptionsStruct) -> Result<String> {
    ensure!(
        !options.has_unmirrored_fields,
        "unhandled field in {}",
        options.name
    );
    let mut fields = Vec::new();
    for field in &options.fields {
        match (name, field.name.as_str()) {
            // C read options have no setter for the checksum metadata hint.
            ("ReadOptions" | "PresignReadOptions", "checksum") => continue,
            // Core rejects a limit. Signing plans no chunks or metadata requests.
            ("PresignReadOptions", "limit" | "concurrent" | "chunk" | "content_length_hint") => {
                continue;
            }
            _ => {}
        }
        let (ty, default) = match field.kind {
            OptionKind::BytesRange => ("BytesRange", ".from(0)"),
            OptionKind::OptionU64 => ("UInt64?", "nil"),
            OptionKind::OptionTimestamp => ("Date?", "nil"),
            OptionKind::Bool => ("Bool", "false"),
            OptionKind::Usize => ("UInt", "0"),
            OptionKind::OptionUsize => ("UInt?", "nil"),
            OptionKind::OptionString => ("String?", "nil"),
            kind => anyhow::bail!(
                "unsupported Swift option {}.{}: {kind:?}",
                options.name,
                field.name
            ),
        };
        let mut doc = match (name, field.name.as_str()) {
            ("ReadOptions" | "PresignReadOptions", "range") => vec![
                "Select the bytes to read. The default `.from(0)` reads the whole file.".into(),
                "Use `.bounded(offset: 0, length: 1024)` for the first 1024 bytes,".into(),
                "`.from(1024)` for the rest, or `.suffix(1024)` for up to the last 1024 bytes."
                    .into(),
            ],
            ("ReadOptions", "limit") => {
                // Swift separates signing from reading and has no Writer::copy_from_options.
                let limit = field.doc.strip_suffix(&[
                        "Setting a limit with a positive `chunk`, with `concurrent` greater".into(),
                        "than one, or when presigning a read returns [`crate::ErrorKind::ConfigInvalid`].".into(),
                        String::new(),
                        "[`crate::Writer::copy_from_options`] copies at most the same number of".into(),
                        "bytes from the start of the selected range.".into(),
                    ]).context("review the Swift ReadOptions.limit documentation")?;
                let mut doc = swift_docs(limit);
                doc.push("A limit with a positive `chunk` or `concurrent` greater than one returns `OPENDAL_CONFIG_INVALID`.".into());
                doc
            }
            // Signing doesn't access the object or return storage errors.
            ("PresignReadOptions", _) => {
                let summary = field.doc.split(String::is_empty).next().unwrap_or_default();
                swift_docs(summary)
            }
            _ => swift_docs(&field.doc),
        };
        if field.kind == OptionKind::OptionTimestamp {
            doc.push(String::new());
            doc.push("Dates round to the nearest millisecond. Invalid dates fail with `OPENDAL_CONFIG_INVALID`.".into());
        }
        fields.push(Field {
            name: lower_first(&to_pascal(&field.name)),
            ty,
            default,
            doc,
        });
    }
    let doc = if name == "PresignReadOptions" {
        vec!["Options for signing a read request. The service evaluates conditions when the request is used.".into()]
    } else {
        swift_docs(&options.doc)
    };
    let rendered = Environment::new().render_str(
        include_str!("options_swift.j2"),
        context!(
            name => name,
            doc => doc,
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
                        "Self::recursive" => "recursive",
                        "start_after" => "startAfter",
                        "content_length_hint" => "contentLengthHint",
                        "Some(0)" => "0",
                        "None" => "nil",
                        "ErrorKind::RangeNotSatisfied" => "OPENDAL_RANGE_NOT_SATISFIED",
                        "Fallbacks::glob_list" => "fallbacks.glob_list",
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
    fn test_labeled_parameters_cover_core_fields() {
        // Operator exposes these options directly as defaulted parameters.
        let parsed =
            core_options::parse(&crate::workspace_dir().join("rust/core/src/types/options.rs"))
                .unwrap();
        for (name, fields) in [
            ("DeleterOptions", vec![("concurrent", OptionKind::Usize)]),
            ("RenameOptions", vec![("if_not_exists", OptionKind::Bool)]),
            (
                "RestoreOptions",
                vec![
                    ("version", OptionKind::OptionString),
                    ("if_not_exists", OptionKind::Bool),
                ],
            ),
        ] {
            let options = parsed.iter().find(|item| item.name == name).unwrap();
            assert!(!options.has_unmirrored_fields);
            assert_eq!(
                options
                    .fields
                    .iter()
                    .map(|field| (field.name.as_str(), field.kind))
                    .collect::<Vec<_>>(),
                fields,
                "{name}"
            );
        }
    }

    #[test]
    fn test_list_options_surface_and_docs() {
        let workspace = crate::workspace_dir();
        let options = core_options::parse(&workspace.join("rust/core/src/types/options.rs"))
            .unwrap()
            .into_iter()
            .find(|item| item.name == "ListOptions")
            .unwrap();
        let swift = render("ListOptions", &options).unwrap();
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
        let options =
            core_options::parse(&crate::workspace_dir().join("rust/core/src/types/options.rs"))
                .unwrap()
                .into_iter()
                .find(|item| item.name == "StatOptions")
                .unwrap();
        let swift = render("StatOptions", &options).unwrap();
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
                "ifModifiedSince: Date?",
                "ifUnmodifiedSince: Date?",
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
                expected.push("Dates round to the nearest millisecond. Invalid dates fail with `OPENDAL_CONFIG_INVALID`.".into());
            }
        }
        assert_eq!(docs, expected);
        for token in [
            "Capability.statWithIfNoneMatch",
            "Capability.statWithIfVersionMatch",
            "Capability.statWithIfModifiedSince",
            "OPENDAL_CONDITION_NOT_MATCH",
            "OPENDAL_UNSUPPORTED",
        ] {
            assert!(swift.contains(&format!("`{token}`")), "missing {token}");
        }
    }

    #[test]
    fn test_read_options_surface_and_docs() {
        let workspace = crate::workspace_dir();
        let options = core_options::parse(&workspace.join("rust/core/src/types/options.rs"))
            .unwrap()
            .into_iter()
            .find(|item| item.name == "ReadOptions")
            .unwrap();
        let swift = render("ReadOptions", &options).unwrap();
        let members: Vec<_> = swift
            .lines()
            .filter_map(|line| line.trim().strip_prefix("public var "))
            .collect();
        assert_eq!(
            members,
            [
                "range: BytesRange",
                "limit: UInt64?",
                "version: String?",
                "ifMatch: String?",
                "ifNoneMatch: String?",
                "ifVersionMatch: String?",
                "ifVersionNotMatch: String?",
                "ifModifiedSince: Date?",
                "ifUnmodifiedSince: Date?",
                "contentLengthHint: UInt64?",
                "concurrent: UInt",
                "chunk: UInt?",
                "overrideContentType: String?",
                "overrideCacheControl: String?",
                "overrideContentDisposition: String?",
            ]
        );
        let docs: Vec<_> = swift
            .lines()
            .filter_map(|line| line.trim().strip_prefix("///"))
            .map(str::trim_start)
            .collect();
        let presign = render("PresignReadOptions", &options).unwrap();
        let signed_fields: Vec<_> = presign
            .lines()
            .filter_map(|line| line.trim().strip_prefix("public var "))
            .collect();
        assert_eq!(
            signed_fields,
            members
                .into_iter()
                .filter(|field| !matches!(
                    *field,
                    "limit: UInt64?"
                        | "contentLengthHint: UInt64?"
                        | "concurrent: UInt"
                        | "chunk: UInt?"
                ))
                .collect::<Vec<_>>()
        );
        let mut expected = swift_docs(&options.doc);
        for field in &options.fields {
            match field.name.as_str() {
                "checksum" => continue,
                "range" => expected.extend([
                    "Select the bytes to read. The default `.from(0)` reads the whole file."
                        .to_string(),
                    "Use `.bounded(offset: 0, length: 1024)` for the first 1024 bytes,".into(),
                    "`.from(1024)` for the rest, or `.suffix(1024)` for up to the last 1024 bytes."
                        .into(),
                ]),
                "limit" => {
                    let end = field.doc.iter().rposition(String::is_empty).unwrap();
                    expected.extend(swift_docs(&field.doc[..end - 2]));
                    expected.push("A limit with a positive `chunk` or `concurrent` greater than one returns `OPENDAL_CONFIG_INVALID`.".into());
                }
                _ => expected.extend(swift_docs(&field.doc)),
            }
            if field.kind == OptionKind::OptionTimestamp {
                expected.push(String::new());
                expected.push("Dates round to the nearest millisecond. Invalid dates fail with `OPENDAL_CONFIG_INVALID`.".into());
            }
        }
        assert_eq!(docs, expected);
        for token in [
            "Capability.readWithIfMatch",
            "Capability.readWithIfVersionNotMatch",
            "Capability.readWithIfUnmodifiedSince",
            "contentLengthHint",
            "OPENDAL_RANGE_NOT_SATISFIED",
            "OPENDAL_CONFIG_INVALID",
            "nil",
        ] {
            assert!(swift.contains(&format!("`{token}`")), "missing {token}");
        }
    }
}
