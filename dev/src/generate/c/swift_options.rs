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
        // The C reader exposes no metadata to inspect the checksum hint (#9316).
        if matches!(options.name.as_str(), "ReadOptions" | "ReaderOptions")
            && field.name == "checksum"
        {
            continue;
        }
        let (ty, default) = match field.kind {
            OptionKind::BytesRange => ("BytesRange", ".from(0)"),
            OptionKind::OptionU64 => ("UInt64?", "nil"),
            OptionKind::OptionTimestamp => ("Int64?", "nil"),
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
        let mut doc =
            match (options.name.as_str(), field.name.as_str()) {
                ("ReadOptions", "range") => vec![
                    "Select the bytes to read. The default `.from(0)` reads the whole file.".into(),
                    "Use `.bounded(offset: 0, length: 1024)` for the first 1024 bytes,".into(),
                    "`.from(1024)` for the rest, or `.suffix(1024)` for up to the last 1024 bytes."
                        .into(),
                ],
                ("ReadOptions", "limit") => {
                    // Swift has no Writer::copy_from_options.
                    let limit = field.doc.strip_suffix(&[
                    String::new(),
                    "[`crate::Writer::copy_from_options`] copies at most the same number of".into(),
                    "bytes from the start of the selected range.".into(),
                ]).context("review the Swift ReadOptions.limit documentation")?;
                    swift_docs(limit)
                }
                ("ReadOptions", "gap") => {
                    vec!["A read selects a single range, so `gap` has no effect.".into()]
                }
                ("ReaderOptions", name) => reader_docs(name, &field.doc),
                _ => swift_docs(&field.doc),
            };
        if field.kind == OptionKind::OptionTimestamp {
            doc.push(String::new());
            doc.push("Use milliseconds since the Unix epoch. Out-of-range values fail with `OPENDAL_CONFIG_INVALID`.".into());
        }
        fields.push(Field {
            name: lower_first(&to_pascal(&field.name)),
            ty,
            default,
            doc,
        });
    }
    let doc = if options.name == "ReaderOptions" {
        reader_docs(&options.name, &options.doc)
    } else {
        swift_docs(&options.doc)
    };
    let rendered = Environment::new().render_str(
        include_str!("options_swift.j2"),
        context!(
            name => &options.name,
            doc => doc,
            fields => Serde(&fields)
        ),
    )?;
    Ok(format!("{rendered}\n"))
}

// Swift opens the C whole-file stream, which can stat at open and has no multi-range fetch.
fn reader_docs(name: &str, lines: &[String]) -> Vec<String> {
    let lines = swift_docs(lines);
    let text = match name {
        "ReaderOptions" => lines.join("\n").replace(
            "Creating the reader checks the options and capabilities\nwithout accessing storage.",
            "`blockingReader(_:options:)` checks options and capabilities at open.\n\
             With a positive `chunk` and no `contentLengthHint`, it also stats the file,\n\
             so a missing file or failed condition can surface at open. Otherwise, these\n\
             errors surface on a read or a seek from `.end` that needs the file length.",
        ),
        "concurrent" => lines.join("\n").replace(
            "Without `chunk`, only `crate::Reader::fetch`\nreads concurrently, with one request per merged range.",
            "Without a positive `chunk`, `BlockingReader` reads serially.",
        ),
        "chunk" => lines.join("\n").replace(
            "Open-ended and suffix ranges have the same length lookup rules as\n\
             `ReadOptions::chunk`. OpenDAL can also plan these ranges from the\n\
             complete length observed by an earlier read from this reader.",
            "With a positive `chunk`, `blockingReader(_:options:)` first stats the file\n\
             to learn its length unless `contentLengthHint` is set. The stat carries the\n\
             reader's version and conditions and requires the corresponding stat capabilities.",
        ),
        "gap" => "`gap` merges nearby ranges. `BlockingReader` reads a single range,\n\
                  so this option has no effect.".to_owned(),
        _ => return lines,
    };
    text.lines().map(str::to_owned).collect()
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
                        "content_length_hint" => "contentLengthHint",
                        "Some(0)" => "0",
                        "None" => "nil",
                        "ErrorKind::RangeNotSatisfied" => "OPENDAL_RANGE_NOT_SATISFIED",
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
    fn test_reader_options_surface_and_docs() {
        let workspace = crate::workspace_dir();
        let options = core_options::parse(&workspace.join("rust/core/src/types/options.rs"))
            .unwrap()
            .into_iter()
            .find(|item| item.name == "ReaderOptions")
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
                "contentLengthHint: UInt64?",
                "concurrent: UInt",
                "chunk: UInt?",
                "gap: UInt?",
                "prefetch: UInt",
            ]
        );
        let docs: Vec<_> = swift
            .lines()
            .filter_map(|line| line.trim().strip_prefix("///"))
            .map(str::trim_start)
            .collect();
        let mut expected = reader_docs("ReaderOptions", &options.doc);
        for field in &options.fields {
            if field.name == "checksum" {
                continue;
            }
            expected.extend(reader_docs(&field.name, &field.doc));
            if matches!(
                field.name.as_str(),
                "if_modified_since" | "if_unmodified_since"
            ) {
                expected.push(String::new());
                expected.push("Use milliseconds since the Unix epoch. Out-of-range values fail with `OPENDAL_CONFIG_INVALID`.".into());
            }
        }
        assert_eq!(docs, expected);
        for token in [
            "Capability.readWithIfVersionNotMatch",
            "OPENDAL_CONDITION_NOT_MATCH",
            "blockingReader(_:options:)",
            "contentLengthHint",
            "BlockingReader",
        ] {
            assert!(swift.contains(&format!("`{token}`")), "missing {token}");
        }
        assert!(!swift.contains("::"));
        assert!(!swift.contains("without accessing storage"));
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
    fn test_read_options_surface_and_docs() {
        let workspace = crate::workspace_dir();
        let options = core_options::parse(&workspace.join("rust/core/src/types/options.rs"))
            .unwrap()
            .into_iter()
            .find(|item| item.name == "ReadOptions")
            .unwrap();
        let swift = render(&options).unwrap();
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
                "ifModifiedSince: Int64?",
                "ifUnmodifiedSince: Int64?",
                "contentLengthHint: UInt64?",
                "concurrent: UInt",
                "chunk: UInt?",
                "gap: UInt?",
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
                "gap" => {
                    expected.push("A read selects a single range, so `gap` has no effect.".into())
                }
                "limit" => {
                    let end = field.doc.iter().rposition(String::is_empty).unwrap();
                    expected.extend(swift_docs(&field.doc[..end]));
                }
                _ => expected.extend(swift_docs(&field.doc)),
            }
            if field.kind == OptionKind::OptionTimestamp {
                expected.push(String::new());
                expected.push("Use milliseconds since the Unix epoch. Out-of-range values fail with `OPENDAL_CONFIG_INVALID`.".into());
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
