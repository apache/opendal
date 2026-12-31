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

//! Operation options for the C binding and the Go options that fill them.
//!
//! The C ABI exposes option handles through constructors, setters, and destructors.
//! [`RELEASED_OPTIONS`] records the fields those setters support and how Go
//! passes them. Each handle stores the core options directly, so fields without
//! setters retain their core defaults.
//!
//! C and Go release `ListOptions`, `StatOptions`, `DeleteOptions`,
//! `DeleterOptions`, `ReadOptions`, `ReaderOptions`, `WriteOptions`,
//! `CopyOptions`, `RenameOptions`, and `RestoreOptions`.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result, bail};
use minijinja::value::Serde;
use minijinja::{Environment, context};
use serde::Serialize;

use crate::generate::capability::{self, CapabilityField};
use crate::generate::core_options::{self, OptionField, OptionKind, OptionsStruct};
use crate::generate::rustdoc::rewrite_code_spans;

/// How a setter accepts a core option and how Go passes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Repr {
    /// `bool`. Go always calls the setter.
    Bool,
    /// `Option<usize>` as `usize`, where `0` clears the option. Go skips `0`.
    UsizeZeroUnset,
    /// `Option<String>` as a C string that the setter copies. Go passes any
    /// supplied string, including an empty one.
    String,
    /// `Option<Timestamp>` as milliseconds since the Unix epoch. The operation
    /// converts the stored milliseconds and rejects out-of-range values.
    Millis,
    /// `Option<Duration>` as nanoseconds. Zero requests an explicit TTL.
    DurationNanos,
    /// `usize`, with a default of `0`. Go skips `0`.
    Usize,
    /// `Option<usize>` as `usize`. C can set `0`. Go skips `0`.
    OptionalUsize,
    /// `Option<u64>` as `u64`. Go passes any supplied value, including `0`.
    OptionalU64,
    /// `BytesRange` through bounded, open-ended, and suffix range setters.
    Range,
    /// `Option<HashMap<String, String>>` as an array of key-value pairs that
    /// the setter copies. Only copy distinguishes empty from unset.
    MetadataPairs,
    /// `Option<Metadata>` copied from a borrowed handle. NULL clears the option.
    Metadata,
}

impl Repr {
    /// The core field shape the setter supports.
    fn kind(self) -> OptionKind {
        match self {
            Repr::Bool => OptionKind::Bool,
            Repr::UsizeZeroUnset | Repr::OptionalUsize => OptionKind::OptionUsize,
            Repr::String => OptionKind::OptionString,
            Repr::Millis => OptionKind::OptionTimestamp,
            Repr::DurationNanos => OptionKind::OptionDuration,
            Repr::Usize => OptionKind::Usize,
            Repr::OptionalU64 => OptionKind::OptionU64,
            Repr::Range => OptionKind::BytesRange,
            Repr::MetadataPairs => OptionKind::OptionStringMap,
            Repr::Metadata => OptionKind::OptionMetadata,
        }
    }
}

/// One C option handle and the Go options that fill it.
struct OptionsSpec {
    /// Core struct name, e.g. `ListOptions`.
    core: &'static str,
    /// Core fields with a C setter, its argument representation, and the
    /// parameter name of the corresponding Go option.
    fields: &'static [(&'static str, Repr, &'static str)],
    /// A binding-specific paragraph, in core's doc syntax, that follows the
    /// summary paragraph of the C struct doc and the Go function type doc.
    /// `{binding}` becomes `C` or `Go`. It tells callers when core's struct
    /// doc describes options that the bindings do not expose, and it names
    /// every field in `fields`.
    binding_note: Option<&'static str>,
    /// Docs, in core's doc syntax, that replace core's doc of a field whose
    /// core doc does not hold for C and Go. A `Repr::Range` field takes one
    /// for its `offset` and one for its `length` instead.
    docs: &'static [(&'static str, &'static [&'static str])],
    /// Text of core's docs that C and Go word differently. Each one must
    /// match a doc that the bindings render from core.
    rewrites: &'static [Rewrite],
}

/// A phrase of core's docs and what C and Go show in its place, all in
/// core's doc syntax. A `\n` in `c` or `go` starts a new doc line.
struct Rewrite {
    core: &'static str,
    c: &'static str,
    go: &'static str,
}

/// The public C and Go option surface and its setter order.
const RELEASED_OPTIONS: &[OptionsSpec] = &[
    OptionsSpec {
        core: "ListOptions",
        fields: &[
            ("recursive", Repr::Bool, "recursive"),
            ("limit", Repr::UsizeZeroUnset, "limit"),
            ("start_after", Repr::String, "startAfter"),
            ("versions", Repr::Bool, "versions"),
            ("deleted", Repr::Bool, "deleted"),
            ("glob", Repr::String, "glob"),
        ],
        binding_note: None,
        docs: &[],
        rewrites: &[Rewrite {
            core: "otherwise OpenDAL evaluates patterns\n\
                   client-side when [`Fallbacks::glob_list`](crate::Fallbacks::glob_list) is enabled.",
            c: "otherwise OpenDAL evaluates patterns\nclient-side.",
            go: "otherwise OpenDAL evaluates patterns\nclient-side.",
        }],
    },
    OptionsSpec {
        core: "StatOptions",
        fields: &[
            ("version", Repr::String, "version"),
            ("if_match", Repr::String, "ifMatch"),
            ("if_none_match", Repr::String, "ifNoneMatch"),
            ("if_version_match", Repr::String, "ifVersionMatch"),
            ("if_version_not_match", Repr::String, "ifVersionNotMatch"),
            ("if_modified_since", Repr::Millis, "t"),
            ("if_unmodified_since", Repr::Millis, "t"),
            ("override_content_type", Repr::String, "contentType"),
            ("override_cache_control", Repr::String, "cacheControl"),
            (
                "override_content_disposition",
                Repr::String,
                "contentDisposition",
            ),
            ("checksum", Repr::Bool, "checksum"),
        ],
        binding_note: None,
        docs: &[],
        rewrites: &[],
    },
    OptionsSpec {
        core: "DeleteOptions",
        fields: &[
            ("version", Repr::String, "version"),
            ("recursive", Repr::Bool, "recursive"),
            ("if_match", Repr::String, "ifMatch"),
            ("if_none_match", Repr::String, "ifNoneMatch"),
            ("if_version_match", Repr::String, "ifVersionMatch"),
            ("if_version_not_match", Repr::String, "ifVersionNotMatch"),
            ("if_not_changed", Repr::Metadata, "metadata"),
        ],
        binding_note: Some(
            "{binding} supports the ETag conditions `if_match` and `if_none_match` \
             and the version conditions `if_version_match` and `if_version_not_match`. \
             `if_not_changed` derives a condition from metadata. \
             `recursive` controls traversal. Selecting a version with `version` fails with \
             [`crate::ErrorKind::Unsupported`] if the operator lacks \
             [`crate::Capability::delete_with_version`], even if the path is missing.",
        ),
        docs: &[],
        rewrites: &[],
    },
    OptionsSpec {
        core: "DeleterOptions",
        fields: &[("concurrent", Repr::Usize, "concurrent")],
        binding_note: None,
        docs: &[],
        rewrites: &[Rewrite {
            core: "[`crate::Deleter`]",
            c: "`opendal_deleter`",
            go: "`Deleter`",
        }],
    },
    OptionsSpec {
        core: "ReadOptions",
        fields: &[
            ("range", Repr::Range, "offset"),
            ("limit", Repr::OptionalU64, "limit"),
            ("version", Repr::String, "version"),
            ("if_match", Repr::String, "ifMatch"),
            ("if_none_match", Repr::String, "ifNoneMatch"),
            ("if_version_match", Repr::String, "ifVersionMatch"),
            ("if_version_not_match", Repr::String, "ifVersionNotMatch"),
            ("if_modified_since", Repr::Millis, "t"),
            ("if_unmodified_since", Repr::Millis, "t"),
            ("concurrent", Repr::Usize, "concurrent"),
            ("chunk", Repr::OptionalUsize, "chunk"),
            ("content_length_hint", Repr::OptionalU64, "length"),
            ("override_content_type", Repr::String, "contentType"),
            ("override_cache_control", Repr::String, "cacheControl"),
            (
                "override_content_disposition",
                Repr::String,
                "contentDisposition",
            ),
        ],
        binding_note: None,
        // C and Go represent the Rust range as an offset and length.
        docs: &[
            (
                "offset",
                &[
                    "Read from this byte offset instead of from the start of the file.",
                    "",
                    "For a nonempty range with a positive read limit, starting at or beyond EOF returns",
                    "`ErrorKind::RangeNotSatisfied`. Without a limit, the result also depends",
                    "on the service and on `chunk`.",
                ],
            ),
            (
                "length",
                &[
                    "Read this many bytes from `offset`.",
                    "",
                    "A `length` of `0` validates the other options, then returns an empty",
                    "buffer without accessing storage. Without a read limit, a positive",
                    "`length` requires the full requested range.",
                ],
            ),
        ],
        // The bindings do not expose Writer::copy_from_options.
        rewrites: &[Rewrite {
            core: "\n\n[`crate::Writer::copy_from_options`] copies at most the same number of\n\
                   bytes from the start of the selected range.",
            c: "",
            go: "",
        }],
    },
    OptionsSpec {
        core: "ReaderOptions",
        fields: &[
            ("version", Repr::String, "version"),
            ("if_match", Repr::String, "ifMatch"),
            ("if_none_match", Repr::String, "ifNoneMatch"),
            ("if_version_match", Repr::String, "ifVersionMatch"),
            ("if_version_not_match", Repr::String, "ifVersionNotMatch"),
            ("if_modified_since", Repr::Millis, "t"),
            ("if_unmodified_since", Repr::Millis, "t"),
            ("content_length_hint", Repr::OptionalU64, "length"),
            ("concurrent", Repr::Usize, "concurrent"),
            ("chunk", Repr::OptionalUsize, "chunk"),
            ("prefetch", Repr::Usize, "prefetch"),
        ],
        binding_note: None,
        docs: &[],
        // C and Go readers read the whole file, without a suffix range or
        // `Reader::fetch`, so creating one with a positive `chunk` and no
        // `content_length_hint` stats the file before it returns. Seeking one
        // from the end stats it too while its length is unknown.
        rewrites: &[
            Rewrite {
                core: "Creating the reader checks the options and capabilities\n\
                       without accessing storage.",
                c: "Without a positive `chunk`, or with `content_length_hint` set,\n\
                    `opendal_operator_reader_with()` checks the options and capabilities without\n\
                    accessing storage, so a missing file or a failed condition surfaces when a\n\
                    read from the returned reader reaches storage. With a positive `chunk` and no\n\
                    `content_length_hint`, it first stats the file, so either can fail\n\
                    `opendal_operator_reader_with()` instead. `opendal_reader_seek()` with\n\
                    `OPENDAL_SEEK_END` also stats the file unless the reader knows the file's\n\
                    length, from `content_length_hint`, the stat for `chunk`, an earlier\n\
                    successful `OPENDAL_SEEK_END` seek, or an earlier read on a service that\n\
                    reports it. Each such stat carries the reader's version and conditions, as\n\
                    `chunk` describes.",
                go: "Without a positive `chunk`, or with `content_length_hint` set,\n\
                     `Operator.Reader` checks the options and capabilities without accessing\n\
                     storage, so a missing file or a failed condition surfaces when a read from\n\
                     the returned `Reader` reaches storage. With a positive `chunk` and no\n\
                     `content_length_hint`, it first stats the file, so either can fail\n\
                     `Operator.Reader` instead. `Reader.Seek` with `io.SeekEnd` also stats the\n\
                     file unless the `Reader` knows the file's length, from\n\
                     `content_length_hint`, the stat for `chunk`, an earlier successful\n\
                     `io.SeekEnd` seek, or an earlier read on a service that reports it. Each\n\
                     such stat carries the reader's version and conditions, as `chunk`\n\
                     describes.",
            },
            Rewrite {
                core: "Without `chunk`, only [`crate::Reader::fetch`]\n\
                       reads concurrently, with one request per merged range.",
                c: "Without `chunk`, a reader from\n\
                    `opendal_operator_reader_with()` does not read concurrently.",
                go: "Without `chunk`, a `Reader` from\n`Operator.Reader` does not read concurrently.",
            },
            Rewrite {
                core: "Open-ended and suffix ranges have the same length lookup rules as\n\
                       [`ReadOptions::chunk`]. OpenDAL can also plan these ranges from the\n\
                       complete length observed by an earlier read from this reader.",
                c: "`opendal_operator_reader_with()` with a positive `chunk` first stats the file\n\
                    to learn its length, unless `content_length_hint` is set. The stat carries the\n\
                    reader's version and conditions and requires their corresponding stat capabilities.",
                go: "`Operator.Reader` with a positive `chunk` first stats the file to learn its\n\
                     length, unless `content_length_hint` is set. The stat carries the\n\
                     reader's version and conditions and requires their corresponding stat capabilities.",
            },
        ],
    },
    OptionsSpec {
        core: "WriteOptions",
        fields: &[
            ("append", Repr::Bool, "append"),
            ("cache_control", Repr::String, "cacheControl"),
            ("content_type", Repr::String, "contentType"),
            ("content_disposition", Repr::String, "contentDisposition"),
            ("content_encoding", Repr::String, "contentEncoding"),
            ("if_match", Repr::String, "ifMatch"),
            ("if_none_match", Repr::String, "ifNoneMatch"),
            ("if_not_exists", Repr::Bool, "ifNotExists"),
            ("concurrent", Repr::Usize, "concurrent"),
            ("chunk", Repr::OptionalUsize, "chunk"),
            ("user_metadata", Repr::MetadataPairs, "userMetadata"),
            ("content_language", Repr::String, "contentLanguage"),
            ("if_version_match", Repr::String, "ifVersionMatch"),
            ("if_version_not_match", Repr::String, "ifVersionNotMatch"),
            ("expires", Repr::DurationNanos, "expires"),
            ("if_not_changed", Repr::Metadata, "metadata"),
        ],
        binding_note: None,
        docs: &[],
        // C and Go write through `opendal_operator_write_with()` and
        // `Operator.Write`, or through a writer, and have no reader metadata.
        rewrites: &[
            Rewrite {
                core: " Creating a writer does not access storage, so\n\
                       depending on the service, a check against the stored file fails while\n\
                       writing or when closing the writer.",
                c: "\n`opendal_operator_writer_with()` does not access storage, so depending on the\n\
                    service, a check against the stored file fails `opendal_writer_write()` or\n\
                    `opendal_writer_close()` on the returned writer.",
                go: "\n`Operator.Writer` does not access storage, so depending on the service, a\n\
                     check against the stored file fails `Writer.Write` or `Writer.Close` on the\n\
                     returned `Writer`.",
            },
            Rewrite {
                core: "Supplying a map, including an empty one, requires\n\
                       [`crate::Capability::write_with_user_metadata`]. The write returns\n\
                       [`crate::ErrorKind::Unsupported`] when the operator lacks this capability.",
                c: "A non-NULL array with a positive `len` requires\n\
                    [`crate::Capability::write_with_user_metadata`], even if all pairs are skipped.\n\
                    The write returns [`crate::ErrorKind::Unsupported`] when the operator lacks\n\
                    this capability.",
                go: "A nonempty map requires [`crate::Capability::write_with_user_metadata`].\n\
                     The write returns [`crate::ErrorKind::Unsupported`] when the operator lacks\n\
                     this capability.",
            },
            Rewrite {
                core: "A later stat returns this metadata when the service exposes user metadata.\n\
                       [`crate::Reader::metadata`] may omit it, for example on `fs`.",
                c: "When the service exposes user metadata, `opendal_metadata_get_user_metadata()`\n\
                    on the result of a later `opendal_operator_stat()` returns it.",
                go: "When the service exposes user metadata, `Metadata.UserMetadata` on the\n\
                     result of a later `Operator.Stat` returns it.",
            },
            Rewrite {
                core: "A subsequent stat can retrieve the stored value with [`Metadata::content_language`].",
                c: "Use `opendal_metadata_content_language()` on the result of a later\n\
                    `opendal_operator_stat()` to retrieve the stored value.",
                go: "Use `Metadata.ContentLanguage` on the result of a later `Operator.Stat`\n\
                     to retrieve the stored value.",
            },
            Rewrite {
                core: "[`crate::Operator::write_with`] and [`crate::Operator::write_options`]\n\
                       without `chunk` pass the whole buffer to the service writer as one\n\
                       write. A service that splits the buffer internally, such as `fs` with\n\
                       `direct_io` on Linux, can write the parts concurrently.",
                c: "`opendal_operator_write_with()` without `chunk` passes the whole buffer to the\n\
                    service writer as one write. A service that splits the buffer internally, such\n\
                    as `fs` with `direct_io` on Linux, can write the parts concurrently.",
                go: "`Operator.Write` without `chunk` passes the whole buffer to the service\n\
                     writer as one write. A service that splits the buffer internally, such as\n\
                     `fs` with `direct_io` on Linux, can write the parts concurrently.",
            },
        ],
    },
    OptionsSpec {
        core: "CopyOptions",
        fields: &[
            ("if_not_exists", Repr::Bool, "ifNotExists"),
            ("if_match", Repr::String, "ifMatch"),
            ("if_none_match", Repr::String, "ifNoneMatch"),
            ("if_version_match", Repr::String, "ifVersionMatch"),
            ("if_version_not_match", Repr::String, "ifVersionNotMatch"),
            ("if_not_changed", Repr::Metadata, "metadata"),
            ("source_version", Repr::String, "sourceVersion"),
            ("source_content_length_hint", Repr::OptionalU64, "length"),
            ("content_type", Repr::String, "contentType"),
            ("content_language", Repr::String, "contentLanguage"),
            ("content_disposition", Repr::String, "contentDisposition"),
            ("content_encoding", Repr::String, "contentEncoding"),
            ("cache_control", Repr::String, "cacheControl"),
            ("user_metadata", Repr::MetadataPairs, "userMetadata"),
            ("concurrent", Repr::Usize, "concurrent"),
            ("chunk", Repr::OptionalUsize, "chunk"),
            ("replace_metadata", Repr::Bool, "replaceMetadata"),
        ],
        binding_note: None,
        docs: &[],
        // C and Go discard the result metadata. Describe the hint's effects
        // on the copy itself.
        rewrites: &[
            Rewrite {
                core: "the value to plan copied ranges and to construct the returned metadata.\n\
                       An incorrect value can therefore cause incomplete copy planning, failed\n\
                       requests, or incorrect result metadata.\n\
                       \n\
                       A service can ignore this value when its copy operation already reports\n\
                       an authoritative copied size.",
                c: "the value to plan copied ranges. An incorrect value can therefore cause\n\
                    incomplete copy planning or failed requests. For example, on `s3` with `chunk`\n\
                    set, OpenDAL clamps `chunk` to `Capability::copy_multi_min_size` and\n\
                    `Capability::copy_multi_max_size` to determine the effective part size.\n\
                    OpenDAL plans multipart ranges from the hint when it is at least that size.\n\
                    With a hint below the source length, the multipart copy can succeed with\n\
                    only that many bytes at the destination. A hint above the source length\n\
                    fails the multipart copy. With a hint below the effective part size, `s3`\n\
                    attempts a whole-object copy in one request. The `fs` service ignores the hint.",
                go: "the value to plan copied ranges. An incorrect value can therefore cause\n\
                     incomplete copy planning or failed requests. For example, on `s3` with `chunk`\n\
                     set, OpenDAL clamps `chunk` to `Capability::copy_multi_min_size` and\n\
                     `Capability::copy_multi_max_size` to determine the effective part size.\n\
                     OpenDAL plans multipart ranges from the hint when it is at least that size.\n\
                     With a hint below the source length, the multipart copy can succeed with\n\
                     only that many bytes at the destination. A hint above the source length\n\
                     fails the multipart copy. With a hint below the effective part size, `s3`\n\
                     attempts a whole-object copy in one request. The `fs` service ignores the hint.",
            },
            Rewrite {
                core: "Sets concurrent copy operations for this copier.",
                c: "Sets concurrent copy operations for `opendal_operator_copy_with()` and for\n\
                    the copier from `opendal_operator_copier_with()`.",
                go: "Sets concurrent copy operations for `Operator.CopyWith` and for the `Copier`\n\
                     from `Operator.CopierWith`.",
            },
        ],
    },
    OptionsSpec {
        core: "RenameOptions",
        fields: &[("if_not_exists", Repr::Bool, "ifNotExists")],
        binding_note: None,
        docs: &[],
        rewrites: &[],
    },
    OptionsSpec {
        core: "RestoreOptions",
        fields: &[
            ("version", Repr::String, "version"),
            ("if_not_exists", Repr::Bool, "ifNotExists"),
        ],
        binding_note: None,
        docs: &[],
        rewrites: &[],
    },
];

/// Render model of one C option struct and the Go options that fill them.
#[derive(Serialize)]
struct OptionsModel {
    /// Core struct name, e.g. `ListOptions`.
    core: &'static str,
    /// C struct name, e.g. `opendal_list_options`.
    c_name: String,
    c_doc: Vec<String>,
    new_doc: Vec<String>,
    free_doc: Vec<String>,
    /// Whether the handle stores raw timestamps to validate at operation entry.
    fallible: bool,
    /// Go operation prefix, e.g. `List` in `ListWithLimit`.
    go_prefix: &'static str,
    go_doc: Vec<String>,
    /// Go options struct, e.g. `listOptions` or `CopyOptions`.
    go_type: String,
    /// Lines of the Go private options struct, padded as gofmt aligns them.
    go_struct: Vec<String>,
    fields: Vec<FieldModel>,
}

#[derive(Serialize)]
struct FieldModel {
    /// Core field name, which is also the C setter suffix.
    name: &'static str,
    repr: Repr,
    /// Type of the C setter parameter.
    c_param_type: &'static str,
    setter_doc: Vec<String>,
    /// Doc of `_set_range_from`, the second setter of a `Repr::Range` field.
    range_from_setter_doc: Vec<String>,
    range_suffix_setter_doc: Vec<String>,
    /// Go option function, e.g. `ListWithLimit`.
    go_option: String,
    /// Parameter of `go_option`, e.g. `startAfter`.
    go_param: &'static str,
    /// Type of `go_param`.
    go_param_type: &'static str,
    /// Field of the Go options struct, e.g. `startAfter` or `SourceVersion`.
    go_field: String,
    go_field_type: &'static str,
    /// FFI variable of the C setter, e.g. `ffiListOptionsSetLimit`.
    go_ffi: String,
    /// Go type of the value that a direct FFI setter takes.
    go_ffi_type: &'static str,
    go_doc: Vec<String>,
    /// Doc of `<go_option>From`, the second Go option of a `Repr::Range`
    /// field.
    range_from_go_doc: Vec<String>,
    range_suffix_go_doc: Vec<String>,
}

/// The binding names that code spans in core docs translate to.
struct Names {
    capabilities: Vec<CapabilityField>,
    /// Each core `ErrorKind` variant and the `opendal_code` that C returns
    /// for it.
    c_codes: BTreeMap<String, String>,
    /// Each core `ErrorKind` variant and the Go `ErrorCode` constant for it.
    go_codes: BTreeMap<String, String>,
}

impl Names {
    fn parse(workspace_dir: &Path) -> Result<Self> {
        let capabilities =
            capability::parse(&workspace_dir.join("rust/core/src/types/capability.rs"))?;
        let error_rs = workspace_dir.join("bindings/c/src/error.rs");
        let error_rs = std::fs::read_to_string(&error_rs)
            .with_context(|| format!("failed to read {}", error_rs.display()))?;
        let error_go = workspace_dir.join("bindings/go/error.go");
        let error_go = std::fs::read_to_string(&error_go)
            .with_context(|| format!("failed to read {}", error_go.display()))?;
        let (c_codes, go_codes) = error_codes(&error_rs, &error_go)?;
        Ok(Self {
            capabilities,
            c_codes,
            go_codes,
        })
    }
}

/// Map each core `ErrorKind` to its C `opendal_code` and Go `ErrorCode`.
///
/// `opendal_code::from` maps each kind with a line such as
/// `core::ErrorKind::NotFound => opendal_code::OPENDAL_NOT_FOUND,`. Go
/// converts the C code by value, so the Go constant of a code is the one at
/// the same position in the `ErrorCode` iota block as the C variant in
/// `opendal_code`.
fn error_codes(
    error_rs: &str,
    error_go: &str,
) -> Result<(BTreeMap<String, String>, BTreeMap<String, String>)> {
    let block = |source: &str, start: &str, end: &str| -> Vec<String> {
        source
            .split_once(start)
            .and_then(|(_, rest)| rest.split_once(end))
            .map(|(body, _)| {
                body.lines()
                    .map(str::trim)
                    .filter(|line| !line.is_empty() && !line.starts_with("//"))
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default()
    };
    let c_variants: Vec<String> = block(error_rs, "pub enum opendal_code {", "}")
        .iter()
        .map(|line| line.trim_end_matches(',').to_owned())
        .collect();
    let go_constants: Vec<String> = block(error_go, "const (", ")")
        .iter()
        .filter_map(|line| line.split_whitespace().next())
        .map(str::to_owned)
        .collect();
    if c_variants.is_empty() || c_variants.len() != go_constants.len() {
        bail!(
            "opendal_code has {} variants but Go ErrorCode has {} constants",
            c_variants.len(),
            go_constants.len()
        );
    }

    let mut c_codes = BTreeMap::new();
    let mut go_codes = BTreeMap::new();
    for line in error_rs.lines() {
        let Some((kind, code)) = line.trim().split_once(" => opendal_code::") else {
            continue;
        };
        let Some(kind) = kind.strip_prefix("core::ErrorKind::") else {
            continue;
        };
        let code = code.trim_end_matches(',');
        let Some(position) = c_variants.iter().position(|variant| variant == code) else {
            bail!("opendal_code has no variant `{code}`");
        };
        c_codes.insert(kind.to_owned(), code.to_owned());
        go_codes.insert(kind.to_owned(), go_constants[position].clone());
    }
    if !c_codes.contains_key("Unsupported") {
        bail!("bindings/c/src/error.rs maps no core ErrorKind to opendal_code");
    }
    Ok((c_codes, go_codes))
}

pub(super) fn generate(out: &mut crate::generate::Output, workspace_dir: &Path) -> Result<()> {
    let source = workspace_dir.join("rust/core/src/types/options.rs");
    let names = Names::parse(workspace_dir)?;
    let models = build(&core_options::parse(&source)?, &names)?;

    let mut env = Environment::new();
    env.add_template_owned(
        "options_rs",
        include_str!("options_rs.j2").replace("\r\n", "\n"),
    )?;
    env.add_template_owned(
        "options_go",
        include_str!("options_go.j2").replace("\r\n", "\n"),
    )?;
    let context = render_context(&models);
    let outputs = [
        ("options_rs", "bindings/c/src/options.rs"),
        ("options_go", "bindings/go/options.go"),
    ];
    for (template, relative) in outputs {
        let rendered = env.get_template(template)?.render(&context)?;
        let path = workspace_dir.join(relative);
        out.write(path, format!("{rendered}\n"))?;
    }
    Ok(())
}

/// The template context: the models and the imports they need.
fn render_context(models: &[OptionsModel]) -> minijinja::Value {
    let has = |repr: Repr| {
        models
            .iter()
            .any(|model| model.fields.iter().any(|f| f.repr == repr))
    };
    let mut go_imports = Vec::new();
    if has(Repr::String) || has(Repr::MetadataPairs) {
        go_imports.push("runtime");
    }
    if has(Repr::Millis) || has(Repr::DurationNanos) {
        go_imports.push("time");
    }
    let go_ffi_width = models
        .iter()
        .flat_map(|model| &model.fields)
        .map(|field| {
            field.go_ffi.len()
                + if field.repr == Repr::Range {
                    "Suffix".len()
                } else {
                    0
                }
        })
        .max()
        .unwrap_or_default();
    context! {
        options => Serde(models),
        go_ffi_width => go_ffi_width,
        uses_metadata_pairs => has(Repr::MetadataPairs),
        uses_optional_timestamp => has(Repr::Millis),
        uses_bytes_range => has(Repr::Range),
        uses_metadata => has(Repr::Metadata),
        go_imports => go_imports,
    }
}

fn build(parsed: &[OptionsStruct], names: &Names) -> Result<Vec<OptionsModel>> {
    RELEASED_OPTIONS
        .iter()
        .map(|spec| {
            let Some(core) = parsed.iter().find(|options| options.name == spec.core) else {
                bail!("core options are missing `{}`, which C releases", spec.core);
            };
            options_model(core, spec, names)
        })
        .collect()
}

fn options_model(core: &OptionsStruct, spec: &OptionsSpec, names: &Names) -> Result<OptionsModel> {
    let go_prefix = spec.core.strip_suffix("Options").unwrap_or(spec.core);
    let base = heck::AsSnakeCase(go_prefix).to_string();
    let c_name = format!("opendal_{base}_options");
    if let Some(note) = spec.binding_note
        && let Some(&(name, _, _)) = spec
            .fields
            .iter()
            .find(|&&(name, _, _)| !note.contains(&format!("`{name}`")))
    {
        bail!(
            "the binding note of `{}` does not name its field `{name}`",
            spec.core
        );
    }
    // The docs of `spec` that replace core's, by field or `range` member.
    let own_doc = |name: &str| -> Option<Vec<String>> {
        let (_, lines) = spec.docs.iter().find(|&&(key, _)| key == name)?;
        Some(lines.iter().map(|line| line.to_string()).collect())
    };
    for &(key, _) in spec.docs {
        let field = spec.fields.iter().find(|&&(name, _, _)| name == key);
        let range_member = ["offset", "length"].contains(&key)
            && spec.fields.iter().any(|&(_, repr, _)| repr == Repr::Range);
        if field.is_none() && !range_member {
            bail!(
                "`{}` has a doc for `{key}`, which it does not release",
                spec.core
            );
        }
    }

    let mut fields = Vec::new();
    let public_fields = spec.core == "CopyOptions";
    let mut go_struct: Vec<(String, &str)> = Vec::new();
    for &(name, repr, go_param) in spec.fields {
        let core_field = core_field(core, name, repr)?;
        let pascal = super::to_pascal(name);
        let go_option = format!("{go_prefix}With{pascal}");
        let go_ffi = format!("c{go_prefix}OptionsSet{pascal}");
        if repr == Repr::Range {
            if name != "range" {
                bail!("core {} field `{name}` cannot be a C range", spec.core);
            }
            let (Some(offset), Some(length)) = (own_doc("offset"), own_doc("length")) else {
                bail!(
                    "core {} `range` needs docs for `offset` and `length`",
                    spec.core
                );
            };
            fields.push(range_model(
                spec, names, &c_name, go_option, go_ffi, &offset, &length,
            ));
            go_struct.extend(
                [
                    ("hasRangeOffset", "bool"),
                    ("hasRangeLength", "bool"),
                    ("rangeOffset", "uint64"),
                    ("rangeLength", "uint64"),
                ]
                .map(|(name, ty)| (name.to_owned(), ty)),
            );
            continue;
        }
        let doc = own_doc(name).unwrap_or_else(|| core_field.doc.clone());
        let c_doc = binding_doc(&doc, spec, names, Lang::C);
        let mut go_doc = binding_doc(&doc, spec, names, Lang::Go);
        let (setter_note, c_param) = match repr {
            Repr::Bool | Repr::OptionalUsize | Repr::OptionalU64 => (None, "The value to set."),
            Repr::UsizeZeroUnset => (None, "The value to set. A value of 0 clears the option."),
            Repr::String => (
                Some(
                    "The setter copies the string before returning. An empty string is an \
                     explicit value.",
                ),
                "A readable NUL-terminated UTF-8 string, or NULL to clear.",
            ),
            Repr::Millis => (
                Some("An out-of-range value fails the operation with `OPENDAL_CONFIG_INVALID`."),
                "Milliseconds since the Unix epoch.",
            ),
            Repr::DurationNanos => (None, "Lifetime in nanoseconds. Zero is an explicit value."),
            Repr::Usize => (None, "The value to set. The default is 0."),
            Repr::Metadata => (
                Some(
                    "The setter copies the metadata before returning. The caller retains ownership.",
                ),
                "A valid `opendal_metadata` for the duration of the call, or NULL to clear.",
            ),
            Repr::MetadataPairs => (
                Some(
                    "The setter copies the array and its strings before returning. It skips \
                     pairs with a NULL key or value and keeps the last value for a duplicate key.",
                ),
                "",
            ),
            Repr::Range => unreachable!("handled above"),
        };
        let c_params = match repr {
            Repr::MetadataPairs => vec![
                "@param pairs Pairs with nul-terminated UTF-8 strings. NULL clears the option."
                    .to_owned(),
                if spec.core == "CopyOptions" {
                    "@param len The number of pairs. With non-NULL pairs, 0 sets an empty map."
                } else {
                    "@param len The number of pairs. A value of 0 clears the option."
                }
                .to_owned(),
            ],
            _ => vec![format!("@param {name} {c_param}")],
        };
        let go_note = match repr {
            Repr::OptionalU64 if public_fields => Some(
                "A nil pointer omits the hint. A pointer to zero asserts an empty source.".to_owned(),
            ),
            Repr::Bool | Repr::OptionalU64 => None,
            Repr::UsizeZeroUnset | Repr::Usize | Repr::OptionalUsize => {
                Some("A value of 0 leaves it unset.".to_owned())
            }
            Repr::String if public_fields => None,
            Repr::String => Some(
                "An empty string is an explicit value. Omit this option to leave it unset."
                    .to_owned(),
            ),
            Repr::Metadata if public_fields => {
                Some("A nil value leaves the condition unset.".to_owned())
            }
            Repr::Metadata => {
                Some("Pass nil to clear an earlier condition set by this option.".to_owned())
            }
            Repr::MetadataPairs if spec.core == "CopyOptions" => Some(
                "A nil map leaves the option unset. Pass `map[string]string{}` for an explicit empty set."
                    .to_owned(),
            ),
            Repr::MetadataPairs => Some(
                "A nil or empty map leaves metadata unset for this operation. It overrides any \
                 earlier value of this option."
                    .to_owned(),
            ),
            Repr::DurationNanos => Some(
                "Go passes the duration in nanoseconds, including zero. A negative duration \
                 fails the operation with an `*Error` whose `Code()` is `CodeConfigInvalid`."
                    .to_owned(),
            ),
            Repr::Millis => Some(format!(
                "Go passes `{go_param}.UnixMilli()`. A time out of range fails the operation \
                     with an `*Error` whose `Code()` is `CodeConfigInvalid`."
            )),
            Repr::Range => unreachable!("handled above"),
        };
        let (c_param_type, go_param_type, go_field_type, go_ffi_type) = match repr {
            Repr::Bool => ("bool", "bool", "bool", "bool"),
            Repr::UsizeZeroUnset | Repr::Usize | Repr::OptionalUsize => {
                ("usize", "uint", "uint", "uint")
            }
            Repr::String => ("*const c_char", "string", "*string", ""),
            Repr::Millis => ("i64", "time.Time", "*time.Time", "int64"),
            Repr::DurationNanos => ("u64", "time.Duration", "*time.Duration", "uint64"),
            Repr::OptionalU64 => ("u64", "uint64", "*uint64", "uint64"),
            Repr::MetadataPairs => ("", "map[string]string", "map[string]string", ""),
            Repr::Metadata => (
                "*const opendal_metadata",
                "*Metadata",
                "*Metadata",
                "*opendalMetadata",
            ),
            Repr::Range => unreachable!("handled above"),
        };
        let go_field = if public_fields {
            pascal
        } else {
            go_doc.splice(
                0..0,
                [
                    format!("{go_option} sets the {name} option."),
                    String::new(),
                ],
            );
            let field = super::lower_first(&pascal);
            go_struct.push((field.clone(), go_field_type));
            field
        };
        fields.push(FieldModel {
            name,
            repr,
            c_param_type,
            setter_doc: with_note(
                &[format!("\\brief Set `{name}`."), String::new()]
                    .into_iter()
                    .chain(c_doc.iter().cloned())
                    .collect::<Vec<_>>(),
                setter_note,
            )
            .into_iter()
            .chain([
                String::new(),
                format!("@param opts The {c_name} to modify, or NULL for a no-op."),
            ])
            .chain(c_params)
            .collect(),
            range_from_setter_doc: Vec::new(),
            range_suffix_setter_doc: Vec::new(),
            go_doc: with_note(&go_doc, go_note.as_deref()),
            range_from_go_doc: Vec::new(),
            range_suffix_go_doc: Vec::new(),
            go_option,
            go_param,
            go_param_type,
            go_field,
            go_field_type,
            go_ffi,
            go_ffi_type,
        });
    }
    // After the field checks, so that a released field gone from core fails
    // as missing rather than as a stale rewrite of its doc.
    check_rewrites(core, spec)?;
    // Pad the Go struct fields as gofmt aligns them.
    let width = go_struct
        .iter()
        .map(|(name, _)| name.len())
        .max()
        .unwrap_or(0);
    let go_struct = go_struct
        .iter()
        .map(|(name, ty)| format!("{name:<width$} {ty}"))
        .collect();

    let mut c_doc = struct_doc(core, spec, names, Lang::C);
    if let Some(first) = c_doc.first_mut() {
        *first = format!("\\brief {first}");
    }
    c_doc.push(String::new());
    c_doc.extend(wrap(&format!(
        "Allocate with `{c_name}_new()` and release with `{c_name}_free()`. \
                     Pass NULL to an operation to use its default options. The handle can be reused \
                     across operations. Keep it valid and unchanged until each call using it returns."
    )));
    c_doc.extend([
        String::new(),
        format!("@see opendal_operator_{base}_with"),
        format!("@see {c_name}_new"),
        format!("@see {c_name}_free"),
    ]);
    for field in &fields {
        c_doc.push(format!("@see {c_name}_set_{}", field.name));
        if field.repr == Repr::Range {
            c_doc.push(format!("@see {c_name}_set_{}_from", field.name));
            c_doc.push(format!("@see {c_name}_set_{}_suffix", field.name));
        }
    }

    let mut go_doc = struct_doc(core, spec, names, Lang::Go);
    let first = go_doc.first_mut().context("missing Go options summary")?;
    let go_type = if public_fields {
        *first = "CopyOptions configures [Operator.CopyWith] and [Operator.CopierWith].".to_owned();
        go_doc.splice(
            1..1,
            [
                String::new(),
                "A nil string pointer omits the option. An empty string is an explicit value."
                    .to_owned(),
            ],
        );
        spec.core.to_owned()
    } else {
        let purpose = first.strip_prefix("Options for ").unwrap_or(first);
        *first = format!("With{go_prefix}Fn is a functional option for {purpose}");
        format!("{}Options", super::lower_first(go_prefix))
    };
    let model = OptionsModel {
        core: spec.core,
        new_doc: vec![
            format!("\\brief Allocate an opaque {c_name} handle with default options."),
            String::new(),
            format!("@return A handle to release with {c_name}_free()."),
        ],
        free_doc: vec![
            format!("\\brief Release a {c_name} handle."),
            String::new(),
            format!("@param opts A handle returned by {c_name}_new(), or NULL."),
        ],
        fallible: fields.iter().any(|f| f.repr == Repr::Millis),
        c_name,
        c_doc,
        go_prefix,
        go_doc,
        go_type,
        go_struct,
        fields,
    };
    check_c_comments(&model)?;
    Ok(model)
}

/// The bounded, open-ended, and suffix setters for core's `range`.
fn range_model(
    spec: &OptionsSpec,
    names: &Names,
    c_name: &str,
    go_option: String,
    go_ffi: String,
    offset: &[String],
    length: &[String],
) -> FieldModel {
    let doc = |lines: &[String], lang| binding_doc(lines, spec, names, lang);
    let paragraphs = |parts: &[Vec<String>]| -> Vec<String> {
        let mut lines: Vec<String> = Vec::new();
        for part in parts {
            if !lines.is_empty() {
                lines.push(String::new());
            }
            lines.extend(part.iter().cloned());
        }
        lines
    };
    let line = |text: &str| vec![text.to_owned()];
    let (c_offset, c_length) = (doc(offset, Lang::C), doc(length, Lang::C));
    let (go_offset, go_length) = (doc(offset, Lang::Go), doc(length, Lang::Go));
    let params = |names: &[(&str, &str)]| -> Vec<String> {
        [format!(
            "@param opts The {c_name} to modify, or NULL for a no-op."
        )]
        .into_iter()
        .chain(
            names
                .iter()
                .map(|(name, doc)| format!("@param {name} {doc}")),
        )
        .collect()
    };
    let offset_param = ("offset", "The byte offset to read from.");
    let length_param = ("length", "The number of bytes to read.");
    let go_option_from = format!("{go_option}From");
    let suffix = vec![
        "If the file is shorter, the read returns the whole file. A length of zero".to_owned(),
        "returns an empty buffer after option and capability validation without".to_owned(),
        "accessing storage. The last range setting wins. A read limit applies from".to_owned(),
        "the start of the selected suffix.".to_owned(),
    ];
    FieldModel {
        name: "range",
        repr: Repr::Range,
        c_param_type: "",
        setter_doc: paragraphs(&[
            line("\\brief Set the range to `length` bytes from `offset`."),
            c_offset.clone(),
            c_length,
            params(&[offset_param, length_param]),
        ]),
        range_from_setter_doc: paragraphs(&[
            line("\\brief Set the range to start at `offset` and continue to the end of the file."),
            c_offset,
            params(&[offset_param]),
        ]),
        range_suffix_setter_doc: paragraphs(&[
            line("\\brief Read the last `length` bytes of the file."),
            suffix.clone(),
            params(&[length_param]),
        ]),
        go_doc: paragraphs(&[
            line(&format!(
                "{go_option} sets the range option to length bytes from offset."
            )),
            go_offset.clone(),
            go_length,
        ]),
        range_from_go_doc: paragraphs(&[
            vec![
                format!("{go_option_from} sets the range option to start at offset and"),
                "continue to the end of the file.".to_owned(),
            ],
            go_offset,
        ]),
        range_suffix_go_doc: paragraphs(&[
            line(&format!(
                "{go_option}Suffix reads the last length bytes of the file."
            )),
            suffix,
        ]),
        go_option,
        // The range branches of the templates name their own parameters and
        // private fields.
        go_param: "",
        go_param_type: "",
        go_field: String::new(),
        go_field_type: "",
        go_ffi,
        go_ffi_type: "",
    }
}

/// Fail when a rewrite of `spec` matches none of the core docs that C and Go
/// render, so a rewrite never goes stale when core rewords its text. A range
/// renders the docs of `spec` instead of core's.
fn check_rewrites(core: &OptionsStruct, spec: &OptionsSpec) -> Result<()> {
    let rendered: Vec<String> = std::iter::once(&core.doc)
        .chain(
            core.fields
                .iter()
                .filter(|f| {
                    spec.fields
                        .iter()
                        .any(|&(name, repr, _)| name == f.name && repr != Repr::Range)
                        && !spec.docs.iter().any(|&(key, _)| key == f.name)
                })
                .map(|f| &f.doc),
        )
        .map(|doc| doc.join("\n"))
        .collect();
    for rewrite in spec.rewrites {
        if !rendered.iter().any(|doc| doc.contains(rewrite.core)) {
            bail!(
                "core {} docs no longer contain `{}`; review its C and Go rewrite",
                spec.core,
                rewrite.core
            );
        }
    }
    Ok(())
}

/// The core field of a C setter. A missing field or a different type requires
/// a deliberate decision about the existing setter's contract.
fn core_field<'a>(core: &'a OptionsStruct, name: &str, repr: Repr) -> Result<&'a OptionField> {
    let Some(field) = core.fields.iter().find(|f| f.name == name) else {
        bail!("core {} is missing released C field `{name}`", core.name);
    };
    if field.kind != repr.kind() {
        bail!(
            "core {} field `{name}` has kind {:?}; its released C setter needs {:?}",
            core.name,
            field.kind,
            repr.kind()
        );
    }
    Ok(field)
}

/// cbindgen copies the C docs into `/** ... */` comments, so a doc line that
/// opens or closes a C comment would break `opendal.h`.
fn check_c_comments(model: &OptionsModel) -> Result<()> {
    let docs = model
        .c_doc
        .iter()
        .chain(&model.new_doc)
        .chain(&model.free_doc)
        .chain(model.fields.iter().flat_map(|f| {
            f.setter_doc
                .iter()
                .chain(&f.range_from_setter_doc)
                .chain(&f.range_suffix_setter_doc)
        }));
    for line in docs {
        if line.contains("*/") || line.contains("/*") {
            bail!("{} doc line would break a C comment: {line}", model.c_name);
        }
    }
    Ok(())
}

/// The binding that a doc comment is rendered for.
#[derive(Clone, Copy)]
enum Lang {
    C,
    Go,
}

/// Core's struct doc as `lang` shows it, with `spec`'s binding note as the
/// second paragraph, wrapped at 80 columns.
fn struct_doc(core: &OptionsStruct, spec: &OptionsSpec, names: &Names, lang: Lang) -> Vec<String> {
    let mut doc = binding_doc(&core.doc, spec, names, lang);
    let Some(note) = spec.binding_note else {
        return doc;
    };
    let binding = match lang {
        Lang::C => "C",
        Lang::Go => "Go",
    };
    let note = binding_doc(&[note.replace("{binding}", binding)], spec, names, lang).join(" ");
    let summary_end = doc.iter().position(String::is_empty).unwrap_or(doc.len());
    let note = with_note(&[], Some(&note));
    doc.splice(summary_end..summary_end, note);
    doc
}

/// The core doc comment as `lang` shows it, one entry per line.
///
/// Rustdoc links become plain code spans, as in the Node.js generator,
/// because C and Go documentation cannot resolve Rust paths:
/// ``[`Capability::list_with_limit`](crate::Capability::list_with_limit)``
/// and ``[`crate::layers::SimulateLayer`]`` keep only their code span, and a
/// reference link such as ``[checksum specification][crate::docs::specs::checksum]``
/// keeps only its label. Code spans that name a released option, a
/// capability, or an error kind then use their binding name (see
/// [`code_span`]); other code spans stay as written. Go callers check an
/// error kind through `(*Error).Code()`, so Go names it as "an `*Error`
/// whose `Code()` is `CodeNotFound`". Core names an error kind as
/// `ErrorKind::NotFound`, or as `NotFound` once the sentence has named it.
///
/// Before that, the doc drops core's paragraph that points to the
/// performance guide, because that guide covers the Rust API only, and
/// applies the rewrites of `spec`. C and Go have no `Option`, so
/// "`Some(0)` has the same behavior as `None`" reads "`0` has the same
/// behavior as leaving it unset". Only the exact paragraph and phrases
/// change, so a reworded one shows up in review instead of disappearing.
/// Go doc comments know only `# Heading`, so Go writes core's `##` and `###`
/// headings with one `#`.
fn binding_doc(lines: &[String], spec: &OptionsSpec, names: &Names, lang: Lang) -> Vec<String> {
    if lines.is_empty() {
        return Vec::new();
    }
    let mut text = lines
        .split(|line| line.is_empty())
        .filter(|paragraph| paragraph.join(" ") != PERFORMANCE_GUIDE)
        .map(|paragraph| paragraph.join("\n"))
        .collect::<Vec<_>>()
        .join("\n\n");
    for rewrite in spec.rewrites {
        let to = match lang {
            Lang::C => rewrite.c,
            Lang::Go => rewrite.go,
        };
        text = text.replace(rewrite.core, to);
    }
    let text = text.replace(
        "`Some(0)` has the same behavior as `None`",
        "`0` has the same behavior as leaving it unset",
    );
    let lines = text
        .split('\n')
        .map(|line| {
            let mut line = rewrite_code_spans(line, |code| code_span(code, spec, names, lang));
            if let Lang::Go = lang {
                if let Some(heading) = line.strip_prefix("##") {
                    line = format!("# {}", heading.trim_start_matches('#').trim_start());
                }
                for (kind, code) in &names.go_codes {
                    let error = format!("an `*Error` whose `Code()` is `{code}`");
                    for span in [
                        format!("`crate::ErrorKind::{kind}`"),
                        format!("`ErrorKind::{kind}`"),
                        format!("`{kind}`"),
                    ] {
                        line = line.replace(&span, &error);
                    }
                }
            }
            line
        })
        .flat_map(|line| match lang {
            Lang::C if line.len() > C_DOC_WIDTH => {
                let text = line.trim_start();
                let mut lines = wrap(text);
                lines[0].insert_str(0, &line[..line.len() - text.len()]);
                lines
            }
            _ => vec![line],
        })
        .collect();
    indent_lists(lines, lang)
}

/// The widest C doc line that `opendal.h` shows within cbindgen's 100-column
/// line length, after the ` * ` that starts it. cbindgen lays out a prototype
/// one parameter per line when a line of its doc comment is wider, so C wraps
/// a wider line at 80 columns.
const C_DOC_WIDTH: usize = 97;

/// The paragraph that core options docs use to point to the Rust performance
/// guide.
const PERFORMANCE_GUIDE: &str = "Refer to the \
    [performance guide](https://github.com/apache/opendal/tree/main/rust/core/src/docs/performance) \
    for more details.";

/// Core indents the wrapped lines of a list item under the item, and the core
/// options parser trims that indent away, though it keeps the indent of a
/// nested item. Put the indent back so that each item stays one item: C keeps
/// the Markdown list, nested items included, whose unindented wrapped lines
/// clippy's `doc_lazy_continuation` lint rejects in the generated Rust. Go
/// writes the list as gofmt formats a Go doc list, which cannot nest, so a
/// nested item becomes an item of the list.
fn indent_lists(lines: Vec<String>, lang: Lang) -> Vec<String> {
    // The column where the text of the current list item starts.
    let mut item_text = None;
    lines
        .into_iter()
        .map(|line| {
            if line.is_empty() {
                item_text = None;
                return line;
            }
            let text = line.trim_start();
            let indent = line.len() - text.len();
            if text.starts_with("- ") || (indent > 0 && text.starts_with("* ")) {
                item_text = Some(indent + 2);
                return match lang {
                    Lang::C => line,
                    Lang::Go => format!("  - {}", &text[2..]),
                };
            }
            match (item_text, lang) {
                (None, _) => line,
                (Some(column), Lang::C) => format!("{}{line}", " ".repeat(column)),
                (Some(_), Lang::Go) => format!("    {line}"),
            }
        })
        .collect()
}

/// The binding name of a code span that names a released field of `spec`, a
/// core capability, or, in C, a core error kind, or `None` to keep the code
/// span as written.
///
/// - C: a released field, such as `start_after`, `Self::start_after`, or
///   `ListOptions::start_after`, is the struct member of the same name,
///   `Capability::list_with_start_after` is `OPENDAL_CAP_LIST_WITH_START_AFTER`,
///   a limit such as `Capability::copy_multi_max_size` keeps its
///   `opendal_capability.copy_multi_max_size` field, and
///   `ErrorKind::NotFound` or `NotFound` is the `OPENDAL_NOT_FOUND` code.
/// - Go: a released field is a `CopyOptions` field or an option function such as
///   `ListWithStartAfter`, and `Capability::list_with_start_after` is the
///   `Capability.ListWithStartAfter` method that `generate_capability`
///   emits. [`binding_doc`] rewrites error kinds, since Go names them with
///   more than one code span.
fn code_span(code: &str, spec: &OptionsSpec, names: &Names, lang: Lang) -> Option<String> {
    let own = format!("{}::", spec.core);
    let field = code
        .strip_prefix(&own)
        .or_else(|| code.strip_prefix("Self::"))
        .unwrap_or(code);
    if spec.fields.iter().any(|&(name, _, _)| name == field) {
        return Some(match lang {
            Lang::C => field.to_owned(),
            Lang::Go if spec.core == "CopyOptions" => {
                format!("CopyOptions.{}", super::to_pascal(field))
            }
            Lang::Go => {
                let go_prefix = spec.core.strip_suffix("Options").unwrap_or(spec.core);
                format!("{go_prefix}With{}", super::to_pascal(field))
            }
        });
    }
    let path = code.strip_prefix("crate::").unwrap_or(code);
    let kind = path.strip_prefix("ErrorKind::").unwrap_or(path);
    if kind != path || names.c_codes.contains_key(kind) {
        return match lang {
            Lang::C => names.c_codes.get(kind).cloned(),
            Lang::Go => None,
        };
    }
    let name = path.strip_prefix("Capability::")?;
    names
        .capabilities
        .iter()
        .find(|f| f.name == name)
        .map(|field| match lang {
            Lang::C if field.is_bool => format!("OPENDAL_CAP_{}", name.to_ascii_uppercase()),
            Lang::C => format!("opendal_capability.{name}"),
            Lang::Go => format!("Capability.{}", super::to_pascal(name)),
        })
}

/// `doc` followed by `note` as its own paragraph, wrapped at 80 columns.
fn with_note(doc: &[String], note: Option<&str>) -> Vec<String> {
    let mut lines = doc.to_vec();
    if let Some(note) = note {
        lines.push(String::new());
        lines.extend(wrap(note));
    }
    lines
}

/// `text` wrapped at 80 columns, never inside a code span.
fn wrap(text: &str) -> Vec<String> {
    let mut words: Vec<String> = Vec::new();
    for word in text.split(' ') {
        match words.last_mut() {
            Some(last) if last.matches('`').count() % 2 == 1 => {
                last.push(' ');
                last.push_str(word);
            }
            _ => words.push(word.to_owned()),
        }
    }
    let mut lines = Vec::new();
    let mut line = String::new();
    for word in &words {
        if !line.is_empty() && line.len() + 1 + word.len() > 80 {
            lines.push(std::mem::take(&mut line));
        }
        if !line.is_empty() {
            line.push(' ');
        }
        line.push_str(word);
    }
    lines.push(line);
    lines
}

#[cfg(test)]
mod tests {
    use super::*;

    fn core_options() -> Vec<OptionsStruct> {
        let source = crate::workspace_dir().join("rust/core/src/types/options.rs");
        core_options::parse(&source).expect("core options must parse")
    }

    fn names() -> Names {
        Names::parse(&crate::workspace_dir()).expect("binding names must parse")
    }

    fn spec(core: &str) -> &'static OptionsSpec {
        RELEASED_OPTIONS.iter().find(|s| s.core == core).unwrap()
    }

    /// The rendered C options and Go options.
    fn render(parsed: &[OptionsStruct]) -> (String, String) {
        let models = build(parsed, &names()).unwrap();
        let context = render_context(&models);
        let env = Environment::new();
        let c = env
            .render_str(
                &include_str!("options_rs.j2").replace("\r\n", "\n"),
                context.clone(),
            )
            .unwrap();
        let go = env
            .render_str(
                &include_str!("options_go.j2").replace("\r\n", "\n"),
                context,
            )
            .unwrap();
        (c, go)
    }

    /// The doc comment lines above the attributes of the first line that
    /// starts with `item`, without their comment prefix.
    fn doc_above<'a>(rendered: &'a str, prefix: &str, item: &str) -> Vec<&'a str> {
        let lines: Vec<&str> = rendered.lines().collect();
        let at = lines
            .iter()
            .position(|line| line.starts_with(item))
            .unwrap_or_else(|| panic!("`{item}` must be rendered"));
        let mut doc: Vec<&str> = lines[..at]
            .iter()
            .rev()
            .skip_while(|line| line.trim_start().starts_with("#["))
            .map_while(|line| line.strip_prefix(prefix))
            .map(str::trim)
            .collect();
        doc.reverse();
        doc
    }

    fn go_option_doc<'a>(go: &'a str, prefix: &str, field: &str) -> Vec<&'a str> {
        if prefix == "Copy" {
            doc_above(go, "\t//", &format!("\t{field} "))
        } else {
            doc_above(go, "//", &format!("func {prefix}With{field}("))
        }
    }

    /// The code spans in the doc comment lines of `rendered`.
    fn doc_code_spans<'a>(rendered: &'a str, prefix: &str) -> Vec<&'a str> {
        rendered
            .lines()
            .filter_map(|line| line.trim_start().strip_prefix(prefix))
            .flat_map(|doc| doc.split('`').skip(1).step_by(2))
            .collect()
    }

    /// The body of `typedef struct name { ... }` or `typedef enum name { ... }`
    /// in `opendal.h`.
    fn header_body(header: &str, kind: &str, name: &str) -> String {
        let start = header
            .find(&format!("typedef {kind} {name} {{"))
            .unwrap_or_else(|| panic!("opendal.h must define {name}"));
        let end = start + header[start..].find(&format!("}} {name};")).unwrap();
        header[start..end].to_owned()
    }

    /// The members of a struct or the variants of an enum in `opendal.h`.
    fn header_names(header: &str, kind: &str, name: &str) -> Vec<String> {
        header_body(header, kind, name)
            .lines()
            .map(str::trim)
            .filter(|line| !line.starts_with('*') && !line.starts_with("/*"))
            .filter_map(|line| line.strip_suffix(';').or(line.strip_suffix(',')))
            .filter_map(|decl| decl.rsplit([' ', '*']).next())
            .map(str::to_owned)
            .collect()
    }

    /// Split doc lines into paragraphs, each joined into one line of words.
    fn paragraphs<'a>(lines: impl IntoIterator<Item = &'a str>) -> Vec<String> {
        let mut paragraphs = vec![Vec::new()];
        for line in lines {
            match line.trim() {
                "" => paragraphs.push(Vec::new()),
                text => paragraphs.last_mut().unwrap().push(text),
            }
        }
        paragraphs
            .into_iter()
            .filter(|words| !words.is_empty())
            .map(|words| words.join(" "))
            .collect()
    }

    #[test]
    fn test_docs_come_from_core() {
        let mut parsed = core_options();
        for options in &mut parsed {
            options
                .doc
                .extend([String::new(), format!("Details for {}.", options.name)]);
            for field in &mut options.fields {
                field.doc.extend([
                    String::new(),
                    format!("Details for {}.{}.", options.name, field.name),
                ]);
            }
        }
        let (c, go) = render(&parsed);
        for spec in RELEASED_OPTIONS {
            let core = parsed.iter().find(|o| o.name == spec.core).unwrap();
            let go_prefix = spec.core.strip_suffix("Options").unwrap();
            let c_name = format!("opendal_{}_options", heck::AsSnakeCase(go_prefix));
            for &(name, repr, _) in spec.fields {
                if repr == Repr::Range {
                    check_range_docs(&c, &go, &c_name, go_prefix);
                    continue;
                }
                let setter_name = format!("    pub unsafe extern \"C\" fn {c_name}_set_{name}(");
                let setter_doc = paragraphs(doc_above(&c, "    ///", &setter_name));
                assert_eq!(
                    setter_doc[0],
                    format!("\\brief Set `{name}`."),
                    "{setter_name}"
                );

                let field = super::super::to_pascal(name);
                let option_doc = paragraphs(go_option_doc(&go, go_prefix, &field));
                if spec.core != "CopyOptions" {
                    assert_eq!(
                        option_doc[0],
                        format!("{go_prefix}With{field} sets the {name} option.")
                    );
                }

                let detail = format!("Details for {}.{name}.", spec.core);
                for (doc, lang) in [(&setter_doc, Lang::C), (&option_doc, Lang::Go)] {
                    if repr == Repr::Metadata {
                        let field = core_field(core, name, repr).unwrap();
                        let lines = binding_doc(&field.doc, spec, &names(), lang);
                        let expected = paragraphs(lines.iter().map(String::as_str));
                        let start = if matches!(lang, Lang::Go) && spec.core == "CopyOptions" {
                            0
                        } else {
                            1
                        };
                        assert_eq!(
                            doc[start..start + expected.len()],
                            expected,
                            "{}::{name}",
                            spec.core
                        );
                    } else {
                        assert!(doc.contains(&detail), "{}::{name}: {doc:?}", spec.core);
                    }
                }
            }

            let summary = core
                .doc
                .iter()
                .take_while(|line| !line.is_empty())
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(" ");
            let detail = core.doc.last().unwrap();
            let struct_doc = paragraphs(doc_above(&c, "///", &format!("pub struct {c_name} {{")));
            let go_name = if spec.core == "CopyOptions" {
                spec.core.to_owned()
            } else {
                format!("With{go_prefix}Fn")
            };
            let go_doc = paragraphs(doc_above(&go, "//", &format!("type {go_name} ")));
            let c_summary = summary.replace("[`crate::Deleter`]", "`opendal_deleter`");
            let go_summary = summary.replace("[`crate::Deleter`]", "`Deleter`");
            assert_eq!(struct_doc[0], format!("\\brief {c_summary}"));
            let purpose = go_summary.strip_prefix("Options for ").unwrap();
            if spec.core == "CopyOptions" {
                assert_eq!(
                    go_doc[0],
                    "CopyOptions configures [Operator.CopyWith] and [Operator.CopierWith]."
                );
                assert_eq!(
                    go_doc[1],
                    "A nil string pointer omits the option. An empty string is an explicit value."
                );
            } else {
                assert_eq!(
                    go_doc[0],
                    format!("{go_name} is a functional option for {purpose}")
                );
            }
            if let Some((c_note, go_note)) = binding_notes(spec.core) {
                assert_eq!(struct_doc[1], c_note);
                assert_eq!(go_doc[1], go_note);
            }
            assert_eq!(go_doc.last(), Some(detail), "{go_name}");
            let position = struct_doc
                .iter()
                .position(|paragraph| paragraph == detail)
                .unwrap();
            let lifecycle = &struct_doc[position + 1];
            assert!(lifecycle.contains(&format!("`{c_name}_new()`")));
            assert!(lifecycle.contains(&format!("`{c_name}_free()`")));
            assert!(lifecycle.contains("Pass NULL to an operation to use its default options."));
        }
    }

    /// The C setters and Go options for core `range` carry the
    /// docs written for them, since core's describes Rust range syntax.
    fn check_range_docs(c: &str, go: &str, c_name: &str, go_prefix: &str) {
        let offset = |chunk: &str, error: &str| {
            [
                "Read from this byte offset instead of from the start of the file.".to_owned(),
                format!(
                    "For a nonempty range with a positive read limit, starting at or beyond EOF \
                     returns {error}. Without a limit, the result also depends on the service \
                     and on `{chunk}`."
                ),
            ]
        };
        let length = [
            "Read this many bytes from `offset`.",
            "A `length` of `0` validates the other options, then returns an empty buffer \
             without accessing storage. Without a read limit, a positive `length` requires the \
             full requested range.",
        ]
        .map(str::to_owned);
        let doc = |items: &[&[String]]| -> Vec<String> { items.concat() };
        let line = |text: &str| vec![text.to_owned()];

        let setter = |name: &str| {
            paragraphs(doc_above(
                c,
                "    ///",
                &format!("    pub unsafe extern \"C\" fn {c_name}_set_{name}("),
            ))
        };
        let params = format!(
            "@param opts The {c_name} to modify, or NULL for a no-op. @param offset The byte offset to read from."
        );
        assert_eq!(
            setter("range"),
            doc(&[
                &line("\\brief Set the range to `length` bytes from `offset`."),
                &offset("chunk", "`OPENDAL_RANGE_NOT_SATISFIED`"),
                &length,
                &line(&format!(
                    "{params} @param length The number of bytes to read."
                )),
            ]),
            "C setter `range`"
        );
        assert_eq!(
            setter("range_from"),
            doc(&[
                &line(
                    "\\brief Set the range to start at `offset` and continue to the end of the file."
                ),
                &offset("chunk", "`OPENDAL_RANGE_NOT_SATISFIED`"),
                &line(&params),
            ]),
            "C setter `range_from`"
        );

        let suffix = line(
            "If the file is shorter, the read returns the whole file. A length of zero \
             returns an empty buffer after option and capability validation without \
             accessing storage. The last range setting wins. A read limit applies from \
             the start of the selected suffix.",
        );
        assert_eq!(
            setter("range_suffix"),
            doc(&[
                &line("\\brief Read the last `length` bytes of the file."),
                &suffix,
                &line(&format!(
                    "@param opts The {c_name} to modify, or NULL for a no-op. @param length The number of bytes to read."
                )),
            ]),
            "C setter `range_suffix`"
        );

        let option = |name: &str| paragraphs(doc_above(go, "//", &format!("func {name}(")));
        let chunk = format!("{go_prefix}WithChunk");
        let error = "an `*Error` whose `Code()` is `CodeRangeNotSatisfied`";
        assert_eq!(
            option(&format!("{go_prefix}WithRange")),
            doc(&[
                &line(&format!(
                    "{go_prefix}WithRange sets the range option to length bytes from offset."
                )),
                &offset(&chunk, error),
                &length,
            ]),
            "Go option `range`"
        );
        assert_eq!(
            option(&format!("{go_prefix}WithRangeFrom")),
            doc(&[
                &line(&format!(
                    "{go_prefix}WithRangeFrom sets the range option to start at offset and continue \
                     to the end of the file."
                )),
                &offset(&chunk, error),
            ]),
            "Go option `range_from`"
        );
        assert_eq!(
            option(&format!("{go_prefix}WithRangeSuffix")),
            doc(&[
                &line(&format!(
                    "{go_prefix}WithRangeSuffix reads the last length bytes of the file."
                )),
                &suffix,
            ]),
            "Go option `range_suffix`"
        );
    }

    /// The binding notes that C and Go callers must read, one paragraph per
    /// binding, as written for review.
    fn binding_notes(core: &str) -> Option<(&'static str, &'static str)> {
        match core {
            "DeleteOptions" => Some((
                "C supports the ETag conditions `if_match` and `if_none_match` \
                 and the version conditions `if_version_match` and `if_version_not_match`. \
                 `if_not_changed` derives a condition from metadata. \
                 `recursive` controls traversal. Selecting a version with `version` fails with \
                 `OPENDAL_UNSUPPORTED` if the operator lacks `OPENDAL_CAP_DELETE_WITH_VERSION`, \
                 even if the path is missing.",
                "Go supports the ETag conditions `DeleteWithIfMatch` and `DeleteWithIfNoneMatch` \
                 and the version conditions `DeleteWithIfVersionMatch` and `DeleteWithIfVersionNotMatch`. \
                 `DeleteWithIfNotChanged` derives a condition from metadata. \
                 `DeleteWithRecursive` controls traversal. Selecting a version with `DeleteWithVersion` \
                 fails with an `*Error` whose `Code()` is `CodeUnsupported` if the operator lacks \
                 `Capability.DeleteWithVersion`, even if the path is missing.",
            )),
            _ => None,
        }
    }

    /// A binding note must name every field of its struct, so that adding a
    /// field forces the note to be revisited.
    #[test]
    fn test_binding_note_names_every_field() {
        let parsed = core_options();
        let spec = OptionsSpec {
            core: "DeleteOptions",
            fields: spec("DeleteOptions").fields,
            binding_note: Some("{binding} exposes only `version`."),
            docs: &[],
            rewrites: &[],
        };
        let core = parsed.iter().find(|o| o.name == "DeleteOptions").unwrap();
        let err = options_model(core, &spec, &names()).err().unwrap();
        assert_eq!(
            err.to_string(),
            "the binding note of `DeleteOptions` does not name its field `recursive`"
        );
    }

    /// The core options parser keeps the indent of a nested item but not of
    /// a wrapped line, so the binding indents the wrapped line under its item.
    #[test]
    fn test_binding_doc_indents_list_items() {
        let lines = [
            "# Groups",
            "- Traversal: `recursive`.",
            "- Fails with",
            "[`crate::ErrorKind::Conflict`].",
            "  - Nested under it,",
            "wrapped.",
            "    * Nested deeper.",
            "- Last.",
            "",
            "A paragraph stays.",
        ]
        .map(String::from);
        let spec = spec("DeleteOptions");
        assert_eq!(
            binding_doc(&lines, spec, &names(), Lang::C),
            [
                "# Groups",
                "- Traversal: `recursive`.",
                "- Fails with",
                "  `OPENDAL_CONFLICT`.",
                "  - Nested under it,",
                "    wrapped.",
                "    * Nested deeper.",
                "- Last.",
                "",
                "A paragraph stays.",
            ]
        );
        // Go doc lists cannot nest, so gofmt makes each item an item of the
        // list.
        assert_eq!(
            binding_doc(&lines, spec, &names(), Lang::Go),
            [
                "# Groups",
                "  - Traversal: `DeleteWithRecursive`.",
                "  - Fails with",
                "    an `*Error` whose `Code()` is `CodeConflict`.",
                "  - Nested under it,",
                "    wrapped.",
                "  - Nested deeper.",
                "  - Last.",
                "",
                "A paragraph stays.",
            ]
        );

        // C wraps a wide nested item and keeps it nested.
        let wide = format!("  - {}", "word ".repeat(20).trim_end());
        assert_eq!(
            binding_doc(&[wide], spec, &names(), Lang::C),
            [
                format!("  - {}", "word ".repeat(15).trim_end()),
                format!("    {}", "word ".repeat(5).trim_end()),
            ]
        );
    }

    #[test]
    fn test_binding_doc_strips_rustdoc_links() {
        let lines = [
            "Rely on [`crate::layers::SimulateLayer`](crate::layers::SimulateLayer) and [`Self::recursive`].",
            "A [plain](https://opendal.apache.org) link and `code` stay.",
            "See the [conditional operation specification][crate::docs::specs::conditional_operations].",
        ]
        .map(String::from);
        for (lang, recursive) in [(Lang::C, "recursive"), (Lang::Go, "ListWithRecursive")] {
            let doc = binding_doc(&lines, spec("ListOptions"), &names(), lang);
            assert_eq!(
                doc,
                [
                    format!("Rely on `crate::layers::SimulateLayer` and `{recursive}`."),
                    "A [plain](https://opendal.apache.org) link and `code` stay.".to_owned(),
                    "See the conditional operation specification.".to_owned(),
                ]
            );
        }
    }

    /// A `Self::x` code span names the binding item of a released field `x`,
    /// and a `Self::x` of a field that the binding does not release stays as
    /// written, so `test_docs_name_the_generated_surface` rejects it.
    #[test]
    fn test_binding_doc_names_self_fields() {
        let lines = ["Select an immutable [`Self::source_version`], not `Self::unreleased_field`."]
            .map(String::from);
        let spec = spec("CopyOptions");
        assert_eq!(
            binding_doc(&lines, spec, &names(), Lang::C),
            ["Select an immutable `source_version`, not `Self::unreleased_field`."]
        );
        assert_eq!(
            binding_doc(&lines, spec, &names(), Lang::Go),
            ["Select an immutable `CopyOptions.SourceVersion`, not `Self::unreleased_field`."]
        );
    }

    #[test]
    fn test_binding_doc_uses_binding_names() {
        let lines = [
            "- Pagination: `limit`, `start_after`.",
            "",
            "Requires [`Capability::list_with_recursive`](crate::Capability::list_with_recursive).",
            "Requires [`crate::Capability::list_with_versions`] and `Capability::list_with_deleted`.",
            "Fails with [`crate::ErrorKind::NotFound`] or `ErrorKind::PermissionDenied`.",
            "Also returns `Unsupported`, not `Unsupported_` or `ErrorKind`.",
            "Unknown `Capability::no_such_flag`, `ErrorKind::NoSuchKind`, `start_after_key`, `other`, and prose start_after stay.",
        ]
        .map(String::from);
        let spec = spec("ListOptions");
        assert_eq!(
            binding_doc(&lines, spec, &names(), Lang::C),
            [
                "- Pagination: `limit`, `start_after`.",
                "",
                "Requires `OPENDAL_CAP_LIST_WITH_RECURSIVE`.",
                "Requires `OPENDAL_CAP_LIST_WITH_VERSIONS` and `OPENDAL_CAP_LIST_WITH_DELETED`.",
                "Fails with `OPENDAL_NOT_FOUND` or `OPENDAL_PERMISSION_DENIED`.",
                "Also returns `OPENDAL_UNSUPPORTED`, not `Unsupported_` or `ErrorKind`.",
                // C wraps a line that `opendal.h` would show wider than 100
                // columns.
                "Unknown `Capability::no_such_flag`, `ErrorKind::NoSuchKind`, `start_after_key`,",
                "`other`, and prose start_after stay.",
            ]
        );
        // Go keeps the released spelling of CodePermissioDenied.
        assert_eq!(
            binding_doc(&lines, spec, &names(), Lang::Go),
            [
                "  - Pagination: `ListWithLimit`, `ListWithStartAfter`.",
                "",
                "Requires `Capability.ListWithRecursive`.",
                "Requires `Capability.ListWithVersions` and `Capability.ListWithDeleted`.",
                "Fails with an `*Error` whose `Code()` is `CodeNotFound` or an `*Error` whose `Code()` is `CodePermissioDenied`.",
                "Also returns an `*Error` whose `Code()` is `CodeUnsupported`, not `Unsupported_` or `ErrorKind`.",
                "Unknown `Capability::no_such_flag`, `ErrorKind::NoSuchKind`, `start_after_key`, `other`, and prose start_after stay.",
            ]
        );
    }

    #[test]
    fn test_error_codes_follow_c_order() {
        let error_rs = "pub enum opendal_code {\n    /// a\n    OPENDAL_A,\n    OPENDAL_B,\n}\n\
                        core::ErrorKind::Beta => opendal_code::OPENDAL_B,\n\
                        core::ErrorKind::Unsupported => opendal_code::OPENDAL_A,\n";
        let error_go = "const (\n\t// a\n\tCodeA ErrorCode = iota\n\tCodeB\n)\n";
        let (c, go) = error_codes(error_rs, error_go).unwrap();
        assert_eq!(c["Beta"], "OPENDAL_B");
        assert_eq!(go["Beta"], "CodeB");
        assert_eq!(go["Unsupported"], "CodeA");

        let error_go = "const (\n\tCodeA ErrorCode = iota\n)\n";
        let err = error_codes(error_rs, error_go).unwrap_err().to_string();
        assert!(err.contains("2 variants but Go ErrorCode has 1"), "{err}");
    }

    #[test]
    fn test_docs_name_the_generated_surface() {
        let (c, go) = render(&core_options());

        // Core writes `start_after` as a plain code span in the struct doc,
        // and capabilities, error kinds, and the stat specification as
        // rustdoc links.
        for expected in [
            "/// - Pagination: `limit`, `start_after`.\n",
            "    /// Setting this requires `OPENDAL_CAP_LIST_WITH_START_AFTER`.\n",
            "    /// Requires `OPENDAL_CAP_LIST_WITH_GLOB`. Services with native glob\n",
            "    /// Empty or malformed patterns fail with `OPENDAL_CONFIG_INVALID`.\n",
            "/// The operation fails with `OPENDAL_UNSUPPORTED` when an option\n",
            "    /// Check `OPENDAL_CAP_STAT_WITH_VERSION` before using this\n",
            "    /// `OPENDAL_CAP_STAT_WITH_IF_VERSION_MATCH`.\n",
            "    /// `OPENDAL_CAP_STAT_WITH_IF_VERSION_NOT_MATCH`.\n",
            "    /// `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns\n",
            "/// See the conditional operation specification\n",
            "    /// Check `OPENDAL_CAP_DELETE_WITH_VERSION` before using this\n",
            "///   combination of conditions also returns `OPENDAL_UNSUPPORTED`.\n",
            "/// `opendal_operator_reader_with()` checks the options and capabilities without\n",
            "    /// `opendal_operator_reader_with()` with a positive `chunk` first stats the file\n",
            "/// `OPENDAL_SEEK_END` also stats the file unless the reader knows the file's\n",
            "///   `opendal_operator_writer_with()` does not access storage, so depending on the\n",
            "    /// When the service exposes user metadata, `opendal_metadata_get_user_metadata()`\n",
            "    /// Use `opendal_metadata_content_language()` on the result of a later\n",
            "    /// `opendal_operator_write_with()` without `chunk` passes the whole buffer to the\n",
            "    /// `if_not_exists` when you only need to guard against\n",
            "    /// `OPENDAL_CAP_WRITE_WITH_IF_VERSION_MATCH`.\n",
            "    /// `OPENDAL_CAP_WRITE_WITH_IF_VERSION_NOT_MATCH`.\n",
            "    /// Sets concurrent copy operations for `opendal_operator_copy_with()` and for\n",
            "    /// the value to plan copied ranges. An incorrect value can therefore cause\n",
            "    /// selecting an immutable `source_version`. Otherwise omit it if the\n",
        ] {
            assert!(c.contains(expected), "C docs must contain {expected:?}");
        }
        for expected in [
            "//   - Pagination: `ListWithLimit`, `ListWithStartAfter`.\n",
            "// Setting this requires `Capability.ListWithStartAfter`.\n",
            "// Requires `Capability.ListWithGlob`. Services with native glob\n",
            "// Empty or malformed patterns fail with an `*Error` whose `Code()` is `CodeConfigInvalid`.\n",
            "// The operation fails with an `*Error` whose `Code()` is `CodeUnsupported` when an option\n",
            "// Check `Capability.StatWithVersion` before using this\n",
            "// `Capability.StatWithIfVersionMatch`.\n",
            "// `Capability.StatWithIfVersionNotMatch`.\n",
            "// an `*Error` whose `Code()` is `CodeConditionNotMatch`; a missing file returns\n",
            "// See the conditional operation specification\n",
            "// Check `Capability.DeleteWithVersion` before using this\n",
            "//     combination of conditions also returns an `*Error` whose `Code()` is `CodeUnsupported`.\n",
            "// condition. Without a positive `ReaderWithChunk`, or with `ReaderWithContentLengthHint` set,\n",
            "// `Operator.Reader` with a positive `ReaderWithChunk` first stats the file to learn its\n",
            "// `Operator.Reader` instead. `Reader.Seek` with `io.SeekEnd` also stats the\n",
            "//     `Operator.Writer` does not access storage, so depending on the service, a\n",
            "// When the service exposes user metadata, `Metadata.UserMetadata` on the\n",
            "// Use `Metadata.ContentLanguage` on the result of a later `Operator.Stat`\n",
            "// `Operator.Write` without `WriteWithChunk` passes the whole buffer to the service\n",
            "// `WriteWithIfNotExists` when you only need to guard against\n",
            "// `Capability.WriteWithIfVersionMatch`.\n",
            "// `Capability.WriteWithIfVersionNotMatch`.\n",
            "// Sets concurrent copy operations for `Operator.CopyWith` and for the `Copier`\n",
            "// the value to plan copied ranges. An incorrect value can therefore cause\n",
            "// selecting an immutable `CopyOptions.SourceVersion`. Otherwise omit it if the\n",
        ] {
            assert!(go.contains(expected), "Go docs must contain {expected:?}");
        }
        assert!(!go.contains("an an "), "{go}");
        let list_doc = doc_above(&go, "//", "type WithListFn ");
        assert!(
            list_doc
                .iter()
                .any(|line| line.contains("`*Error` whose `Code()` is `CodeUnsupported`")),
            "Go WithListFn docs: {list_doc:?}"
        );

        // Every option, capability, or error code that the docs name exists in
        // the generated C header, Go capability, or Go errors.
        let workspace = crate::workspace_dir();
        let read = |path: &str| {
            std::fs::read_to_string(workspace.join(path))
                .unwrap()
                .replace("\r\n", "\n")
        };
        let header = read("bindings/c/include/opendal.h");
        let capability_members = header_names(&header, "struct", "opendal_capability");
        let codes = header_names(&header, "enum", "opendal_code");
        assert!(codes.iter().any(|code| code == "OPENDAL_CONFIG_INVALID"));
        let released: Vec<_> = RELEASED_OPTIONS
            .iter()
            .flat_map(|spec| spec.fields.iter().map(|&(name, _, _)| name))
            .collect();
        for code in doc_code_spans(&c, "///") {
            assert!(!code.contains("::"), "{code}");
            if let Some((function, _)) = code.split_once('(') {
                assert!(
                    [" ", "*"]
                        .iter()
                        .any(|before| header.contains(&format!("{before}{function}("))),
                    "{code} must name a function of opendal.h"
                );
            } else if let Some(member) = code.strip_prefix("opendal_capability.") {
                assert!(capability_members.iter().any(|m| m == member), "{code}");
            } else if code.starts_with("OPENDAL_SEEK_") || code.starts_with("OPENDAL_CAP_") {
                assert!(header.contains(&format!("\n#define {code} ")), "{code}");
            } else if code.starts_with("OPENDAL_") {
                assert!(codes.iter().any(|c| c == code), "{code}");
            }
        }

        let capability_go = read("bindings/go/capability.go");
        let error_go = read("bindings/go/error.go");
        let reader_go = read("bindings/go/reader.go");
        let writer_go = read("bindings/go/writer.go");
        let stat_go = read("bindings/go/stat.go");
        let metadata_go = read("bindings/go/metadata.go");
        let copy_go = read("bindings/go/copy.go");
        let copier_go = read("bindings/go/copier.go");
        for code in doc_code_spans(&go, "//") {
            assert!(!code.contains("::"), "{code}");
            assert!(!released.contains(&code), "{code} must use its Go name");
            if let Some(method) = code.strip_prefix("Capability.") {
                assert!(
                    capability_go.contains(&format!("func (c *Capability) {method}() ")),
                    "{code}"
                );
            } else if code == "*Error" {
                assert!(error_go.contains("\ntype Error struct {"), "{code}");
            } else if code == "Code()" {
                assert!(
                    error_go.contains("\nfunc (e *Error) Code() ErrorCode {"),
                    "{code}"
                );
            } else if code.starts_with("Code") {
                assert!(
                    error_go.contains(&format!("\n\t{code}\n"))
                        || error_go.contains(&format!("\n\t{code} ErrorCode")),
                    "{code}"
                );
            } else if code == "Operator.Reader" {
                assert!(
                    reader_go.contains("\nfunc (op *Operator) Reader(ctx context.Context, "),
                    "{code}"
                );
            } else if code == "Reader" {
                assert!(reader_go.contains("\ntype Reader struct {"), "{code}");
            } else if code == "Reader.Seek" {
                assert!(
                    reader_go.contains("\nfunc (r *Reader) Seek(offset int64, whence int) "),
                    "{code}"
                );
            } else if let Some((go_source, decl)) = match code {
                "Operator.Write" => Some((
                    &writer_go,
                    "func (op *Operator) Write(ctx context.Context, ",
                )),
                "Operator.Writer" => Some((
                    &writer_go,
                    "func (op *Operator) Writer(ctx context.Context, ",
                )),
                "Writer" => Some((&writer_go, "type Writer struct {")),
                "Writer.Write" => Some((&writer_go, "func (w *Writer) Write(p []byte) ")),
                "Writer.Close" => {
                    Some((&writer_go, "func (w *Writer) Close(ctx context.Context) "))
                }
                "Operator.Stat" => {
                    Some((&stat_go, "func (op *Operator) Stat(ctx context.Context, "))
                }
                "Metadata.UserMetadata" => {
                    Some((&metadata_go, "func (m *Metadata) UserMetadata() "))
                }
                "Metadata.ContentLanguage" => {
                    Some((&metadata_go, "func (m *Metadata) ContentLanguage() "))
                }
                "Operator.CopyWith" => Some((
                    &copy_go,
                    "func (op *Operator) CopyWith(ctx context.Context, ",
                )),
                "Operator.CopierWith" => Some((
                    &copier_go,
                    "func (op *Operator) CopierWith(ctx context.Context, ",
                )),
                "Copier" => Some((&copier_go, "type Copier struct {")),
                _ => None,
            } {
                assert!(go_source.contains(&format!("\n{decl}")), "{code}");
            } else if let Some(field) = code.strip_prefix("CopyOptions.") {
                assert!(!go_option_doc(&go, "Copy", field).is_empty(), "{code}");
            } else if [
                "ListWith",
                "StatWith",
                "DeleteWith",
                "DeleterWith",
                "ReadWith",
                "ReaderWith",
                "WriteWith",
                "CopyWith",
                "RenameWith",
                "RestoreWith",
            ]
            .iter()
            .any(|prefix| code.starts_with(prefix))
            {
                let name = code.split_once('(').map_or(code, |(name, _)| name);
                assert!(go.contains(&format!("\nfunc {name}(")), "{code}");
            }
        }
    }

    #[test]
    fn test_stat_checksum_docs() {
        let (c, go) = render(&core_options());
        let setter = "    pub unsafe extern \"C\" fn opendal_stat_options_set_checksum(";
        for doc in [
            paragraphs(doc_above(&c, "    ///", setter)),
            paragraphs(doc_above(&go, "//", "func StatWithChecksum(")),
        ] {
            assert_eq!(
                doc[1..=3],
                [
                    "Request full-file checksum metadata when the service can provide it.",
                    "This hint defaults to `false`. Services can ignore it or return checksum \
                     metadata by default. OpenDAL does not read object data to obtain it.",
                    "See the checksum specification.",
                ]
            );
        }
    }

    #[test]
    fn test_deleter_concurrency_docs() {
        let (c, go) = render(&core_options());
        let setter = "    pub unsafe extern \"C\" fn opendal_deleter_options_set_concurrent(";
        for doc in [
            paragraphs(doc_above(&c, "    ///", setter)),
            paragraphs(doc_above(&go, "//", "func DeleterWithConcurrent(")),
        ] {
            assert_eq!(doc[1], "Maximum number of in-flight backend tasks.");
            assert_eq!(
                doc[2],
                "Defaults to `0`. Both `0` and `1` run one backend task at a time. Each \
                 task handles an individual deletion or one batch when the service \
                 supports batching. A service can use multiple requests to process a \
                 single task."
            );
        }
    }

    #[test]
    fn test_restore_condition_docs_name_version_and_errors() {
        let (c, go) = render(&core_options());
        let setter = doc_above(
            &c,
            "    ///",
            "    pub unsafe extern \"C\" fn opendal_restore_options_set_if_not_exists(",
        );
        let option = doc_above(&go, "//", "func RestoreWithIfNotExists(");
        assert_eq!(
            paragraphs(setter)[3],
            "This option requires `version`; setting it without a version returns \
             `OPENDAL_CONFIG_INVALID`. The operation returns `OPENDAL_UNSUPPORTED` when the \
             service does not advertise `OPENDAL_CAP_RESTORE_WITH_IF_NOT_EXISTS`."
        );
        assert_eq!(
            paragraphs(option)[3],
            "This option requires `RestoreWithVersion`; setting it without a version returns \
             an `*Error` whose `Code()` is `CodeConfigInvalid`. The operation returns an `*Error` \
             whose `Code()` is `CodeUnsupported` when the service does not advertise \
             `Capability.RestoreWithIfNotExists`."
        );
    }

    #[test]
    fn test_chunk_docs_describe_conditional_stat() {
        let (c, go) = render(&core_options());
        for (prefix, go_prefix) in [("read", "Read"), ("reader", "Reader")] {
            let setter =
                format!("    pub unsafe extern \"C\" fn opendal_{prefix}_options_set_chunk(");
            let option = format!("func {go_prefix}WithChunk(");
            for (doc, hint) in [
                (
                    doc_above(&c, "    ///", &setter),
                    "content_length_hint".to_string(),
                ),
                (
                    doc_above(&go, "//", &option),
                    format!("{go_prefix}WithContentLengthHint"),
                ),
            ] {
                if prefix == "read" {
                    let expected = format!(
                        "A chunked open-ended or nonempty suffix read can stat the file to learn \
                         its length. The stat carries the requested version and conditions and \
                         requires their corresponding capabilities. A configured `{hint}` supplies \
                         the length directly. If a native suffix read cannot obtain a length, \
                         OpenDAL streams the requested suffix in a single request."
                    );
                    assert!(paragraphs(doc).contains(&expected), "{expected}");
                    continue;
                }
                let doc = doc.join(" ");
                assert!(doc.contains(&format!("unless `{hint}` is set")), "{doc}");
                assert!(doc.contains("the reader's version and conditions"), "{doc}");
                assert!(
                    doc.contains("requires their corresponding stat capabilities"),
                    "{doc}"
                );
                assert!(!doc.contains("suffix range"), "{doc}");
            }
        }
    }

    #[test]
    fn test_copy_length_hint_docs_warn_about_s3_truncation() {
        let (c, go) = render(&core_options());
        let c_doc = doc_above(
            &c,
            "    ///",
            "    pub unsafe extern \"C\" fn opendal_copy_options_set_source_content_length_hint(",
        );
        let go_doc = go_option_doc(&go, "Copy", "SourceContentLengthHint");
        let warning = "With a hint below the source length, the multipart copy can succeed with \
                       only that many bytes at the destination.";
        for (binding, doc) in [("C", c_doc), ("Go", go_doc)] {
            let doc = paragraphs(doc);
            assert!(
                doc.iter()
                    .any(|p| p.contains("on `s3`") && p.contains(warning)),
                "{binding} copy length hint docs lack the S3 truncation warning ({doc:?})"
            );
        }
    }

    #[test]
    fn test_setter_docs_state_input_lifetimes() {
        let (c, go) = render(&core_options());
        for spec in RELEASED_OPTIONS {
            let prefix = spec.core.strip_suffix("Options").unwrap();
            let c_type = format!("opendal_{}_options", heck::AsSnakeCase(prefix));
            for &(name, repr, _) in spec.fields {
                let setter_name = format!("    pub unsafe extern \"C\" fn {c_type}_set_{name}(");
                let setter = doc_above(&c, "    ///", &setter_name).join(" ");
                let go_option =
                    go_option_doc(&go, prefix, &super::super::to_pascal(name)).join(" ");
                match repr {
                    Repr::String => {
                        assert!(
                            setter.contains("copies the string before returning"),
                            "{setter}"
                        );
                        assert!(setter.contains("NULL to clear"), "{setter}");
                        let doc = if spec.core == "CopyOptions" {
                            doc_above(&go, "//", "type CopyOptions ").join(" ")
                        } else {
                            go_option
                        };
                        assert!(
                            doc.contains("An empty string is an explicit value"),
                            "{doc}"
                        );
                    }
                    Repr::Metadata => {
                        assert!(
                            setter.contains("copies the metadata before returning"),
                            "{setter}"
                        );
                        assert!(setter.contains("NULL to clear"), "{setter}");
                        let note = if spec.core == "CopyOptions" {
                            "A nil value leaves the condition unset."
                        } else {
                            "Pass nil to clear"
                        };
                        assert!(go_option.contains(note), "{go_option}");
                    }
                    Repr::MetadataPairs => {
                        assert!(
                            setter.contains("copies the array and its strings before returning"),
                            "{setter}"
                        );
                        assert!(setter.contains("NULL clears the option"), "{setter}");
                        if spec.core == "CopyOptions" {
                            assert!(
                                setter.contains("With non-NULL pairs, 0 sets an empty map."),
                                "{setter}"
                            );
                            assert!(
                                go_option.contains("A nil map leaves the option unset."),
                                "{go_option}"
                            );
                            assert!(setter.contains("Requires `replace_metadata`. The operation returns `OPENDAL_UNSUPPORTED` without `OPENDAL_CAP_COPY_WITH_USER_METADATA`, even for an empty map."), "{setter}");
                            assert!(go_option.contains("Requires `CopyOptions.ReplaceMetadata`. The operation returns an `*Error` whose `Code()` is `CodeUnsupported` without `Capability.CopyWithUserMetadata`, even for an empty map."), "{go_option}");
                            continue;
                        }
                        assert!(
                            setter.contains("A non-NULL array with a positive `len` requires `OPENDAL_CAP_WRITE_WITH_USER_METADATA`, even if all pairs are skipped."),
                            "{setter}"
                        );
                        assert!(
                            go_option.contains(
                                "A nonempty map requires `Capability.WriteWithUserMetadata`."
                            ),
                            "{go_option}"
                        );
                    }
                    Repr::DurationNanos => {
                        assert!(setter.contains("Lifetime in nanoseconds."), "{setter}");
                        assert!(
                            setter.contains("`OPENDAL_CAP_WRITE_WITH_EXPIRES`"),
                            "{setter}"
                        );
                        assert!(
                            go_option.contains("`Capability.WriteWithExpires`"),
                            "{go_option}"
                        );
                        assert!(
                            go_option.contains("nanoseconds, including zero"),
                            "{go_option}"
                        );
                    }
                    Repr::Millis => {
                        assert!(setter.contains("`OPENDAL_CONFIG_INVALID`"), "{setter}");
                        assert!(
                            go_option.contains("`t.UnixMilli()`")
                                && go_option.contains("`CodeConfigInvalid`"),
                            "{go_option}"
                        );
                    }
                    _ => {}
                }
            }
        }
    }

    #[test]
    fn test_rename_options_contract() {
        let (c, go) = render(&core_options());
        let setters: Vec<_> = c
            .lines()
            .filter_map(|line| {
                line.trim()
                    .strip_prefix("pub unsafe extern \"C\" fn opendal_rename_options_set_")
            })
            .collect();
        assert_eq!(setters, ["if_not_exists("]);
        for (binding, prefix, handle, setter, not_found, mismatch, unsupported, capability) in [
            (
                &c,
                "    ///",
                "pub struct opendal_rename_options {",
                "    pub unsafe extern \"C\" fn opendal_rename_options_set_if_not_exists(",
                "`OPENDAL_NOT_FOUND`",
                "`OPENDAL_CONDITION_NOT_MATCH`",
                "`OPENDAL_UNSUPPORTED`",
                "`OPENDAL_CAP_RENAME_WITH_IF_NOT_EXISTS`",
            ),
            (
                &go,
                "//",
                "type WithRenameFn ",
                "func RenameWithIfNotExists(",
                "an `*Error` whose `Code()` is `CodeNotFound`",
                "an `*Error` whose `Code()` is `CodeConditionNotMatch`",
                "an `*Error` whose `Code()` is `CodeUnsupported`",
                "`Capability.RenameWithIfNotExists`",
            ),
        ] {
            let docs = paragraphs(doc_above(binding, prefix.trim(), handle));
            assert_eq!(
                docs[1],
                format!(
                    "The condition checks the destination file, never the source. A missing source fails the rename with {not_found}; when a condition error applies at the same time, which error the rename returns is unspecified."
                )
            );
            assert_eq!(
                docs[2],
                "See the conditional operation specification for the complete cross-operation contract."
            );
            let docs = paragraphs(doc_above(binding, prefix, setter));
            assert_eq!(
                docs[1],
                "Rename only when no file exists at the destination path."
            );
            assert_eq!(
                docs[2],
                format!(
                    "The condition succeeds when the destination path is empty. An existing destination file fails the rename with {mismatch}."
                )
            );
            assert_eq!(
                docs[3],
                format!(
                    "The operation returns {unsupported} when the service does not advertise {capability}."
                )
            );
        }
    }

    #[test]
    fn test_go_docs_describe_zero_and_empty_values() {
        let (_, go) = render(&core_options());
        for (option, skips_zero) in [
            ("DeleterWithConcurrent", true),
            ("ReadWithConcurrent", true),
            ("ReadWithChunk", true),
            ("ReadWithContentLengthHint", false),
            ("ReadWithLimit", false),
            ("ReaderWithContentLengthHint", false),
            ("ReaderWithConcurrent", true),
            ("ReaderWithChunk", true),
            ("ReaderWithPrefetch", true),
            ("WriteWithAppend", false),
            ("WriteWithIfNotExists", false),
            ("WriteWithConcurrent", true),
            ("WriteWithChunk", true),
            ("WriteWithExpires", false),
            ("RenameWithIfNotExists", false),
            ("RestoreWithIfNotExists", false),
        ] {
            let doc = doc_above(&go, "//", &format!("func {option}(")).join(" ");
            assert_eq!(
                doc.ends_with("A value of 0 leaves it unset."),
                skips_zero,
                "{doc}"
            );
        }
        for (field, skips_zero) in [
            ("IfNotExists", false),
            ("SourceContentLengthHint", false),
            ("Concurrent", true),
            ("Chunk", true),
        ] {
            let doc = go_option_doc(&go, "Copy", field).join(" ");
            assert_eq!(
                doc.ends_with("A value of 0 leaves it unset."),
                skips_zero,
                "{doc}"
            );
        }
        let doc = doc_above(&go, "//", "func WriteWithUserMetadata(").join(" ");
        assert!(
            doc.ends_with(
                "A nil or empty map leaves metadata unset for this operation. It overrides any \
                 earlier value of this option."
            ),
            "{doc}"
        );
    }

    /// A rewrite that no longer matches core's docs fails generation, so it
    /// never goes stale silently.
    #[test]
    fn test_rewrites_must_match_core() {
        let mut parsed = core_options();
        let read = parsed.iter_mut().find(|o| o.name == "ReadOptions").unwrap();
        let limit = read
            .fields
            .iter_mut()
            .find(|field| field.name == "limit")
            .unwrap();
        for line in &mut limit.doc {
            *line = line.replace("copies at most", "copies up to");
        }
        let err = build(&parsed, &names()).err().unwrap().to_string();
        assert!(
            err.starts_with("core ReadOptions docs no longer contain"),
            "{err}"
        );
        assert!(err.contains("Writer::copy_from_options"), "{err}");

        let mut parsed = core_options();
        let reader = parsed
            .iter_mut()
            .find(|o| o.name == "ReaderOptions")
            .unwrap();
        let chunk = reader
            .fields
            .iter_mut()
            .find(|f| f.name == "chunk")
            .unwrap();
        for line in &mut chunk.doc {
            *line = line.replace("the same length lookup rules", "the same stat rules");
        }
        let err = build(&parsed, &names()).err().unwrap().to_string();
        assert!(
            err.starts_with(
                "core ReaderOptions docs no longer contain `Open-ended and suffix ranges"
            ),
            "{err}"
        );

        let mut parsed = core_options();
        let write = parsed
            .iter_mut()
            .find(|o| o.name == "WriteOptions")
            .unwrap();
        let metadata = write
            .fields
            .iter_mut()
            .find(|f| f.name == "user_metadata")
            .unwrap();
        for line in &mut metadata.doc {
            *line = line.replace("A later stat returns", "A later stat can return");
        }
        let err = build(&parsed, &names()).err().unwrap().to_string();
        assert!(
            err.starts_with("core WriteOptions docs no longer contain `A later stat returns"),
            "{err}"
        );

        let mut parsed = core_options();
        let copy = parsed.iter_mut().find(|o| o.name == "CopyOptions").unwrap();
        let concurrent = copy
            .fields
            .iter_mut()
            .find(|f| f.name == "concurrent")
            .unwrap();
        for line in &mut concurrent.doc {
            *line = line.replace("for this copier", "for this copy");
        }
        let err = build(&parsed, &names()).err().unwrap().to_string();
        assert_eq!(
            err,
            "core CopyOptions docs no longer contain `Sets concurrent copy operations for this \
             copier.`; review its C and Go rewrite"
        );
    }

    /// C and Go render the docs of `spec` for a range, so a rewrite that
    /// matches only core's `range` doc changes nothing and fails.
    #[test]
    fn test_rewrites_skip_the_range_doc() {
        let parsed = core_options();
        let core = parsed.iter().find(|o| o.name == "ReadOptions").unwrap();
        assert!(
            core.fields.iter().any(
                |f| f.name == "range" && f.doc.join(" ").contains("`BytesRange::suffix(1024)`")
            )
        );
        let read = spec("ReadOptions");
        let spec = OptionsSpec {
            core: "ReadOptions",
            fields: read.fields,
            binding_note: None,
            docs: read.docs,
            rewrites: &[Rewrite {
                core: "`BytesRange::suffix(1024)`",
                c: "a suffix",
                go: "a suffix",
            }],
        };
        let err = options_model(core, &spec, &names()).err().unwrap();
        assert_eq!(
            err.to_string(),
            "core ReadOptions docs no longer contain ``BytesRange::suffix(1024)``; review its C \
             and Go rewrite"
        );
    }

    /// A wrapped line never ends inside a code span, so each span stays on one
    /// doc line.
    #[test]
    fn test_wrap_keeps_code_spans_whole() {
        let text = format!("{}`a b c d e f g h i j` end", "word ".repeat(14));
        let lines = wrap(&text);
        assert_eq!(
            lines,
            [
                "word ".repeat(14).trim_end().to_owned(),
                "`a b c d e f g h i j` end".to_owned()
            ]
        );
        for line in &lines {
            assert!(line.len() <= 80, "{line}");
        }
    }

    /// The docs that replace core's must belong to a released field, and a
    /// range needs its `offset` and `length` docs.
    #[test]
    fn test_own_docs_must_fit_the_fields() {
        let parsed = core_options();
        let core = parsed.iter().find(|o| o.name == "ReadOptions").unwrap();
        let read = spec("ReadOptions");
        let model = |docs| {
            let spec = OptionsSpec {
                core: "ReadOptions",
                fields: read.fields,
                binding_note: None,
                docs,
                rewrites: read.rewrites,
            };
            options_model(core, &spec, &names())
                .err()
                .unwrap()
                .to_string()
        };
        assert_eq!(
            model(&[("checksum", &["Unused."])]),
            "`ReadOptions` has a doc for `checksum`, which it does not release"
        );
        assert_eq!(
            model(&[("offset", &["Offset."])]),
            "core ReadOptions `range` needs docs for `offset` and `length`"
        );
    }

    /// Go doc comments know only `# Heading`, so `go doc` and pkg.go.dev show
    /// a `###` heading as paragraph text unless Go writes it with one `#`.
    #[test]
    fn test_binding_doc_writes_go_headings_with_one_hash() {
        let lines = [
            "# Groups",
            "",
            "## Behavior",
            "",
            "### Capability",
            "",
            "Text ### stays.",
        ]
        .map(String::from);
        let spec = spec("WriteOptions");
        assert_eq!(binding_doc(&lines, spec, &names(), Lang::C), lines);
        assert_eq!(
            binding_doc(&lines, spec, &names(), Lang::Go),
            [
                "# Groups",
                "",
                "# Behavior",
                "",
                "# Capability",
                "",
                "Text ### stays."
            ]
        );
    }

    /// Free the C handle if any string or metadata pair is invalid.
    #[test]
    fn test_go_options_free_handle_on_error() {
        let parsed = core_options();
        let core = parsed.iter().find(|o| o.name == "WriteOptions").unwrap();
        let spec = OptionsSpec {
            core: "WriteOptions",
            fields: &[
                ("content_language", Repr::String, "contentLanguage"),
                ("user_metadata", Repr::MetadataPairs, "userMetadata"),
            ],
            binding_note: None,
            docs: &[],
            rewrites: &[],
        };
        let model = options_model(core, &spec, &names()).unwrap();
        let go = Environment::new()
            .render_str(
                &include_str!("options_go.j2").replace("\r\n", "\n"),
                render_context(&[model]),
            )
            .unwrap();
        assert_eq!(
            go.matches("cWriteOptionsFree(cOpts)\n\t\t\treturn nil, err")
                .count(),
            1,
            "{go}"
        );
        assert_eq!(
            go.matches("cWriteOptionsFree(cOpts)\n\t\t\t\treturn nil, err")
                .count(),
            2,
            "{go}"
        );
    }

    #[test]
    fn test_binding_doc_drops_rust_only_text() {
        let lines = [
            "Set `chunk`.",
            "`Some(0)` has the same behavior as `None`.",
            "",
            "Refer to the [performance guide](https://github.com/apache/opendal/tree/main/rust/core/src/docs/performance)",
            "for more details.",
            "",
            "Refer to the [performance guide](https://github.com/apache/opendal/tree/main/rust/core/src/docs/performance)",
            "for even more details.",
            "",
            "A read with a zero limit or an empty range validates the options.",
        ]
        .map(String::from);
        let spec = spec("ReadOptions");
        assert_eq!(
            binding_doc(&lines, spec, &names(), Lang::C),
            [
                "Set `chunk`.",
                "`0` has the same behavior as leaving it unset.",
                "",
                // C wraps the line that `opendal.h` would show too wide.
                "Refer to the [performance",
                "guide](https://github.com/apache/opendal/tree/main/rust/core/src/docs/performance)",
                "for even more details.",
                "",
                "A read with a zero limit or an empty range validates the options.",
            ]
        );
        assert_eq!(
            binding_doc(&lines, spec, &names(), Lang::Go),
            [
                "Set `ReadWithChunk`.",
                "`0` has the same behavior as leaving it unset.",
                "",
                "Refer to the [performance guide](https://github.com/apache/opendal/tree/main/rust/core/src/docs/performance)",
                "for even more details.",
                "",
                "A read with a zero limit or an empty range validates the options.",
            ]
        );
    }

    /// cbindgen lays a prototype out one parameter per line when a line of
    /// its doc comment is wider than 100 columns, so every C doc that
    /// `opendal.h` shows fits after its ` * `.
    #[test]
    fn test_c_docs_fit_the_header_line() {
        let (c, _) = render(&core_options());
        for line in c.lines() {
            let Some(doc) = line.trim_start().strip_prefix("///") else {
                continue;
            };
            let doc = doc.strip_prefix(' ').unwrap_or(doc);
            assert!(doc.len() + 3 <= 100, "{doc}");
        }
    }

    #[test]
    fn test_c_docs_cannot_close_the_header_comment() {
        let mut parsed = core_options();
        let stat = parsed.iter_mut().find(|o| o.name == "StatOptions").unwrap();
        stat.fields[0].doc.push("Matches `a/*/b` paths.".to_owned());
        let err = build(&parsed, &names()).err().unwrap().to_string();
        assert!(err.contains("would break a C comment"), "{err}");
    }

    #[test]
    fn test_unreleased_core_fields_do_not_change_generated_options() {
        let mut parsed = core_options();
        let before = render(&parsed);
        let write = parsed
            .iter_mut()
            .find(|o| o.name == "WriteOptions")
            .unwrap();
        let mut field = write.fields[0].clone();
        field.name = "new_core_field".to_owned();
        write.fields.push(field);
        assert_eq!(render(&parsed), before);
    }

    #[test]
    fn test_released_fields_must_stay_in_core() {
        for (core, name) in [
            ("ListOptions", "start_after"),
            ("ListOptions", "glob"),
            ("StatOptions", "if_modified_since"),
            ("StatOptions", "if_version_match"),
            ("StatOptions", "if_version_not_match"),
            ("StatOptions", "checksum"),
            ("DeleteOptions", "recursive"),
            ("DeleteOptions", "if_not_changed"),
            ("DeleterOptions", "concurrent"),
            ("ReadOptions", "range"),
            ("ReadOptions", "limit"),
            ("ReadOptions", "if_version_match"),
            ("ReadOptions", "if_version_not_match"),
            ("ReadOptions", "content_length_hint"),
            ("ReaderOptions", "if_none_match"),
            ("ReaderOptions", "prefetch"),
            ("WriteOptions", "if_not_exists"),
            ("WriteOptions", "user_metadata"),
            ("WriteOptions", "expires"),
            ("WriteOptions", "content_language"),
            ("WriteOptions", "if_version_match"),
            ("WriteOptions", "if_version_not_match"),
            ("WriteOptions", "if_not_changed"),
            ("CopyOptions", "if_not_changed"),
            ("CopyOptions", "source_version"),
            ("CopyOptions", "source_content_length_hint"),
            ("CopyOptions", "content_disposition"),
            ("CopyOptions", "content_encoding"),
            ("CopyOptions", "cache_control"),
            ("RenameOptions", "if_not_exists"),
            ("RestoreOptions", "version"),
            ("RestoreOptions", "if_not_exists"),
        ] {
            let mut parsed = core_options();
            let options = parsed.iter_mut().find(|o| o.name == core).unwrap();
            options.fields.retain(|f| f.name != name);
            let err = build(&parsed, &names()).err().unwrap().to_string();
            assert!(
                err.contains(&format!("missing released C field `{name}`")),
                "{err}"
            );
        }

        // Any kind change fails, including one to another kind that C can
        // encode, so the `start_after` setter never silently takes a `bool`.
        for (core, name, kind, message) in [
            (
                "ListOptions",
                "limit",
                OptionKind::Usize,
                "`limit` has kind Usize",
            ),
            (
                "ListOptions",
                "start_after",
                OptionKind::Bool,
                "`start_after` has kind Bool",
            ),
            (
                "ListOptions",
                "glob",
                OptionKind::Bool,
                "`glob` has kind Bool",
            ),
            (
                "StatOptions",
                "checksum",
                OptionKind::OptionString,
                "`checksum` has kind OptionString",
            ),
            (
                "StatOptions",
                "version",
                OptionKind::Bool,
                "`version` has kind Bool",
            ),
            (
                "StatOptions",
                "if_unmodified_since",
                OptionKind::OptionString,
                "`if_unmodified_since` has kind OptionString",
            ),
            (
                "DeleteOptions",
                "version",
                OptionKind::OptionUsize,
                "`version` has kind OptionUsize",
            ),
            (
                "DeleteOptions",
                "recursive",
                OptionKind::OptionString,
                "`recursive` has kind OptionString",
            ),
            (
                "ReadOptions",
                "range",
                OptionKind::OptionU64,
                "`range` has kind OptionU64",
            ),
            (
                "ReadOptions",
                "concurrent",
                OptionKind::OptionUsize,
                "`concurrent` has kind OptionUsize",
            ),
            (
                "ReadOptions",
                "chunk",
                OptionKind::Usize,
                "`chunk` has kind Usize",
            ),
            (
                "ReadOptions",
                "content_length_hint",
                OptionKind::OptionUsize,
                "`content_length_hint` has kind OptionUsize",
            ),
            (
                "ReaderOptions",
                "if_match",
                OptionKind::Bool,
                "`if_match` has kind Bool",
            ),
            (
                "ReaderOptions",
                "if_modified_since",
                OptionKind::OptionString,
                "`if_modified_since` has kind OptionString",
            ),
            (
                "ReaderOptions",
                "content_length_hint",
                OptionKind::OptionUsize,
                "`content_length_hint` has kind OptionUsize",
            ),
            (
                "ReaderOptions",
                "concurrent",
                OptionKind::OptionUsize,
                "`concurrent` has kind OptionUsize",
            ),
            (
                "ReaderOptions",
                "chunk",
                OptionKind::OptionU64,
                "`chunk` has kind OptionU64",
            ),
            (
                "ReaderOptions",
                "prefetch",
                OptionKind::OptionUsize,
                "`prefetch` has kind OptionUsize",
            ),
            (
                "WriteOptions",
                "append",
                OptionKind::OptionString,
                "`append` has kind OptionString",
            ),
            (
                "WriteOptions",
                "content_encoding",
                OptionKind::OptionStringMap,
                "`content_encoding` has kind OptionStringMap",
            ),
            (
                "WriteOptions",
                "content_language",
                OptionKind::OptionStringMap,
                "`content_language` has kind OptionStringMap",
            ),
            (
                "WriteOptions",
                "concurrent",
                OptionKind::OptionUsize,
                "`concurrent` has kind OptionUsize",
            ),
            (
                "WriteOptions",
                "chunk",
                OptionKind::OptionU64,
                "`chunk` has kind OptionU64",
            ),
            (
                "WriteOptions",
                "expires",
                OptionKind::OptionU64,
                "`expires` has kind OptionU64",
            ),
            (
                "WriteOptions",
                "user_metadata",
                OptionKind::OptionString,
                "`user_metadata` has kind OptionString",
            ),
            (
                "CopyOptions",
                "if_not_exists",
                OptionKind::OptionString,
                "`if_not_exists` has kind OptionString",
            ),
            (
                "CopyOptions",
                "if_match",
                OptionKind::Bool,
                "`if_match` has kind Bool",
            ),
            (
                "CopyOptions",
                "source_version",
                OptionKind::OptionStringMap,
                "`source_version` has kind OptionStringMap",
            ),
            (
                "CopyOptions",
                "source_content_length_hint",
                OptionKind::OptionUsize,
                "`source_content_length_hint` has kind OptionUsize",
            ),
            (
                "CopyOptions",
                "content_disposition",
                OptionKind::OptionStringMap,
                "`content_disposition` has kind OptionStringMap",
            ),
            (
                "CopyOptions",
                "content_encoding",
                OptionKind::OptionStringMap,
                "`content_encoding` has kind OptionStringMap",
            ),
            (
                "CopyOptions",
                "cache_control",
                OptionKind::OptionStringMap,
                "`cache_control` has kind OptionStringMap",
            ),
            (
                "CopyOptions",
                "concurrent",
                OptionKind::OptionUsize,
                "`concurrent` has kind OptionUsize",
            ),
            (
                "CopyOptions",
                "chunk",
                OptionKind::Usize,
                "`chunk` has kind Usize",
            ),
        ] {
            let mut parsed = core_options();
            let options = parsed.iter_mut().find(|o| o.name == core).unwrap();
            options
                .fields
                .iter_mut()
                .find(|f| f.name == name)
                .unwrap()
                .kind = kind;
            let err = build(&parsed, &names()).err().unwrap().to_string();
            assert!(err.contains(message), "{err}");
        }
    }
}
