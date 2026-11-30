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
//! Released option structs are C ABI: `opendal.h` fixes their member order
//! and types, and C and Zig callers may read or set members directly.
//! [`RELEASED_OPTIONS`] records that surface. Docs come from the core doc
//! comments, plus how C and Go encode an unset option and who owns a string.
//! Core fields it does not list keep their core default in the conversion and
//! stay out of C and Go.
//!
//! C and Go release `ListOptions`, `StatOptions`, `DeleteOptions`,
//! `ReadOptions`, `ReaderOptions`, `WriteOptions`, and `CopyOptions`, and no
//! other core option struct.

use std::collections::BTreeMap;
use std::path::Path;

use anyhow::{Context, Result, bail};
use minijinja::value::Serde;
use minijinja::{Environment, context};
use serde::Serialize;

use crate::generate::capability::{self, CapabilityField};
use crate::generate::core_options::{self, OptionField, OptionKind, OptionsStruct};
use crate::generate::rustdoc::rewrite_code_spans;

/// How a released C struct stores one core field, and how Go fills it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Repr {
    /// `bool`. Go always calls the setter.
    Bool,
    /// `Option<usize>` as `usize`, where `0` means unset. Go skips `0`.
    UsizeZeroUnset,
    /// `Option<String>` as a `char *` that the setter copies and `_free`
    /// releases. Go passes any string the caller set, including an empty one.
    OwnedString,
    /// `Option<String>` stored in C as for `OwnedString`. Go also passes any
    /// string the caller set, and returns the bytes it passed so that the
    /// caller keeps them alive until the operation returns.
    OwnedStringKeepAlive,
    /// `Option<String>` as a `const char *` that the setter stores without
    /// copying, so the string must outlive the operation, and `_free` leaves
    /// it alone. Go skips an empty string and returns the bytes it passed so
    /// that the caller keeps them alive until the operation returns.
    BorrowedString,
    /// `Option<Timestamp>` as a `has_<name>` `bool` followed by `<name>`, an
    /// `i64` of milliseconds since the Unix epoch. The setter sets both, and
    /// the conversion fails with `ConfigInvalid` when the value is out of
    /// range. Go skips a nil time and passes `UnixMilli()`.
    FlaggedMillis,
    /// `usize` as `usize`, whose default is `0`, which the C docs state. Go
    /// skips `0`.
    Usize,
    /// `Option<usize>` as a `has_<name>` `bool` followed by `<name>`, a
    /// `usize`. The setter sets both. Go skips `0`, so it cannot set `0`.
    FlaggedUsize,
    /// `Option<u64>` as a `has_<name>` `bool` followed by `<name>`, a `u64`.
    /// The setter sets both. Go passes any value that the caller set,
    /// including `0`.
    FlaggedU64,
    /// `BytesRange` as an `offset` `u64`, a `has_length` `bool`, and a
    /// `length` `u64`. `_set_range` sets all three, and `_set_range_from`
    /// sets `offset` and clears the length. Go has an option for each setter
    /// and calls the setter of the last one the caller passed. Only a field
    /// named `range` takes it.
    Range,
    /// `Option<HashMap<String, String>>` as `<name>`, a pointer to an array
    /// of `opendal_<base>_<name>_pair`, followed by `<name>_len`, its length.
    /// The setter stores both without copying, and `_free` leaves the pairs
    /// alone. The conversion skips a pair whose key or value is NULL, lets a
    /// later pair replace an earlier one with the same key, and leaves the
    /// option unset for NULL or a length of `0`. Go skips an empty map, and
    /// returns the pairs and bytes it passed so that the caller keeps them
    /// alive until the operation returns.
    BorrowedPairs,
}

impl Repr {
    /// The core field shape this representation carries.
    fn kind(self) -> OptionKind {
        match self {
            Repr::Bool => OptionKind::Bool,
            Repr::UsizeZeroUnset | Repr::FlaggedUsize => OptionKind::OptionUsize,
            Repr::OwnedString | Repr::OwnedStringKeepAlive | Repr::BorrowedString => {
                OptionKind::OptionString
            }
            Repr::FlaggedMillis => OptionKind::OptionTimestamp,
            Repr::Usize => OptionKind::Usize,
            Repr::FlaggedU64 => OptionKind::OptionU64,
            Repr::Range => OptionKind::BytesRange,
            Repr::BorrowedPairs => OptionKind::OptionStringMap,
        }
    }

    /// Whether C stores the field as a `has_<name>` flag and a value.
    fn flagged(self) -> bool {
        matches!(
            self,
            Repr::FlaggedMillis | Repr::FlaggedUsize | Repr::FlaggedU64
        )
    }
}

/// One released C option struct and the Go options that fill them.
struct OptionsSpec {
    /// Core struct name, e.g. `ListOptions`.
    core: &'static str,
    /// Released core fields in C member order, each with its representation
    /// and the parameter name of its released Go option.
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

/// The released C option structs. cbindgen writes their functions in this
/// order, before those of `opendal_operator_options` in `types.rs`.
const RELEASED_OPTIONS: &[OptionsSpec] = &[
    OptionsSpec {
        core: "ListOptions",
        fields: &[
            ("recursive", Repr::Bool, "recursive"),
            ("limit", Repr::UsizeZeroUnset, "limit"),
            ("start_after", Repr::OwnedString, "startAfter"),
            ("versions", Repr::Bool, "versions"),
            ("deleted", Repr::Bool, "deleted"),
        ],
        binding_note: None,
        docs: &[],
        rewrites: &[],
    },
    OptionsSpec {
        core: "StatOptions",
        fields: &[
            ("version", Repr::BorrowedString, "version"),
            ("if_match", Repr::BorrowedString, "ifMatch"),
            ("if_none_match", Repr::BorrowedString, "ifNoneMatch"),
            ("if_modified_since", Repr::FlaggedMillis, "t"),
            ("if_unmodified_since", Repr::FlaggedMillis, "t"),
            ("override_content_type", Repr::BorrowedString, "contentType"),
            (
                "override_cache_control",
                Repr::BorrowedString,
                "cacheControl",
            ),
            (
                "override_content_disposition",
                Repr::BorrowedString,
                "contentDisposition",
            ),
        ],
        binding_note: None,
        docs: &[],
        rewrites: &[],
    },
    OptionsSpec {
        core: "DeleteOptions",
        fields: &[
            ("version", Repr::OwnedStringKeepAlive, "version"),
            ("recursive", Repr::Bool, "recursive"),
        ],
        // Core's struct doc is about delete conditions, which C and Go do not
        // expose yet.
        binding_note: Some(
            "{binding} exposes only `version` and `recursive`, and neither is a condition, \
             so the conditions below cannot be used from {binding} yet. Selecting a version \
             with `version` fails with [`crate::ErrorKind::Unsupported`] when \
             [`crate::Capability::delete_with_version`] is false, even if the path is missing.",
        ),
        docs: &[],
        rewrites: &[],
    },
    OptionsSpec {
        core: "ReadOptions",
        fields: &[
            ("range", Repr::Range, "offset"),
            ("version", Repr::BorrowedString, "version"),
            ("if_match", Repr::BorrowedString, "ifMatch"),
            ("if_none_match", Repr::BorrowedString, "ifNoneMatch"),
            ("if_modified_since", Repr::FlaggedMillis, "t"),
            ("if_unmodified_since", Repr::FlaggedMillis, "t"),
            ("concurrent", Repr::Usize, "concurrent"),
            ("chunk", Repr::FlaggedUsize, "chunk"),
            ("gap", Repr::FlaggedUsize, "gap"),
            ("content_length_hint", Repr::FlaggedU64, "length"),
            ("override_content_type", Repr::BorrowedString, "contentType"),
            (
                "override_cache_control",
                Repr::BorrowedString,
                "cacheControl",
            ),
            (
                "override_content_disposition",
                Repr::BorrowedString,
                "contentDisposition",
            ),
        ],
        binding_note: None,
        // Core documents `range` in Rust range syntax, and `gap` as how
        // `Reader::fetch` merges ranges, which C and Go do not expose.
        docs: &[
            (
                "offset",
                &[
                    "Read from this byte offset instead of from the start of the file.",
                    "",
                    "An offset at or beyond the end of the file can return an empty buffer or",
                    "fail the read, depending on the service and on `chunk`.",
                ],
            ),
            (
                "length",
                &[
                    "Read this many bytes from `offset`.",
                    "",
                    "A `length` of `0` validates the other options, then returns an empty",
                    "buffer without accessing storage. When `length` is positive, a file that",
                    "ends before `offset` plus `length` fails the read.",
                ],
            ),
            (
                "gap",
                &[
                    "A read selects one byte range, so `gap`, which merges nearby ranges, has",
                    "no effect.",
                ],
            ),
        ],
        // C and Go do not expose `limit` yet, and have no suffix range.
        rewrites: &[
            Rewrite {
                core: "A read with a zero limit or an empty range validates",
                c: "A read with an empty range, such as one that\n\
                    `opendal_read_options_set_range(opts, offset, 0)` sets, validates",
                go: "A read with an empty range, such as one that\n`ReadWithRange(offset, 0)` sets, \
                     validates",
            },
            Rewrite {
                core: "and an open-ended or nonempty suffix range first",
                c: "and an open-ended range, such as no range or one that\n\
                    `opendal_read_options_set_range_from()` sets, first",
                go: "and an open-ended range, such as no range or one that\n\
                     `ReadWithRangeFrom` sets, first",
            },
        ],
    },
    OptionsSpec {
        core: "ReaderOptions",
        fields: &[
            ("version", Repr::BorrowedString, "version"),
            ("if_match", Repr::BorrowedString, "ifMatch"),
            ("if_none_match", Repr::BorrowedString, "ifNoneMatch"),
            ("if_modified_since", Repr::FlaggedMillis, "t"),
            ("if_unmodified_since", Repr::FlaggedMillis, "t"),
            ("content_length_hint", Repr::FlaggedU64, "length"),
            ("concurrent", Repr::Usize, "concurrent"),
            ("chunk", Repr::FlaggedUsize, "chunk"),
            ("gap", Repr::FlaggedUsize, "gap"),
            ("prefetch", Repr::Usize, "prefetch"),
        ],
        binding_note: None,
        // Core documents `gap` as how `Reader::fetch` merges ranges, which C
        // and Go do not expose.
        docs: &[(
            "gap",
            &[
                "The reader reads the whole file as one range, so `gap`, which merges nearby",
                "ranges, has no effect.",
            ],
        )],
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
                core: "A read with a positive `chunk` and an open-ended or suffix range first\n\
                       stats the file to learn its length, unless `content_length_hint` is set\n\
                       or an earlier read from this reader observed the length. Unlike with\n\
                       [`ReadOptions::chunk`], an empty suffix range also stats the file.",
                c: "`opendal_operator_reader_with()` with a positive `chunk` first stats the file\n\
                    to learn its length, unless `content_length_hint` is set.",
                go: "`Operator.Reader` with a positive `chunk` first stats the file to learn its\n\
                     length, unless `content_length_hint` is set.",
            },
            Rewrite {
                core: "`if_modified_since`; otherwise the read returns",
                c: "`if_modified_since`; otherwise `opendal_operator_reader_with()` returns",
                go: "`if_modified_since`; otherwise `Operator.Reader` returns",
            },
        ],
    },
    OptionsSpec {
        core: "WriteOptions",
        fields: &[
            ("append", Repr::Bool, "append"),
            ("cache_control", Repr::BorrowedString, "cacheControl"),
            ("content_type", Repr::BorrowedString, "contentType"),
            (
                "content_disposition",
                Repr::BorrowedString,
                "contentDisposition",
            ),
            ("content_encoding", Repr::BorrowedString, "contentEncoding"),
            ("if_match", Repr::BorrowedString, "ifMatch"),
            ("if_none_match", Repr::BorrowedString, "ifNoneMatch"),
            ("if_not_exists", Repr::Bool, "ifNotExists"),
            ("concurrent", Repr::Usize, "concurrent"),
            ("chunk", Repr::FlaggedUsize, "chunk"),
            ("user_metadata", Repr::BorrowedPairs, "userMetadata"),
        ],
        binding_note: None,
        docs: &[],
        // C and Go write through `opendal_operator_write_with()` and
        // `Operator.Write`, or through a writer, and have no
        // `if_not_changed`, `if_version_match`, or reader metadata. Each
        // rewrite starts its own line, so it wraps as the lines around it.
        rewrites: &[
            Rewrite {
                core: " Creating a writer does not access storage, so\n\
                       depending on the service, a check against the stored file fails while\n\
                       writing or when closing the writer. Combining `if_not_changed` with a\n\
                       conflicting `if_match` or `if_version_match` fails before the writer\n\
                       exists, without accessing storage.",
                c: "\n`opendal_operator_writer_with()` does not access storage, so depending on the\n\
                    service, a check against the stored file fails `opendal_writer_write()` or\n\
                    `opendal_writer_close()` on the returned writer.",
                go: "\n`Operator.Writer` does not access storage, so depending on the service, a\n\
                     check against the stored file fails `Writer.Write` or `Writer.Close` on the\n\
                     returned `Writer`.",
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
            ("if_match", Repr::BorrowedString, "ifMatch"),
            ("source_version", Repr::BorrowedString, "sourceVersion"),
            ("source_content_length_hint", Repr::FlaggedU64, "length"),
            ("concurrent", Repr::Usize, "concurrent"),
            ("chunk", Repr::FlaggedUsize, "chunk"),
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
                go: "Sets concurrent copy operations for `Operator.Copy` and for the `Copier`\n\
                     from `Operator.Copier`.",
            },
        ],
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
    /// Whether `_free` releases strings that the setters copied.
    owns_strings: bool,
    /// Whether the conversion can fail, so it returns `opendal::Result`.
    fallible: bool,
    /// Go operation prefix, e.g. `List` in `ListWithLimit`.
    go_prefix: &'static str,
    go_fn_doc: Vec<String>,
    /// Go private options struct, e.g. `listOptions`.
    go_private: String,
    /// Whether Go returns the bytes it passed to C so that the caller keeps
    /// them alive.
    go_keep_alive: bool,
    /// Whether the C options borrow those bytes.
    go_borrows: bool,
    /// Lines of the Go private options struct, padded as gofmt aligns them.
    go_struct: Vec<String>,
    /// Go type of the memory that Go keeps alive: `[][]byte`, or the struct
    /// that `go_keep_alive_struct` defines when the C options borrow pairs.
    go_keep_alive_type: String,
    /// Lines of that struct, padded as gofmt aligns them, or empty.
    go_keep_alive_struct: Vec<String>,
    fields: Vec<FieldModel>,
    /// Conversion struct literal lines in core order, defaults included,
    /// indented relative to the struct literal fields.
    conversion: Vec<String>,
}

#[derive(Serialize)]
struct FieldModel {
    /// Core field name, which is also the C setter suffix.
    name: &'static str,
    repr: Repr,
    /// The C members that store this field, in order.
    members: Vec<MemberModel>,
    /// Type of the C setter parameter.
    c_param_type: &'static str,
    setter_doc: Vec<String>,
    /// Doc of `_set_range_from`, the second setter of a `Repr::Range` field.
    range_from_setter_doc: Vec<String>,
    /// Go option function, e.g. `ListWithLimit`.
    go_option: String,
    /// Parameter of `go_option`, e.g. `startAfter`.
    go_param: &'static str,
    /// Type of `go_param`.
    go_param_type: &'static str,
    /// Field of the Go private options struct, e.g. `startAfter`.
    go_field: String,
    /// FFI variable of the C setter, e.g. `ffiListOptionsSetLimit`.
    go_ffi: String,
    /// Go type of the value that a direct FFI setter takes.
    go_ffi_type: &'static str,
    go_doc: Vec<String>,
    /// Doc of `<go_option>From`, the second Go option of a `Repr::Range`
    /// field.
    range_from_go_doc: Vec<String>,
    /// C and Go pair types of a `Repr::BorrowedPairs` field, e.g.
    /// `opendal_write_user_metadata_pair` and `opendalWriteUserMetadataPair`.
    pair_c_type: String,
    pair_go_type: String,
}

#[derive(Serialize)]
struct MemberModel {
    name: String,
    c_type: String,
    c_default: &'static str,
    doc: Vec<String>,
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
            capability::parse(&workspace_dir.join("core/core/src/types/capability.rs"))?;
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

pub(super) fn generate(workspace_dir: &Path) -> Result<()> {
    let source = workspace_dir.join("core/core/src/types/options.rs");
    let names = Names::parse(workspace_dir)?;
    let models = build(&core_options::parse(&source)?, &names)?;

    let mut env = Environment::new();
    env.add_template("options_rs", include_str!("options_rs.j2"))?;
    env.add_template("options_go", include_str!("options_go.j2"))?;
    let context = render_context(&models);
    let outputs = [
        ("options_rs", "bindings/c/src/options.rs"),
        ("options_go", "bindings/go/options.go"),
    ];
    for (template, relative) in outputs {
        let rendered = env.get_template(template)?.render(&context)?;
        let path = workspace_dir.join(relative);
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(path, format!("{rendered}\n"))?;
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
    let mut go_imports = vec!["context"];
    if has(Repr::OwnedString) || has(Repr::BorrowedPairs) {
        go_imports.push("runtime");
    }
    if has(Repr::FlaggedMillis) {
        go_imports.push("time");
    }
    let pair_types: Vec<String> = models
        .iter()
        .flat_map(|model| &model.fields)
        .filter(|f| f.repr == Repr::BorrowedPairs)
        .map(|f| f.pair_c_type.clone())
        .collect();
    context! {
        options => Serde(models),
        pair_types => pair_types,
        uses_optional_timestamp => has(Repr::FlaggedMillis),
        uses_bytes_range => has(Repr::Range),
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
    let mut go_struct: Vec<(String, &str)> = Vec::new();
    for &(name, repr, go_param) in spec.fields {
        let core_field = core_field(core, name, repr)?;
        let pascal = super::to_pascal(name);
        let go_option = format!("{go_prefix}With{pascal}");
        let go_field = super::lower_first(&pascal);
        let go_ffi = format!("ffi{go_prefix}OptionsSet{pascal}");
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
                    ("hasRange", "bool"),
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
        let go_doc = binding_doc(&doc, spec, names, Lang::Go);
        let (pair_c_type, pair_go_type) = match repr {
            Repr::BorrowedPairs => (
                format!("opendal_{base}_{name}_pair"),
                format!("opendal{go_prefix}{pascal}Pair"),
            ),
            _ => (String::new(), String::new()),
        };
        // Core options have no C or Go encoding of "unset" or of string
        // ownership, so the binding states its own.
        let setter = format!("{c_name}_set_{name}()");
        let pairs_rule = "A pair whose `key` or `value` is NULL is skipped, and a later pair \
                          replaces an earlier pair with the same key.";
        let (c_type, c_default, c_note, setter_note, c_param) = match repr {
            Repr::Bool => ("bool", "false", None, None, "The value to set."),
            Repr::UsizeZeroUnset => (
                "usize",
                "0",
                Some("`0` means unset.".to_owned()),
                None,
                "The value to set; `0` unsets it.",
            ),
            Repr::OwnedString | Repr::OwnedStringKeepAlive => (
                "*mut c_char",
                "std::ptr::null_mut()",
                Some(format!(
                    "NULL means unset. `{setter}` stores a copy of the string, and \
                     `{c_name}_free()` frees it."
                )),
                None,
                "The string to copy; NULL unsets it.",
            ),
            Repr::BorrowedString => (
                "*const c_char",
                "std::ptr::null()",
                Some(format!(
                    "NULL means unset. A non-NULL value must point to a readable, \
                     nul-terminated UTF-8 string. `{setter}` stores this pointer without \
                     copying the string, and `{c_name}_free()` does not free it, so the \
                     string must stay valid until the function that takes these options \
                     returns."
                )),
                Some(format!(
                    "A non-NULL `{name}` must point to a readable, nul-terminated UTF-8 \
                     string. The setter stores it without copying it, so the string must stay \
                     valid until a function that takes `opts`, such as \
                     `opendal_operator_{base}_with()`, returns."
                )),
                "The string to borrow; NULL unsets it.",
            ),
            Repr::FlaggedMillis => (
                "i64",
                "0",
                Some(format!(
                    "Milliseconds since the Unix epoch. `has_{name}` controls whether this \
                     value applies. When it applies, a value out of range fails the \
                     operation with `OPENDAL_CONFIG_INVALID`."
                )),
                Some(format!(
                    "The setter also sets `has_{name}`. A value out of range fails the \
                     operation with `OPENDAL_CONFIG_INVALID`."
                )),
                "Milliseconds since the Unix epoch.",
            ),
            Repr::Usize => (
                "usize",
                "0",
                Some("`0` is the default.".to_owned()),
                None,
                "The value to set; `0` is the default.",
            ),
            Repr::FlaggedUsize | Repr::FlaggedU64 => (
                if repr == Repr::FlaggedUsize {
                    "usize"
                } else {
                    "u64"
                },
                "0",
                Some(format!("`has_{name}` controls whether this value applies.")),
                Some(format!("The setter also sets `has_{name}`.")),
                "The value to set.",
            ),
            Repr::BorrowedPairs => (
                "",
                "std::ptr::null()",
                Some(format!(
                    "NULL or a `{name}_len` of `0` means unset. `{setter}` stores this pointer \
                     without copying the pairs or their strings, and `{c_name}_free()` does \
                     not free them, so they must stay valid until the function that takes \
                     these options returns. {pairs_rule}"
                )),
                Some(format!(
                    "The setter stores `pairs` without copying the pairs or their strings, so \
                     they must stay valid until a function that takes `opts`, such as \
                     `opendal_operator_{base}_with()`, returns. {pairs_rule}"
                )),
                "",
            ),
            Repr::Range => unreachable!("handled above"),
        };
        let c_type = match repr {
            Repr::BorrowedPairs => format!("*const {pair_c_type}"),
            _ => c_type.to_owned(),
        };
        let c_params = match repr {
            Repr::BorrowedPairs => vec![
                "@param pairs The pairs to borrow; NULL unsets it.".to_owned(),
                "@param len The number of pairs at `pairs`; `0` unsets it.".to_owned(),
            ],
            _ => vec![format!("@param {name} {c_param}")],
        };
        let go_note = match repr {
            Repr::Bool | Repr::OwnedString | Repr::OwnedStringKeepAlive | Repr::FlaggedU64 => None,
            Repr::UsizeZeroUnset | Repr::Usize | Repr::FlaggedUsize => {
                Some("A value of 0 leaves it unset.".to_owned())
            }
            Repr::BorrowedString => Some("An empty string leaves it unset.".to_owned()),
            Repr::BorrowedPairs => Some("An empty map leaves it unset.".to_owned()),
            Repr::FlaggedMillis => Some(format!(
                "Go passes `{go_param}.UnixMilli()`. A time out of range fails the operation \
                 with an `*Error` whose `Code()` is `CodeConfigInvalid`."
            )),
            Repr::Range => unreachable!("handled above"),
        };
        let mut members = Vec::new();
        if repr.flagged() {
            members.push(MemberModel {
                name: format!("has_{name}"),
                c_type: "bool".to_owned(),
                c_default: "false",
                doc: vec![format!("Whether `{name}` has been set.")],
            });
        }
        members.push(MemberModel {
            name: name.to_owned(),
            c_type,
            c_default,
            doc: with_note(&c_doc, c_note.as_deref()),
        });
        if repr == Repr::BorrowedPairs {
            members.push(MemberModel {
                name: format!("{name}_len"),
                c_type: "usize".to_owned(),
                c_default: "0",
                doc: vec![format!("The number of pairs at `{name}`.")],
            });
        }

        let (c_param_type, go_param_type, go_type, go_ffi_type) = match repr {
            Repr::Bool => ("bool", "bool", "bool", "bool"),
            Repr::UsizeZeroUnset | Repr::Usize | Repr::FlaggedUsize => {
                ("usize", "uint", "uint", "uint")
            }
            Repr::OwnedString | Repr::OwnedStringKeepAlive => {
                ("*const c_char", "string", "*string", "")
            }
            Repr::BorrowedString => ("*const c_char", "string", "string", ""),
            Repr::FlaggedMillis => ("i64", "time.Time", "*time.Time", "int64"),
            Repr::FlaggedU64 => ("u64", "uint64", "*uint64", "uint64"),
            Repr::BorrowedPairs => ("", "map[string]string", "map[string]string", ""),
            Repr::Range => unreachable!("handled above"),
        };
        go_struct.push((go_field.clone(), go_type));
        fields.push(FieldModel {
            name,
            repr,
            members,
            c_param_type,
            setter_doc: with_note(
                &[format!("\\brief Set `{name}`."), String::new()]
                    .into_iter()
                    .chain(c_doc.iter().cloned())
                    .collect::<Vec<_>>(),
                setter_note.as_deref(),
            )
            .into_iter()
            .chain([
                String::new(),
                format!("@param opts The {c_name} to modify."),
            ])
            .chain(c_params)
            .collect(),
            range_from_setter_doc: Vec::new(),
            go_doc: with_note(
                &[
                    format!("{go_option} sets the {name} option."),
                    String::new(),
                ]
                .into_iter()
                .chain(go_doc)
                .collect::<Vec<_>>(),
                go_note.as_deref(),
            ),
            range_from_go_doc: Vec::new(),
            go_option,
            go_param,
            go_param_type,
            go_field,
            go_ffi,
            go_ffi_type,
            pair_c_type,
            pair_go_type,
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
    c_doc.extend([
        String::new(),
        format!("Use `{c_name}_new()` to construct and `{c_name}_free()` to free."),
        String::new(),
    ]);
    let inactive = if fields
        .iter()
        .any(|f| f.repr.flagged() || f.repr == Repr::Range)
    {
        ", also one whose `has_*` member is false"
    } else {
        ""
    };
    c_doc.extend(wrap(&format!(
        "A caller that declares the struct itself must initialize every member, for \
         example with `{c_name} opts = {{0}};`, because a function that takes these \
         options reads every member{inactive}."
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
        }
    }

    let mut go_fn_doc = struct_doc(core, spec, names, Lang::Go);
    if let Some(first) = go_fn_doc.first_mut() {
        let purpose = first.strip_prefix("Options for ").unwrap_or(first);
        *first = format!("With{go_prefix}Fn is a functional option for {purpose}");
    }

    let go_private = format!("{}Options", super::lower_first(go_prefix));
    // Go keeps the pairs that C borrows alive with the bytes they point to.
    let pairs: Vec<(String, String)> = fields
        .iter()
        .filter(|f| f.repr == Repr::BorrowedPairs)
        .map(|f| (f.go_field.clone(), format!("[]{}", f.pair_go_type)))
        .collect();
    let (go_keep_alive_type, go_keep_alive_struct) = if pairs.is_empty() {
        ("[][]byte".to_owned(), Vec::new())
    } else {
        let members: Vec<(String, String)> =
            std::iter::once(("strings".to_owned(), "[][]byte".to_owned()))
                .chain(pairs)
                .collect();
        let width = members
            .iter()
            .map(|(name, _)| name.len())
            .max()
            .unwrap_or(0);
        (
            format!("{go_private}KeepAlive"),
            members
                .iter()
                .map(|(name, ty)| format!("{name:<width$} {ty}"))
                .collect(),
        )
    };

    let model = OptionsModel {
        conversion: conversion(core, &fields)?,
        core: spec.core,
        new_doc: vec![
            format!("\\brief Construct a heap-allocated {c_name} with default values."),
            String::new(),
            format!("@return A new {c_name} with all options set to their defaults."),
            String::new(),
            format!("@see {c_name}_free"),
        ],
        free_doc: vec![
            format!("\\brief Free the heap memory used by {c_name}."),
            String::new(),
            format!("@param opts The {c_name} to free."),
        ],
        owns_strings: fields
            .iter()
            .any(|f| matches!(f.repr, Repr::OwnedString | Repr::OwnedStringKeepAlive)),
        fallible: fields.iter().any(|f| f.repr == Repr::FlaggedMillis),
        c_name,
        c_doc,
        go_prefix,
        go_fn_doc,
        go_private,
        go_keep_alive: fields.iter().any(|f| {
            matches!(
                f.repr,
                Repr::OwnedStringKeepAlive | Repr::BorrowedString | Repr::BorrowedPairs
            )
        }),
        go_borrows: fields
            .iter()
            .any(|f| matches!(f.repr, Repr::BorrowedString | Repr::BorrowedPairs)),
        go_struct,
        go_keep_alive_type,
        go_keep_alive_struct,
        fields,
    };
    check_c_comments(&model)?;
    Ok(model)
}

/// The model of core's `range`, which C stores as the `offset`, `has_length`,
/// and `length` members that `_set_range` and `_set_range_from` set, and Go
/// as the `ReadWithRange` and `ReadWithRangeFrom` options. `offset` and
/// `length` are the docs of those members, in core's doc syntax.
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
        [format!("@param opts The {c_name} to modify.")]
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
    FieldModel {
        name: "range",
        repr: Repr::Range,
        members: vec![
            MemberModel {
                name: "offset".to_owned(),
                c_type: "u64".to_owned(),
                c_default: "0",
                doc: c_offset.clone(),
            },
            MemberModel {
                name: "has_length".to_owned(),
                c_type: "bool".to_owned(),
                c_default: "false",
                doc: vec![
                    "Whether `length` has been set. Without it, the read continues to the end"
                        .to_owned(),
                    "of the file.".to_owned(),
                ],
            },
            MemberModel {
                name: "length".to_owned(),
                c_type: "u64".to_owned(),
                c_default: "0",
                doc: with_note(
                    &c_length,
                    Some("`has_length` controls whether this value applies."),
                ),
            },
        ],
        c_param_type: "",
        setter_doc: paragraphs(&[
            line("\\brief Set the range to `length` bytes from `offset`."),
            c_offset.clone(),
            c_length,
            line("The setter also sets `has_length`."),
            params(&[offset_param, length_param]),
        ]),
        range_from_setter_doc: paragraphs(&[
            line("\\brief Set the range to start at `offset` and continue to the end of the file."),
            c_offset,
            line("The setter also clears `has_length` and sets `length` to `0`."),
            params(&[offset_param]),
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
        go_option,
        // The range branches of the templates name their own parameters and
        // private fields.
        go_param: "",
        go_param_type: "",
        go_field: String::new(),
        go_ffi,
        go_ffi_type: "",
        pair_c_type: String::new(),
        pair_go_type: String::new(),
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

/// The core field of a released C member. Fail when it is gone from core or
/// changed its shape, since the member and its setter are ABI.
fn core_field<'a>(core: &'a OptionsStruct, name: &str, repr: Repr) -> Result<&'a OptionField> {
    let Some(field) = core.fields.iter().find(|f| f.name == name) else {
        bail!("core {} is missing released C field `{name}`", core.name);
    };
    if field.kind != repr.kind() {
        bail!(
            "core {} field `{name}` has kind {:?}; its released C member needs {:?}",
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
                .chain(f.members.iter().flat_map(|m| &m.doc))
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
    [performance guide](https://github.com/apache/opendal/tree/main/core/core/src/docs/performance) \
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
///   `Capability::list_with_start_after` is the
///   `opendal_capability.list_with_start_after` member, and
///   `ErrorKind::NotFound` or `NotFound` is the `OPENDAL_NOT_FOUND` code.
/// - Go: a released field is its option function, such as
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
        .any(|f| f.name == name)
        .then(|| match lang {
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

/// Width limits of rustfmt's default configuration.
const MAX_WIDTH: usize = 100;
const CHAIN_WIDTH: usize = 60;
const FN_CALL_WIDTH: usize = 60;
/// Indent of the fields of the conversion struct literal.
const FIELD_INDENT: usize = 12;

/// The conversion struct literal lines in core order. Fields without a C
/// member, and fields that the core options parser skips, keep their core
/// default.
///
/// The Go generated-code check does not run `cargo fmt`, so the lines are
/// laid out as rustfmt formats them.
fn conversion(core: &OptionsStruct, fields: &[FieldModel]) -> Result<Vec<String>> {
    let mut lines = Vec::new();
    for core_field in &core.fields {
        let name = &core_field.name;
        let entry = match fields.iter().find(|f| f.name == name).map(|f| f.repr) {
            Some(Repr::Bool | Repr::Usize) => vec![format!("{name}: self.{name},")],
            Some(Repr::FlaggedUsize | Repr::FlaggedU64) => {
                // rustfmt breaks a chain wider than `CHAIN_WIDTH` before each
                // `.`, keeping `self` on the first line.
                let chain = format!("self.has_{name}.then_some(self.{name})");
                if chain.len() <= CHAIN_WIDTH {
                    vec![format!("{name}: {chain},")]
                } else {
                    vec![
                        format!("{name}: self"),
                        format!("    .has_{name}"),
                        format!("    .then_some(self.{name}),"),
                    ]
                }
            }
            Some(Repr::Range) => vec![format!(
                "{name}: BytesRange::new(self.offset, self.has_length.then_some(self.length)),"
            )],
            Some(Repr::UsizeZeroUnset) => {
                let chain = format!("(self.{name} != 0).then_some(self.{name})");
                if chain.len() > CHAIN_WIDTH {
                    bail!("conversion of `{name}` would be rewrapped by rustfmt");
                }
                vec![format!("{name}: {chain},")]
            }
            Some(Repr::OwnedString | Repr::OwnedStringKeepAlive | Repr::BorrowedString) => {
                let args = [format!("self.{name}"), format!("\"{name}\"")];
                unsafe_call_field(name, "optional_string", &args)?
            }
            Some(Repr::FlaggedMillis) => {
                let args = [
                    format!("self.has_{name}"),
                    format!("self.{name}"),
                    format!("\"{name}\""),
                ];
                layout_call(
                    FIELD_INDENT,
                    &format!("{name}: "),
                    "optional_timestamp",
                    &args,
                    ")?,",
                )?
            }
            Some(Repr::BorrowedPairs) => vec![format!("{name}: unsafe {{ self.{name}_map() }},")],
            None => vec![format!("{name}: {},", default_value(core_field.kind))],
        };
        if let Some(line) = entry
            .iter()
            .find(|line| FIELD_INDENT + line.len() > MAX_WIDTH)
        {
            bail!("conversion of `{name}` would be rewrapped by rustfmt: {line}");
        }
        lines.extend(entry);
    }
    // The core options parser skips the fields that no binding mirrors yet,
    // so they keep their core default.
    if core.has_unmirrored_fields {
        lines.push("..Default::default()".to_owned());
    }
    Ok(lines)
}

/// `lead`, the call `func(args)`, and `close` as rustfmt lays them out at
/// `indent`, where `close` starts with the closing parenthesis.
///
/// rustfmt keeps the call on one line when its arguments fit in
/// `FN_CALL_WIDTH` and the line fits in `MAX_WIDTH`, and otherwise puts each
/// argument on its own line.
fn layout_call(
    indent: usize,
    lead: &str,
    func: &str,
    args: &[String],
    close: &str,
) -> Result<Vec<String>> {
    let joined = args.join(", ");
    let line = format!("{lead}{func}({joined}{close}");
    if joined.len() <= FN_CALL_WIDTH && indent + line.len() <= MAX_WIDTH {
        return Ok(vec![line]);
    }
    let mut lines = vec![format!("{lead}{func}(")];
    lines.extend(args.iter().map(|arg| format!("    {arg},")));
    lines.push(close.to_owned());
    if let Some(line) = lines.iter().find(|line| indent + line.len() > MAX_WIDTH) {
        bail!("`{func}` call would be rewrapped by rustfmt: {line}");
    }
    Ok(lines)
}

/// The struct literal field `name: unsafe { func(args) },` as rustfmt lays it
/// out: on one line when it fits, otherwise with the call in its own block
/// line.
fn unsafe_call_field(name: &str, func: &str, args: &[String]) -> Result<Vec<String>> {
    let joined = args.join(", ");
    let line = format!("{name}: unsafe {{ {func}({joined}) }},");
    if joined.len() <= FN_CALL_WIDTH && FIELD_INDENT + line.len() <= MAX_WIDTH {
        return Ok(vec![line]);
    }
    let mut lines = vec![format!("{name}: unsafe {{")];
    lines.extend(
        layout_call(FIELD_INDENT + 4, "", func, args, ")")?
            .into_iter()
            .map(|line| format!("    {line}")),
    );
    lines.push("},".to_owned());
    Ok(lines)
}

fn default_value(kind: OptionKind) -> &'static str {
    match kind {
        OptionKind::Bool => "false",
        OptionKind::Usize => "0",
        OptionKind::BytesRange => "Default::default()",
        OptionKind::OptionUsize
        | OptionKind::OptionU64
        | OptionKind::OptionString
        | OptionKind::OptionTimestamp
        | OptionKind::OptionDuration
        | OptionKind::OptionStringMap
        | OptionKind::OptionMetadata => "None",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn core_options() -> Vec<OptionsStruct> {
        let source = crate::workspace_dir().join("core/core/src/types/options.rs");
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
            .render_str(include_str!("options_rs.j2"), context.clone())
            .unwrap();
        let go = env
            .render_str(include_str!("options_go.j2"), context)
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

    /// The `pub struct name { ... }` block of the rendered C options.
    fn c_struct<'a>(rendered: &'a str, name: &str) -> &'a str {
        let start = rendered
            .find(&format!("\npub struct {name} {{\n"))
            .unwrap_or_else(|| panic!("`{name}` must be rendered"));
        let body = &rendered[start + 1..];
        &body[..body.find("\n}\n").unwrap()]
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

    /// Core doc text as C or Go must read it, one entry per paragraph,
    /// written from the rules that [`binding_doc`] documents rather than with
    /// it.
    ///
    /// Rustdoc links to code keep their code span, and reference links to
    /// crate items keep their text. C names a capability as its
    /// `opendal_capability` member and an error kind as its `opendal_code`;
    /// Go names a capability as its `Capability` method, an error kind as the
    /// `*Error` whose `Code()` is the `ErrorCode`, and a released field as
    /// its option function, also when core names it as a field of its struct
    /// or of `Self`. The paragraph that points to the Rust performance guide is
    /// gone, `Some(0)` and `None` read as `0` and unset, C and Go word the
    /// `ReadOptions` empty read without `limit`, the `ReaderOptions` docs
    /// describe the C and Go readers, which read the whole file and stat it on
    /// creation when `chunk` is positive, the `WriteOptions` docs name the C
    /// and Go write, writer, and stat functions instead of Rust APIs and
    /// options that C and Go lack, and the `CopyOptions` docs name the C and
    /// Go copy and copier functions and omit the metadata that they do not
    /// return. Go writes each heading with one `#`.
    fn expected_paragraphs(core_doc: &[String], spec: &OptionsSpec, lang: Lang) -> Vec<String> {
        use regex::{Captures, Regex};

        // The `opendal_code` and Go `ErrorCode` names of core error kinds, as
        // `opendal.h` and `error.go` spell them.
        const KINDS: &[(&str, &str, &str)] = &[
            ("Unsupported", "OPENDAL_UNSUPPORTED", "CodeUnsupported"),
            (
                "ConfigInvalid",
                "OPENDAL_CONFIG_INVALID",
                "CodeConfigInvalid",
            ),
            ("NotFound", "OPENDAL_NOT_FOUND", "CodeNotFound"),
            (
                "PermissionDenied",
                "OPENDAL_PERMISSION_DENIED",
                "CodePermissioDenied",
            ),
            (
                "ConditionNotMatch",
                "OPENDAL_CONDITION_NOT_MATCH",
                "CodeConditionNotMatch",
            ),
            ("Conflict", "OPENDAL_CONFLICT", "CodeConflict"),
        ];
        const PERFORMANCE_GUIDE: &str = "Refer to the [performance guide](https://github.com/apache/opendal/tree/main/core/core/src/docs/performance) for more details.";
        let rewrites: &[(&str, &str)] = match (spec.core, lang) {
            ("ReadOptions", Lang::C) => &[
                (
                    "A read with a zero limit or an empty range validates",
                    "A read with an empty range, such as one that `opendal_read_options_set_range(opts, offset, 0)` sets, validates",
                ),
                (
                    "and an open-ended or nonempty suffix range first",
                    "and an open-ended range, such as no range or one that `opendal_read_options_set_range_from()` sets, first",
                ),
            ],
            ("ReadOptions", Lang::Go) => &[
                (
                    "A read with a zero limit or an empty range validates",
                    "A read with an empty range, such as one that `ReadWithRange(offset, 0)` sets, validates",
                ),
                (
                    "and an open-ended or nonempty suffix range first",
                    "and an open-ended range, such as no range or one that `ReadWithRangeFrom` sets, first",
                ),
            ],
            ("ReaderOptions", Lang::C) => &[
                (
                    "Creating the reader checks the options and capabilities\nwithout accessing storage.",
                    "Without a positive `chunk`, or with `content_length_hint` set, `opendal_operator_reader_with()` checks the options and capabilities without accessing storage, so a missing file or a failed condition surfaces when a read from the returned reader reaches storage. With a positive `chunk` and no `content_length_hint`, it first stats the file, so either can fail `opendal_operator_reader_with()` instead. `opendal_reader_seek()` with `OPENDAL_SEEK_END` also stats the file unless the reader knows the file's length, from `content_length_hint`, the stat for `chunk`, an earlier successful `OPENDAL_SEEK_END` seek, or an earlier read on a service that reports it. Each such stat carries the reader's version and conditions, as `chunk` describes.",
                ),
                (
                    "Without `chunk`, only [`crate::Reader::fetch`]\nreads concurrently, with one request per merged range.",
                    "Without `chunk`, a reader from `opendal_operator_reader_with()` does not read concurrently.",
                ),
                (
                    "A read with a positive `chunk` and an open-ended or suffix range first\nstats the file to learn its length, unless `content_length_hint` is set\nor an earlier read from this reader observed the length. Unlike with\n[`ReadOptions::chunk`], an empty suffix range also stats the file.",
                    "`opendal_operator_reader_with()` with a positive `chunk` first stats the file to learn its length, unless `content_length_hint` is set.",
                ),
                (
                    "`if_modified_since`; otherwise the read returns",
                    "`if_modified_since`; otherwise `opendal_operator_reader_with()` returns",
                ),
            ],
            ("ReaderOptions", Lang::Go) => &[
                (
                    "Creating the reader checks the options and capabilities\nwithout accessing storage.",
                    "Without a positive `chunk`, or with `content_length_hint` set, `Operator.Reader` checks the options and capabilities without accessing storage, so a missing file or a failed condition surfaces when a read from the returned `Reader` reaches storage. With a positive `chunk` and no `content_length_hint`, it first stats the file, so either can fail `Operator.Reader` instead. `Reader.Seek` with `io.SeekEnd` also stats the file unless the `Reader` knows the file's length, from `content_length_hint`, the stat for `chunk`, an earlier successful `io.SeekEnd` seek, or an earlier read on a service that reports it. Each such stat carries the reader's version and conditions, as `chunk` describes.",
                ),
                (
                    "Without `chunk`, only [`crate::Reader::fetch`]\nreads concurrently, with one request per merged range.",
                    "Without `chunk`, a `Reader` from `Operator.Reader` does not read concurrently.",
                ),
                (
                    "A read with a positive `chunk` and an open-ended or suffix range first\nstats the file to learn its length, unless `content_length_hint` is set\nor an earlier read from this reader observed the length. Unlike with\n[`ReadOptions::chunk`], an empty suffix range also stats the file.",
                    "`Operator.Reader` with a positive `chunk` first stats the file to learn its length, unless `content_length_hint` is set.",
                ),
                (
                    "`if_modified_since`; otherwise the read returns",
                    "`if_modified_since`; otherwise `Operator.Reader` returns",
                ),
            ],
            ("WriteOptions", Lang::C) => &[
                (
                    " Creating a writer does not access storage, so\ndepending on the service, a check against the stored file fails while\nwriting or when closing the writer. Combining `if_not_changed` with a\nconflicting `if_match` or `if_version_match` fails before the writer\nexists, without accessing storage.",
                    " `opendal_operator_writer_with()` does not access storage, so depending on the service, a check against the stored file fails `opendal_writer_write()` or `opendal_writer_close()` on the returned writer.",
                ),
                (
                    "A later stat returns this metadata when the service exposes user metadata.\n[`crate::Reader::metadata`] may omit it, for example on `fs`.",
                    "When the service exposes user metadata, `opendal_metadata_get_user_metadata()` on the result of a later `opendal_operator_stat()` returns it.",
                ),
                (
                    "[`crate::Operator::write_with`] and [`crate::Operator::write_options`]\nwithout `chunk` pass the whole buffer to the service writer as one\nwrite. A service that splits the buffer internally, such as `fs` with\n`direct_io` on Linux, can write the parts concurrently.",
                    "`opendal_operator_write_with()` without `chunk` passes the whole buffer to the service writer as one write. A service that splits the buffer internally, such as `fs` with `direct_io` on Linux, can write the parts concurrently.",
                ),
            ],
            ("WriteOptions", Lang::Go) => &[
                (
                    " Creating a writer does not access storage, so\ndepending on the service, a check against the stored file fails while\nwriting or when closing the writer. Combining `if_not_changed` with a\nconflicting `if_match` or `if_version_match` fails before the writer\nexists, without accessing storage.",
                    " `Operator.Writer` does not access storage, so depending on the service, a check against the stored file fails `Writer.Write` or `Writer.Close` on the returned `Writer`.",
                ),
                (
                    "A later stat returns this metadata when the service exposes user metadata.\n[`crate::Reader::metadata`] may omit it, for example on `fs`.",
                    "When the service exposes user metadata, `Metadata.UserMetadata` on the result of a later `Operator.Stat` returns it.",
                ),
                (
                    "[`crate::Operator::write_with`] and [`crate::Operator::write_options`]\nwithout `chunk` pass the whole buffer to the service writer as one\nwrite. A service that splits the buffer internally, such as `fs` with\n`direct_io` on Linux, can write the parts concurrently.",
                    "`Operator.Write` without `chunk` passes the whole buffer to the service writer as one write. A service that splits the buffer internally, such as `fs` with `direct_io` on Linux, can write the parts concurrently.",
                ),
            ],
            ("CopyOptions", Lang::C) => &[
                (
                    "the value to plan copied ranges and to construct the returned metadata.\nAn incorrect value can therefore cause incomplete copy planning, failed\nrequests, or incorrect result metadata.\n\nA service can ignore this value when its copy operation already reports\nan authoritative copied size.",
                    "the value to plan copied ranges. An incorrect value can therefore cause incomplete copy planning or failed requests. For example, on `s3` with `chunk` set, OpenDAL clamps `chunk` to `Capability::copy_multi_min_size` and `Capability::copy_multi_max_size` to determine the effective part size. OpenDAL plans multipart ranges from the hint when it is at least that size. With a hint below the source length, the multipart copy can succeed with only that many bytes at the destination. A hint above the source length fails the multipart copy. With a hint below the effective part size, `s3` attempts a whole-object copy in one request. The `fs` service ignores the hint.",
                ),
                (
                    "Sets concurrent copy operations for this copier.",
                    "Sets concurrent copy operations for `opendal_operator_copy_with()` and for the copier from `opendal_operator_copier_with()`.",
                ),
            ],
            ("CopyOptions", Lang::Go) => &[
                (
                    "the value to plan copied ranges and to construct the returned metadata.\nAn incorrect value can therefore cause incomplete copy planning, failed\nrequests, or incorrect result metadata.\n\nA service can ignore this value when its copy operation already reports\nan authoritative copied size.",
                    "the value to plan copied ranges. An incorrect value can therefore cause incomplete copy planning or failed requests. For example, on `s3` with `chunk` set, OpenDAL clamps `chunk` to `Capability::copy_multi_min_size` and `Capability::copy_multi_max_size` to determine the effective part size. OpenDAL plans multipart ranges from the hint when it is at least that size. With a hint below the source length, the multipart copy can succeed with only that many bytes at the destination. A hint above the source length fails the multipart copy. With a hint below the effective part size, `s3` attempts a whole-object copy in one request. The `fs` service ignores the hint.",
                ),
                (
                    "Sets concurrent copy operations for this copier.",
                    "Sets concurrent copy operations for `Operator.Copy` and for the `Copier` from `Operator.Copier`.",
                ),
            ],
            _ => &[],
        };
        let mut text = core_doc
            .split(|line| line.is_empty())
            .filter(|paragraph| paragraph.join(" ") != PERFORMANCE_GUIDE)
            .map(|paragraph| paragraph.join("\n"))
            .collect::<Vec<_>>()
            .join("\n\n")
            .replace(
                "`Some(0)` has the same behavior as `None`",
                "`0` has the same behavior as leaving it unset",
            );
        for (from, to) in rewrites {
            text = text.replace(from, to);
        }
        let text = Regex::new(r"\[(`[^`]*`)\](\([^)]*\))?")
            .unwrap()
            .replace_all(&text, "$1");
        let text = Regex::new(r"\[([^\]]*)\]\[crate::[^\]]*\]")
            .unwrap()
            .replace_all(&text, "$1");
        let text = Regex::new(r"`(?:crate::)?Capability::(\w+)`")
            .unwrap()
            .replace_all(&text, |c: &Captures| match lang {
                Lang::C => format!("`opendal_capability.{}`", &c[1]),
                Lang::Go => format!("`Capability.{}`", heck::AsUpperCamelCase(&c[1])),
            });
        let text = Regex::new(r"`(?:crate::)?(?:ErrorKind::)?(\w+)`")
            .unwrap()
            .replace_all(&text, |c: &Captures| {
                match KINDS.iter().find(|(kind, _, _)| *kind == &c[1]) {
                    Some((_, code, _)) if matches!(lang, Lang::C) => format!("`{code}`"),
                    Some((_, _, code)) => format!("an `*Error` whose `Code()` is `{code}`"),
                    None => c[0].to_owned(),
                }
            });
        let text = match lang {
            Lang::C => text,
            Lang::Go => Regex::new(r"(?m)^#{2,} ").unwrap().replace_all(&text, "# "),
        };
        let prefix = spec.core.strip_suffix("Options").unwrap();
        let text = Regex::new(&format!(r"`(?:(?:{}|Self)::)?(\w+)`", spec.core))
            .unwrap()
            .replace_all(&text, |c: &Captures| {
                let released = spec.fields.iter().any(|&(name, _, _)| name == &c[1]);
                match lang {
                    Lang::C if released => format!("`{}`", &c[1]),
                    Lang::Go if released => {
                        format!("`{prefix}With{}`", heck::AsUpperCamelCase(&c[1]))
                    }
                    _ => c[0].to_owned(),
                }
            });
        paragraphs(text.lines())
    }

    /// Every C member, C setter, and Go option documents its core field with
    /// the field's full core doc, and the C struct and Go function type with
    /// the struct's, before what the binding adds.
    #[test]
    fn test_docs_come_from_core() {
        let parsed = core_options();
        let (c, go) = render(&parsed);
        for spec in RELEASED_OPTIONS {
            let core = parsed.iter().find(|o| o.name == spec.core).unwrap();
            let go_prefix = spec.core.strip_suffix("Options").unwrap();
            let c_name = format!("opendal_{}_options", heck::AsSnakeCase(go_prefix));
            for &(name, repr, _) in spec.fields {
                let core_field = core.fields.iter().find(|f| f.name == name).unwrap();
                let at = format!("{}.{name}", spec.core);
                if repr == Repr::Range {
                    check_range_docs(&c, &go, &c_name, go_prefix);
                    continue;
                }

                let expected = own_paragraphs(spec.core, name, Lang::C)
                    .unwrap_or_else(|| expected_paragraphs(&core_field.doc, spec, Lang::C));
                let members = format!("\n{}", c_struct(&c, &c_name));
                let member =
                    paragraphs(doc_above(&members, "    ///", &format!("    pub {name}: ")));
                assert_eq!(member[..expected.len()], expected, "C member `{at}`");
                assert!(
                    member.len() <= expected.len() + 1,
                    "C member `{at}`: {member:?}"
                );

                let setter = format!("    pub unsafe extern \"C\" fn {c_name}_set_{name}(");
                let setter = paragraphs(doc_above(&c, "    ///", &setter));
                assert_eq!(
                    setter[0],
                    format!("\\brief Set `{name}`."),
                    "C setter `{at}`"
                );
                assert_eq!(setter[1..=expected.len()], expected, "C setter `{at}`");

                let expected = own_paragraphs(spec.core, name, Lang::Go)
                    .unwrap_or_else(|| expected_paragraphs(&core_field.doc, spec, Lang::Go));
                let option = format!("{go_prefix}With{}", super::super::to_pascal(name));
                let option_doc = paragraphs(doc_above(&go, "//", &format!("func {option}(")));
                assert_eq!(option_doc[0], format!("{option} sets the {name} option."));
                assert_eq!(option_doc[1..=expected.len()], expected, "Go option `{at}`");
                assert!(
                    option_doc.len() <= expected.len() + 2,
                    "Go option `{at}`: {option_doc:?}"
                );
            }

            // The binding note follows the summary paragraph.
            let (c_note, go_note) = match binding_notes(spec.core) {
                Some((c, go)) => (vec![c.to_owned()], vec![go.to_owned()]),
                None => (vec![], vec![]),
            };

            let expected = expected_paragraphs(&core.doc, spec, Lang::C);
            let struct_doc = paragraphs(doc_above(&c, "///", &format!("pub struct {c_name} {{")));
            let (summary, rest) = struct_doc.split_first().unwrap();
            assert_eq!(*summary, format!("\\brief {}", expected[0]));
            let (note, rest) = rest.split_at(c_note.len());
            assert_eq!(note, c_note, "C `{c_name}` note");
            assert_eq!(rest[..expected.len() - 1], expected[1..], "C `{c_name}`");
            assert_eq!(
                rest[expected.len() - 1],
                format!("Use `{c_name}_new()` to construct and `{c_name}_free()` to free.")
            );

            let expected = expected_paragraphs(&core.doc, spec, Lang::Go);
            let go_fn = format!("With{go_prefix}Fn");
            let fn_doc = paragraphs(doc_above(&go, "//", &format!("type {go_fn} ")));
            let purpose = expected[0].strip_prefix("Options for ").unwrap();
            let (summary, rest) = fn_doc.split_first().unwrap();
            assert_eq!(
                *summary,
                format!("{go_fn} is a functional option for {purpose}")
            );
            let (note, rest) = rest.split_at(go_note.len());
            assert_eq!(note, go_note, "Go `{go_fn}` note");
            assert_eq!(rest, &expected[1..], "Go `{go_fn}`");
        }
    }

    /// The docs that replace core's doc of a field, one entry per paragraph,
    /// as written for review: C and Go reads and readers read a single range,
    /// so `gap` does nothing.
    fn own_paragraphs(core: &str, name: &str, lang: Lang) -> Option<Vec<String>> {
        let doc = match (core, name, lang) {
            ("ReadOptions", "gap", Lang::C) => {
                "A read selects one byte range, so `gap`, which merges nearby ranges, has no effect."
            }
            ("ReadOptions", "gap", Lang::Go) => {
                "A read selects one byte range, so `ReadWithGap`, which merges nearby ranges, has no effect."
            }
            ("ReaderOptions", "gap", Lang::C) => {
                "The reader reads the whole file as one range, so `gap`, which merges nearby ranges, has no effect."
            }
            ("ReaderOptions", "gap", Lang::Go) => {
                "The reader reads the whole file as one range, so `ReaderWithGap`, which merges nearby ranges, has no effect."
            }
            _ => return None,
        };
        Some(vec![doc.to_owned()])
    }

    /// The C members and setters and the Go options of core `range` carry the
    /// docs written for them, since core's describes Rust range syntax.
    fn check_range_docs(c: &str, go: &str, c_name: &str, go_prefix: &str) {
        let offset = |chunk: &str| {
            [
                "Read from this byte offset instead of from the start of the file.".to_owned(),
                format!(
                    "An offset at or beyond the end of the file can return an empty buffer or \
                     fail the read, depending on the service and on `{chunk}`."
                ),
            ]
        };
        let length = [
            "Read this many bytes from `offset`.",
            "A `length` of `0` validates the other options, then returns an empty buffer \
             without accessing storage. When `length` is positive, a file that ends before \
             `offset` plus `length` fails the read.",
        ]
        .map(str::to_owned);
        let doc = |items: &[&[String]]| -> Vec<String> { items.concat() };
        let line = |text: &str| vec![text.to_owned()];

        let members = format!("\n{}", c_struct(c, c_name));
        let member =
            |name: &str| paragraphs(doc_above(&members, "    ///", &format!("    pub {name}: ")));
        assert_eq!(member("offset"), offset("chunk"), "C member `offset`");
        assert_eq!(
            member("has_length"),
            [
                "Whether `length` has been set. Without it, the read continues to the end of the file."
            ]
        );
        assert_eq!(
            member("length"),
            doc(&[
                &length,
                &line("`has_length` controls whether this value applies.")
            ]),
            "C member `length`"
        );

        let setter = |name: &str| {
            paragraphs(doc_above(
                c,
                "    ///",
                &format!("    pub unsafe extern \"C\" fn {c_name}_set_{name}("),
            ))
        };
        let params = format!(
            "@param opts The {c_name} to modify. @param offset The byte offset to read from."
        );
        assert_eq!(
            setter("range"),
            doc(&[
                &line("\\brief Set the range to `length` bytes from `offset`."),
                &offset("chunk"),
                &length,
                &line("The setter also sets `has_length`."),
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
                &offset("chunk"),
                &line("The setter also clears `has_length` and sets `length` to `0`."),
                &line(&params),
            ]),
            "C setter `range_from`"
        );

        let option = |name: &str| paragraphs(doc_above(go, "//", &format!("func {name}(")));
        let chunk = format!("{go_prefix}WithChunk");
        assert_eq!(
            option(&format!("{go_prefix}WithRange")),
            doc(&[
                &line(&format!(
                    "{go_prefix}WithRange sets the range option to length bytes from offset."
                )),
                &offset(&chunk),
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
                &offset(&chunk),
            ]),
            "Go option `range_from`"
        );
    }

    /// The binding notes that C and Go callers must read, one paragraph per
    /// binding, as written for review.
    fn binding_notes(core: &str) -> Option<(&'static str, &'static str)> {
        match core {
            "DeleteOptions" => Some((
                "C exposes only `version` and `recursive`, and neither is a condition, so \
                 the conditions below cannot be used from C yet. Selecting a version with \
                 `version` fails with `OPENDAL_UNSUPPORTED` when \
                 `opendal_capability.delete_with_version` is false, even if the path is \
                 missing.",
                "Go exposes only `DeleteWithVersion` and `DeleteWithRecursive`, and neither \
                 is a condition, so the conditions below cannot be used from Go yet. \
                 Selecting a version with `DeleteWithVersion` fails with an `*Error` whose \
                 `Code()` is `CodeUnsupported` when `Capability.DeleteWithVersion` is \
                 false, even if the path is missing.",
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

    /// The rules in [`expected_paragraphs`] at work on examples, so that a
    /// rule that rewrites nothing in today's core docs still has to hold.
    #[test]
    fn test_expected_paragraphs_rules() {
        let lines = [
            "Requires [`crate::Capability::delete_with_version`] and `recursive`.",
            "",
            "- Fails with [`crate::ErrorKind::ConditionNotMatch`]",
            "  or `Unsupported`; see the [spec][crate::docs::specs::x].",
        ]
        .map(String::from);
        let spec = spec("DeleteOptions");
        assert_eq!(
            expected_paragraphs(&lines, spec, Lang::C),
            [
                "Requires `opendal_capability.delete_with_version` and `recursive`.",
                "- Fails with `OPENDAL_CONDITION_NOT_MATCH` or `OPENDAL_UNSUPPORTED`; see the spec.",
            ]
        );
        assert_eq!(
            expected_paragraphs(&lines, spec, Lang::Go),
            [
                "Requires `Capability.DeleteWithVersion` and `DeleteWithRecursive`.",
                "- Fails with an `*Error` whose `Code()` is `CodeConditionNotMatch` or an `*Error` whose `Code()` is `CodeUnsupported`; see the spec.",
            ]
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
        let lines = ["Select an immutable [`Self::source_version`], not `Self::if_none_match`."]
            .map(String::from);
        let spec = spec("CopyOptions");
        assert_eq!(
            binding_doc(&lines, spec, &names(), Lang::C),
            ["Select an immutable `source_version`, not `Self::if_none_match`."]
        );
        assert_eq!(
            binding_doc(&lines, spec, &names(), Lang::Go),
            ["Select an immutable `CopyWithSourceVersion`, not `Self::if_none_match`."]
        );
    }

    #[test]
    fn test_binding_doc_uses_binding_names() {
        let lines = [
            "- Pagination: `limit`, `start_after`.",
            "",
            "Requires [`Capability::list_with_limit`](crate::Capability::list_with_limit).",
            "Requires [`crate::Capability::list_with_versions`] and `Capability::list_with_deleted`.",
            "Fails with [`crate::ErrorKind::NotFound`] or `ErrorKind::PermissionDenied`.",
            "Also returns `Unsupported`, not `Unsupported_` or `ErrorKind`.",
            "Unknown `Capability::no_such_flag`, `ErrorKind::NoSuchKind`, `start_after_key`, `glob`, and prose start_after stay.",
        ]
        .map(String::from);
        let spec = spec("ListOptions");
        assert_eq!(
            binding_doc(&lines, spec, &names(), Lang::C),
            [
                "- Pagination: `limit`, `start_after`.",
                "",
                "Requires `opendal_capability.list_with_limit`.",
                "Requires `opendal_capability.list_with_versions` and `opendal_capability.list_with_deleted`.",
                "Fails with `OPENDAL_NOT_FOUND` or `OPENDAL_PERMISSION_DENIED`.",
                "Also returns `OPENDAL_UNSUPPORTED`, not `Unsupported_` or `ErrorKind`.",
                // C wraps a line that `opendal.h` would show wider than 100
                // columns.
                "Unknown `Capability::no_such_flag`, `ErrorKind::NoSuchKind`, `start_after_key`,",
                "`glob`, and prose start_after stay.",
            ]
        );
        // Go keeps the released spelling of CodePermissioDenied.
        assert_eq!(
            binding_doc(&lines, spec, &names(), Lang::Go),
            [
                "  - Pagination: `ListWithLimit`, `ListWithStartAfter`.",
                "",
                "Requires `Capability.ListWithLimit`.",
                "Requires `Capability.ListWithVersions` and `Capability.ListWithDeleted`.",
                "Fails with an `*Error` whose `Code()` is `CodeNotFound` or an `*Error` whose `Code()` is `CodePermissioDenied`.",
                "Also returns an `*Error` whose `Code()` is `CodeUnsupported`, not `Unsupported_` or `ErrorKind`.",
                "Unknown `Capability::no_such_flag`, `ErrorKind::NoSuchKind`, `start_after_key`, `glob`, and prose start_after stay.",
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
            "    /// Setting this requires `opendal_capability.list_with_start_after`.\n",
            "/// The operation fails with `OPENDAL_UNSUPPORTED` when an option\n",
            "    /// Check `opendal_capability.stat_with_version` before using this\n",
            "    /// `OPENDAL_CONDITION_NOT_MATCH`; a missing file returns\n",
            "/// See the conditional operation specification\n",
            "    /// Check `opendal_capability.delete_with_version` before using this\n",
            "///   combination of conditions also returns `OPENDAL_UNSUPPORTED`.\n",
            "/// `opendal_operator_reader_with()` checks the options and capabilities without\n",
            "    /// `opendal_operator_reader_with()` with a positive `chunk` first stats the file\n",
            "/// `OPENDAL_SEEK_END` also stats the file unless the reader knows the file's\n",
            "///   `opendal_operator_writer_with()` does not access storage, so depending on the\n",
            "    /// When the service exposes user metadata, `opendal_metadata_get_user_metadata()`\n",
            "    /// `opendal_operator_write_with()` without `chunk` passes the whole buffer to the\n",
            "    /// `if_not_exists` when you only need to guard against\n",
            "    /// Sets concurrent copy operations for `opendal_operator_copy_with()` and for\n",
            "    /// the value to plan copied ranges. An incorrect value can therefore cause\n",
            "    /// selecting an immutable `source_version`. Otherwise omit it if the\n",
        ] {
            assert!(c.contains(expected), "C docs must contain {expected:?}");
        }
        for expected in [
            "//   - Pagination: `ListWithLimit`, `ListWithStartAfter`.\n",
            "// Setting this requires `Capability.ListWithStartAfter`.\n",
            "// The operation fails with an `*Error` whose `Code()` is `CodeUnsupported` when an option\n",
            "// Check `Capability.StatWithVersion` before using this\n",
            "// an `*Error` whose `Code()` is `CodeConditionNotMatch`; a missing file returns\n",
            "// See the conditional operation specification\n",
            "// Check `Capability.DeleteWithVersion` before using this\n",
            "//     combination of conditions also returns an `*Error` whose `Code()` is `CodeUnsupported`.\n",
            "// condition. Without a positive `ReaderWithChunk`, or with `ReaderWithContentLengthHint` set,\n",
            "// `Operator.Reader` with a positive `ReaderWithChunk` first stats the file to learn its\n",
            "// `Operator.Reader` instead. `Reader.Seek` with `io.SeekEnd` also stats the\n",
            "//     `Operator.Writer` does not access storage, so depending on the service, a\n",
            "// When the service exposes user metadata, `Metadata.UserMetadata` on the\n",
            "// `Operator.Write` without `WriteWithChunk` passes the whole buffer to the service\n",
            "// `WriteWithIfNotExists` when you only need to guard against\n",
            "// Sets concurrent copy operations for `Operator.Copy` and for the `Copier`\n",
            "// the value to plan copied ranges. An incorrect value can therefore cause\n",
            "// selecting an immutable `CopyWithSourceVersion`. Otherwise omit it if the\n",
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
        let header =
            std::fs::read_to_string(workspace.join("bindings/c/include/opendal.h")).unwrap();
        let capability_members = header_names(&header, "struct", "opendal_capability");
        let codes = header_names(&header, "enum", "opendal_code");
        assert!(codes.iter().any(|code| code == "OPENDAL_CONFIG_INVALID"));
        let mut released = Vec::new();
        for spec in RELEASED_OPTIONS {
            let base = heck::AsSnakeCase(spec.core.strip_suffix("Options").unwrap());
            let members = header_names(&header, "struct", &format!("opendal_{base}_options"));
            for &(name, repr, _) in spec.fields {
                let stored: &[&str] = match repr {
                    Repr::Range => &["offset", "has_length", "length"],
                    _ => &[name],
                };
                for member in stored {
                    assert!(members.iter().any(|m| m == member), "{name}: {member}");
                }
                released.push(name);
            }
        }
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
            } else if code.starts_with("OPENDAL_SEEK_") {
                assert!(header.contains(&format!("\n#define {code} ")), "{code}");
            } else if code.starts_with("OPENDAL_") {
                assert!(codes.iter().any(|c| c == code), "{code}");
            }
        }

        let capability_go =
            std::fs::read_to_string(workspace.join("bindings/go/capability.go")).unwrap();
        let error_go = std::fs::read_to_string(workspace.join("bindings/go/error.go")).unwrap();
        let reader_go = std::fs::read_to_string(workspace.join("bindings/go/reader.go")).unwrap();
        let writer_go = std::fs::read_to_string(workspace.join("bindings/go/writer.go")).unwrap();
        let stat_go = std::fs::read_to_string(workspace.join("bindings/go/stat.go")).unwrap();
        let metadata_go =
            std::fs::read_to_string(workspace.join("bindings/go/metadata.go")).unwrap();
        let copy_go = std::fs::read_to_string(workspace.join("bindings/go/copy.go")).unwrap();
        let copier_go = std::fs::read_to_string(workspace.join("bindings/go/copier.go")).unwrap();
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
                "Operator.Copy" => {
                    Some((&copy_go, "func (op *Operator) Copy(ctx context.Context, "))
                }
                "Operator.Copier" => Some((
                    &copier_go,
                    "func (op *Operator) Copier(ctx context.Context, ",
                )),
                "Copier" => Some((&copier_go, "type Copier struct {")),
                _ => None,
            } {
                assert!(go_source.contains(&format!("\n{decl}")), "{code}");
            } else if [
                "ListWith",
                "StatWith",
                "DeleteWith",
                "ReadWith",
                "ReaderWith",
                "WriteWith",
                "CopyWith",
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
    fn test_docs_state_string_ownership() {
        let (c, go) = render(&core_options());
        let doc =
            |rendered: &str, prefix: &str, item: &str| doc_above(rendered, prefix, item).join(" ");

        let list = format!("\n{}", c_struct(&c, "opendal_list_options"));
        let member = doc(&list, "    ///", "    pub start_after: ");
        assert!(
            member.contains("`opendal_list_options_set_start_after()` stores a copy"),
            "{member}"
        );
        assert!(
            member.contains("`opendal_list_options_free()` frees it"),
            "{member}"
        );
        let setter = doc(
            &c,
            "    ///",
            "    pub unsafe extern \"C\" fn opendal_list_options_set_start_after(",
        );
        assert!(
            setter.contains("@param start_after The string to copy; NULL unsets it."),
            "{setter}"
        );

        let stat = format!("\n{}", c_struct(&c, "opendal_stat_options"));
        for name in ["version", "if_match", "override_content_disposition"] {
            let member = doc(&stat, "    ///", &format!("    pub {name}: "));
            assert!(
                member.contains(&format!(
                    "`opendal_stat_options_set_{name}()` stores this pointer without copying"
                )),
                "{member}"
            );
            assert!(
                member.contains("`opendal_stat_options_free()` does not free it"),
                "{member}"
            );
            let setter = doc(
                &c,
                "    ///",
                &format!("    pub unsafe extern \"C\" fn opendal_stat_options_set_{name}("),
            );
            assert!(
                setter.contains(&format!(
                    "A non-NULL `{name}` must point to a readable, nul-terminated UTF-8 string. \
                     The setter stores it without copying it"
                )),
                "{setter}"
            );
            assert!(
                setter.contains(&format!(
                    "@param {name} The string to borrow; NULL unsets it."
                )),
                "{setter}"
            );
        }

        // Delete `version` is copied as list `start_after` is.
        let delete = format!("\n{}", c_struct(&c, "opendal_delete_options"));
        let member = doc(&delete, "    ///", "    pub version: ");
        assert!(
            member.contains("`opendal_delete_options_set_version()` stores a copy")
                && member.contains("`opendal_delete_options_free()` frees it"),
            "{member}"
        );
        let setter = doc(
            &c,
            "    ///",
            "    pub unsafe extern \"C\" fn opendal_delete_options_set_version(",
        );
        assert!(
            setter.contains("@param version The string to copy; NULL unsets it."),
            "{setter}"
        );

        // Read strings are borrowed as stat strings are.
        let read = format!("\n{}", c_struct(&c, "opendal_read_options"));
        for name in ["version", "if_none_match", "override_cache_control"] {
            let member = doc(&read, "    ///", &format!("    pub {name}: "));
            assert!(
                member.contains(&format!(
                    "`opendal_read_options_set_{name}()` stores this pointer without copying"
                )) && member.contains("`opendal_read_options_free()` does not free it"),
                "{member}"
            );
            let setter = doc(
                &c,
                "    ///",
                &format!("    pub unsafe extern \"C\" fn opendal_read_options_set_{name}("),
            );
            assert!(
                setter.contains(&format!(
                    "A non-NULL `{name}` must point to a readable, nul-terminated UTF-8 string. \
                     The setter stores it without copying it"
                )) && setter.contains(&format!(
                    "@param {name} The string to borrow; NULL unsets it."
                )),
                "{setter}"
            );
            let option = doc(
                &go,
                "//",
                &format!("func ReadWith{}(", super::super::to_pascal(name)),
            );
            assert!(
                option.contains("An empty string leaves it unset."),
                "{option}"
            );
        }
        for name in ["chunk", "gap", "content_length_hint"] {
            let member = doc(&read, "    ///", &format!("    pub {name}: "));
            assert!(
                member.ends_with(&format!(
                    "`has_{name}` controls whether this value applies."
                )),
                "{member}"
            );
            let setter = doc(
                &c,
                "    ///",
                &format!("    pub unsafe extern \"C\" fn opendal_read_options_set_{name}("),
            );
            assert!(
                setter.contains(&format!("The setter also sets `has_{name}`.")),
                "{setter}"
            );
        }
        // Go skips a zero count, but passes a zero content length hint.
        for (option, skips_zero) in [
            ("ReadWithConcurrent", true),
            ("ReadWithChunk", true),
            ("ReadWithGap", true),
            ("ReadWithContentLengthHint", false),
        ] {
            let option = doc(&go, "//", &format!("func {option}("));
            assert_eq!(
                option.ends_with("A value of 0 leaves it unset."),
                skips_zero,
                "{option}"
            );
        }

        // Reader strings are borrowed as read strings are.
        let reader = format!("\n{}", c_struct(&c, "opendal_reader_options"));
        for name in ["version", "if_match", "if_none_match"] {
            let member = doc(&reader, "    ///", &format!("    pub {name}: "));
            assert!(
                member.contains(&format!(
                    "`opendal_reader_options_set_{name}()` stores this pointer without copying"
                )) && member.contains("`opendal_reader_options_free()` does not free it"),
                "{member}"
            );
            let setter = doc(
                &c,
                "    ///",
                &format!("    pub unsafe extern \"C\" fn opendal_reader_options_set_{name}("),
            );
            assert!(
                setter.contains(&format!(
                    "A non-NULL `{name}` must point to a readable, nul-terminated UTF-8 string. \
                     The setter stores it without copying it"
                )) && setter.contains(&format!(
                    "@param {name} The string to borrow; NULL unsets it."
                )),
                "{setter}"
            );
            let option = doc(
                &go,
                "//",
                &format!("func ReaderWith{}(", super::super::to_pascal(name)),
            );
            assert!(
                option.contains("An empty string leaves it unset."),
                "{option}"
            );
        }
        for name in ["content_length_hint", "chunk", "gap"] {
            let member = doc(&reader, "    ///", &format!("    pub {name}: "));
            assert!(
                member.ends_with(&format!(
                    "`has_{name}` controls whether this value applies."
                )),
                "{member}"
            );
            let setter = doc(
                &c,
                "    ///",
                &format!("    pub unsafe extern \"C\" fn opendal_reader_options_set_{name}("),
            );
            assert!(
                setter.contains(&format!("The setter also sets `has_{name}`.")),
                "{setter}"
            );
        }
        // `concurrent` and `prefetch` have no `has_*` member, so C states
        // what `0` means, as `main`'s hand-written reader docs did.
        for (members, name) in [
            (&reader, "concurrent"),
            (&reader, "prefetch"),
            (&read, "concurrent"),
        ] {
            let member = doc(members, "    ///", &format!("    pub {name}: "));
            assert!(!member.contains("has_"), "{member}");
            assert!(member.ends_with("`0` is the default."), "{member}");
        }
        let setter = doc(
            &c,
            "    ///",
            "    pub unsafe extern \"C\" fn opendal_reader_options_set_prefetch(",
        );
        assert!(
            setter.ends_with("@param prefetch The value to set; `0` is the default."),
            "{setter}"
        );
        for (option, skips_zero) in [
            ("ReaderWithContentLengthHint", false),
            ("ReaderWithConcurrent", true),
            ("ReaderWithChunk", true),
            ("ReaderWithGap", true),
            ("ReaderWithPrefetch", true),
        ] {
            let option = doc(&go, "//", &format!("func {option}("));
            assert_eq!(
                option.ends_with("A value of 0 leaves it unset."),
                skips_zero,
                "{option}"
            );
        }

        // Write strings are borrowed as read strings are, and so are the user
        // metadata pairs, which have their own NULL and duplicate rules.
        let write = format!("\n{}", c_struct(&c, "opendal_write_options"));
        for name in [
            "cache_control",
            "content_type",
            "content_disposition",
            "content_encoding",
            "if_match",
            "if_none_match",
        ] {
            let member = doc(&write, "    ///", &format!("    pub {name}: "));
            assert!(
                member.contains(&format!(
                    "`opendal_write_options_set_{name}()` stores this pointer without copying"
                )) && member.contains("`opendal_write_options_free()` does not free it"),
                "{member}"
            );
            let option = doc(
                &go,
                "//",
                &format!("func WriteWith{}(", super::super::to_pascal(name)),
            );
            assert!(
                option.ends_with("An empty string leaves it unset."),
                "{option}"
            );
        }
        let rules = "A pair whose `key` or `value` is NULL is skipped, and a later pair \
                     replaces an earlier pair with the same key.";
        let words = |text: String| text.split_whitespace().collect::<Vec<_>>().join(" ");
        let member = words(doc(&write, "    ///", "    pub user_metadata: "));
        assert!(
            member.ends_with(&format!(
                "NULL or a `user_metadata_len` of `0` means unset. \
                 `opendal_write_options_set_user_metadata()` stores this pointer without \
                 copying the pairs or their strings, and `opendal_write_options_free()` does \
                 not free them, so they must stay valid until the function that takes these \
                 options returns. {rules}"
            )),
            "{member}"
        );
        assert_eq!(
            doc(&write, "    ///", "    pub user_metadata_len: "),
            "The number of pairs at `user_metadata`."
        );
        let setter = words(doc(
            &c,
            "    ///",
            "    pub unsafe extern \"C\" fn opendal_write_options_set_user_metadata(",
        ));
        assert!(
            setter.ends_with(&format!(
                "The setter stores `pairs` without copying the pairs or their strings, so \
                 they must stay valid until a function that takes `opts`, such as \
                 `opendal_operator_write_with()`, returns. {rules} \
                 @param opts The opendal_write_options to modify. \
                 @param pairs The pairs to borrow; NULL unsets it. \
                 @param len The number of pairs at `pairs`; `0` unsets it."
            )),
            "{setter}"
        );
        let option = doc(&go, "//", "func WriteWithUserMetadata(");
        assert!(
            option.ends_with("An empty map leaves it unset."),
            "{option}"
        );
        let member = doc(&write, "    ///", "    pub chunk: ");
        assert!(
            member.ends_with("`has_chunk` controls whether this value applies."),
            "{member}"
        );
        let member = doc(&write, "    ///", "    pub concurrent: ");
        assert!(member.ends_with("`0` is the default."), "{member}");
        for (option, skips_zero) in [
            ("WriteWithAppend", false),
            ("WriteWithIfNotExists", false),
            ("WriteWithConcurrent", true),
            ("WriteWithChunk", true),
        ] {
            let option = doc(&go, "//", &format!("func {option}("));
            assert_eq!(
                option.ends_with("A value of 0 leaves it unset."),
                skips_zero,
                "{option}"
            );
        }

        // Copy strings are borrowed as write strings are.
        let copy = format!("\n{}", c_struct(&c, "opendal_copy_options"));
        for name in ["if_match", "source_version"] {
            let member = doc(&copy, "    ///", &format!("    pub {name}: "));
            assert!(
                member.ends_with(&format!(
                    "NULL means unset. A non-NULL value must point to a readable, \
                     nul-terminated UTF-8 string. `opendal_copy_options_set_{name}()` stores this \
                     pointer without copying the string, and `opendal_copy_options_free()` does \
                     not free it, so the string must stay valid until the function that takes \
                     these options returns."
                )),
                "{member}"
            );
            let setter = doc(
                &c,
                "    ///",
                &format!("    pub unsafe extern \"C\" fn opendal_copy_options_set_{name}("),
            );
            assert!(
                setter.contains(&format!(
                    "A non-NULL `{name}` must point to a readable, nul-terminated UTF-8 string. \
                     The setter stores it without copying it"
                )) && setter.ends_with(&format!(
                    "@param {name} The string to borrow; NULL unsets it."
                )),
                "{setter}"
            );
            let option = doc(
                &go,
                "//",
                &format!("func CopyWith{}(", super::super::to_pascal(name)),
            );
            assert!(
                option.ends_with("An empty string leaves it unset."),
                "{option}"
            );
        }
        for name in ["source_content_length_hint", "chunk"] {
            let member = doc(&copy, "    ///", &format!("    pub {name}: "));
            assert!(
                member.ends_with(&format!(
                    "`has_{name}` controls whether this value applies."
                )),
                "{member}"
            );
            let setter = doc(
                &c,
                "    ///",
                &format!("    pub unsafe extern \"C\" fn opendal_copy_options_set_{name}("),
            );
            assert!(
                setter.contains(&format!("The setter also sets `has_{name}`.")),
                "{setter}"
            );
        }
        let member = doc(&copy, "    ///", "    pub concurrent: ");
        assert!(member.ends_with("`0` is the default."), "{member}");
        // Go skips a zero count, but passes a zero content length hint.
        for (option, skips_zero) in [
            ("CopyWithIfNotExists", false),
            ("CopyWithSourceContentLengthHint", false),
            ("CopyWithConcurrent", true),
            ("CopyWithChunk", true),
        ] {
            let option = doc(&go, "//", &format!("func {option}("));
            assert_eq!(
                option.ends_with("A value of 0 leaves it unset."),
                skips_zero,
                "{option}"
            );
        }

        let setter = doc(
            &c,
            "    ///",
            "    pub unsafe extern \"C\" fn opendal_stat_options_set_if_modified_since(",
        );
        assert!(
            setter.contains("also sets `has_if_modified_since`"),
            "{setter}"
        );
        assert!(setter.contains("`OPENDAL_CONFIG_INVALID`"), "{setter}");

        let option = doc(&go, "//", "func StatWithVersion(");
        assert!(
            option.contains("An empty string leaves it unset."),
            "{option}"
        );
        let option = doc(&go, "//", "func StatWithIfModifiedSince(");
        assert!(
            option.contains("`t.UnixMilli()`") && option.contains("`CodeConfigInvalid`"),
            "{option}"
        );
    }

    /// The conversion reads every member, so each struct doc tells a caller
    /// that declares the struct to initialize all of them. Ownership and
    /// lifetime differ per member, so only member and setter docs state them.
    #[test]
    fn test_c_struct_docs_state_initialization() {
        let (c, _) = render(&core_options());
        let struct_doc =
            |name: &str| paragraphs(doc_above(&c, "///", &format!("pub struct {name} {{")));
        let rule = |name: &str, inactive: &str| {
            format!(
                "A caller that declares the struct itself must initialize every member, for \
                 example with `{name} opts = {{0}};`, because a function that takes these options \
                 reads every member{inactive}."
            )
        };
        for (name, inactive) in [
            ("opendal_list_options", ""),
            ("opendal_delete_options", ""),
            (
                "opendal_copy_options",
                ", also one whose `has_*` member is false",
            ),
            (
                "opendal_read_options",
                ", also one whose `has_*` member is false",
            ),
        ] {
            let doc = struct_doc(name);
            let at = doc
                .iter()
                .position(|p| p.starts_with(&format!("Use `{name}_new()`")))
                .unwrap_or_else(|| panic!("{name}: {doc:?}"));
            assert_eq!(doc[at + 1], rule(name, inactive), "{name}");
        }
    }

    /// A rewrite that no longer matches core's docs fails generation, so it
    /// never goes stale silently.
    #[test]
    fn test_rewrites_must_match_core() {
        let mut parsed = core_options();
        let read = parsed.iter_mut().find(|o| o.name == "ReadOptions").unwrap();
        for line in &mut read.doc {
            *line = line.replace("a zero limit or an empty range", "an empty range");
        }
        let err = build(&parsed, &names()).err().unwrap().to_string();
        assert_eq!(
            err,
            "core ReadOptions docs no longer contain `A read with a zero limit or an empty \
             range validates`; review its C and Go rewrite"
        );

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
            *line = line.replace("otherwise the read returns", "otherwise it returns");
        }
        let err = build(&parsed, &names()).err().unwrap().to_string();
        assert_eq!(
            err,
            "core ReaderOptions docs no longer contain ``if_modified_since`; otherwise the read \
             returns`; review its C and Go rewrite"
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
            model(&[("limit", &["Unused."])]),
            "`ReadOptions` has a doc for `limit`, which it does not release"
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

    /// The Go error paths of options whose keep-alive is a struct return its
    /// zero value, also for a copied string next to borrowed pairs.
    #[test]
    fn test_go_keep_alive_struct_error_paths() {
        let parsed = core_options();
        let core = parsed.iter().find(|o| o.name == "WriteOptions").unwrap();
        let spec = OptionsSpec {
            core: "WriteOptions",
            fields: &[
                ("content_language", Repr::OwnedString, "contentLanguage"),
                ("user_metadata", Repr::BorrowedPairs, "userMetadata"),
            ],
            binding_note: None,
            docs: &[],
            rewrites: &[],
        };
        let model = options_model(core, &spec, &names()).unwrap();
        let go = Environment::new()
            .render_str(include_str!("options_go.j2"), render_context(&[model]))
            .unwrap();
        let returns: Vec<&str> = go
            .lines()
            .map(str::trim)
            .filter(|line| line.starts_with("return nil, "))
            .collect();
        assert_eq!(
            returns, ["return nil, writeOptionsKeepAlive{}, err"; 3],
            "{go}"
        );
    }

    #[test]
    fn test_binding_doc_drops_rust_only_text() {
        let lines = [
            "Set `chunk`.",
            "`Some(0)` has the same behavior as `None`.",
            "",
            "Refer to the [performance guide](https://github.com/apache/opendal/tree/main/core/core/src/docs/performance)",
            "for more details.",
            "",
            "Refer to the [performance guide](https://github.com/apache/opendal/tree/main/core/core/src/docs/performance)",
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
                "guide](https://github.com/apache/opendal/tree/main/core/core/src/docs/performance)",
                "for even more details.",
                "",
                "A read with an empty range, such as one that",
                "`opendal_read_options_set_range(opts, offset, 0)` sets, validates the options.",
            ]
        );
        assert_eq!(
            binding_doc(&lines, spec, &names(), Lang::Go),
            [
                "Set `ReadWithChunk`.",
                "`0` has the same behavior as leaving it unset.",
                "",
                "Refer to the [performance guide](https://github.com/apache/opendal/tree/main/core/core/src/docs/performance)",
                "for even more details.",
                "",
                "A read with an empty range, such as one that",
                "`ReadWithRange(offset, 0)` sets, validates the options.",
            ]
        );
    }

    /// cbindgen lays a prototype out one parameter per line when a line of
    /// its doc comment is wider than 100 columns, so every C doc that
    /// `opendal.h` shows fits after its ` * `.
    #[test]
    fn test_c_docs_fit_the_header_line() {
        let (c, _) = render(&core_options());
        let mut in_conversion = false;
        for line in c.lines() {
            let line = line.trim_start();
            if line.starts_with("/// Copy these options into core") {
                in_conversion = true;
            } else if line.starts_with("pub(crate) unsafe fn to_core") {
                in_conversion = false;
            }
            let Some(doc) = line.strip_prefix("///") else {
                continue;
            };
            let doc = doc.strip_prefix(' ').unwrap_or(doc);
            assert!(in_conversion || doc.len() + 3 <= 100, "{doc}");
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

    /// The fields of the rendered conversion of `core` that keep a default.
    fn defaulted_fields(rendered: &str, core: &str) -> Vec<String> {
        let conversion = [
            format!("\n        options::{core} {{\n"),
            format!("\n        Ok(options::{core} {{\n"),
        ]
        .iter()
        .find_map(|start| rendered.split_once(start.as_str()))
        .and_then(|(_, rest)| rest.split("\n        }").next())
        .unwrap_or_else(|| panic!("the {core} conversion must be rendered"));
        conversion
            .lines()
            .filter_map(|line| line.trim().strip_suffix(','))
            .filter_map(|field| field.split_once(": "))
            .filter(|(_, value)| ["None", "false", "0", "Default::default()"].contains(value))
            .map(|(name, _)| name.to_owned())
            .collect()
    }

    #[test]
    fn test_conversion_defaults_unreleased_fields() {
        let (rendered, _) = render(&core_options());
        // The conversions read strings through raw pointers, so safe code must
        // not reach them through a `From` or `TryFrom` impl.
        assert!(!rendered.contains("impl From<"), "{rendered}");
        assert!(!rendered.contains("impl TryFrom<"), "{rendered}");
        assert!(rendered.contains(
            "pub(crate) unsafe fn to_core(&self) -> opendal::Result<options::StatOptions> {"
        ));
        assert!(
            rendered.contains("pub(crate) unsafe fn to_core(&self) -> options::DeleteOptions {")
        );
        assert!(rendered.contains(
            "pub(crate) unsafe fn to_core(&self) -> opendal::Result<options::ReadOptions> {"
        ));
        assert!(rendered.contains(
            "pub(crate) unsafe fn to_core(&self) -> opendal::Result<options::ReaderOptions> {"
        ));
        assert!(
            rendered.contains("pub(crate) unsafe fn to_core(&self) -> options::WriteOptions {")
        );
        assert!(rendered.contains("pub(crate) unsafe fn to_core(&self) -> options::CopyOptions {"));
        // rustfmt output of main's hand-written conversion, which keeps
        // `chunk`, `gap`, and `content_length_hint` unset unless their
        // `has_*` member is true.
        for expected in [
            "            range: BytesRange::new(self.offset, self.has_length.then_some(self.length)),\n",
            "            content_length_hint: self\n                .has_content_length_hint\n                .then_some(self.content_length_hint),\n",
            "            concurrent: self.concurrent,\n",
            "            chunk: self.has_chunk.then_some(self.chunk),\n",
            "            gap: self.has_gap.then_some(self.gap),\n",
            "            prefetch: self.prefetch,\n",
            "            user_metadata: unsafe { self.user_metadata_map() },\n",
            "            source_content_length_hint: self\n                .has_source_content_length_hint\n                .then_some(self.source_content_length_hint),\n",
        ] {
            assert!(rendered.contains(expected), "{expected}");
        }
        // `glob`, the conditions, and `checksum` are the core options that C
        // and Go do not expose (#9323).
        assert_eq!(defaulted_fields(&rendered, "ListOptions"), ["glob"]);
        assert_eq!(
            defaulted_fields(&rendered, "StatOptions"),
            ["if_version_match", "if_version_not_match", "checksum"]
        );
        assert_eq!(
            defaulted_fields(&rendered, "DeleteOptions"),
            [
                "if_match",
                "if_none_match",
                "if_version_match",
                "if_version_not_match",
                "if_not_changed"
            ]
        );
        assert_eq!(
            defaulted_fields(&rendered, "ReadOptions"),
            [
                "limit",
                "if_version_match",
                "if_version_not_match",
                "checksum"
            ]
        );
        assert_eq!(
            defaulted_fields(&rendered, "ReaderOptions"),
            ["if_version_match", "if_version_not_match", "checksum"]
        );
        assert_eq!(
            defaulted_fields(&rendered, "WriteOptions"),
            [
                "content_language",
                "expires",
                "if_version_match",
                "if_version_not_match",
                "if_not_changed"
            ]
        );
        assert_eq!(
            defaulted_fields(&rendered, "CopyOptions"),
            [
                "if_none_match",
                "if_version_match",
                "if_version_not_match",
                "if_not_changed",
                "user_metadata",
                "content_type",
                "content_language"
            ]
        );
        // The core options parser skips write `checksum`, which keeps its
        // default through the struct update, and only there.
        assert_eq!(rendered.matches("..Default::default()").count(), 1);
        assert!(rendered.contains(
            "            chunk: self.has_chunk.then_some(self.chunk),\n            ..Default::default()\n        }\n"
        ));
    }

    #[test]
    fn test_released_fields_must_stay_in_core() {
        for (core, name) in [
            ("ListOptions", "start_after"),
            ("StatOptions", "if_modified_since"),
            ("DeleteOptions", "recursive"),
            ("ReadOptions", "range"),
            ("ReadOptions", "content_length_hint"),
            ("ReaderOptions", "if_none_match"),
            ("ReaderOptions", "prefetch"),
            ("WriteOptions", "if_not_exists"),
            ("WriteOptions", "user_metadata"),
            ("CopyOptions", "source_version"),
            ("CopyOptions", "source_content_length_hint"),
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
        // encode, so `start_after` never silently becomes a `bool` member.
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
                "gap",
                OptionKind::OptionU64,
                "`gap` has kind OptionU64",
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
                "gap",
                OptionKind::Usize,
                "`gap` has kind Usize",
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

    /// Expectations are rustfmt 1.9 output with the repository's
    /// `rustfmt.toml`, since the Go generated-code check skips `cargo fmt`.
    #[test]
    fn test_conversion_layout_matches_rustfmt() {
        let args = |values: &[&str]| values.iter().map(|v| v.to_string()).collect::<Vec<_>>();
        assert_eq!(
            unsafe_call_field(
                "if_none_match",
                "optional_string",
                &args(&["self.if_none_match", "\"if_none_match\""])
            )
            .unwrap(),
            ["if_none_match: unsafe { optional_string(self.if_none_match, \"if_none_match\") },"]
        );
        assert_eq!(
            unsafe_call_field(
                "override_content_type",
                "optional_string",
                &args(&["self.override_content_type", "\"override_content_type\""])
            )
            .unwrap(),
            [
                "override_content_type: unsafe {",
                "    optional_string(self.override_content_type, \"override_content_type\")",
                "},",
            ]
        );
        assert_eq!(
            unsafe_call_field(
                "override_content_disposition",
                "optional_string",
                &args(&[
                    "self.override_content_disposition",
                    "\"override_content_disposition\""
                ])
            )
            .unwrap(),
            [
                "override_content_disposition: unsafe {",
                "    optional_string(",
                "        self.override_content_disposition,",
                "        \"override_content_disposition\",",
                "    )",
                "},",
            ]
        );
        assert_eq!(
            layout_call(
                FIELD_INDENT,
                "abcdefghijk: ",
                "optional_timestamp",
                &args(&[
                    "self.has_abcdefghijk",
                    "self.abcdefghijk",
                    "\"abcdefghijk\""
                ]),
                ")?,"
            )
            .unwrap(),
            [
                "abcdefghijk: optional_timestamp(self.has_abcdefghijk, self.abcdefghijk, \"abcdefghijk\")?,"
            ]
        );
        assert_eq!(
            layout_call(
                FIELD_INDENT,
                "if_modified_since: ",
                "optional_timestamp",
                &args(&[
                    "self.has_if_modified_since",
                    "self.if_modified_since",
                    "\"if_modified_since\""
                ]),
                ")?,"
            )
            .unwrap(),
            [
                "if_modified_since: optional_timestamp(",
                "    self.has_if_modified_since,",
                "    self.if_modified_since,",
                "    \"if_modified_since\",",
                ")?,",
            ]
        );
        // Arguments 60 wide stay on one line; 61 wide go vertical.
        let a = "c".repeat(25);
        let b = "c".repeat(26);
        assert_eq!(
            layout_call(
                FIELD_INDENT,
                "g: ",
                "optional_string",
                &args(&[&format!("self.{a}"), &format!("\"{b}\"")]),
                "),"
            )
            .unwrap()
            .len(),
            1
        );
        assert_eq!(
            layout_call(
                FIELD_INDENT,
                "h: ",
                "optional_string",
                &args(&[&format!("self.{b}"), &format!("\"{b}\"")]),
                "),"
            )
            .unwrap()
            .len(),
            4
        );
    }
}
