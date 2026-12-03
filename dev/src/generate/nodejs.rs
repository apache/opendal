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

//! Generator for the Node.js binding.

use super::capability::{self, CapabilityField};
use super::checksum::{self, WriteChecksumForm};
use super::core_options::{self, OptionKind, OptionsStruct};
use super::metadata::{self, MetadataKind};
use super::rustdoc::rewrite_code_spans;
use anyhow::{Result, bail};
use minijinja::value::Serde;
use minijinja::{Environment, context};
use serde::Serialize;
use std::fs;
use std::path::Path;

pub fn generate(workspace_dir: &Path) -> Result<()> {
    generate_capability(workspace_dir)?;
    generate_checksum(workspace_dir)?;
    generate_metadata(workspace_dir)?;
    generate_options(workspace_dir)
}

/// Render `bindings/nodejs/src/capability.rs` from
/// `core/core/src/types/capability.rs`, so that the JS `Capability` exposes
/// every core capability field with its core doc comment.
///
/// `generated.d.ts` is derived from this file by `napi build`.
fn generate_capability(workspace_dir: &Path) -> Result<()> {
    let source = workspace_dir.join("core/core/src/types/capability.rs");
    let fields = capability::parse(&source)?;

    let mut env = Environment::new();
    env.add_template("capability_rs", include_str!("nodejs/capability_rs.j2"))?;
    let rendered = env
        .get_template("capability_rs")?
        .render(context! { fields => Serde(&fields) })?;

    let output = workspace_dir.join("bindings/nodejs/src/capability.rs");
    fs::write(output, format!("{rendered}\n"))?;
    Ok(())
}

/// Render model for one accessor of the JS `Metadata` class. Every per-kind
/// decision is precomputed in `metadata_field` so the template stays purely
/// structural.
#[derive(Serialize)]
struct MetadataField {
    /// snake_case accessor name, as in core. napi exposes it in camelCase.
    name: String,
    /// The core return shape, or `None` for `checksum`. The template adds
    /// `isFile()` and `isDirectory()` after `mode`.
    kind: Option<MetadataKind>,
    /// First paragraph of the core accessor doc, unless it does not hold for
    /// the JS form.
    doc: String,
    /// Extra doc paragraph for shapes whose JS form needs explaining, empty
    /// when none.
    note: String,
    /// `getter` for a JS property, empty for a JS method.
    napi: String,
    /// Rust return type of the napi accessor.
    rs_type: String,
    /// Expression that converts the core value, reading from `self.0`.
    rs_expr: String,
}

/// Render `bindings/nodejs/src/metadata.rs` from the accessors of
/// `core/core/src/types/metadata.rs`, so that the JS `Metadata` exposes every
/// core accessor with its core doc comment.
///
/// `generated.d.ts` is derived from this file by `napi build`.
fn generate_metadata(workspace_dir: &Path) -> Result<()> {
    let source = workspace_dir.join("core/core/src/types/metadata.rs");
    let fields: Vec<MetadataField> = metadata::parse_accessors(&source)?
        .into_iter()
        .map(metadata_field)
        .collect::<Result<_>>()?;

    let mut env = Environment::new();
    env.add_template("metadata_rs", include_str!("nodejs/metadata_rs.j2"))?;
    let rendered = env
        .get_template("metadata_rs")?
        .render(context! { fields => Serde(&fields) })?;

    let output = workspace_dir.join("bindings/nodejs/src/metadata.rs");
    fs::write(output, format!("{rendered}\n"))?;
    Ok(())
}

/// Precompute how one core accessor surfaces in JS.
///
/// This table is the only place that maps a core return shape to its JS
/// form. It keeps the types the binding exposed before codegen, so existing
/// code sees no change: booleans are methods like `fs.Stats#isFile()`,
/// everything else is a nullable getter, timestamps are RFC 3339 strings, and
/// user metadata is a plain object, and the checksum is a [`generate_checksum`]
/// object. The match is exhaustive, so a new shape in `metadata.rs` fails to
/// compile here until it is mapped.
fn metadata_field(accessor: metadata::MetadataAccessor) -> Result<MetadataField> {
    if accessor.name == "checksum" && accessor.output == syn::parse_quote!(-> Option<Checksum>) {
        return Ok(MetadataField {
            name: accessor.name,
            kind: None,
            doc: accessor.doc,
            note: "Each read returns a new object, so mutating it does not update this `Metadata`."
                .to_string(),
            napi: "getter".to_string(),
            rs_type: "napi::Result<Option<crate::checksum::Checksum>>".to_string(),
            rs_expr: "self.0\n            .checksum()\n            \
                      .map(crate::checksum::Checksum::try_from)\n            \
                      .transpose()"
                .to_string(),
        });
    }

    let f = accessor.into_field()?;
    let name = f.name;
    let mut doc = f.doc;
    let getter = "getter".to_string();
    let method = String::new();

    let (napi, rs_type, rs_expr, note) = match f.kind {
        MetadataKind::Mode => (
            getter,
            "Option<crate::EntryMode>",
            format!("Some(self.0.{name}().into())"),
            "",
        ),
        MetadataKind::Bool => (method, "bool", format!("self.0.{name}()"), ""),
        MetadataKind::U64 => (getter, "Option<u64>", format!("Some(self.0.{name}())"), ""),
        MetadataKind::OptionBool => (
            method,
            "Option<bool>",
            format!("self.0.{name}()"),
            "Returns `null` when the service does not report it.",
        ),
        MetadataKind::OptionStr => (
            getter,
            "Option<String>",
            format!("self.0.{name}().map(|v| v.to_string())"),
            "",
        ),
        MetadataKind::OptionTimestamp => (
            getter,
            "Option<String>",
            format!("self.0.{name}().map(|v| v.to_string())"),
            "The time is formatted as RFC 3339, like `1996-12-19T16:39:57Z`.",
        ),
        MetadataKind::OptionUserMetadata => {
            // Core returns a borrowed view, while JS receives a copy, so the
            // core doc would be misleading here.
            doc = format!(
                "Return a copy of this entry's {} as a plain object, or `null` when absent.",
                name.replace('_', " ")
            );
            (
                getter,
                "Option<std::collections::HashMap<String, String>>",
                format!(
                    "self.0.{name}().map(|m| \
                     m.into_iter().map(|(k, v)| (k.to_string(), v.to_string())).collect())"
                ),
                "Each read returns a new object, so mutating it does not update this `Metadata`.",
            )
        }
    };

    Ok(MetadataField {
        name,
        kind: Some(f.kind),
        doc,
        note: note.to_string(),
        napi,
        rs_type: rs_type.to_string(),
        rs_expr,
    })
}

/// The JS name of each field of core `Checksum`, as `(core, napi)`.
const CHECKSUM_FIELDS: [(&str, &str); 2] = [("algo", "algorithm"), ("value", "value")];

/// Render `bindings/nodejs/src/checksum.rs` from
/// `core/core/src/types/checksum.rs`: the JS `Checksum` object with the core
/// docs, and its conversions by the names in [`checksum::CHECKSUM_ALGORITHMS`]
/// and [`checksum::WRITE_CHECKSUMS`].
///
/// `generated.d.ts` is derived from this file by `napi build`.
fn generate_checksum(workspace_dir: &Path) -> Result<()> {
    let core = checksum::parse(&workspace_dir.join("core/core/src/types/checksum.rs"))?;
    let rendered = render_checksum(&core)?;
    let output = workspace_dir.join("bindings/nodejs/src/checksum.rs");
    fs::write(output, format!("{rendered}\n"))?;
    Ok(())
}

fn render_checksum(core: &checksum::CoreChecksum) -> Result<String> {
    let names: Vec<&str> = core.fields.iter().map(|(name, _)| name.as_str()).collect();
    if names != CHECKSUM_FIELDS.map(|(core, _)| core) {
        bail!("core `Checksum` has the fields {names:?}; map each one in `CHECKSUM_FIELDS`");
    }
    let fields: Vec<(&str, &[String])> = CHECKSUM_FIELDS
        .iter()
        .zip(&core.fields)
        .map(|(&(_, napi), (_, doc))| (napi, doc.as_slice()))
        .collect();

    let quoted = |name: &str| format!("'{name}'");
    let algorithms: Vec<String> = checksum::CHECKSUM_ALGORITHMS
        .iter()
        .map(|&(name, _)| quoted(name))
        .collect();
    let write_names: Vec<(&str, &str)> = checksum::WRITE_CHECKSUMS
        .iter()
        .filter_map(|&(variant, form)| match form {
            WriteChecksumForm::Name(name) => Some((name, variant)),
            _ => None,
        })
        .collect();
    let algorithm_variant =
        write_checksum_variant(checksum::WRITE_CHECKSUMS, WriteChecksumForm::Algorithm)?;
    let digest_variant =
        write_checksum_variant(checksum::WRITE_CHECKSUMS, WriteChecksumForm::Digest)?;
    let write_strings: Vec<String> = write_names
        .iter()
        .map(|&(name, _)| quoted(name))
        .chain(algorithms.iter().cloned())
        .collect();

    let mut env = Environment::new();
    env.add_template("checksum_rs", include_str!("nodejs/checksum_rs.j2"))?;
    Ok(env.get_template("checksum_rs")?.render(context! {
        doc => Serde(&core.doc),
        fields => Serde(&fields),
        algorithm_ts => algorithms.join(" | "),
        algorithms => Serde(checksum::CHECKSUM_ALGORITHMS),
        write_names => Serde(&write_names),
        algorithm_variant => algorithm_variant,
        digest_variant => digest_variant,
        algorithm_list => algorithms.join(", "),
        write_list => write_strings.join(", "),
    })?)
}

/// The core `WriteChecksum` variant that a JS algorithm name or `Checksum`
/// selects. JS has one string form for names and one object form for digests,
/// so `table` must give each form to exactly one variant.
fn write_checksum_variant<'a>(
    table: &[(&'a str, WriteChecksumForm)],
    wanted: WriteChecksumForm,
) -> Result<&'a str> {
    let variants: Vec<&str> = table
        .iter()
        .filter(|&&(_, form)| form == wanted)
        .map(|&(variant, _)| variant)
        .collect();
    match variants[..] {
        [variant] => Ok(variant),
        _ => {
            bail!("Node.js needs one `WriteChecksum` variant of form {wanted:?}, not {variants:?}")
        }
    }
}

/// The TS type of the `checksum` member of `WriteOptions`: the
/// [`checksum::WRITE_CHECKSUMS`] names, an algorithm name, or a `Checksum`.
fn write_checksum_ts_type() -> String {
    let mut forms = Vec::new();
    for &(_, form) in checksum::WRITE_CHECKSUMS {
        match form {
            WriteChecksumForm::Name(name) => forms.push(format!("'{name}'")),
            WriteChecksumForm::Algorithm => forms.push("Checksum['algorithm']".to_string()),
            WriteChecksumForm::Digest => forms.push("Checksum".to_string()),
            WriteChecksumForm::Deferred => {}
        }
    }
    forms.join(" | ")
}

/// A core options struct that JS exposes, and the module it renders to.
struct JsOptions {
    /// The core struct name, which the napi struct keeps.
    name: &'static str,
    /// The module under `bindings/nodejs/src/options/`.
    module: &'static str,
    /// The core fields that JS exposes, in JS order, with their JS form.
    ///
    /// A core field missing here is not exposed in JS, and the conversion
    /// sets it to its default. Each form carries one core kind (see
    /// [`Js::kind`]), and generation fails when core changes the kind of an
    /// exposed field, so the JS type never changes silently. A form without a
    /// kind exposes a field that the core options parser does not mirror.
    fields: &'static [(&'static str, Js)],
    /// Exposed core fields that JS names differently, as `(core, napi)`.
    /// Every other field keeps its core name.
    renamed: &'static [(&'static str, &'static str)],
    /// JS docs that replace the core doc of a member, as `(napi member, doc
    /// lines)`, where the core doc does not hold for the JS methods. The
    /// `offset` and `size` members of a `range` need one.
    docs: &'static [(&'static str, &'static [&'static str])],
    /// Node.js wording for rendered core doc text that does not hold for the
    /// JS methods, as `(rendered text, JS text)`, with core's line breaks as
    /// `\n`. Generation fails when one matches nothing, so a reworded core doc
    /// gets reviewed again.
    rewrites: &'static [(&'static str, &'static str)],
    /// Set when JS passes these options in one object with the path that they
    /// apply to, such as a compose source.
    path: Option<JsPath>,
}

/// A JS object with a required `path` member before the exposed core fields.
/// Its conversion returns the path together with the core options.
struct JsPath {
    /// The napi struct name, which differs from the core struct name.
    name: &'static str,
    /// The doc of the `path` member, one entry per line.
    doc: &'static [&'static str],
}

/// The JS form of an exposed core option field. Each form keeps the type and
/// conversion that the binding used before codegen.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Js {
    /// An `Option<String>` as a `string`.
    String,
    /// A `bool` as a `boolean`. An omitted value is `false`.
    Bool,
    /// An `Option<usize>` as a `number` read as `u32`, so an explicit `0`
    /// reaches core as `Some(0)`.
    U32,
    /// A `usize` count as a `number` that `parse_count` checks. An omitted
    /// value is `0`.
    Count,
    /// A `usize` as a `number` read as `u32`. An omitted value is `0`.
    U32OrZero,
    /// An `Option<Timestamp>` as an ISO 8601 `string` that must parse.
    Timestamp,
    /// An `Option<HashMap<String, String>>` as a `Record<string, string>`.
    StringMap,
    /// An `Option<Duration>` as a `number` of seconds that
    /// `parse_expires_secs` checks, like the `expires` of the presign methods.
    Seconds,
    /// A `BytesRange` as the `offset` and `size` `bigint`s, which
    /// `bigint_to_u64` checks.
    OffsetSize,
    /// An `Option<u64>` as a `bigint` that `bigint_to_u64` checks.
    U64BigInt,
    /// An `Option<usize>` as a `bigint` that `bigint_to_usize` checks.
    UsizeBigInt,
    /// An `Option<Metadata>` as the JS `Metadata` class, copied when the
    /// options convert from JS.
    Metadata,
    /// The unmirrored `Option<WriteChecksum>` as a string or a JS `Checksum`
    /// (see [`write_checksum_ts_type`]).
    WriteChecksum,
}

impl Js {
    /// The core kind that this form carries, or `None` for a field that the
    /// core options parser does not mirror.
    const fn kind(self) -> Option<OptionKind> {
        Some(match self {
            Js::String => OptionKind::OptionString,
            Js::Bool => OptionKind::Bool,
            Js::U32 | Js::UsizeBigInt => OptionKind::OptionUsize,
            Js::Count | Js::U32OrZero => OptionKind::Usize,
            Js::Timestamp => OptionKind::OptionTimestamp,
            Js::StringMap => OptionKind::OptionStringMap,
            Js::Seconds => OptionKind::OptionDuration,
            Js::OffsetSize => OptionKind::BytesRange,
            Js::U64BigInt => OptionKind::OptionU64,
            Js::Metadata => OptionKind::OptionMetadata,
            Js::WriteChecksum => return None,
        })
    }
}

const LIST_OPTIONS: JsOptions = JsOptions {
    name: "ListOptions",
    module: "list",
    fields: &[
        ("limit", Js::U32),
        ("start_after", Js::String),
        ("recursive", Js::Bool),
        ("versions", Js::Bool),
        ("deleted", Js::Bool),
        ("glob", Js::String),
    ],
    renamed: &[],
    docs: &[],
    // The Node.js binding enables core's default `auto-simulate` feature.
    rewrites: &[(
        concat!(
            "otherwise `crate::layers::SimulateLayer`\n",
            "(installed automatically by the default `auto-simulate` feature) evaluates\n",
            "patterns client-side.",
        ),
        "otherwise OpenDAL evaluates\npatterns client-side.",
    )],
    path: None,
};

const STAT_OPTIONS: JsOptions = JsOptions {
    name: "StatOptions",
    module: "stat",
    fields: &[
        ("version", Js::String),
        ("if_match", Js::String),
        ("if_none_match", Js::String),
        ("if_modified_since", Js::Timestamp),
        ("if_unmodified_since", Js::Timestamp),
        ("override_content_type", Js::String),
        ("override_cache_control", Js::String),
        ("override_content_disposition", Js::String),
        ("if_version_match", Js::String),
        ("if_version_not_match", Js::String),
        ("checksum", Js::Bool),
    ],
    renamed: &[],
    docs: &[],
    rewrites: &[],
    path: None,
};

const DELETE_OPTIONS: JsOptions = JsOptions {
    name: "DeleteOptions",
    module: "delete",
    fields: &[
        ("version", Js::String),
        ("recursive", Js::Bool),
        ("if_match", Js::String),
        ("if_none_match", Js::String),
        ("if_version_match", Js::String),
        ("if_version_not_match", Js::String),
        ("if_not_changed", Js::Metadata),
    ],
    renamed: &[],
    docs: &[],
    rewrites: &[],
    path: None,
};

const READ_OPTIONS: JsOptions = JsOptions {
    name: "ReadOptions",
    module: "read",
    fields: &[
        ("version", Js::String),
        ("concurrent", Js::Count),
        ("chunk", Js::U32),
        ("gap", Js::UsizeBigInt),
        ("range", Js::OffsetSize),
        ("if_match", Js::String),
        ("if_none_match", Js::String),
        ("if_modified_since", Js::Timestamp),
        ("if_unmodified_since", Js::Timestamp),
        ("override_content_type", Js::String),
        ("override_cache_control", Js::String),
        ("override_content_disposition", Js::String),
        ("limit", Js::U64BigInt),
        ("if_version_match", Js::String),
        ("if_version_not_match", Js::String),
        ("content_length_hint", Js::U64BigInt),
    ],
    renamed: &[
        ("override_content_type", "content_type"),
        ("override_cache_control", "cache_control"),
        ("override_content_disposition", "content_disposition"),
    ],
    // Core documents how `Reader::fetch` merges ranges, which JS does not
    // expose, and documents `range` in Rust range syntax.
    docs: &[
        (
            "gap",
            &[
                "Each call to `read()` or `readSync()` reads a single byte range, so `gap` has no effect.",
            ],
        ),
        (
            "offset",
            &[
                "Read from this byte offset instead of from the start of the file.",
                "",
                "An offset at or beyond the end of the file can return an empty buffer or",
                "fail the read, depending on the service and on `chunk`. A negative value,",
                "or one above `2^64 - 1`, fails the operation.",
            ],
        ),
        (
            "size",
            &[
                "Read this many bytes from `offset`. Without `size`, the read continues to",
                "the end of the file.",
                "",
                "A `size` of `0n` validates the other options, then returns an empty buffer",
                "without accessing storage. A file that ends before `offset` plus `size`",
                "fails the read. A negative value, or one above `2^64 - 1`, fails the",
                "operation.",
            ],
        ),
    ],
    // JS reads take an `offset` and a `size` but no suffix range, JS has no
    // `Writer::copy_from_options`, and `presignRead(path, expires)` takes no
    // options.
    rewrites: &[
        (
            "A read with a zero limit or an empty range validates",
            "A read with `{ limit: 0n }` or `{ size: 0n }` validates",
        ),
        (
            "A non-zero limit on a forward selection starting at or beyond EOF\n",
            "A non-zero `limit` with an `offset` at or beyond the end of the file\n",
        ),
        (
            "Without a limit, bounded forward ranges require the\nfull requested length.",
            "Without a `limit`, a read with a `size` requires the\nfull requested length.",
        ),
        (
            concat!(
                "Setting a limit with a positive `chunk`, with `concurrent` greater\n",
                "than one, or when presigning a read produces",
            ),
            "Setting a `limit` with a positive `chunk` or with `concurrent` greater\nthan one produces",
        ),
        (
            concat!(
                "\n\n`crate::Writer::copy_from_options` copies at most the same number of\n",
                "bytes from the start of the selected range.",
            ),
            "",
        ),
        (
            "and an open-ended or nonempty suffix range first",
            "and no `size` first",
        ),
        (
            ", including for presigned read requests.",
            ". `presignRead(path, expires)` takes no options, so presigned reads cannot request one.",
        ),
    ],
    path: None,
};

const READER_OPTIONS: JsOptions = JsOptions {
    name: "ReaderOptions",
    module: "reader",
    fields: &[
        ("version", Js::String),
        ("concurrent", Js::Count),
        ("chunk", Js::U32),
        ("prefetch", Js::U32OrZero),
        ("gap", Js::UsizeBigInt),
        ("if_match", Js::String),
        ("if_none_match", Js::String),
        ("if_modified_since", Js::Timestamp),
        ("if_unmodified_since", Js::Timestamp),
        ("if_version_match", Js::String),
        ("if_version_not_match", Js::String),
        ("content_length_hint", Js::U64BigInt),
    ],
    renamed: &[],
    // Core documents how `Reader::fetch` merges ranges, which JS does not
    // expose.
    docs: &[(
        "gap",
        &[
            "Readers returned by `reader()` and `readerSync()` read the whole file as one range, so",
            "`gap`, which merges nearby ranges, has no effect.",
        ],
    )],
    // `reader()` and `readerSync()` read the whole file, without a suffix
    // range, `content_length_hint`, or `Reader::fetch`, so a positive `chunk`
    // makes them stat the file before they return.
    rewrites: &[
        (
            concat!(
                "Without `chunk`, only `crate::Reader::fetch`\n",
                "reads concurrently, with one request per merged range.",
            ),
            "Without `chunk`, `reader()` and `readerSync()` do not read concurrently.",
        ),
        (
            concat!(
                "Creating the reader checks the options and capabilities\n",
                "without accessing storage.",
            ),
            concat!(
                "Without a positive `chunk`, `reader()` and `readerSync()` check the\n",
                "options and capabilities without accessing storage, so a missing file or a\n",
                "failed condition surfaces when reading from the returned reader. With a\n",
                "positive `chunk` and no `contentLengthHint`, they first stat the file, so\n",
                "either can fail `reader()` and `readerSync()` instead.",
            ),
        ),
        (
            concat!(
                "A read with a positive `chunk` and an open-ended or suffix range first\n",
                "stats the file to learn its length, unless `contentLengthHint` is set\n",
                "or an earlier read from this reader observed the length. Unlike with\n",
                "`ReadOptions::chunk`, an empty suffix range also stats the file.",
            ),
            "`reader()` and `readerSync()` with a positive `chunk` first stat the file\n\
             to learn its length, unless `contentLengthHint` is set.",
        ),
        (
            "`ifModifiedSince`; otherwise the read returns",
            "`ifModifiedSince`; otherwise creating the reader fails with",
        ),
    ],
    path: None,
};

const WRITE_OPTIONS: JsOptions = JsOptions {
    name: "WriteOptions",
    module: "write",
    fields: &[
        ("append", Js::Bool),
        ("chunk", Js::UsizeBigInt),
        ("content_type", Js::String),
        ("content_disposition", Js::String),
        ("cache_control", Js::String),
        ("content_encoding", Js::String),
        ("user_metadata", Js::StringMap),
        ("if_match", Js::String),
        ("if_none_match", Js::String),
        ("if_not_exists", Js::Bool),
        ("concurrent", Js::Count),
        ("content_language", Js::String),
        ("expires", Js::Seconds),
        ("if_version_match", Js::String),
        ("if_version_not_match", Js::String),
        ("if_not_changed", Js::Metadata),
        ("checksum", Js::WriteChecksum),
    ],
    renamed: &[],
    docs: &[],
    // JS writes go through `write()`, `writeSync()`, and the writers that
    // `writer()` and `writerSync()` return. JS has no `if_not_changed` and no
    // reader metadata, the write `chunk` is a `bigint`, and a zero `expires`
    // fails in the binding before core sees it. JS has no `Writer::copy_from`
    // and takes the checksum forms of `write_checksum_ts_type`.
    rewrites: &[
        (
            concat!(
                "Creating a writer does not access storage, so\n",
                "depending on the service, a check against the stored file fails while\n",
                "writing or when closing the writer. Combining `ifNotChanged` with a\n",
                "conflicting `ifMatch` or `ifVersionMatch` fails before the writer\n",
                "exists, without accessing storage.",
            ),
            concat!(
                "`writer()` and `writerSync()` do not access storage, so depending on\n",
                "the service, a check against the stored file fails the returned\n",
                "writer's `write()` or `close()`. Combining `ifNotChanged` with a\n",
                "conflicting `ifMatch` or `ifVersionMatch` fails `writer()` and\n",
                "`writerSync()` before a writer exists, without accessing storage.",
            ),
        ),
        (
            concat!(
                "A later stat returns this metadata when the service exposes user metadata.\n",
                "`crate::Reader::metadata` may omit it, for example on `fs`.",
            ),
            concat!(
                "A later `stat()` or `statSync()` returns this metadata as `userMetadata`\n",
                "when the service exposes user metadata.",
            ),
        ),
        (
            concat!(
                "`crate::Operator::write_with` and `crate::Operator::write_options`\n",
                "without `chunk` pass the whole buffer to the service writer as one\n",
                "write. A service that splits the buffer internally, such as `fs` with\n",
                "`direct_io` on Linux, can write the parts concurrently.",
            ),
            concat!(
                "`write()` and `writeSync()` without `chunk` pass their content to the\n",
                "service writer as one write. A service that splits the buffer\n",
                "internally, such as `fs` with `direct_io` on Linux, can write the\n",
                "parts concurrently.",
            ),
        ),
        (
            "`0` has the same behavior as omitting it\n- When chunk size is set:",
            "`0n` has the same behavior as omitting it\n- When chunk size is set:",
        ),
        (
            "A\nsubsequent stat can retrieve the stored value with `Metadata::content_language`.",
            "A\nsubsequent `stat()` or `statSync()` can retrieve the stored value as\n`contentLanguage`.",
        ),
        (
            "A zero or\nunrepresentable duration produces",
            "A duration that\nthe service cannot represent produces",
        ),
        (
            concat!(
                "`WriteChecksum::Any` and `WriteChecksum::Fast` allow verification\n",
                "at the part or block level. `WriteChecksum::Algo` and\n",
                "`WriteChecksum::Expected` require full-file verification before\n",
                "commit. The write result's `Metadata::checksum` carries a verified\n",
                "full-file checksum when the service produces one.",
            ),
            concat!(
                "`'any'` allows verification at the part or block level. An algorithm\n",
                "name and a `Checksum` require full-file verification before commit.\n",
                "`write()` and `writeSync()` return a `Metadata` whose `checksum`\n",
                "carries a verified full-file checksum when the service produces one.",
            ),
        ),
        (
            concat!(
                "\n\nA writer with a checksum reads every copied range from the source and\n",
                "uploads it again when using `crate::Writer::copy_from`. Each copied\n",
                "byte costs download and upload bandwidth.",
            ),
            "",
        ),
        (
            "Append always rejects\n`Algo` and `Expected`.",
            "Append always rejects\nan algorithm name and a `Checksum`.",
        ),
        (
            "which may be\na non-temporary an error whose message includes `Unexpected`.",
            "which may be\na non-temporary error whose message includes `Unexpected`.",
        ),
        (
            "returns a\nnon-temporary an error whose message includes `Unexpected` and",
            "produces a\nnon-temporary error whose message includes `Unexpected`, and",
        ),
    ],
    path: None,
};

const COPY_OPTIONS: JsOptions = JsOptions {
    name: "CopyOptions",
    module: "copy",
    fields: &[
        ("if_not_exists", Js::Bool),
        ("if_match", Js::String),
        ("if_none_match", Js::String),
        ("if_version_match", Js::String),
        ("if_version_not_match", Js::String),
        ("if_not_changed", Js::Metadata),
        ("source_version", Js::String),
        ("user_metadata", Js::StringMap),
        ("content_type", Js::String),
        ("content_language", Js::String),
        ("source_content_length_hint", Js::U64BigInt),
        ("concurrent", Js::Count),
        ("chunk", Js::UsizeBigInt),
    ],
    renamed: &[],
    docs: &[],
    // `copy()` and `copySync()` return no metadata, and the copy `chunk` is a
    // `bigint`.
    rewrites: &[
        (
            concat!(
                "It can use\n",
                "the value to plan copied ranges and to construct the returned metadata.\n",
                "An incorrect value can therefore cause incomplete copy planning, failed\n",
                "requests, or incorrect result metadata.",
            ),
            concat!(
                "It can use\n",
                "the value to plan copied ranges. An incorrect value can therefore cause\n",
                "incomplete copy planning or failed requests.",
            ),
        ),
        (
            "Sets concurrent copy operations for this copier.",
            "Sets concurrent copy operations for this copy.",
        ),
        (
            "`0` has the same behavior as omitting it.",
            "`0n` has the same behavior as omitting it.",
        ),
    ],
    path: None,
};

const RENAME_OPTIONS: JsOptions = JsOptions {
    name: "RenameOptions",
    module: "rename",
    fields: &[("if_not_exists", Js::Bool)],
    renamed: &[],
    docs: &[],
    rewrites: &[],
    path: None,
};

const RESTORE_OPTIONS: JsOptions = JsOptions {
    name: "RestoreOptions",
    module: "restore",
    fields: &[("version", Js::String), ("if_not_exists", Js::Bool)],
    renamed: &[],
    docs: &[],
    rewrites: &[],
    path: None,
};

const DELETER_OPTIONS: JsOptions = JsOptions {
    name: "DeleterOptions",
    module: "deleter",
    fields: &[("concurrent", Js::Count)],
    renamed: &[],
    docs: &[],
    // JS has no `Deleter`; `remove()` and `removeSync()` take these options.
    rewrites: &[(
        "Options for creating a `crate::Deleter`.",
        "Options for `remove()` and `removeSync()`.",
    )],
    path: None,
};

const COMPOSE_OPTIONS: JsOptions = JsOptions {
    name: "ComposeOptions",
    module: "compose",
    fields: &[
        ("cache_control", Js::String),
        ("content_type", Js::String),
        ("content_disposition", Js::String),
        ("content_encoding", Js::String),
        ("user_metadata", Js::StringMap),
        ("if_match", Js::String),
        ("if_none_match", Js::String),
        ("if_version_match", Js::String),
        ("if_version_not_match", Js::String),
        ("if_not_exists", Js::Bool),
        ("if_not_changed", Js::Metadata),
        ("concurrent", Js::Count),
    ],
    renamed: &[],
    docs: &[],
    rewrites: &[],
    path: None,
};

const COMPOSE_SOURCE_OPTIONS: JsOptions = JsOptions {
    name: "ComposeSourceOptions",
    module: "compose_source",
    fields: &[
        ("version", Js::String),
        ("if_match", Js::String),
        ("if_not_changed", Js::Metadata),
    ],
    renamed: &[],
    docs: &[],
    // JS passes each source as one object with its path and options.
    rewrites: &[(
        "Options for one complete source object in a composition.",
        "One complete source object of `compose()` and `composeSync()`, with its\noptions.",
    )],
    path: Some(JsPath {
        name: "ComposeSource",
        doc: &[
            "The path of the source object.",
            "",
            "A string in the sources array is the same as an object with only this",
            "`path`.",
        ],
    }),
};

/// Render model for one field of a napi options object.
#[derive(Serialize)]
struct OptionsField {
    /// snake_case name, as in core. napi exposes it in camelCase.
    name: String,
    /// Rust type of the napi field. napi-rs derives the TS type from it,
    /// unless `ts_type` is set.
    rs_type: &'static str,
    /// TS type of the field when napi-rs cannot derive it, empty otherwise.
    ts_type: String,
    /// The core doc comment, one entry per line, followed by the JS note of
    /// the field's kind, if any.
    doc: Vec<String>,
}

/// One field of the core options literal that the conversion builds.
#[derive(Serialize)]
struct OptionsConversion {
    name: String,
    /// Expression that reads the JS value from `value`.
    expr: String,
}

/// Render `bindings/nodejs/src/options/<module>.rs` for each core options
/// struct that JS exposes, from `core/core/src/types/options.rs`.
///
/// `generated.d.ts` is derived from these files by `napi build`.
fn generate_options(workspace_dir: &Path) -> Result<()> {
    let parsed = core_options::parse(&workspace_dir.join("core/core/src/types/options.rs"))?;
    let capabilities = capability::parse(&workspace_dir.join("core/core/src/types/capability.rs"))?;

    let dir = workspace_dir.join("bindings/nodejs/src/options");
    fs::create_dir_all(&dir)?;
    for options in [
        &LIST_OPTIONS,
        &STAT_OPTIONS,
        &DELETE_OPTIONS,
        &READ_OPTIONS,
        &READER_OPTIONS,
        &WRITE_OPTIONS,
        &COPY_OPTIONS,
        &RENAME_OPTIONS,
        &RESTORE_OPTIONS,
        &DELETER_OPTIONS,
        &COMPOSE_OPTIONS,
        &COMPOSE_SOURCE_OPTIONS,
    ] {
        let rendered = render_options(&parsed, options, &capabilities)?;
        fs::write(
            dir.join(format!("{}.rs", options.module)),
            format!("{rendered}\n"),
        )?;
    }
    Ok(())
}

fn render_options(
    parsed: &[OptionsStruct],
    options: &JsOptions,
    capabilities: &[CapabilityField],
) -> Result<String> {
    let struct_name = options.name;
    let Some(core) = parsed.iter().find(|core| core.name == struct_name) else {
        bail!("core has no options struct `{struct_name}`");
    };

    let mut rewritten = vec![false; options.rewrites.len()];
    let doc = rewrite_doc(
        js_doc(&core.doc, options, capabilities),
        options.rewrites,
        &mut rewritten,
    );

    let mut fields = Vec::with_capacity(options.fields.len() + 1);
    if let Some(path) = &options.path {
        fields.push(OptionsField {
            name: "path".to_string(),
            rs_type: "String",
            ts_type: String::new(),
            doc: path.doc.iter().map(|line| line.to_string()).collect(),
        });
    }
    let mut fallible = false;
    for &(name, form) in options.fields {
        let core_doc = match form.kind() {
            Some(kind) => {
                let Some(field) = core.fields.iter().find(|field| field.name == name) else {
                    bail!("core {struct_name} has no field `{name}`");
                };
                if field.kind != kind {
                    bail!(
                        "core {struct_name}::{name} is {:?}, but its JS type was chosen for {kind:?}",
                        field.kind,
                    );
                }
                &field.doc
            }
            None => {
                let Some(field) = core.unmirrored.iter().find(|field| field.name == name) else {
                    bail!("core {struct_name} has no unmirrored field `{name}`");
                };
                &field.doc
            }
        };
        let js = js_type(js_name(options, name), form);
        fallible |= js.fallible;
        let members = match form {
            Js::OffsetSize => vec!["offset", "size"],
            _ => vec![js_name(options, name)],
        };
        for member in members {
            let mut doc = match options.docs.iter().find(|&&(js, _)| js == member) {
                Some((_, doc)) => doc.iter().map(|line| line.to_string()).collect(),
                None if form == Js::OffsetSize => bail!(
                    "{struct_name}::{member} needs a JS doc, because core documents \
                     `{name}` in Rust range syntax"
                ),
                None => rewrite_doc(
                    js_doc(core_doc, options, capabilities),
                    options.rewrites,
                    &mut rewritten,
                ),
            };
            if !js.note.is_empty() {
                doc.push(String::new());
                doc.extend(js.note.iter().map(|line| line.to_string()));
            }
            fields.push(OptionsField {
                name: member.to_string(),
                rs_type: js.rs_type,
                ts_type: js.ts_type.clone(),
                doc,
            });
        }
    }

    if fallible && options.path.is_some() {
        bail!("{struct_name} with a `path` member needs an infallible conversion");
    }

    if let Some(i) = rewritten.iter().position(|&matched| !matched) {
        bail!(
            "core {struct_name} docs no longer contain `{}`; review its Node.js rewrite",
            options.rewrites[i].0
        );
    }

    // List every core field instead of ending with `..Default::default()`, so
    // a new core field fails to compile in the binding until this file is
    // regenerated, and the regenerated conversion shows it as unexposed.
    let exposed = |core: &str| options.fields.iter().find(|&&(name, ..)| name == core);
    let mut conversions = Vec::with_capacity(core.fields.len());
    for field in &core.fields {
        let expr = if let Some(&(name, form)) = exposed(&field.name) {
            js_type(js_name(options, name), form).expr
        } else {
            "Default::default()".to_string()
        };
        conversions.push(OptionsConversion {
            name: field.name.clone(),
            expr,
        });
    }
    // The fields that the core options parser skips have no default in this
    // list, so the conversion ends with `..Default::default()` unless JS
    // exposes each of them.
    let mut has_unmirrored_fields = false;
    for field in &core.unmirrored {
        match exposed(&field.name) {
            Some(&(name, form)) => conversions.push(OptionsConversion {
                name: field.name.clone(),
                expr: js_type(js_name(options, name), form).expr,
            }),
            None => has_unmirrored_fields = true,
        }
    }

    let mut env = Environment::new();
    env.add_template("options_rs", include_str!("nodejs/options_rs.j2"))?;
    Ok(env.get_template("options_rs")?.render(context! {
        name => struct_name,
        js_name => options.path.as_ref().map_or(struct_name, |path| path.name),
        path => options.path.is_some(),
        doc => doc,
        fields => Serde(&fields),
        conversions => Serde(&conversions),
        fallible => fallible,
        has_unmirrored_fields => has_unmirrored_fields,
    })?)
}

/// Apply Node.js `rewrites` to rendered doc lines, and mark each rewrite that
/// matched in `matched`.
fn rewrite_doc(doc: Vec<String>, rewrites: &[(&str, &str)], matched: &mut [bool]) -> Vec<String> {
    if rewrites.is_empty() || doc.is_empty() {
        return doc;
    }
    let mut text = doc.join("\n");
    for (&(from, to), matched) in rewrites.iter().zip(matched) {
        if text.contains(from) {
            *matched = true;
            text = text.replace(from, to);
        }
    }
    text.split('\n').map(str::to_owned).collect()
}

/// The napi field name of an exposed core field.
fn js_name(options: &JsOptions, core: &'static str) -> &'static str {
    options
        .renamed
        .iter()
        .find(|&&(name, _)| name == core)
        .map_or(core, |&(_, napi)| napi)
}

/// How an exposed core option field surfaces in JS.
struct JsType {
    /// Rust type of the napi field.
    rs_type: &'static str,
    /// TS type of the napi field when napi-rs cannot derive it, empty
    /// otherwise.
    ts_type: String,
    /// Expression that converts the napi field back to the core field.
    expr: String,
    /// Whether `expr` can fail, which makes the conversion a `TryFrom`.
    fallible: bool,
    /// Extra doc paragraph, one entry per line, for JS forms that need
    /// explaining.
    note: &'static [&'static str],
}

/// The napi type of an exposed core option field in its JS form, and the
/// expression that converts the napi field `name` back.
///
/// The expressions are laid out as rustfmt formats them inside the struct
/// literal.
fn js_type(name: &str, form: Js) -> JsType {
    let infallible = |rs_type, expr| JsType {
        rs_type,
        ts_type: String::new(),
        expr,
        fallible: false,
        note: &[],
    };
    match form {
        Js::String => infallible("Option<String>", format!("value.{name}")),
        Js::Bool => infallible("Option<bool>", format!("value.{name}.unwrap_or_default()")),
        Js::U32 => infallible("Option<u32>", format!("value.{name}.map(|v| v as usize)")),
        Js::Count => JsType {
            rs_type: "Option<f64>",
            ts_type: String::new(),
            expr: format!(
                "value\n                .{name}\n                \
                 .map(|v| crate::validate::parse_count(v, \"{}\", 0))\n                \
                 .transpose()?\n                \
                 .unwrap_or_default()",
                heck::AsLowerCamelCase(name)
            ),
            fallible: true,
            note: &["The value must be an integer between 0 and 4294967295."],
        },
        Js::U32OrZero => infallible(
            "Option<u32>",
            format!("value.{name}.unwrap_or_default() as usize"),
        ),
        Js::Timestamp => JsType {
            rs_type: "Option<String>",
            ts_type: String::new(),
            expr: format!(
                "value\n                .{name}\n                \
                 .map(|v| super::parse_timestamp(&v, \"{}\"))\n                \
                 .transpose()?",
                heck::AsLowerCamelCase(name)
            ),
            fallible: true,
            note: &[
                "Pass an ISO 8601 string, such as `2024-01-01T00:00:00Z` or the result",
                "of `Date.prototype.toISOString()`. A string that does not parse fails",
                "the operation.",
            ],
        },
        Js::StringMap => infallible(
            "Option<std::collections::HashMap<String, String>>",
            format!("value.{name}"),
        ),
        Js::Seconds => JsType {
            rs_type: "Option<f64>",
            ts_type: String::new(),
            expr: format!(
                "value\n                .{name}\n                \
                 .map(crate::validate::parse_expires_secs)\n                \
                 .transpose()?"
            ),
            fallible: true,
            note: &["The unit is seconds. The value must be an integer between 1 and 4294967295."],
        },
        Js::OffsetSize => JsType {
            rs_type: "Option<napi::bindgen_prelude::BigInt>",
            ts_type: String::new(),
            expr: "super::bytes_range(value.offset, value.size)?".to_string(),
            fallible: true,
            note: &[],
        },
        Js::U64BigInt | Js::UsizeBigInt => JsType {
            rs_type: "Option<napi::bindgen_prelude::BigInt>",
            ts_type: String::new(),
            expr: format!(
                "value\n                .{name}\n                \
                 .map(|v| super::{}(&v, \"{}\"))\n                \
                 .transpose()?",
                if form == Js::U64BigInt {
                    "bigint_to_u64"
                } else {
                    "bigint_to_usize"
                },
                heck::AsLowerCamelCase(name)
            ),
            fallible: true,
            note: &["A negative value, or one above `2^64 - 1`, fails the operation."],
        },
        Js::Metadata => JsType {
            rs_type: "Option<super::MetadataArg>",
            ts_type: "Metadata".to_string(),
            expr: format!("value.{name}.map(super::MetadataArg::into_inner)"),
            fallible: false,
            note: &[
                "Pass a `Metadata` that this binding returned, such as the result of",
                "`stat()` or `statSync()`. Another value fails the operation.",
            ],
        },
        Js::WriteChecksum => JsType {
            rs_type: "Option<napi::bindgen_prelude::Either<String, crate::checksum::Checksum>>",
            ts_type: write_checksum_ts_type(),
            expr: format!(
                "value\n                .{name}\n                \
                 .map(crate::checksum::write_checksum)\n                \
                 .transpose()?"
            ),
            fallible: true,
            note: &[],
        },
    }
}

/// The core doc comment as it reads in JS. napi-rs copies it into
/// `generated.d.ts`.
///
/// Rustdoc links to code become plain code spans. Reference links to a
/// specification in [`SPECIFICATIONS`] point to its website page. Other crate
/// reference links keep their label.
///
/// Code spans that name a JS property use its JS name (see [`js_code_span`]).
/// OpenDAL error kinds appear in the JS error message. JS has no `Option`, so
/// "`Some(0)` has the same behavior as `None`" reads "`0` has the same
/// behavior as omitting it".
///
/// Core's paragraph that points to the performance guide is dropped, because
/// that guide covers the Rust API only. Only the exact paragraph is dropped,
/// so a reworded one shows up in review instead of disappearing.
fn js_doc(lines: &[String], options: &JsOptions, capabilities: &[CapabilityField]) -> Vec<String> {
    let mut doc = String::new();
    let mut first = true;
    for paragraph in lines.split(|line| line.is_empty()) {
        if paragraph.join(" ") == PERFORMANCE_GUIDE {
            continue;
        }
        if !first {
            doc.push('\n');
        }
        first = false;
        for line in paragraph {
            let line = rewrite_code_spans(&render_crate_reference_links(line), |code| {
                js_code_span(code, options, capabilities)
            });
            doc.push_str(
                &line
                    .replace(
                        "`crate::ErrorKind::Unsupported`",
                        "an error whose message includes `Unsupported`",
                    )
                    .replace(
                        "`Some(0)` has the same behavior as `None`",
                        "`0` has the same behavior as omitting it",
                    ),
            );
            doc.push('\n');
        }
    }

    for kind in [
        "NotFound",
        "ConditionNotMatch",
        "Conflict",
        "ConfigInvalid",
        "RangeNotSatisfied",
        "ChecksumMismatch",
        "Unexpected",
    ] {
        let reference = format!("`crate::ErrorKind::{kind}`");
        let error = format!("an error whose message includes `{kind}`");
        doc = doc
            .replace(
                &format!("returns {reference}"),
                &format!("produces {error}"),
            )
            .replace(
                &format!("returns\n{reference}"),
                &format!("produces\n{error}"),
            )
            .replace(&reference, &error);
    }
    doc.split_terminator('\n').map(str::to_owned).collect()
}

/// The paragraph that core options docs use to point to the Rust performance
/// guide.
const PERFORMANCE_GUIDE: &str = "Refer to the \
    [performance guide](https://github.com/apache/opendal/tree/main/core/core/src/docs/performance) \
    for more details.";

/// The specifications that the website publishes, as `(crate path, page)`.
const SPECIFICATIONS: &[(&str, &str)] = &[
    (
        "crate::docs::specs::conditional_operations",
        "https://opendal.apache.org/docs/specifications/conditional-operations/",
    ),
    (
        "crate::docs::specs::checksum",
        "https://opendal.apache.org/docs/specifications/checksum/",
    ),
];

/// Render the known specification links and keep only the label of other
/// reference-style links to crate items.
fn render_crate_reference_links(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut rest = line;
    while let Some(pos) = rest.find("][crate::") {
        let target = &rest[pos + 2..];
        let (Some(open), Some(close)) = (rest[..pos].rfind('['), target.find(']')) else {
            break;
        };
        out.push_str(&rest[..open]);
        if let Some(&(_, page)) = SPECIFICATIONS
            .iter()
            .find(|&&(path, _)| path == &target[..close])
        {
            out.push_str(&rest[open..=pos]);
            out.push_str(&format!("({page})"));
        } else {
            out.push_str(&rest[open + 1..pos]);
        }
        rest = &target[close + 1..];
    }
    out.push_str(rest);
    out
}

/// The JS name of a code span that names a property of the Node.js surface,
/// or `None` to keep the code span as written.
///
/// napi-rs exposes snake_case Rust names in lower camel case, so an exposed
/// field of these options like `start_after`, `ListOptions::start_after`, or
/// `Self::start_after` reads `startAfter`, a renamed one like the read
/// `override_content_type` reads `contentType`, and a core capability like
/// `Capability::list_with_start_after` reads `Capability.listWithStartAfter`,
/// the getter on the JS `Capability` that `op.capability()` returns. A core
/// `range` has no single JS name, so it stays as written.
fn js_code_span(
    code: &str,
    options: &JsOptions,
    capabilities: &[CapabilityField],
) -> Option<String> {
    let field = code
        .strip_prefix(options.name)
        .and_then(|field| field.strip_prefix("::"))
        .or_else(|| code.strip_prefix("Self::"))
        .unwrap_or(code);
    if let Some(&(name, ..)) = options
        .fields
        .iter()
        .find(|&&(name, form)| name == field && form != Js::OffsetSize)
    {
        return Some(heck::AsLowerCamelCase(js_name(options, name)).to_string());
    }
    let name = code
        .strip_prefix("crate::")
        .unwrap_or(code)
        .strip_prefix("Capability::")?;
    capabilities
        .iter()
        .any(|f| f.name == name)
        .then(|| format!("Capability.{}", heck::AsLowerCamelCase(name)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use regex::Regex;

    #[test]
    fn test_render_core_metadata() {
        let source = crate::workspace_dir().join("core/core/src/types/metadata.rs");
        let fields: Vec<MetadataField> = metadata::parse_accessors(&source)
            .unwrap()
            .into_iter()
            .map(|accessor| metadata_field(accessor).unwrap())
            .collect();

        let mut env = Environment::new();
        env.add_template("metadata_rs", include_str!("nodejs/metadata_rs.j2"))
            .unwrap();
        let rendered = env
            .get_template("metadata_rs")
            .unwrap()
            .render(context! { fields => Serde(&fields) })
            .unwrap();

        for expected in [
            "#[napi]\n    pub fn is_file(&self) -> bool",
            "#[napi]\n    pub fn is_directory(&self) -> bool",
            "#[napi]\n    pub fn is_current(&self) -> Option<bool>",
            "#[napi(getter)]\n    pub fn content_language(&self) -> Option<String>",
            concat!(
                "    /// Each read returns a new object, so mutating it does not update this `Metadata`.\n",
                "    #[napi(getter)]\n",
                "    pub fn checksum(&self) -> napi::Result<Option<crate::checksum::Checksum>> {\n",
                "        self.0\n",
                "            .checksum()\n",
                "            .map(crate::checksum::Checksum::try_from)\n",
                "            .transpose()\n",
                "    }\n",
            ),
        ] {
            assert!(rendered.contains(expected), "missing `{expected}`");
        }
        assert!(!rendered.contains("pub fn is_dir(&self)"));
        // JS receives a copy of user metadata, not core's borrowed view.
        assert!(!rendered.contains("borrowed"));
    }

    fn core_options(name: &str) -> OptionsStruct {
        let source = crate::workspace_dir().join("core/core/src/types/options.rs");
        core_options::parse(&source)
            .unwrap()
            .into_iter()
            .find(|options| options.name == name)
            .unwrap()
    }

    fn core_capabilities() -> Vec<CapabilityField> {
        capability::parse(&crate::workspace_dir().join("core/core/src/types/capability.rs"))
            .unwrap()
    }

    fn render(core: OptionsStruct, options: &JsOptions) -> Result<String> {
        render_options(&[core], options, &core_capabilities())
    }

    /// The napi struct, which napi-rs turns into `generated.d.ts`.
    fn napi_struct(rendered: &str) -> &str {
        let start = rendered.find("#[napi(object)]").unwrap();
        let end = rendered[start..].find("\n}\n").unwrap();
        &rendered[start..start + end]
    }

    /// The doc lines of one napi field, without their `///` prefix.
    fn field_doc<'a>(rendered: &'a str, field: &str) -> Vec<&'a str> {
        let napi = napi_struct(rendered);
        let end = napi.find(&format!("    pub {field}: ")).unwrap();
        let mut doc: Vec<&str> = napi[..end]
            .lines()
            .rev()
            .take_while(|line| line.starts_with("    ///"))
            .map(|line| line.trim_start_matches("    ///").trim_start())
            .collect();
        doc.reverse();
        doc
    }

    const ALL_OPTIONS: [&JsOptions; 12] = [
        &LIST_OPTIONS,
        &STAT_OPTIONS,
        &DELETE_OPTIONS,
        &READ_OPTIONS,
        &READER_OPTIONS,
        &WRITE_OPTIONS,
        &COPY_OPTIONS,
        &RENAME_OPTIONS,
        &RESTORE_OPTIONS,
        &DELETER_OPTIONS,
        &COMPOSE_OPTIONS,
        &COMPOSE_SOURCE_OPTIONS,
    ];

    #[test]
    fn test_options_new_core_field_is_not_exposed() {
        for options in ALL_OPTIONS {
            let core = core_options(options.name);
            let mut mutated = core.clone();
            mutated.fields.insert(
                0,
                core_options::OptionField {
                    name: "fake_option".to_string(),
                    kind: OptionKind::OptionString,
                    doc: vec!["A fake option.".to_string()],
                },
            );

            let before = render(core, options).unwrap();
            let after = render(mutated, options).unwrap();
            assert_eq!(
                napi_struct(&before),
                napi_struct(&after),
                "{}",
                options.name
            );
            assert!(!before.contains("fake_option"), "{}", options.name);
            assert!(
                after.contains("fake_option: Default::default(),"),
                "{}",
                options.name
            );
        }
    }

    #[test]
    fn test_options_reject_unknown_shapes() {
        let mut missing = core_options("ListOptions");
        missing.fields.retain(|field| field.name != "limit");
        let err = render(missing, &LIST_OPTIONS).unwrap_err().to_string();
        assert!(err.contains("ListOptions has no field `limit`"), "{err}");

        let mut missing = core_options("StatOptions");
        missing.fields.retain(|field| field.name != "if_match");
        let err = render(missing, &STAT_OPTIONS).unwrap_err().to_string();
        assert!(err.contains("StatOptions has no field `if_match`"), "{err}");

        let mut missing = core_options("DeleteOptions");
        missing.fields.retain(|field| field.name != "recursive");
        let err = render(missing, &DELETE_OPTIONS).unwrap_err().to_string();
        assert!(
            err.contains("DeleteOptions has no field `recursive`"),
            "{err}"
        );

        for name in ["range", "override_content_type"] {
            let mut missing = core_options("ReadOptions");
            missing.fields.retain(|field| field.name != name);
            let err = render(missing, &READ_OPTIONS).unwrap_err().to_string();
            assert!(
                err.contains(&format!("ReadOptions has no field `{name}`")),
                "{err}"
            );
        }

        let mut missing = core_options("ReaderOptions");
        missing.fields.retain(|field| field.name != "prefetch");
        let err = render(missing, &READER_OPTIONS).unwrap_err().to_string();
        assert!(
            err.contains("ReaderOptions has no field `prefetch`"),
            "{err}"
        );

        for name in ["user_metadata", "if_not_exists"] {
            let mut missing = core_options("WriteOptions");
            missing.fields.retain(|field| field.name != name);
            let err = render(missing, &WRITE_OPTIONS).unwrap_err().to_string();
            assert!(
                err.contains(&format!("WriteOptions has no field `{name}`")),
                "{err}"
            );
        }

        // A kind change must fail, whether or not JS supports the new kind:
        // `limit` must not change its JS type, `startAfter` must not turn
        // into a boolean, `ifModifiedSince` must keep being parsed, and the
        // delete `recursive` must stay a boolean.
        for (options, name, kind, expected) in [
            (
                &LIST_OPTIONS,
                "limit",
                OptionKind::OptionU64,
                "ListOptions::limit is OptionU64",
            ),
            (
                &LIST_OPTIONS,
                "start_after",
                OptionKind::Bool,
                "ListOptions::start_after is Bool",
            ),
            (
                &STAT_OPTIONS,
                "if_modified_since",
                OptionKind::OptionString,
                "StatOptions::if_modified_since is OptionString",
            ),
            (
                &STAT_OPTIONS,
                "version",
                OptionKind::OptionTimestamp,
                "StatOptions::version is OptionTimestamp",
            ),
            (
                &DELETE_OPTIONS,
                "recursive",
                OptionKind::OptionString,
                "DeleteOptions::recursive is OptionString",
            ),
            // The `bigint` members must keep the core integer that they
            // check, and `ifNotChanged` must keep taking a `Metadata`.
            (
                &READ_OPTIONS,
                "limit",
                OptionKind::OptionUsize,
                "ReadOptions::limit is OptionUsize",
            ),
            (
                &COPY_OPTIONS,
                "chunk",
                OptionKind::OptionU64,
                "CopyOptions::chunk is OptionU64",
            ),
            (
                &WRITE_OPTIONS,
                "if_not_changed",
                OptionKind::OptionString,
                "WriteOptions::if_not_changed is OptionString",
            ),
            // The read `concurrent` must stay a checked count, `chunk` and
            // `gap` must keep their `number` and `bigint` types, `range` must
            // keep its `offset` and `size`, and the renamed overrides must
            // stay strings.
            (
                &READ_OPTIONS,
                "concurrent",
                OptionKind::OptionUsize,
                "ReadOptions::concurrent is OptionUsize",
            ),
            (
                &READ_OPTIONS,
                "chunk",
                OptionKind::Usize,
                "ReadOptions::chunk is Usize",
            ),
            (
                &READ_OPTIONS,
                "gap",
                OptionKind::OptionU64,
                "ReadOptions::gap is OptionU64",
            ),
            (
                &READ_OPTIONS,
                "range",
                OptionKind::OptionU64,
                "ReadOptions::range is OptionU64",
            ),
            (
                &READ_OPTIONS,
                "override_cache_control",
                OptionKind::Bool,
                "ReadOptions::override_cache_control is Bool",
            ),
            // The reader `prefetch` must stay a `number` that defaults to
            // `0`, and the other reader fields keep their read types.
            (
                &READER_OPTIONS,
                "prefetch",
                OptionKind::OptionUsize,
                "ReaderOptions::prefetch is OptionUsize",
            ),
            (
                &READER_OPTIONS,
                "concurrent",
                OptionKind::OptionUsize,
                "ReaderOptions::concurrent is OptionUsize",
            ),
            (
                &READER_OPTIONS,
                "chunk",
                OptionKind::Usize,
                "ReaderOptions::chunk is Usize",
            ),
            (
                &READER_OPTIONS,
                "gap",
                OptionKind::OptionU64,
                "ReaderOptions::gap is OptionU64",
            ),
            (
                &READER_OPTIONS,
                "if_unmodified_since",
                OptionKind::OptionString,
                "ReaderOptions::if_unmodified_since is OptionString",
            ),
            // The write `chunk` must stay a `bigint`, `concurrent` a checked
            // count, `userMetadata` a string record, and the flags booleans.
            (
                &WRITE_OPTIONS,
                "chunk",
                OptionKind::OptionU64,
                "WriteOptions::chunk is OptionU64",
            ),
            (
                &WRITE_OPTIONS,
                "concurrent",
                OptionKind::OptionUsize,
                "WriteOptions::concurrent is OptionUsize",
            ),
            (
                &WRITE_OPTIONS,
                "user_metadata",
                OptionKind::OptionString,
                "WriteOptions::user_metadata is OptionString",
            ),
            (
                &WRITE_OPTIONS,
                "if_not_exists",
                OptionKind::OptionString,
                "WriteOptions::if_not_exists is OptionString",
            ),
            (
                &WRITE_OPTIONS,
                "content_encoding",
                OptionKind::OptionStringMap,
                "WriteOptions::content_encoding is OptionStringMap",
            ),
            // `expires` must stay a duration in seconds.
            (
                &WRITE_OPTIONS,
                "expires",
                OptionKind::OptionU64,
                "WriteOptions::expires is OptionU64",
            ),
        ] {
            let mut changed = core_options(options.name);
            let field = changed.fields.iter_mut().find(|f| f.name == name).unwrap();
            field.kind = kind;
            let err = render(changed, options).unwrap_err().to_string();
            assert!(err.contains(expected), "{err}");
        }

        // Core documents `range` in Rust range syntax, so its JS members
        // cannot fall back to the core doc.
        let undocumented = JsOptions {
            docs: &READ_OPTIONS.docs[..2],
            ..READ_OPTIONS
        };
        let err = render(core_options("ReadOptions"), &undocumented)
            .unwrap_err()
            .to_string();
        assert!(err.contains("ReadOptions::size needs a JS doc"), "{err}");

        // A Node.js rewrite that no longer matches core's doc fails, so the
        // new core wording gets reviewed for JS.
        let mut reworded = core_options("ReadOptions");
        for line in &mut reworded.doc {
            *line = line.replace("an empty range validates", "an empty range checks");
        }
        let err = render(reworded, &READ_OPTIONS).unwrap_err().to_string();
        assert!(
            err.contains(
                "ReadOptions docs no longer contain \
                 `A read with a zero limit or an empty range validates`"
            ),
            "{err}"
        );

        let mut reworded = core_options("ReaderOptions");
        let chunk = reworded
            .fields
            .iter_mut()
            .find(|f| f.name == "chunk")
            .unwrap();
        for line in &mut chunk.doc {
            *line = line.replace(
                "otherwise the read returns",
                "otherwise the read fails with",
            );
        }
        let err = render(reworded, &READER_OPTIONS).unwrap_err().to_string();
        assert!(
            err.contains(
                "ReaderOptions docs no longer contain \
                 ``ifModifiedSince`; otherwise the read returns`"
            ),
            "{err}"
        );

        let mut reworded = core_options("WriteOptions");
        let user_metadata = reworded
            .fields
            .iter_mut()
            .find(|f| f.name == "user_metadata")
            .unwrap();
        for line in &mut user_metadata.doc {
            *line = line.replace("A later stat returns", "A later lookup returns");
        }
        let err = render(reworded, &WRITE_OPTIONS).unwrap_err().to_string();
        assert!(
            err.contains(
                "WriteOptions docs no longer contain `A later stat returns this metadata when \
                 the service exposes user metadata."
            ),
            "{err}"
        );

        // The write `chunk` is a `bigint`, but `concurrent` is a `number`, so
        // only `chunk` reads `0n`.
        let mut other = core_options("WriteOptions");
        let concurrent = other
            .fields
            .iter_mut()
            .find(|f| f.name == "concurrent")
            .unwrap();
        concurrent
            .doc
            .push("- `Some(0)` has the same behavior as `None`".to_string());
        let rendered = render(other, &WRITE_OPTIONS).unwrap();
        let concurrent = field_doc(&rendered, "concurrent");
        assert!(
            concurrent.contains(&"- `0` has the same behavior as omitting it"),
            "{concurrent:?}"
        );
        assert!(
            field_doc(&rendered, "chunk").contains(&"- `0n` has the same behavior as omitting it"),
            "{rendered}"
        );

        // A rewrite only changes the text it was written for, so the same
        // words in another member's doc stay as core wrote them.
        let mut other = core_options("ReaderOptions");
        let version = other
            .fields
            .iter_mut()
            .find(|f| f.name == "version")
            .unwrap();
        version
            .doc
            .push("Check it first; otherwise the read returns early.".to_string());
        let rendered = render(other, &READER_OPTIONS).unwrap();
        let version = field_doc(&rendered, "version").join(" ");
        assert!(
            version.ends_with("Check it first; otherwise the read returns early."),
            "{version}"
        );
    }

    #[test]
    fn test_reader_options_docs_use_node_wording() {
        let rendered = render(core_options("ReaderOptions"), &READER_OPTIONS).unwrap();
        let struct_text = rendered[..rendered.find("#[napi(object)]").unwrap()]
            .lines()
            .filter_map(|line| line.strip_prefix("///"))
            .map(str::trim)
            .collect::<Vec<_>>()
            .join(" ");
        // Without a positive `chunk`, `reader()` and `readerSync()` do not
        // access storage; with one, they stat the file first.
        for expected in [
            "Once the option and capability checks pass, a read that reaches storage fails with \
             an error whose message includes `NotFound` for a missing file",
            "condition. Without a positive `chunk`, `reader()` and `readerSync()` check the \
             options and capabilities without accessing storage, so a missing file or a failed \
             condition surfaces when reading from the returned reader. With a positive `chunk` \
             and no `contentLengthHint`, they first stat the file, so either can fail `reader()` \
             and `readerSync()` instead.",
        ] {
            assert!(struct_text.contains(expected), "{struct_text}");
        }
        let concurrent = field_doc(&rendered, "concurrent").join(" ");
        assert!(
            concurrent.contains(
                "the given chunk size. Without `chunk`, `reader()` and `readerSync()` do not read \
                 concurrently."
            ),
            "{concurrent}"
        );
        let chunk = field_doc(&rendered, "chunk").join(" ");
        for expected in [
            "`reader()` and `readerSync()` with a positive `chunk` first stat the file to learn \
             its length, unless `contentLengthHint` is set.",
            "such as `Capability.statWithIfModifiedSince` for `ifModifiedSince`; otherwise \
             creating the reader fails with an error whose message includes `Unsupported`.",
        ] {
            assert!(chunk.contains(expected), "{chunk}");
        }
        let docs: String = rendered
            .lines()
            .filter(|line| line.trim_start().starts_with("///"))
            .collect();
        for rust in [
            "suffix",
            "content_length_hint",
            "ReadOptions::chunk",
            "earlier read",
            "Creating the reader",
            "the read returns",
            "Reader::fetch",
        ] {
            assert!(!docs.contains(rust), "ReaderOptions docs contain `{rust}`");
        }
    }

    #[test]
    fn test_write_options_docs_use_node_wording() {
        let rendered = render(core_options("WriteOptions"), &WRITE_OPTIONS).unwrap();
        let struct_text = rendered[..rendered.find("#[napi(object)]").unwrap()]
            .lines()
            .filter_map(|line| line.strip_prefix("///"))
            .map(str::trim)
            .collect::<Vec<_>>()
            .join(" ");
        // A writer checks the options and capabilities when it is created,
        // and a check against the stored file fails its `write()` or
        // `close()`.
        assert!(
            struct_text.contains(
                "leaves the previously visible file unchanged. `writer()` and `writerSync()` do \
                 not access storage, so depending on the service, a check against the stored \
                 file fails the returned writer's `write()` or `close()`. Combining \
                 `ifNotChanged` with a conflicting `ifMatch` or `ifVersionMatch` fails \
                 `writer()` and `writerSync()` before a writer exists, without accessing storage."
            ),
            "{struct_text}"
        );
        // JS readers return no metadata.
        let user_metadata = field_doc(&rendered, "user_metadata").join(" ");
        assert!(
            user_metadata.ends_with(
                "A later `stat()` or `statSync()` returns this metadata as `userMetadata` when \
                 the service exposes user metadata."
            ),
            "{user_metadata}"
        );
        // A one-shot JS write without `chunk` reaches the service writer as
        // one write. The service can split it internally for concurrent writes.
        let concurrent = field_doc(&rendered, "concurrent").join(" ");
        assert!(
            concurrent.contains(
                "`write()` and `writeSync()` without `chunk` pass their content to the service \
                 writer as one write. A service that splits the buffer internally, such as \
                 `fs` with `direct_io` on Linux, can write the parts concurrently."
            ),
            "{concurrent}"
        );
        // The write `chunk` is a `bigint`.
        let chunk = field_doc(&rendered, "chunk").join(" ");
        assert!(
            chunk.contains("- `0n` has the same behavior as omitting it -"),
            "{chunk}"
        );
        // Core links `if_not_exists` as a field of `WriteOptions`.
        let if_none_match = field_doc(&rendered, "if_none_match").join(" ");
        assert!(
            if_none_match.contains(
                "support `ifNotExists` but not `ifNoneMatch`; use `ifNotExists` when you only"
            ),
            "{if_none_match}"
        );
        let docs: String = rendered
            .lines()
            .filter(|line| line.trim_start().starts_with("///"))
            .collect();
        for rust in [
            "Creating a writer",
            "if_not_changed",
            "Reader::metadata",
            "A later stat",
            "crate::Operator",
            "`0` has the same behavior as omitting it",
            "WriteOptions::",
            "if_not_exists",
        ] {
            assert!(!docs.contains(rust), "WriteOptions docs contain `{rust}`");
        }
    }

    #[test]
    fn test_write_options_docs_keep_nested_lists() {
        // Core nests list items under the `concurrent` bullet and others;
        // napi-rs keeps the indentation in `generated.d.ts`.
        let rendered = render(core_options("WriteOptions"), &WRITE_OPTIONS).unwrap();
        for expected in [
            concat!(
                "    /// - When append is set to true:\n",
                "    ///   - New data will be appended to the end of existing file\n",
                "    ///   - If file doesn't exist, it will be created\n",
                "    /// - If not supported, will return an error\n",
            ),
            concat!(
                "    /// - When concurrent is greater than `1`:\n",
                "    ///   - Multiple write operations can execute in parallel\n",
            ),
            concat!(
                "    /// - When chunk size is set:\n",
                "    ///   - Data will be buffered until reaching chunk size\n",
            ),
            "    /// - Important considerations:\n    ///   - Some services require minimum chunk sizes,",
        ] {
            assert!(rendered.contains(expected), "missing `{expected}`");
        }
    }

    #[test]
    fn test_read_options_docs_use_node_wording() {
        let rendered = render(core_options("ReadOptions"), &READ_OPTIONS).unwrap();
        let struct_doc = &rendered[..rendered.find("#[napi(object)]").unwrap()];
        // An empty read in JS, and the stat that a chunked read without a
        // `size` makes, which needs the stat capability of each condition.
        let struct_text = struct_doc
            .lines()
            .filter_map(|line| line.strip_prefix("///"))
            .map(str::trim)
            .collect::<Vec<_>>()
            .join(" ");
        for expected in [
            "Once the option and capability checks pass, a read that reaches storage fails with \
             an error whose message includes `NotFound` for a missing file",
            "condition. A read with `{ limit: 0n }` or `{ size: 0n }` validates the read options \
             and capabilities, then returns an empty buffer without accessing storage",
        ] {
            assert!(struct_text.contains(expected), "{struct_text}");
        }
        let chunk = field_doc(&rendered, "chunk").join(" ");
        for expected in [
            "A read with a positive `chunk` and no `size` first stats the file to learn its \
             length, unless `contentLengthHint` is set.",
            "such as `Capability.statWithIfModifiedSince` for `ifModifiedSince`; otherwise the read \
             returns an error whose message includes `Unsupported`.",
        ] {
            assert!(chunk.contains(expected), "{chunk}");
        }
        // `presignRead(path, expires)` takes no options, so the overrides
        // apply to `read()` and `readSync()` only.
        for member in ["content_type", "cache_control", "content_disposition"] {
            let doc = field_doc(&rendered, member).join(" ");
            assert!(
                doc.ends_with(
                    "support it. `presignRead(path, expires)` takes no options, so presigned reads \
                     cannot request one."
                ),
                "{member}: {doc}"
            );
        }
        let docs: String = rendered
            .lines()
            .filter(|line| line.trim_start().starts_with("///"))
            .collect();
        // JS reads select a forward range with `offset` and `size`, and JS has
        // no `Writer::copy_from_options` or presigned read options.
        let limit = field_doc(&rendered, "limit").join(" ");
        for expected in [
            "A non-zero `limit` with an `offset` at or beyond the end of the file produces an \
             error whose message includes `RangeNotSatisfied`.",
            "Without a `limit`, a read with a `size` requires the full requested length.",
            "Setting a `limit` with a positive `chunk` or with `concurrent` greater than one \
             produces an error whose message includes `ConfigInvalid`.",
        ] {
            assert!(limit.contains(expected), "{limit}");
        }
        for rust in [
            "presigned read requests",
            "presigning",
            "copy_from_options",
            "forward",
            "suffix",
            "content_length_hint",
        ] {
            assert!(!docs.contains(rust), "ReadOptions docs contain `{rust}`");
        }
    }

    #[test]
    fn test_list_options_docs_come_from_core() {
        let mut core = core_options("ListOptions");
        core.doc = vec!["Struct doc from core.".to_string()];
        let limit = core.fields.iter_mut().find(|f| f.name == "limit").unwrap();
        limit.doc = vec![
            "First line.".to_string(),
            String::new(),
            "Third line.".to_string(),
        ];

        let rendered = render(core, &LIST_OPTIONS).unwrap();
        assert!(rendered.contains("/// Struct doc from core.\n#[napi(object)]"));
        assert!(rendered.contains(
            "    /// First line.\n    ///\n    /// Third line.\n    pub limit: Option<u32>,"
        ));
    }

    #[test]
    fn test_unexposed_checksum_keeps_core_default() {
        // JS readers return no metadata, so the read hints have no effect.
        for options in [&READ_OPTIONS, &READER_OPTIONS] {
            let rendered = render(core_options(options.name), options).unwrap();
            assert!(
                rendered.contains("            checksum: Default::default(),\n"),
                "{}::checksum",
                options.name
            );
        }
    }

    #[test]
    fn test_metadata_members_declare_their_ts_type() {
        // napi-rs cannot derive the TS type of the `MetadataArg` wrapper, so
        // each `ifNotChanged` declares the JS `Metadata` class.
        for options in [
            &DELETE_OPTIONS,
            &WRITE_OPTIONS,
            &COPY_OPTIONS,
            &COMPOSE_OPTIONS,
            &COMPOSE_SOURCE_OPTIONS,
        ] {
            let rendered = render(core_options(options.name), options).unwrap();
            let napi = napi_struct(&rendered);
            let attribute = napi.find("    #[napi(ts_type = \"Metadata\")]\n").unwrap();
            let field = napi
                .find("    pub if_not_changed: Option<super::MetadataArg>,")
                .unwrap();
            assert!(attribute < field, "{}", options.name);
            assert!(
                !napi[attribute..field].contains("    pub "),
                "{}: the attribute belongs to another member",
                options.name
            );
            assert_eq!(
                napi.matches("ts_type = \"Metadata\"").count(),
                1,
                "{}",
                options.name
            );
        }
    }

    #[test]
    fn test_copy_options_conversion() {
        let rendered = render(core_options("CopyOptions"), &COPY_OPTIONS).unwrap();
        assert!(rendered.contains("impl TryFrom<CopyOptions> for opendal::options::CopyOptions {"));
        // Strings and user metadata pass through, `ifNotExists` defaults to
        // `false`, `concurrent` is a checked count, and the length hint and
        // `chunk` are checked `bigint`s.
        for line in [
            "            if_not_exists: value.if_not_exists.unwrap_or_default(),\n",
            "            if_match: value.if_match,\n",
            "            if_none_match: value.if_none_match,\n",
            "            if_version_match: value.if_version_match,\n",
            "            if_version_not_match: value.if_version_not_match,\n",
            "            if_not_changed: value.if_not_changed.map(super::MetadataArg::into_inner),\n",
            "            source_version: value.source_version,\n",
            "            user_metadata: value.user_metadata,\n",
            "            content_type: value.content_type,\n",
            "            content_language: value.content_language,\n",
            concat!(
                "            source_content_length_hint: value\n",
                "                .source_content_length_hint\n",
                "                .map(|v| super::bigint_to_u64(&v, \"sourceContentLengthHint\"))\n",
                "                .transpose()?,\n",
            ),
            concat!(
                "            concurrent: value\n",
                "                .concurrent\n",
                "                .map(|v| crate::validate::parse_count(v, \"concurrent\", 0))\n",
                "                .transpose()?\n",
                "                .unwrap_or_default(),\n",
            ),
            concat!(
                "            chunk: value\n",
                "                .chunk\n",
                "                .map(|v| super::bigint_to_usize(&v, \"chunk\"))\n",
                "                .transpose()?,\n",
            ),
        ] {
            assert!(rendered.contains(line), "{line}");
        }
    }

    #[test]
    fn test_rename_and_restore_options_conversion() {
        let rename = render(core_options("RenameOptions"), &RENAME_OPTIONS).unwrap();
        assert!(rename.contains("impl From<RenameOptions> for opendal::options::RenameOptions {"));
        assert!(
            rename
                .contains("            if_not_exists: value.if_not_exists.unwrap_or_default(),\n")
        );

        let restore = render(core_options("RestoreOptions"), &RESTORE_OPTIONS).unwrap();
        assert!(
            restore.contains("impl From<RestoreOptions> for opendal::options::RestoreOptions {")
        );
        for line in [
            "            version: value.version,\n",
            "            if_not_exists: value.if_not_exists.unwrap_or_default(),\n",
        ] {
            assert!(restore.contains(line), "{line}");
        }
    }

    #[test]
    fn test_compose_options_conversion() {
        let rendered = render(core_options("ComposeOptions"), &COMPOSE_OPTIONS).unwrap();
        assert!(
            rendered
                .contains("impl TryFrom<ComposeOptions> for opendal::options::ComposeOptions {")
        );
        // Strings and user metadata pass through, `ifNotExists` defaults to
        // `false`, and `concurrent` is a checked count.
        for line in [
            "            cache_control: value.cache_control,\n",
            "            content_type: value.content_type,\n",
            "            content_disposition: value.content_disposition,\n",
            "            content_encoding: value.content_encoding,\n",
            "            user_metadata: value.user_metadata,\n",
            "            if_match: value.if_match,\n",
            "            if_none_match: value.if_none_match,\n",
            "            if_version_match: value.if_version_match,\n",
            "            if_version_not_match: value.if_version_not_match,\n",
            "            if_not_exists: value.if_not_exists.unwrap_or_default(),\n",
            "            if_not_changed: value.if_not_changed.map(super::MetadataArg::into_inner),\n",
            concat!(
                "            concurrent: value\n",
                "                .concurrent\n",
                "                .map(|v| crate::validate::parse_count(v, \"concurrent\", 0))\n",
                "                .transpose()?\n",
                "                .unwrap_or_default(),\n",
            ),
        ] {
            assert!(rendered.contains(line), "{line}");
        }
    }

    #[test]
    fn test_compose_source_conversion() {
        let rendered = render(
            core_options("ComposeSourceOptions"),
            &COMPOSE_SOURCE_OPTIONS,
        )
        .unwrap();
        // JS passes a source as one object, so the conversion returns its path
        // with the core options.
        assert!(rendered.contains("pub struct ComposeSource {\n"));
        assert!(rendered.contains(concat!(
            "impl From<ComposeSource> for (String, opendal::options::ComposeSourceOptions) {\n",
            "    fn from(value: ComposeSource) -> Self {\n",
            "        let options = opendal::options::ComposeSourceOptions {\n",
            "            version: value.version,\n",
            "            if_match: value.if_match,\n",
            "            if_not_changed: value.if_not_changed.map(super::MetadataArg::into_inner),\n",
            "        };\n",
            "        (value.path, options)\n",
            "    }\n",
        )));

        let fallible = JsOptions {
            path: COMPOSE_SOURCE_OPTIONS.path,
            ..DELETER_OPTIONS
        };
        let err = render(core_options("DeleterOptions"), &fallible)
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("DeleterOptions with a `path` member needs an infallible conversion"),
            "{err}"
        );
    }

    #[test]
    fn test_deleter_options_conversion() {
        let rendered = render(core_options("DeleterOptions"), &DELETER_OPTIONS).unwrap();
        assert!(
            rendered
                .contains("impl TryFrom<DeleterOptions> for opendal::options::DeleterOptions {")
        );
        assert!(rendered.contains(concat!(
            "            concurrent: value\n",
            "                .concurrent\n",
            "                .map(|v| crate::validate::parse_count(v, \"concurrent\", 0))\n",
            "                .transpose()?\n",
            "                .unwrap_or_default(),\n",
        )));
        // JS has no `Deleter`, so the struct doc names the methods that take
        // these options.
        assert!(rendered.contains("/// Options for `remove()` and `removeSync()`.\n"));
    }

    #[test]
    fn test_read_options_conversion() {
        let rendered = render(core_options("ReadOptions"), &READ_OPTIONS).unwrap();
        // `offset` and `size` must fit a `u64`, `concurrent` must be a count,
        // `chunk` is read as `u32`, `gap` must fit a `usize`, and the overrides
        // keep their JS names.
        for line in [
            "            range: super::bytes_range(value.offset, value.size)?,\n",
            "            version: value.version,\n",
            "            if_match: value.if_match,\n",
            "            if_none_match: value.if_none_match,\n",
            concat!(
                "            concurrent: value\n",
                "                .concurrent\n",
                "                .map(|v| crate::validate::parse_count(v, \"concurrent\", 0))\n",
                "                .transpose()?\n",
                "                .unwrap_or_default(),\n",
            ),
            "            chunk: value.chunk.map(|v| v as usize),\n",
            concat!(
                "            gap: value\n",
                "                .gap\n",
                "                .map(|v| super::bigint_to_usize(&v, \"gap\"))\n",
                "                .transpose()?,\n",
            ),
            "            override_content_type: value.content_type,\n",
            "            override_cache_control: value.cache_control,\n",
            "            override_content_disposition: value.content_disposition,\n",
            "            if_version_match: value.if_version_match,\n",
            "            if_version_not_match: value.if_version_not_match,\n",
            concat!(
                "            limit: value\n",
                "                .limit\n",
                "                .map(|v| super::bigint_to_u64(&v, \"limit\"))\n",
                "                .transpose()?,\n",
            ),
            concat!(
                "            content_length_hint: value\n",
                "                .content_length_hint\n",
                "                .map(|v| super::bigint_to_u64(&v, \"contentLengthHint\"))\n",
                "                .transpose()?,\n",
            ),
        ] {
            assert!(rendered.contains(line), "{line}");
        }
    }

    #[test]
    fn test_reader_options_conversion() {
        let rendered = render(core_options("ReaderOptions"), &READER_OPTIONS).unwrap();
        // The timestamps must parse, `concurrent`
        // must be a count, `chunk` and `prefetch` are read as `u32`, an
        // omitted `prefetch` is `0`, and `gap` must fit a `usize`.
        for line in [
            "            version: value.version,\n",
            "            if_match: value.if_match,\n",
            "            if_none_match: value.if_none_match,\n",
            concat!(
                "            if_modified_since: value\n",
                "                .if_modified_since\n",
                "                .map(|v| super::parse_timestamp(&v, \"ifModifiedSince\"))\n",
                "                .transpose()?,\n",
            ),
            concat!(
                "            if_unmodified_since: value\n",
                "                .if_unmodified_since\n",
                "                .map(|v| super::parse_timestamp(&v, \"ifUnmodifiedSince\"))\n",
                "                .transpose()?,\n",
            ),
            concat!(
                "            concurrent: value\n",
                "                .concurrent\n",
                "                .map(|v| crate::validate::parse_count(v, \"concurrent\", 0))\n",
                "                .transpose()?\n",
                "                .unwrap_or_default(),\n",
            ),
            "            chunk: value.chunk.map(|v| v as usize),\n",
            concat!(
                "            gap: value\n",
                "                .gap\n",
                "                .map(|v| super::bigint_to_usize(&v, \"gap\"))\n",
                "                .transpose()?,\n",
            ),
            "            prefetch: value.prefetch.unwrap_or_default() as usize,\n",
            "            if_version_match: value.if_version_match,\n",
            "            if_version_not_match: value.if_version_not_match,\n",
            concat!(
                "            content_length_hint: value\n",
                "                .content_length_hint\n",
                "                .map(|v| super::bigint_to_u64(&v, \"contentLengthHint\"))\n",
                "                .transpose()?,\n",
            ),
        ] {
            assert!(rendered.contains(line), "{line}");
        }
    }

    #[test]
    fn test_write_options_conversion() {
        let rendered = render(core_options("WriteOptions"), &WRITE_OPTIONS).unwrap();
        // `concurrent` must be a count, `chunk` must fit a `usize`,
        // `expires` is checked as presign checks it, and `checksum` converts
        // its JS forms.
        for line in [
            "            append: value.append.unwrap_or_default(),\n",
            concat!(
                "            expires: value\n",
                "                .expires\n",
                "                .map(crate::validate::parse_expires_secs)\n",
                "                .transpose()?,\n",
            ),
            "            if_match: value.if_match,\n",
            "            if_none_match: value.if_none_match,\n",
            "            if_not_exists: value.if_not_exists.unwrap_or_default(),\n",
            concat!(
                "            concurrent: value\n",
                "                .concurrent\n",
                "                .map(|v| crate::validate::parse_count(v, \"concurrent\", 0))\n",
                "                .transpose()?\n",
                "                .unwrap_or_default(),\n",
            ),
            concat!(
                "            chunk: value\n",
                "                .chunk\n",
                "                .map(|v| super::bigint_to_usize(&v, \"chunk\"))\n",
                "                .transpose()?,\n",
            ),
            "            if_version_match: value.if_version_match,\n",
            "            if_version_not_match: value.if_version_not_match,\n",
            "            if_not_changed: value.if_not_changed.map(super::MetadataArg::into_inner),\n",
            concat!(
                "            checksum: value\n",
                "                .checksum\n",
                "                .map(crate::checksum::write_checksum)\n",
                "                .transpose()?,\n",
                "        })\n",
            ),
        ] {
            assert!(rendered.contains(line), "{line}");
        }
        assert!(!rendered.contains("..Default::default()"));
        // napi-rs cannot derive the TS type of the string or `Checksum`.
        assert!(napi_struct(&rendered).contains(concat!(
            "    #[napi(ts_type = \"'any' | Checksum['algorithm'] | Checksum\")]\n",
            "    /// Request native checksum verification for this write.\n",
        )));
        assert!(napi_struct(&rendered).ends_with(
            "    pub checksum: Option<napi::bindgen_prelude::Either<String, crate::checksum::Checksum>>,"
        ));
    }

    fn core_checksum() -> checksum::CoreChecksum {
        checksum::parse(&crate::workspace_dir().join("core/core/src/types/checksum.rs")).unwrap()
    }

    #[test]
    fn test_render_checksum() {
        let rendered = render_checksum(&core_checksum()).unwrap();
        // The names that Python's `ChecksumAlgorithm` accepts.
        for (name, variant) in [
            ("crc32c", "Crc32c"),
            ("crc64nvme", "Crc64Nvme"),
            ("crc64ecma", "Crc64Ecma"),
            ("md5", "Md5"),
            ("sha1", "Sha1"),
            ("sha256", "Sha256"),
        ] {
            let line = format!("    (\"{name}\", opendal::ChecksumAlgo::{variant}),\n");
            assert_eq!(rendered.matches(&line).count(), 1, "{line}");
        }
        assert_eq!(rendered.matches("opendal::ChecksumAlgo::").count(), 6);
        for expected in [
            concat!(
                "    #[napi(ts_type = \"'crc32c' | 'crc64nvme' | 'crc64ecma' | 'md5' | 'sha1' | 'sha256'\")]\n",
                "    /// The algorithm that produced `value`.\n",
                "    pub algorithm: String,\n",
            ),
            concat!(
                "    #[napi(ts_type = \"Buffer\")]\n",
                "    /// The raw digest bytes.\n",
                "    pub value: crate::OwnedBuffer,\n",
            ),
            "        Either::A(name) if name == \"any\" => Ok(opendal::WriteChecksum::Any),\n",
            "            .map(opendal::WriteChecksum::Algo)\n",
            "opendal::WriteChecksum::Expected(opendal::Checksum::new(algo, checksum.value.0))",
            "\"checksum must be one of 'any', 'crc32c', 'crc64nvme', 'crc64ecma', 'md5', 'sha1', 'sha256'\"",
            "\"checksum.algorithm must be one of 'crc32c', 'crc64nvme', 'crc64ecma', 'md5', 'sha1', 'sha256'\"",
        ] {
            assert!(rendered.contains(expected), "{expected}");
        }
        // `Fast` is deferred, and the Rust example of core's doc is dropped.
        assert!(!rendered.contains("Fast"));
        assert!(!rendered.contains("use opendal_core"));
        assert_eq!(
            write_checksum_ts_type(),
            "'any' | Checksum['algorithm'] | Checksum"
        );
    }

    #[test]
    fn test_write_checksum_forms_select_one_variant() {
        use WriteChecksumForm::{Algorithm, Deferred, Digest};
        assert_eq!(
            write_checksum_variant(checksum::WRITE_CHECKSUMS, Algorithm).unwrap(),
            "Algo"
        );
        assert_eq!(
            write_checksum_variant(checksum::WRITE_CHECKSUMS, Digest).unwrap(),
            "Expected"
        );
        // A deferred or doubled form has no single JS conversion.
        for table in [
            &[("Algo", Deferred), ("Expected", Digest)][..],
            &[("Algo", Algorithm), ("Strong", Algorithm)][..],
        ] {
            let err = write_checksum_variant(table, Algorithm).unwrap_err();
            assert!(
                err.to_string()
                    .contains("needs one `WriteChecksum` variant"),
                "{err}"
            );
        }
    }

    #[test]
    fn test_render_checksum_maps_each_core_field() {
        let mut core = core_checksum();
        core.fields.push(("encoding".to_string(), vec![]));
        let err = render_checksum(&core).unwrap_err().to_string();
        assert!(err.contains("map each one in `CHECKSUM_FIELDS`"), "{err}");
    }

    #[test]
    fn test_stat_options_pass_checksum() {
        let rendered = render(core_options("StatOptions"), &STAT_OPTIONS).unwrap();
        assert!(rendered.contains("    pub checksum: Option<bool>,\n}"));
        assert!(rendered.contains("            checksum: value.checksum.unwrap_or_default(),\n"));
    }

    #[test]
    fn test_options_expose_unmirrored_fields_by_name() {
        // A core field that the options parser stops skipping needs a JS
        // form for its kind.
        let mut core = core_options("WriteOptions");
        core.unmirrored.clear();
        let err = render(core, &WRITE_OPTIONS).unwrap_err().to_string();
        assert!(
            err.contains("WriteOptions has no unmirrored field `checksum`"),
            "{err}"
        );

        // An unmirrored field that JS does not expose keeps its default.
        let mut stat = core_options("StatOptions");
        let at = stat
            .fields
            .iter()
            .position(|f| f.name == "checksum")
            .unwrap();
        let field = stat.fields.remove(at);
        stat.unmirrored.push(core_options::UnmirroredField {
            name: field.name,
            doc: field.doc,
        });
        let fields: Vec<(&str, Js)> = STAT_OPTIONS
            .fields
            .iter()
            .copied()
            .filter(|&(name, _)| name != "checksum")
            .collect();
        let options = JsOptions {
            fields: Box::leak(fields.into_boxed_slice()),
            ..STAT_OPTIONS
        };
        let rendered = render(stat, &options).unwrap();
        assert!(rendered.contains("            ..Default::default()\n        })\n"));
        assert!(!rendered.contains("checksum"));
    }

    #[test]
    fn test_options_conversion_parses_timestamps() {
        let stat = render(core_options("StatOptions"), &STAT_OPTIONS).unwrap();
        for (name, js) in [
            ("if_modified_since", "ifModifiedSince"),
            ("if_unmodified_since", "ifUnmodifiedSince"),
        ] {
            assert!(stat.contains(&format!(
                "            {name}: value\n                .{name}\n                \
                 .map(|v| super::parse_timestamp(&v, \"{js}\"))\n                \
                 .transpose()?,\n"
            )));
            // The JS note follows the core doc as its own paragraph.
            let doc = field_doc(&stat, name);
            let note = doc.iter().rposition(|line| line.is_empty()).unwrap() + 1;
            let note = doc[note..].join(" ");
            assert!(note.contains("ISO 8601"), "{name}: {note}");
            assert!(
                note.contains("`Date.prototype.toISOString()`"),
                "{name}: {note}"
            );
        }
        for name in [
            "version",
            "if_match",
            "if_none_match",
            "override_content_type",
            "override_cache_control",
            "override_content_disposition",
        ] {
            assert!(stat.contains(&format!("            {name}: value.{name},\n")));
            assert!(
                !field_doc(&stat, name).join(" ").contains("ISO 8601"),
                "{name}"
            );
        }
    }

    #[test]
    fn test_js_doc_renders_rustdoc_links() {
        let lines = [
            "Rely on [`crate::layers::SimulateLayer`](crate::layers::SimulateLayer) and [`Self::recursive`].",
            "A [plain](https://opendal.apache.org) link and `code` stay.",
            "Read the [operation contract][crate::docs::specs::conditional_operations].",
            "and [`Capability::list_with_limit`][crate::Capability::list_with_limit]; [a][b] stays.",
        ]
        .map(String::from);
        assert_eq!(
            js_doc(&lines, &LIST_OPTIONS, &core_capabilities()),
            [
                "Rely on `crate::layers::SimulateLayer` and `recursive`.",
                "A [plain](https://opendal.apache.org) link and `code` stay.",
                "Read the [operation contract](https://opendal.apache.org/docs/specifications/conditional-operations/).",
                "and `Capability.listWithLimit`; [a][b] stays.",
            ]
        );
    }

    #[test]
    fn test_js_doc_uses_js_names() {
        let lines = [
            "- Pagination: `limit`, `start_after`.",
            "Requires [`Capability::list_with_limit`](crate::Capability::list_with_limit).",
            "Requires [`crate::Capability::list_with_versions`] and `Capability::list_with_deleted`.",
            "Unknown `Capability::no_such_flag`, `start_after_key`, `Self::pattern`, and prose start_after stay.",
        ]
        .map(String::from);
        assert_eq!(
            js_doc(&lines, &LIST_OPTIONS, &core_capabilities()),
            [
                "- Pagination: `limit`, `startAfter`.",
                "Requires `Capability.listWithLimit`.",
                "Requires `Capability.listWithVersions` and `Capability.listWithDeleted`.",
                "Unknown `Capability::no_such_flag`, `start_after_key`, `Self::pattern`, and prose start_after stay.",
            ]
        );

        // Field names are translated only for the struct they belong to.
        let lines = ["Use `if_none_match`, not `start_after`.".to_string()];
        assert_eq!(
            js_doc(&lines, &STAT_OPTIONS, &core_capabilities()),
            ["Use `ifNoneMatch`, not `start_after`."]
        );

        // A renamed field reads its JS name, and `range`, which JS splits
        // into `offset` and `size`, stays as written.
        let lines = ["Set `override_content_type`, `chunk_size`, `range`, or `gap`.".to_string()];
        assert_eq!(
            js_doc(&lines, &READ_OPTIONS, &core_capabilities()),
            ["Set `contentType`, `chunk_size`, `range`, or `gap`."]
        );
        assert_eq!(
            js_doc(&lines, &STAT_OPTIONS, &core_capabilities()),
            ["Set `overrideContentType`, `chunk_size`, `range`, or `gap`."]
        );

        // A field written with its struct's name reads its JS name, while a
        // field of another struct or an unknown one stays as written.
        let lines = [
            "Use `WriteOptions::if_not_exists`, `ReadOptions::chunk`, or `WriteOptions::glob`."
                .to_string(),
        ];
        assert_eq!(
            js_doc(&lines, &WRITE_OPTIONS, &core_capabilities()),
            ["Use `ifNotExists`, `ReadOptions::chunk`, or `WriteOptions::glob`."]
        );
    }

    #[test]
    fn test_js_doc_rewrites_rust_only_text() {
        let lines = [
            "First paragraph.",
            "",
            "Refer to the [performance guide](https://github.com/apache/opendal/tree/main/core/core/src/docs/performance)",
            "for more details.",
            "",
            "`Some(0)` has the same behavior as `None`.",
            "- `Some(0)` has the same behavior as `None`",
            "Other `Some(1)` and `None` stay.",
            "",
            "Refer to the [performance guide](https://github.com/apache/opendal/tree/main/core/core/src/docs/performance)",
            "for more details.",
            "",
            "Refer to the [performance guide](https://github.com/apache/opendal/tree/main/core/core/src/docs/performance)",
            "for reads.",
        ]
        .map(String::from);
        // A reworded paragraph stays, so a review sees it.
        assert_eq!(
            js_doc(&lines, &READ_OPTIONS, &core_capabilities()),
            [
                "First paragraph.",
                "",
                "`0` has the same behavior as omitting it.",
                "- `0` has the same behavior as omitting it",
                "Other `Some(1)` and `None` stay.",
                "",
                "Refer to the [performance guide](https://github.com/apache/opendal/tree/main/core/core/src/docs/performance)",
                "for reads.",
            ]
        );
        // Docs without such text keep every line and blank line.
        let lines = ["", "a", "", "", "b", ""].map(String::from);
        assert_eq!(js_doc(&lines, &READ_OPTIONS, &core_capabilities()), lines);
    }

    #[test]
    fn test_js_doc_describes_errors_by_message() {
        let lines = [
            "Fails with [`crate::ErrorKind::Unsupported`] when unsupported.",
            "The operation returns [`crate::ErrorKind::Unsupported`] when the",
            "A missing file returns [`crate::ErrorKind::NotFound`]. A failed condition returns",
            "[`crate::ErrorKind::ConditionNotMatch`]. Some calls also return `Unsupported`.",
            "A service conflict surfaces as [`crate::ErrorKind::Conflict`].",
            "A bad pattern returns [`crate::ErrorKind::ConfigInvalid`].",
            "A read past the end returns [`crate::ErrorKind::RangeNotSatisfied`].",
            "An unrelated `crate::ErrorKind::PermissionDenied` stays.",
        ]
        .map(String::from);
        for options in ALL_OPTIONS {
            assert_eq!(
                js_doc(&lines, options, &core_capabilities()),
                [
                    "Fails with an error whose message includes `Unsupported` when unsupported.",
                    "The operation returns an error whose message includes `Unsupported` when the",
                    "A missing file produces an error whose message includes `NotFound`. A failed condition produces",
                    "an error whose message includes `ConditionNotMatch`. Some calls also return `Unsupported`.",
                    "A service conflict surfaces as an error whose message includes `Conflict`.",
                    "A bad pattern produces an error whose message includes `ConfigInvalid`.",
                    "A read past the end produces an error whose message includes `RangeNotSatisfied`.",
                    "An unrelated `crate::ErrorKind::PermissionDenied` stays.",
                ],
                "{}",
                options.name
            );
        }
    }

    #[test]
    fn test_options_docs_describe_errors_by_message() {
        // Core's struct and field docs, as rendered for JS, for each struct.
        for (options, expected) in [
            (
                &LIST_OPTIONS,
                &[concat!(
                    "/// The operation fails with an error whose message includes `Unsupported` when an option\n",
                    "/// requires a capability that the operator lacks.\n",
                    "#[napi(object)]",
                )][..],
            ),
            (
                &STAT_OPTIONS,
                &[
                    "/// produces an error whose message includes `NotFound` for a missing file.",
                    "/// an error whose message includes `ConditionNotMatch`, and a condition the service does\n",
                    concat!(
                        "    /// an error whose message includes `ConditionNotMatch`; a missing file produces\n",
                        "    /// an error whose message includes `NotFound`. Only concrete ETag values are\n",
                    ),
                    concat!(
                        "/// not advertise through its capability returns\n",
                        "/// an error whose message includes `Unsupported`; OpenDAL never silently drops a\n",
                    ),
                    concat!(
                        "    /// The operation returns an error whose message includes `Unsupported` when the\n",
                        "    /// service does not advertise `Capability.statWithIfMatch`.\n",
                        "    pub if_match: Option<String>,",
                    ),
                    concat!(
                        "    /// The operation returns an error whose message includes `Unsupported` when the\n",
                        "    /// service does not advertise\n",
                        "    /// `Capability.statWithIfUnmodifiedSince`.\n",
                    ),
                ][..],
            ),
            (
                &DELETE_OPTIONS,
                &[
                    "/// an error whose message includes `Conflict`.\n",
                    "/// combination of conditions also returns `Unsupported`.\n",
                    "    /// delete with an error whose message includes `ConditionNotMatch`. Only concrete\n",
                    concat!(
                        "/// - A condition the service does not advertise through its capability fails\n",
                        "/// the delete with an error whose message includes `Unsupported`; OpenDAL never\n",
                    ),
                    concat!(
                        "    /// The operation returns an error whose message includes `Unsupported` when the\n",
                        "    /// service does not advertise `Capability.deleteWithIfMatch`.\n",
                        "    pub if_match: Option<String>,",
                    ),
                ][..],
            ),
        ] {
            let name = options.name;
            let rendered = render(core_options(name), options).unwrap();
            for expected in expected {
                assert!(rendered.contains(expected), "{name}: {expected}");
            }
            assert!(
                !rendered.contains("crate::ErrorKind::"),
                "{name}: {rendered}"
            );
        }
    }

    #[test]
    fn test_list_options_docs_use_js_names() {
        let rendered = render(core_options("ListOptions"), &LIST_OPTIONS).unwrap();
        // Core writes `start_after` as a plain code span in the struct doc and
        // the capability as a rustdoc link in the field doc.
        assert!(rendered.contains("/// - Pagination: `limit`, `startAfter`.\n"));
        assert!(rendered.contains(
            "    /// Setting this requires `Capability.listWithStartAfter`.\n    pub start_after: Option<String>,"
        ));
        for line in rendered
            .lines()
            .filter(|l| l.trim_start().starts_with("///"))
        {
            assert!(!line.contains("`start_after`"), "{line}");
            assert!(!line.contains("Capability::"), "{line}");
        }
    }

    #[test]
    fn test_options_docs_use_js_capability_names() {
        let specification_link = "[conditional operation specification](https://opendal.apache.org/docs/specifications/conditional-operations/)";
        // The web references that core gives `cacheControl` and the checksum
        // members stay as written.
        let web_links = [
            "[MDN Cache-Control](https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Cache-Control)",
            "[RFC 7234 Section 5.2](https://tools.ietf.org/html/rfc7234#section-5.2)",
            "[checksum specification](https://opendal.apache.org/docs/specifications/checksum/)",
        ];
        // Core links each version or condition option to the capability that
        // it requires.
        for (options, expected) in [
            (
                &STAT_OPTIONS,
                &[
                    ("version", "`Capability.statWithVersion`"),
                    ("if_match", "`Capability.statWithIfMatch`"),
                    ("if_none_match", "`Capability.statWithIfNoneMatch`"),
                    ("if_modified_since", "`Capability.statWithIfModifiedSince`"),
                    (
                        "if_unmodified_since",
                        "`Capability.statWithIfUnmodifiedSince`",
                    ),
                ][..],
            ),
            (
                &DELETE_OPTIONS,
                &[
                    ("version", "`Capability.deleteWithVersion`"),
                    ("if_match", "`Capability.deleteWithIfMatch`"),
                ][..],
            ),
            (
                &READ_OPTIONS,
                &[
                    ("version", "`Capability.readWithVersion`"),
                    ("if_match", "`Capability.readWithIfMatch`"),
                    ("if_none_match", "`Capability.readWithIfNoneMatch`"),
                    ("if_modified_since", "`Capability.readWithIfModifiedSince`"),
                    (
                        "if_unmodified_since",
                        "`Capability.readWithIfUnmodifiedSince`",
                    ),
                ][..],
            ),
            (
                &READER_OPTIONS,
                &[
                    ("version", "`Capability.readWithVersion`"),
                    ("if_match", "`Capability.readWithIfMatch`"),
                    ("if_none_match", "`Capability.readWithIfNoneMatch`"),
                    ("if_modified_since", "`Capability.readWithIfModifiedSince`"),
                    (
                        "if_unmodified_since",
                        "`Capability.readWithIfUnmodifiedSince`",
                    ),
                    ("chunk", "`Capability.statWithIfModifiedSince`"),
                ][..],
            ),
            (
                &WRITE_OPTIONS,
                &[
                    ("append", "`Capability.writeCanAppend`"),
                    ("chunk", "`Capability.writeMultiMinSize`"),
                    ("chunk", "`Capability.writeMultiMaxSize`"),
                    ("content_type", "`Capability.writeWithContentType`"),
                    (
                        "content_disposition",
                        "`Capability.writeWithContentDisposition`",
                    ),
                    ("cache_control", "`Capability.writeWithCacheControl`"),
                    ("content_encoding", "`Capability.writeWithContentEncoding`"),
                    ("user_metadata", "`Capability.writeWithUserMetadata`"),
                    ("if_match", "`Capability.writeWithIfMatch`"),
                    ("if_none_match", "`Capability.writeWithIfNoneMatch`"),
                    ("if_not_exists", "`Capability.writeWithIfNotExists`"),
                    ("content_language", "`Capability.writeWithContentLanguage`"),
                    ("expires", "`Capability.writeWithExpires`"),
                    ("checksum", "`Capability.writeWithChecksum`"),
                ][..],
            ),
        ] {
            let rendered = render(core_options(options.name), options).unwrap();
            for (name, capability) in expected {
                let doc = field_doc(&rendered, name).join(" ");
                assert!(doc.contains(capability), "{name}: {doc}");
            }
            assert!(rendered.contains(&format!("/// See the {specification_link}\n")));
            // Rust capability paths and rustdoc link syntax stay out of the
            // generated docs.
            for line in rendered
                .lines()
                .filter(|l| l.trim_start().starts_with("///"))
            {
                assert!(!line.contains("Capability::"), "{line}");
                let line = web_links
                    .iter()
                    .fold(line.replace(specification_link, ""), |line, link| {
                        line.replace(link, "")
                    });
                assert!(!line.contains('['), "{line}");
            }
        }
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

    /// A snake_case name in lower camel case, as napi-rs names JS properties.
    fn camel(name: &str) -> String {
        let mut parts = name.split('_');
        let mut out = parts.next().unwrap().to_string();
        for part in parts {
            let mut chars = part.chars();
            if let Some(first) = chars.next() {
                out.extend(first.to_uppercase());
                out.push_str(chars.as_str());
            }
        }
        out
    }

    /// Core doc text as the Node.js docs must read it, one entry per
    /// paragraph.
    ///
    /// Rustdoc links keep their code span or text, and the conditional
    /// operations and checksum specifications link to their website pages. Code spans that
    /// name an exposed field (`names`, as core and JS names) or a capability
    /// use the JS name, error kinds are described by message, `Some(0)` and
    /// `None` read as JS, and paragraphs that point to the Rust performance
    /// guide are dropped.
    fn expected_js_paragraphs(
        struct_name: &str,
        core_doc: &[String],
        names: &[(&str, String)],
    ) -> Vec<String> {
        let text = core_doc.join("\n");
        let text = Regex::new(r"\[([^\]]*)\]\[crate::docs::specs::conditional_operations\]")
            .unwrap()
            .replace_all(
                &text,
                "[$1](https://opendal.apache.org/docs/specifications/conditional-operations/)",
            );
        let text = Regex::new(r"\[([^\]]*)\]\[crate::docs::specs::checksum\]")
            .unwrap()
            .replace_all(
                &text,
                "[$1](https://opendal.apache.org/docs/specifications/checksum/)",
            );
        let text = Regex::new(r"\[([^\]]*)\]\[crate::[^\]]*\]")
            .unwrap()
            .replace_all(&text, "$1");
        let text = Regex::new(r"\[(`[^`]*`)\](\([^)]*\))?")
            .unwrap()
            .replace_all(&text, "$1");
        let text = Regex::new(r"`(?:crate::)?Capability::(\w+)`")
            .unwrap()
            .replace_all(&text, |c: &regex::Captures| {
                format!("`Capability.{}`", camel(&c[1]))
            });
        let text = Regex::new(&format!(r"`(?:{struct_name}::|Self::)?(\w+)`"))
            .unwrap()
            .replace_all(&text, |c: &regex::Captures| {
                match names.iter().find(|(core, _)| *core == &c[1]) {
                    Some((_, js)) => format!("`{js}`"),
                    None => c[0].to_string(),
                }
            });
        let text = Regex::new(
            r"returns(\s+)`crate::ErrorKind::(NotFound|ConditionNotMatch|Conflict|ConfigInvalid|RangeNotSatisfied|ChecksumMismatch|Unexpected)`",
        )
        .unwrap()
        .replace_all(&text, "produces${1}`crate::ErrorKind::$2`");
        let text = Regex::new(
            r"`crate::ErrorKind::(Unsupported|NotFound|ConditionNotMatch|Conflict|ConfigInvalid|RangeNotSatisfied|ChecksumMismatch|Unexpected)`",
        )
        .unwrap()
        .replace_all(&text, "an error whose message includes `$1`")
        .replace(
            "`Some(0)` has the same behavior as `None`",
            "`0` has the same behavior as omitting it",
        );
        paragraphs(text.lines())
            .into_iter()
            .filter(|paragraph| !paragraph.contains("core/core/src/docs/performance"))
            .collect()
    }

    /// Core paragraphs with the Node.js wording that replaces text which does
    /// not hold for the JS methods of `options`.
    fn node_wording(options: &str, paragraphs: Vec<String>) -> Vec<String> {
        let wording: &[(&str, &str)] = match options {
            "ListOptions" => &[(
                "otherwise `crate::layers::SimulateLayer` (installed automatically by the default \
                 `auto-simulate` feature) evaluates patterns client-side.",
                "otherwise OpenDAL evaluates patterns client-side.",
            )],
            "ReadOptions" => &[
                (
                    "A read with a zero limit or an empty range validates",
                    "A read with `{ limit: 0n }` or `{ size: 0n }` validates",
                ),
                (
                    "and an open-ended or nonempty suffix range first",
                    "and no `size` first",
                ),
                (
                    "`crate::Writer::copy_from_options` copies at most the same number of bytes \
                     from the start of the selected range.",
                    "",
                ),
                (
                    "A non-zero limit on a forward selection starting at or beyond EOF",
                    "A non-zero `limit` with an `offset` at or beyond the end of the file",
                ),
                (
                    "Without a limit, bounded forward ranges require the full requested length.",
                    "Without a `limit`, a read with a `size` requires the full requested length.",
                ),
                (
                    "Setting a limit with a positive `chunk`, with `concurrent` greater than one, or \
                     when presigning a read produces",
                    "Setting a `limit` with a positive `chunk` or with `concurrent` greater than one \
                     produces",
                ),
                (
                    ", including for presigned read requests.",
                    ". `presignRead(path, expires)` takes no options, so presigned reads \
                     cannot request one.",
                ),
            ],
            "ReaderOptions" => &[
                (
                    "Without `chunk`, only `crate::Reader::fetch` reads concurrently, with one \
                     request per merged range.",
                    "Without `chunk`, `reader()` and `readerSync()` do not read concurrently.",
                ),
                (
                    "Creating the reader checks the options and capabilities without accessing \
                     storage.",
                    "Without a positive `chunk`, `reader()` and `readerSync()` check the options and \
                     capabilities without accessing storage, so a missing file or a failed condition \
                     surfaces when reading from the returned reader. With a positive `chunk` and no \
                     `contentLengthHint`, they first stat the file, so either can fail `reader()` and \
                     `readerSync()` instead.",
                ),
                (
                    "A read with a positive `chunk` and an open-ended or suffix range first stats \
                     the file to learn its length, unless `contentLengthHint` is set or an \
                     earlier read from this reader observed the length. Unlike with \
                     `ReadOptions::chunk`, an empty suffix range also stats the file.",
                    "`reader()` and `readerSync()` with a positive `chunk` first stat the file to \
                     learn its length, unless `contentLengthHint` is set.",
                ),
                (
                    "`ifModifiedSince`; otherwise the read returns",
                    "`ifModifiedSince`; otherwise creating the reader fails with",
                ),
            ],
            "WriteOptions" => &[
                (
                    "Creating a writer does not access storage, so depending on the service, a \
                     check against the stored file fails while writing or when closing the \
                     writer. Combining `ifNotChanged` with a conflicting `ifMatch` or \
                     `ifVersionMatch` fails before the writer exists, without accessing \
                     storage.",
                    "`writer()` and `writerSync()` do not access storage, so depending on the \
                     service, a check against the stored file fails the returned writer's \
                     `write()` or `close()`. Combining `ifNotChanged` with a conflicting \
                     `ifMatch` or `ifVersionMatch` fails `writer()` and `writerSync()` before a \
                     writer exists, without accessing storage.",
                ),
                (
                    "A later stat returns this metadata when the service exposes user metadata. \
                     `crate::Reader::metadata` may omit it, for example on `fs`.",
                    "A later `stat()` or `statSync()` returns this metadata as `userMetadata` \
                     when the service exposes user metadata.",
                ),
                (
                    "`crate::Operator::write_with` and `crate::Operator::write_options` without \
                     `chunk` pass the whole buffer to the service writer as one write. A \
                     service that splits the buffer internally, such as `fs` with `direct_io` \
                     on Linux, can write the parts concurrently.",
                    "`write()` and `writeSync()` without `chunk` pass their content to the \
                     service writer as one write. A service that splits the buffer \
                     internally, such as `fs` with `direct_io` on Linux, can write the \
                     parts concurrently.",
                ),
                (
                    "`0` has the same behavior as omitting it - When chunk size is set:",
                    "`0n` has the same behavior as omitting it - When chunk size is set:",
                ),
                (
                    "A subsequent stat can retrieve the stored value with \
                     `Metadata::content_language`.",
                    "A subsequent `stat()` or `statSync()` can retrieve the stored value as \
                     `contentLanguage`.",
                ),
                (
                    "A zero or unrepresentable duration produces",
                    "A duration that the service cannot represent produces",
                ),
                (
                    "`WriteChecksum::Any` and `WriteChecksum::Fast` allow verification at the \
                     part or block level. `WriteChecksum::Algo` and `WriteChecksum::Expected` \
                     require full-file verification before commit. The write result's \
                     `Metadata::checksum` carries a verified full-file checksum when the \
                     service produces one.",
                    "`'any'` allows verification at the part or block level. An algorithm name \
                     and a `Checksum` require full-file verification before commit. `write()` \
                     and `writeSync()` return a `Metadata` whose `checksum` carries a verified \
                     full-file checksum when the service produces one.",
                ),
                (
                    "A writer with a checksum reads every copied range from the source and \
                     uploads it again when using `crate::Writer::copy_from`. Each copied byte \
                     costs download and upload bandwidth.",
                    "",
                ),
                (
                    "Append always rejects `Algo` and `Expected`.",
                    "Append always rejects an algorithm name and a `Checksum`.",
                ),
                (
                    "which may be a non-temporary an error whose message includes `Unexpected`.",
                    "which may be a non-temporary error whose message includes `Unexpected`.",
                ),
                (
                    "returns a non-temporary an error whose message includes `Unexpected` and",
                    "produces a non-temporary error whose message includes `Unexpected`, and",
                ),
            ],
            "CopyOptions" => &[
                (
                    "It can use the value to plan copied ranges and to construct the returned \
                     metadata. An incorrect value can therefore cause incomplete copy planning, \
                     failed requests, or incorrect result metadata.",
                    "It can use the value to plan copied ranges. An incorrect value can therefore \
                     cause incomplete copy planning or failed requests.",
                ),
                (
                    "Sets concurrent copy operations for this copier.",
                    "Sets concurrent copy operations for this copy.",
                ),
                (
                    "`0` has the same behavior as omitting it.",
                    "`0n` has the same behavior as omitting it.",
                ),
            ],
            "DeleterOptions" => &[(
                "Options for creating a `crate::Deleter`.",
                "Options for `remove()` and `removeSync()`.",
            )],
            "ComposeSourceOptions" => &[(
                "Options for one complete source object in a composition.",
                "One complete source object of `compose()` and `composeSync()`, with its options.",
            )],
            _ => &[],
        };
        paragraphs
            .into_iter()
            .map(|paragraph| {
                wording
                    .iter()
                    .fold(paragraph, |text, (from, to)| text.replace(from, to))
            })
            .filter(|paragraph| !paragraph.is_empty())
            .collect()
    }

    #[test]
    fn test_options_docs_render_core_docs_in_full() {
        // The JS notes that follow the core doc, as main documented them.
        let timestamp_note = "Pass an ISO 8601 string, such as `2024-01-01T00:00:00Z` or the \
                              result of `Date.prototype.toISOString()`. A string that does not \
                              parse fails the operation.";
        let count_note = "The value must be an integer between 0 and 4294967295.";
        let seconds_note =
            "The unit is seconds. The value must be an integer between 1 and 4294967295.";
        let bigint_note = "A negative value, or one above `2^64 - 1`, fails the operation.";
        let metadata_note = "Pass a `Metadata` that this binding returned, such as the result of \
                             `stat()` or `statSync()`. Another value fails the operation.";
        // Members whose core doc does not hold for JS, with their JS doc.
        let js_only: &[(&str, &str, &[&str])] = &[
            (
                "ComposeSourceOptions",
                "path",
                &[
                    "The path of the source object.",
                    "A string in the sources array is the same as an object with only this \
                     `path`.",
                ],
            ),
            (
                "ReadOptions",
                "gap",
                &[
                    "Each call to `read()` or `readSync()` reads a single byte range, so `gap` \
                   has no effect.",
                    bigint_note,
                ],
            ),
            (
                "ReaderOptions",
                "gap",
                &[
                    "Readers returned by `reader()` and `readerSync()` read the whole file as one \
                     range, so `gap`, which merges nearby ranges, has no effect.",
                    bigint_note,
                ],
            ),
            (
                "ReadOptions",
                "offset",
                &[
                    "Read from this byte offset instead of from the start of the file.",
                    "An offset at or beyond the end of the file can return an empty buffer or \
                     fail the read, depending on the service and on `chunk`. A negative value, \
                     or one above `2^64 - 1`, fails the operation.",
                ],
            ),
            (
                "ReadOptions",
                "size",
                &[
                    "Read this many bytes from `offset`. Without `size`, the read continues to \
                     the end of the file.",
                    "A `size` of `0n` validates the other options, then returns an empty buffer \
                     without accessing storage. A file that ends before `offset` plus `size` \
                     fails the read. A negative value, or one above `2^64 - 1`, fails the \
                     operation.",
                ],
            ),
        ];

        for options in ALL_OPTIONS {
            let name = options.name;
            let core = core_options(name);
            let rendered = render(core.clone(), options).unwrap();
            let names: Vec<(&str, String)> = options
                .fields
                .iter()
                .filter(|&&(_, form)| form != Js::OffsetSize)
                .map(|&(field, ..)| (field, camel(js_name(options, field))))
                .collect();

            let struct_doc = rendered[..rendered.find("#[napi(object)]").unwrap()]
                .lines()
                .filter_map(|line| line.strip_prefix("///"));
            let expected = node_wording(name, expected_js_paragraphs(name, &core.doc, &names));
            assert!(!expected.is_empty(), "core `{name}` has no doc");
            assert_eq!(paragraphs(struct_doc), expected, "doc of `{name}`");

            let napi = napi_struct(&rendered);
            let members: Vec<&str> = napi
                .lines()
                .filter_map(|line| line.strip_prefix("    pub "))
                .map(|line| line.split(':').next().unwrap())
                .collect();
            for member in members {
                let expected: Vec<String> = match js_only
                    .iter()
                    .find(|&&(options, js, _)| options == name && js == member)
                {
                    Some((.., doc)) => doc.iter().map(|p| p.to_string()).collect(),
                    None => {
                        let &(field, form) = options
                            .fields
                            .iter()
                            .find(|&&(field, ..)| js_name(options, field) == member)
                            .unwrap_or_else(|| panic!("`{name}::{member}` has no core field"));
                        let doc = core
                            .fields
                            .iter()
                            .find(|f| f.name == field)
                            .map(|f| &f.doc)
                            .or_else(|| {
                                core.unmirrored
                                    .iter()
                                    .find(|f| f.name == field)
                                    .map(|f| &f.doc)
                            })
                            .unwrap();
                        let mut expected =
                            node_wording(name, expected_js_paragraphs(name, doc, &names));
                        match form {
                            Js::Timestamp => expected.push(timestamp_note.to_string()),
                            Js::Count => expected.push(count_note.to_string()),
                            Js::Seconds => expected.push(seconds_note.to_string()),
                            Js::U64BigInt | Js::UsizeBigInt => {
                                expected.push(bigint_note.to_string())
                            }
                            Js::Metadata => expected.push(metadata_note.to_string()),
                            _ => {}
                        }
                        expected
                    }
                };
                assert!(!expected.is_empty(), "`{name}::{member}` has no doc");
                assert_eq!(
                    paragraphs(field_doc(&rendered, member)),
                    expected,
                    "doc of `{name}::{member}`"
                );
            }

            for rust in [
                "[`",
                "](crate",
                "][crate",
                "Capability::",
                "crate::ErrorKind::",
                "Some(",
                "performance guide",
            ] {
                assert!(!rendered.contains(rust), "{name} docs contain `{rust}`");
            }
        }
    }
}
