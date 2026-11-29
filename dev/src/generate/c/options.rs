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
//! Only `ListOptions`, `StatOptions`, and `DeleteOptions` are generated so
//! far. The other option structs are still written by hand in
//! `bindings/c/src/types.rs` and the Go operation files.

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
}

impl Repr {
    /// The core field shape this representation carries.
    fn kind(self) -> OptionKind {
        match self {
            Repr::Bool => OptionKind::Bool,
            Repr::UsizeZeroUnset => OptionKind::OptionUsize,
            Repr::OwnedString | Repr::OwnedStringKeepAlive | Repr::BorrowedString => {
                OptionKind::OptionString
            }
            Repr::FlaggedMillis => OptionKind::OptionTimestamp,
        }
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
}

/// The released C option structs. cbindgen writes their functions in this
/// order, before those of the option structs that `types.rs` still writes by
/// hand.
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
    /// Go option function, e.g. `ListWithLimit`.
    go_option: String,
    /// Parameter of `go_option`, e.g. `startAfter`.
    go_param: &'static str,
    /// Type of `go_param`.
    go_param_type: &'static str,
    /// Field of the Go private options struct, e.g. `startAfter`.
    go_field: String,
    /// `go_field` padded so that gofmt column alignment is already satisfied.
    go_field_padded: String,
    /// Type of `go_field`.
    go_type: &'static str,
    /// FFI variable of the C setter, e.g. `ffiListOptionsSetLimit`.
    go_ffi: String,
    /// Go type of the value that a direct FFI setter takes.
    go_ffi_type: &'static str,
    go_doc: Vec<String>,
}

#[derive(Serialize)]
struct MemberModel {
    name: String,
    c_type: &'static str,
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
    if has(Repr::OwnedString) {
        go_imports.push("runtime");
    }
    if has(Repr::FlaggedMillis) {
        go_imports.push("time");
    }
    context! {
        options => Serde(models),
        uses_optional_timestamp => has(Repr::FlaggedMillis),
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
            if core.has_unmirrored_fields {
                bail!(
                    "core {} has fields the core options parser skips; the C conversion cannot default them",
                    spec.core
                );
            }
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

    let mut fields = Vec::new();
    for &(name, repr, go_param) in spec.fields {
        let core_field = core_field(core, name, repr)?;
        let c_doc = binding_doc(&core_field.doc, spec, names, Lang::C);
        let go_doc = binding_doc(&core_field.doc, spec, names, Lang::Go);
        // Core options have no C or Go encoding of "unset" or of string
        // ownership, so the binding states its own.
        let setter = format!("{c_name}_set_{name}()");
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
                    "NULL means unset. `{setter}` stores this pointer without copying the \
                     string, and `{c_name}_free()` does not free it, so the string must \
                     stay valid until the operation that uses these options returns."
                )),
                Some(format!(
                    "The setter stores `{name}` without copying it, so the string must stay \
                     valid until the operation that uses `opts` returns."
                )),
                "The string to borrow; NULL unsets it.",
            ),
            Repr::FlaggedMillis => (
                "i64",
                "0",
                Some(format!(
                    "Milliseconds since the Unix epoch, read only when `has_{name}` is \
                     true. A value out of range fails the operation with \
                     `OPENDAL_CONFIG_INVALID`."
                )),
                Some(format!(
                    "The setter also sets `has_{name}`. A value out of range fails the \
                     operation with `OPENDAL_CONFIG_INVALID`."
                )),
                "Milliseconds since the Unix epoch.",
            ),
        };
        let go_note = match repr {
            Repr::Bool | Repr::OwnedString | Repr::OwnedStringKeepAlive => None,
            Repr::UsizeZeroUnset => Some("A value of 0 leaves it unset.".to_owned()),
            Repr::BorrowedString => Some("An empty string leaves it unset.".to_owned()),
            Repr::FlaggedMillis => Some(format!(
                "Go passes `{go_param}.UnixMilli()`. A time out of range fails the operation \
                 with an `*Error` whose `Code()` is `CodeConfigInvalid`."
            )),
        };
        let mut members = Vec::new();
        if repr == Repr::FlaggedMillis {
            members.push(MemberModel {
                name: format!("has_{name}"),
                c_type: "bool",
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

        let pascal = super::to_pascal(name);
        let go_option = format!("{go_prefix}With{pascal}");
        let (c_param_type, go_param_type, go_type, go_ffi_type) = match repr {
            Repr::Bool => ("bool", "bool", "bool", "bool"),
            Repr::UsizeZeroUnset => ("usize", "uint", "uint", "uint"),
            Repr::OwnedString | Repr::OwnedStringKeepAlive => {
                ("*const c_char", "string", "*string", "")
            }
            Repr::BorrowedString => ("*const c_char", "string", "string", ""),
            Repr::FlaggedMillis => ("i64", "time.Time", "*time.Time", "int64"),
        };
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
                format!("@param {name} {c_param}"),
            ])
            .collect(),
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
            go_option,
            go_param,
            go_param_type,
            go_field: super::lower_first(&pascal),
            go_field_padded: String::new(),
            go_type,
            go_ffi: format!("ffi{go_prefix}OptionsSet{pascal}"),
            go_ffi_type,
        });
    }
    // Pad the Go struct fields as gofmt aligns them.
    let width = fields.iter().map(|f| f.go_field.len()).max().unwrap_or(0);
    for field in &mut fields {
        field.go_field_padded = format!("{:<width$} ", field.go_field);
    }

    let mut c_doc = struct_doc(core, spec, names, Lang::C);
    if let Some(first) = c_doc.first_mut() {
        *first = format!("\\brief {first}");
    }
    c_doc.extend([
        String::new(),
        format!("Use `{c_name}_new()` to construct and `{c_name}_free()` to free."),
        String::new(),
        format!("@see opendal_operator_{base}_with"),
        format!("@see {c_name}_new"),
        format!("@see {c_name}_free"),
    ]);
    c_doc.extend(
        fields
            .iter()
            .map(|f| format!("@see {c_name}_set_{}", f.name)),
    );

    let mut go_fn_doc = struct_doc(core, spec, names, Lang::Go);
    if let Some(first) = go_fn_doc.first_mut() {
        let purpose = first.strip_prefix("Options for ").unwrap_or(first);
        *first = format!("With{go_prefix}Fn is a functional option for {purpose}");
    }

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
        go_private: format!("{}Options", super::lower_first(go_prefix)),
        go_keep_alive: fields
            .iter()
            .any(|f| matches!(f.repr, Repr::OwnedStringKeepAlive | Repr::BorrowedString)),
        go_borrows: fields.iter().any(|f| f.repr == Repr::BorrowedString),
        fields,
    };
    check_c_comments(&model)?;
    Ok(model)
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
    let note = binding_doc(&[note.replace("{binding}", binding)], spec, names, lang);
    let summary_end = doc.iter().position(String::is_empty).unwrap_or(doc.len());
    let note = with_note(&[], Some(&note[0]));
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
fn binding_doc(lines: &[String], spec: &OptionsSpec, names: &Names, lang: Lang) -> Vec<String> {
    let lines = lines
        .iter()
        .map(|line| {
            let mut line = rewrite_code_spans(line, |code| code_span(code, spec, names, lang));
            if let Lang::Go = lang {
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
        .collect();
    indent_lists(lines, lang)
}

/// Core indents the wrapped lines of a list item under the item, and the core
/// options parser trims that indent away. Put it back so that each item stays
/// one item: C keeps the Markdown list, whose unindented wrapped lines
/// clippy's `doc_lazy_continuation` lint rejects in the generated Rust, and Go
/// writes the list as gofmt formats a Go doc list.
fn indent_lists(lines: Vec<String>, lang: Lang) -> Vec<String> {
    let mut in_item = false;
    lines
        .into_iter()
        .map(|line| {
            if line.is_empty() {
                in_item = false;
                return line;
            }
            if let Some(item) = line.strip_prefix("- ") {
                in_item = true;
                return match lang {
                    Lang::C => line,
                    Lang::Go => format!("  - {item}"),
                };
            }
            match (in_item, lang) {
                (false, _) => line,
                (true, Lang::C) => format!("  {line}"),
                (true, Lang::Go) => format!("    {line}"),
            }
        })
        .collect()
}

/// The binding name of a code span that names a released field of `spec`, a
/// core capability, or, in C, a core error kind, or `None` to keep the code
/// span as written.
///
/// - C: a released field is the struct member of the same name, such as
///   `start_after`, `Capability::list_with_start_after` is the
///   `opendal_capability.list_with_start_after` member, and
///   `ErrorKind::NotFound` or `NotFound` is the `OPENDAL_NOT_FOUND` code.
/// - Go: a released field is its option function, such as
///   `ListWithStartAfter`, and `Capability::list_with_start_after` is the
///   `Capability.ListWithStartAfter` method that `generate_capability`
///   emits. [`binding_doc`] rewrites error kinds, since Go names them with
///   more than one code span.
fn code_span(code: &str, spec: &OptionsSpec, names: &Names, lang: Lang) -> Option<String> {
    if spec.fields.iter().any(|&(name, _, _)| name == code) {
        return Some(match lang {
            Lang::C => code.to_owned(),
            Lang::Go => {
                let go_prefix = spec.core.strip_suffix("Options").unwrap_or(spec.core);
                format!("{go_prefix}With{}", super::to_pascal(code))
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
        let mut line = String::new();
        for word in note.split(' ') {
            if !line.is_empty() && line.len() + 1 + word.len() > 80 {
                lines.push(std::mem::take(&mut line));
            }
            if !line.is_empty() {
                line.push(' ');
            }
            line.push_str(word);
        }
        lines.push(line);
    }
    lines
}

/// Width limits of rustfmt's default configuration.
const MAX_WIDTH: usize = 100;
const CHAIN_WIDTH: usize = 60;
const FN_CALL_WIDTH: usize = 60;
/// Indent of the fields of the conversion struct literal.
const FIELD_INDENT: usize = 12;

/// The conversion struct literal lines in core order. Fields without a C
/// member keep their core default.
///
/// The Go generated-code check does not run `cargo fmt`, so the lines are
/// laid out as rustfmt formats them.
fn conversion(core: &OptionsStruct, fields: &[FieldModel]) -> Result<Vec<String>> {
    let mut lines = Vec::new();
    for core_field in &core.fields {
        let name = &core_field.name;
        let entry = match fields.iter().find(|f| f.name == name).map(|f| f.repr) {
            Some(Repr::Bool) => vec![format!("{name}: self.{name},")],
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
    /// its option function.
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
        let text = core_doc.join("\n");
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
        let prefix = spec.core.strip_suffix("Options").unwrap();
        let text = Regex::new(r"`(\w+)`")
            .unwrap()
            .replace_all(&text, |c: &Captures| {
                let released = spec.fields.iter().any(|&(name, _, _)| name == &c[1]);
                match lang {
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
            for &(name, _, _) in spec.fields {
                let core_field = core.fields.iter().find(|f| f.name == name).unwrap();
                let at = format!("{}.{name}", spec.core);

                let expected = expected_paragraphs(&core_field.doc, spec, Lang::C);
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

                let expected = expected_paragraphs(&core_field.doc, spec, Lang::Go);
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

    #[test]
    fn test_binding_doc_indents_list_items() {
        let lines = [
            "# Groups",
            "- Traversal: `recursive`.",
            "- Fails with",
            "[`crate::ErrorKind::Conflict`].",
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
                "",
                "A paragraph stays.",
            ]
        );
        assert_eq!(
            binding_doc(&lines, spec, &names(), Lang::Go),
            [
                "# Groups",
                "  - Traversal: `DeleteWithRecursive`.",
                "  - Fails with",
                "    an `*Error` whose `Code()` is `CodeConflict`.",
                "",
                "A paragraph stays.",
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
        let expected = [
            "Rely on `crate::layers::SimulateLayer` and `Self::recursive`.",
            "A [plain](https://opendal.apache.org) link and `code` stay.",
            "See the conditional operation specification.",
        ];
        for lang in [Lang::C, Lang::Go] {
            let doc = binding_doc(&lines, spec("ListOptions"), &names(), lang);
            assert_eq!(doc, expected);
        }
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
                "Unknown `Capability::no_such_flag`, `ErrorKind::NoSuchKind`, `start_after_key`, `glob`, and prose start_after stay.",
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
            for &(name, _, _) in spec.fields {
                assert!(members.iter().any(|m| m == name), "{name}");
                released.push(name);
            }
        }
        for code in doc_code_spans(&c, "///") {
            assert!(!code.contains("::"), "{code}");
            if let Some(member) = code.strip_prefix("opendal_capability.") {
                assert!(capability_members.iter().any(|m| m == member), "{code}");
            } else if code.starts_with("OPENDAL_") {
                assert!(codes.iter().any(|c| c == code), "{code}");
            }
        }

        let capability_go =
            std::fs::read_to_string(workspace.join("bindings/go/capability.go")).unwrap();
        let error_go = std::fs::read_to_string(workspace.join("bindings/go/error.go")).unwrap();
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
            } else if ["ListWith", "StatWith", "DeleteWith"]
                .iter()
                .any(|prefix| code.starts_with(prefix))
            {
                assert!(go.contains(&format!("\nfunc {code}(")), "{code}");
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
                setter.contains(&format!("stores `{name}` without copying it")),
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
    }

    #[test]
    fn test_released_fields_must_stay_in_core() {
        for (core, name) in [
            ("ListOptions", "start_after"),
            ("StatOptions", "if_modified_since"),
            ("DeleteOptions", "recursive"),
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
