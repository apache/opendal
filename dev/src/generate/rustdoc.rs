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

use std::fs;
use std::path::Path;

use anyhow::{Context, Result, bail};
use syn::{Expr, ExprLit, Item, Lit, Meta};

/// Parse the variant names of `pub enum ErrorKind` from `rust/core/src/types/error.rs`.
pub(super) fn error_kind_variants(path: &Path) -> Result<Vec<String>> {
    let content =
        fs::read_to_string(path).with_context(|| format!("failed to read {}", path.display()))?;
    let ast = syn::parse_file(&content)?;
    for item in ast.items {
        if let Item::Enum(item_enum) = item
            && item_enum.ident == "ErrorKind"
        {
            let variants: Vec<String> = item_enum
                .variants
                .into_iter()
                .map(|variant| variant.ident.to_string())
                .collect();
            if variants.is_empty() {
                bail!("enum ErrorKind has no variants in {}", path.display());
            }
            return Ok(variants);
        }
    }
    bail!("enum ErrorKind not found in {}", path.display())
}

/// Drop sentences that point solely to Rust-only builder symbols (e.g. `HfBuilder::`).
pub(super) fn drop_rust_builder_sentences(text: &str) -> String {
    let mut kept = Vec::new();
    for line in text.lines() {
        if line.trim().is_empty() {
            kept.push(String::new());
            continue;
        }
        let mut out = String::with_capacity(line.len());
        let mut start = 0;
        for (at, _) in line.match_indices(". ") {
            let next = line[at + 2..].chars().next();
            if next.is_some_and(|c| c.is_ascii_uppercase() || c == '`') {
                let sentence = &line[start..=at];
                if !sentence.contains("HfBuilder::") {
                    out.push_str(sentence);
                    out.push(' ');
                }
                start = at + 2;
            }
        }
        let tail = &line[start..];
        if !tail.contains("HfBuilder::") {
            out.push_str(tail);
        }
        let trimmed = out.trim_end();
        if !trimmed.is_empty() {
            kept.push(trimmed.to_string());
        }
    }
    kept.join("\n")
}

/// Rewrite code spans and rustdoc links in a service config doc string while
/// preserving external `http://` / `https://` links intact.
///
/// Unrewritten code spans keep their backticks and pass through `escape_plain`.
/// Rewritten spans return their full replacement string directly without passing
/// through `escape_plain` so XML/Javadoc tags stay intact.
pub(super) fn rewrite_service_doc(
    text: &str,
    escape_plain: impl Fn(&str) -> String,
    rewrite_code: impl Fn(&str) -> Option<String>,
) -> String {
    let text = strip_rust_path_links(&drop_rust_builder_sentences(text));
    let mut out = String::with_capacity(text.len());
    let mut rest = text.as_str();

    while let Some(pos) = rest.find(['[', '`']) {
        out.push_str(&escape_plain(&rest[..pos]));
        rest = &rest[pos..];

        if let Some(after_tick) = rest.strip_prefix('`') {
            if let Some(end) = after_tick.find('`') {
                let code = &after_tick[..end];
                if let Some(replacement) = rewrite_code(code) {
                    out.push_str(&replacement);
                } else {
                    out.push('`');
                    out.push_str(&escape_plain(code));
                    out.push('`');
                }
                rest = &after_tick[end + 1..];
            } else {
                out.push('`');
                rest = after_tick;
            }
            continue;
        }

        // Preserve external `[label](http://...)` / `[`code`](https://...)` links.
        if let Some(close) = rest.find(']') {
            let label = &rest[1..close];
            let after = &rest[close + 1..];
            if let Some(target) = after.strip_prefix('(')
                && (target.starts_with("http://") || target.starts_with("https://"))
                && let Some(end) = target.find(')')
            {
                out.push_str(&escape_plain(&rest[..=close + 2 + end]));
                rest = &target[end + 1..];
                continue;
            }
            // Strip `[` and `]` around intra-doc code links `[`Path`]`.
            if !after.starts_with('[')
                && let Some(path) = label.strip_prefix('`').and_then(|l| l.strip_suffix('`'))
            {
                if let Some(replacement) = rewrite_code(path) {
                    out.push_str(&replacement);
                } else {
                    out.push('`');
                    out.push_str(&escape_plain(path));
                    out.push('`');
                }
                rest = after;
                continue;
            }
        }

        out.push('[');
        rest = &rest[1..];
    }

    out.push_str(&escape_plain(rest));
    out
}

/// Core symbol referenced in a service config doc comment that has a binding-specific form.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ServiceDocTarget<'a> {
    Operator,
    ErrorKind(&'a str),
}

/// Resolve a code span from a service config comment to a binding-mappable target.
pub(super) fn resolve_service_code_span<'a>(
    code: &'a str,
    error_kinds: &[String],
) -> Option<ServiceDocTarget<'a>> {
    let path = code.strip_prefix("crate::").unwrap_or(code);
    if path == "Operator::new" {
        return Some(ServiceDocTarget::Operator);
    }
    let kind = path.strip_prefix("ErrorKind::").unwrap_or(code);
    error_kinds
        .iter()
        .any(|variant| variant == kind)
        .then_some(ServiceDocTarget::ErrorKind(kind))
}

/// Collect the doc comment of a struct or field as trimmed lines.
pub(super) fn doc_lines(attrs: &[syn::Attribute]) -> Vec<String> {
    attrs
        .iter()
        .filter(|attr| attr.path().is_ident("doc"))
        .filter_map(|attr| {
            if let Meta::NameValue(meta) = &attr.meta
                && let Expr::Lit(ExprLit {
                    lit: Lit::Str(s), ..
                }) = &meta.value
            {
                return Some(s.value().trim().to_string());
            }

            None
        })
        .collect()
}

/// Rewrite the contents of code spans on one doc line.
///
/// Normalize ``[`name`]`` and ``[`name`](target)`` to plain code spans and
/// links to Rust paths to their text (see [`strip_rust_path_links`]) before
/// rewriting code spans, so the callback only sees the visible text. Returning
/// `None` keeps the original span contents.
pub(super) fn rewrite_code_spans(line: &str, rewrite: impl Fn(&str) -> Option<String>) -> String {
    let line = strip_rustdoc_links(&strip_rust_path_links(line));
    let mut out = String::with_capacity(line.len());
    let mut rest = line.as_str();
    while let Some(start) = rest.find('`') {
        let Some((code, tail)) = rest[start + 1..].split_once('`') else {
            break;
        };
        out.push_str(&rest[..=start]);
        out.push_str(rewrite(code).as_deref().unwrap_or(code));
        out.push('`');
        rest = tail;
    }
    out.push_str(rest);
    out
}

/// Replace each rustdoc link to a Rust path, ``[text][crate::path]`` or
/// ``[text](crate::path)``, with its text, because binding documentation
/// cannot resolve the path. Links to URLs stay, and ``[`code`]`` links
/// without a target stay for [`rewrite_code_spans`].
pub(super) fn strip_rust_path_links(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut rest = line;
    while let Some(close) = rest.find(']') {
        let after = &rest[close + 1..];
        let target_end = match after.chars().next() {
            Some('[') if after[1..].starts_with("crate::") => after.find(']'),
            Some('(') if after[1..].starts_with("crate::") => after.find(')'),
            _ => None,
        };
        match (rest[..close].rfind('['), target_end) {
            (Some(open), Some(end)) => {
                out.push_str(&rest[..open]);
                out.push_str(&rest[open + 1..close]);
                rest = &after[end + 1..];
            }
            _ => {
                out.push_str(&rest[..=close]);
                rest = after;
            }
        }
    }
    out.push_str(rest);
    out
}

fn strip_rustdoc_links(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut rest = line;
    while let Some(start) = rest.find("[`") {
        let span_start = start + 1;
        let Some(end) = rest[span_start..].find("`]") else {
            break;
        };
        let span_end = span_start + end + 1;
        out.push_str(&rest[..start]);
        out.push_str(&rest[span_start..span_end]);
        rest = &rest[span_end + 1..];
        if let Some(target) = rest.strip_prefix('(')
            && let Some((_, tail)) = target.split_once(')')
        {
            rest = tail;
        }
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::{
        drop_rust_builder_sentences, error_kind_variants, rewrite_code_spans, rewrite_service_doc,
        strip_rust_path_links,
    };

    #[test]
    fn test_rewrite_code_spans_preserves_incomplete_markup() {
        let rewrite = |code: &str| (code == "start_after").then(|| "startAfter".to_string());
        for (line, expected) in [
            (
                "See [`start_after`](crate::ListOptions::start_after",
                "See `startAfter`(crate::ListOptions::start_after",
            ),
            ("See [`start_after`", "See [`startAfter`"),
            (
                "Use `start_after` or `start_after",
                "Use `startAfter` or `start_after",
            ),
        ] {
            assert_eq!(rewrite_code_spans(line, rewrite), expected, "{line}");
        }
    }

    #[test]
    fn test_rewrite_code_spans_keeps_reference_link_labels() {
        let rewrite = |code: &str| (code == "start_after").then(|| "startAfter".to_string());
        for (line, expected) in [
            (
                "See the [conditional operation specification][crate::docs::specs::conditional_operations] for more.",
                "See the conditional operation specification for more.",
            ),
            (
                "Use [`start_after`][crate::ListOptions::start_after] and [`start_after`].",
                "Use `startAfter` and `startAfter`.",
            ),
            ("Use [Widget][crate::Widget].", "Use Widget."),
            (
                "Not Rust paths: [a][b], [label][target with space], [a] b][c], and a][b stay.",
                "Not Rust paths: [a][b], [label][target with space], [a] b][c], and a][b stay.",
            ),
        ] {
            assert_eq!(rewrite_code_spans(line, rewrite), expected, "{line}");
        }
    }

    #[test]
    fn test_strip_rust_path_links_keeps_link_text() {
        for (line, expected) in [
            (
                "See the [checksum specification][crate::docs::specs::checksum].",
                "See the checksum specification.",
            ),
            (
                "Read [the guide](crate::docs::x) first.",
                "Read the guide first.",
            ),
            ("Use [`Self::x`][crate::Options::x].", "Use `Self::x`."),
            (
                "Keep [rfc](https://example.com), [`code`], [x] and `v[0]`.",
                "Keep [rfc](https://example.com), [`code`], [x] and `v[0]`.",
            ),
        ] {
            assert_eq!(strip_rust_path_links(line), expected, "{line}");
        }
    }

    #[test]
    fn test_error_kind_variants_reads_core_enum() {
        let variants =
            error_kind_variants(&crate::workspace_dir().join("rust/core/src/types/error.rs"))
                .expect("core ErrorKind variants must parse");
        assert!(variants.contains(&"ConfigInvalid".to_string()));
        assert!(variants.contains(&"NotFound".to_string()));
        assert!(variants.contains(&"ChecksumMismatch".to_string()));
    }

    #[test]
    fn test_drop_rust_builder_sentences() {
        let input = "Create a new reader to resolve the path again when this\noption is disabled.\nSee [`HfBuilder::enable_resolve_cache`] for freshness semantics.";
        assert_eq!(
            drop_rust_builder_sentences(input),
            "Create a new reader to resolve the path again when this\noption is disabled."
        );
        assert_eq!(
            drop_rust_builder_sentences(
                "Keep this. See [`HfBuilder::enable_resolve_cache`] for details. Keep tail."
            ),
            "Keep this. Keep tail."
        );
    }

    #[test]
    fn test_rewrite_service_doc_preserves_urls_and_rewrites_spans() {
        let rewrite = |code: &str| match code {
            "ErrorKind::NotFound" => Some("<see cref=\"ErrorCode.NotFound\"/>".to_string()),
            "Operator::new" => Some("<see cref=\"Operator\"/>".to_string()),
            _ => None,
        };
        let escape = |s: &str| s.replace('&', "&amp;").replace('<', "&lt;");

        assert_eq!(
            rewrite_service_doc(
                "Refer to [`moka::future::CacheBuilder`](https://docs.rs/moka/latest?a=1&b=2) and `sqlite::memory:`.",
                escape,
                rewrite,
            ),
            "Refer to [`moka::future::CacheBuilder`](https://docs.rs/moka/latest?a=1&amp;b=2) and `sqlite::memory:`."
        );
        assert_eq!(
            rewrite_service_doc(
                "Building via `Operator::new` can return `ErrorKind::NotFound` or [`ErrorKind::NotFound`].",
                escape,
                rewrite,
            ),
            "Building via <see cref=\"Operator\"/> can return <see cref=\"ErrorCode.NotFound\"/> or <see cref=\"ErrorCode.NotFound\"/>."
        );
        assert_eq!(
            rewrite_service_doc(
                "See [goosefs-sdk `docs/CLIENT_CONFIGURATION.md`](https://github.com/Tencent/sdk) and [the spec][crate::docs::x].",
                escape,
                rewrite,
            ),
            "See [goosefs-sdk `docs/CLIENT_CONFIGURATION.md`](https://github.com/Tencent/sdk) and the spec."
        );
    }
}
