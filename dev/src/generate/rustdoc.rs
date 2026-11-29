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

use syn::{Expr, ExprLit, Lit, Meta};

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
    use super::{rewrite_code_spans, strip_rust_path_links};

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
}
