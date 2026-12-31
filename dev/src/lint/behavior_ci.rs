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

use super::{Check, Lint, Violation};
use anyhow::Result;
use regex::Regex;
use std::fs;
use std::path::Path;
use std::sync::LazyLock;

pub(super) const HARNESS: Lint = Lint {
    name: "behavior_ci_requires_harness_env",
    summary: "Require explicit harness selection on service setup steps.",
    why: "Setup exceptions depend on the selected test harness.",
    how_to_fix: "Set env.TEST_HARNESS directly below each service action's uses line.",
    check: Check::Single(dispatch),
};

pub(super) const ISSUE: Lint = Lint {
    name: "behavior_ci_skip_requires_issue",
    summary: "Scope setup skips to a known harness and a documented issue.",
    why: "A broad or undocumented skip can silently disable portable coverage.",
    how_to_fix: "Use exact case names and a TEST_HARNESS guard with an adjacent explanation and issue URL as in rust/opendal/tests/behavior/README.md.",
    check: Check::Single(setup),
};

fn harnesses(root: &Path) -> Result<Vec<String>> {
    let mut names = vec!["fuzz".to_string()];
    for action in fs::read_dir(root.join(".github/actions"))? {
        let action = action?;
        if action.file_type()?.is_dir()
            && let Some(name) = action
                .file_name()
                .to_string_lossy()
                .strip_prefix("test_behavior_binding_")
        {
            names.push(name.to_string());
        }
    }
    names.sort();
    Ok(names)
}

fn dispatch(root: &Path) -> Result<Vec<Violation>> {
    let mut errors = Vec::new();
    for harness in harnesses(root)? {
        let action = if harness == "fuzz" {
            "fuzz_test".to_string()
        } else {
            format!("test_behavior_binding_{harness}")
        };
        for ext in ["yml", "yaml"] {
            let path = format!(".github/actions/{action}/action.{ext}");
            if root.join(&path).try_exists()? {
                let source = fs::read_to_string(root.join(&path))?;
                errors.extend(check_dispatch(&path, &source, &harness));
            }
        }
    }
    Ok(errors)
}

fn check_dispatch(path: &str, source: &str, harness: &str) -> Vec<Violation> {
    let lines: Vec<_> = source.lines().map(str::trim).collect();
    let mut errors = Vec::new();
    let selector = format!("TEST_HARNESS: {harness}");
    for (i, line) in lines.iter().enumerate() {
        if line.contains("uses: ./.github/services/")
            && lines.get(i + 1..i + 3) != Some(&["env:", selector.as_str()][..])
        {
            errors.push(Violation::source(
                path,
                i + 1,
                line,
                format!("set {selector} on the service setup step"),
            ));
        }
    }
    errors
}

fn setup(root: &Path) -> Result<Vec<Violation>> {
    let mut harnesses = harnesses(root)?;
    harnesses.push("rust".to_string());
    let mut errors = Vec::new();
    for entry in ignore::WalkBuilder::new(root.join(".github/services"))
        .standard_filters(false)
        .max_depth(Some(3))
        .build()
    {
        let entry = entry?;
        if entry.depth() == 3
            && matches!(
                entry.file_name().to_str(),
                Some("action.yml" | "action.yaml")
            )
        {
            let path = entry
                .path()
                .strip_prefix(root)?
                .to_string_lossy()
                .replace('\\', "/");
            errors.extend(check_setup(
                &path,
                &fs::read_to_string(entry.path())?,
                &harnesses,
            ));
        }
    }
    errors.sort();
    Ok(errors)
}

fn check_setup(path: &str, source: &str, harnesses: &[String]) -> Vec<Violation> {
    static GUARD: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"^if \[ "\$\{TEST_HARNESS:-rust\}" = (\w+) \]; then$"#).unwrap()
    });
    static ISSUE_URL: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"https://github\.com/[\w.-]+/[\w.-]+/issues/[1-9]\d*(?:\s|$)").unwrap()
    });
    static SKIP: LazyLock<Regex> = LazyLock::new(|| {
        let case = r"(?:behavior::)?[a-zA-Z_]\w*";
        Regex::new(&format!(
            r#"^echo "OPENDAL_TEST_SKIP={case}(?:,{case})*" >> "\$GITHUB_ENV"$"#
        ))
        .unwrap()
    });

    let mut errors = Vec::new();
    let lines: Vec<_> = source.lines().map(str::trim).collect();
    for (i, line) in lines.iter().enumerate() {
        if !line.contains("OPENDAL_TEST_SKIP") || line.starts_with('#') {
            continue;
        }
        let mut report = |msg: &str| errors.push(Violation::source(path, i + 1, line, msg));
        let guard = i.checked_sub(2).and_then(|j| GUARD.captures(lines[j]));
        match guard {
            Some(guard) if lines.get(i + 1) == Some(&"fi") => {
                if !harnesses.iter().any(|h| h == &guard[1]) {
                    report(&format!("unknown TEST_HARNESS: {}", &guard[1]));
                }
            }
            _ => report("scope OPENDAL_TEST_SKIP to a TEST_HARNESS block"),
        }
        let comment = i.checked_sub(1).map_or("", |j| lines[j]);
        if !comment.starts_with('#')
            || !ISSUE_URL.is_match(comment)
            || !ISSUE_URL
                .replace_all(comment, "")
                .contains(|c: char| c.is_ascii_alphabetic())
        {
            report(
                "explain OPENDAL_TEST_SKIP and link a GitHub issue on the preceding comment line",
            );
        }
        if !SKIP.is_match(line) {
            report("expected OPENDAL_TEST_SKIP with comma-separated exact case names");
        }
    }
    errors
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dispatch_requires_matching_harness() {
        let step = "    uses: ./.github/services/${{ inputs.service }}/${{ inputs.setup }}";
        for s in [
            step.to_owned(),
            format!("{step}\n    env:\n      TEST_HARNESS: rust"),
        ] {
            let errors = check_dispatch("action.yml", &s, "python");
            assert_eq!(errors[0].location, "action.yml:1");
            assert!(errors[0].snippet.contains(step.trim()));
        }
        assert!(
            check_dispatch(
                "action.yml",
                &format!("{step}\n    env:\n      TEST_HARNESS: python"),
                "python"
            )
            .is_empty()
        );
    }

    #[test]
    fn skip_requires_adjacent_reason_issue_and_guard() {
        let issue = "https://github.com/apache/opendal/issues/7502";
        let reason = "# Listings can lag behind deletes";
        let comment = &format!("{reason} {issue}");
        let skip = r#"echo "OPENDAL_TEST_SKIP=test_one,behavior::test_two" >> "$GITHUB_ENV""#;
        let guard = r#"if [ "${TEST_HARNESS:-rust}" = rust ]; then"#;
        let errors = |s: &str| check_setup("action.yml", s, &["rust".into()]);
        let valid = format!("{guard}\n{comment}\n{skip}\nfi");
        assert!(errors(&valid).is_empty());
        for invalid in [
            valid.replace(comment, ""),
            valid.replace(comment, reason),
            valid.replace(comment, &format!("# {issue}")),
            valid.replace(comment, &format!("{comment}\n")),
            valid.replace("issues", "pull"),
            valid.replace("test_one", "test_*"),
            valid.replace("behavior::test_two", ""),
            valid.replace(skip, &format!("{skip}\n{skip}")),
            valid.replace(guard, ""),
            valid.replace("\nfi", ""),
            valid.replace("= rust", "= unknown_harness"),
            valid.replace("= rust", "!= python"),
        ] {
            assert!(!errors(&invalid).is_empty(), "{invalid}");
        }
    }
}
