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
use anyhow::{Context, Result};
use regex::Regex;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::path::Path;
use std::sync::LazyLock;

pub(super) const SERVICE: Lint = Lint {
    name: "behavior_no_service_branch",
    summary: "Keep service selection out of shared behavior cases.",
    why: "Portable tests must exercise the same contract on every capable service.",
    how_to_fix: "Gate on capabilities or hints. Move service-specific cases to the service suite.",
    check: Check::Portability(Rule::Service),
};

pub(super) const ENV: Lint = Lint {
    name: "behavior_no_env_switch",
    summary: "Keep setup and environment switches out of shared cases.",
    why: "Setup-dependent conditions hide which contracts a case actually exercises.",
    how_to_fix: "Read configuration in the harness and use explicit capability gates in shared tests.",
    check: Check::Portability(Rule::Env),
};

pub(super) const SKIP: Lint = Lint {
    name: "behavior_no_silent_skip",
    summary: "Report skips explicitly in shared cases.",
    why: "Returning early makes a skipped test look like a pass.",
    how_to_fix: "Register requirements with the harness or use the test framework's explicit skip API.",
    check: Check::Portability(Rule::Skip),
};

pub(super) const POLL: Lint = Lint {
    name: "behavior_no_polling_sleep",
    summary: "Keep polling and sleeps out of shared cases.",
    why: "Timing-dependent retries hide backend consistency differences.",
    how_to_fix: "Assert the portable guarantee directly or move backend timing checks to a service-specific test.",
    check: Check::Portability(Rule::Poll),
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Rule {
    Service,
    Env,
    Skip,
    Poll,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Language {
    Rust,
    Python,
    Java,
    Go,
    C,
    Cpp,
    Ruby,
    Dotnet,
    Node,
}
use Language::*;

const SUITES: &[(Language, &str)] = &[
    (Rust, "rust/opendal/tests/behavior"),
    (Python, "bindings/python/tests"),
    (
        Java,
        "bindings/java/src/test/java/org/apache/opendal/test/behavior",
    ),
    (Go, "bindings/go/tests/behavior_tests"),
    (C, "bindings/c/tests"),
    (Cpp, "bindings/cpp/tests/behavior"),
    (Ruby, "bindings/ruby/test/service"),
    (Dotnet, "bindings/dotnet/OpenDAL.Tests/Behavior"),
    (Node, "bindings/nodejs/tests/suites"),
];

impl Language {
    fn includes(self, path: &str) -> bool {
        let ext = path.rsplit_once('.').map_or("", |(_, ext)| ext);
        match self {
            Rust => ext == "rs",
            Python => {
                ext == "py"
                    && !path.starts_with("live/")
                    && path.rsplit('/').next() != Some("conftest.py")
            }
            Java => ext == "java" && path != "BehaviorExtension.java",
            Go => ext == "go" && path != "setup_test.go",
            C => {
                !path.contains('/')
                    && path.starts_with("test_suites")
                    && matches!(ext, "cpp" | "h" | "hpp")
            }
            Cpp => matches!(ext, "cpp" | "cc" | "h" | "hpp"),
            Ruby => ext == "rb",
            Dotnet => {
                ext == "cs" && !matches!(path, "BehaviorOperatorFixture.cs" | "BehaviorSetup.cs")
            }
            Node => matches!(ext, "js" | "mjs" | "cjs" | "ts"),
        }
    }

    // Match declarations before policy tokens and strings before comments.
    // Consume call delimiters outside named groups to keep stable allowlist keys.
    fn tokens(self, services: &str) -> Result<Regex> {
        let syntax = match self {
            Python => r#"(?s:""".*?"""|'''.*?''')|"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'"#,
            Ruby => r#""(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'"#,
            // Match verbatim and raw strings first. An interpolated field can
            // contain its own quoted arguments, which the field scanner skips.
            Dotnet => concat!(
                r#"(?:\$@|@\$?)"(?:""|[^"])*""#,
                r#"|(?s:\$*"{3,}.*?"{3,})"#,
                r#"|\$"(?:\\.|[^"\\{]|\{\{|\{(?:[^{}"]|"(?:\\.|[^"\\])*")*\})*""#,
                r#"|"(?:\\.|[^"\\])*""#,
            ),
            Go | Node => r#""(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|`(?:\\.|[^`\\])*`"#,
            _ => r#""(?:\\.|[^"\\])*""#,
        };
        let comments = match self {
            Python | Ruby => r"#[^\n]*",
            _ => r"//[^\n]*|(?s:/\*.*?\*/)",
        };
        let patterns: &[&str] = match self {
            Rust => &[
                r"\bfn\s+(?P<function>\w+)",
                r"\b(?P<service>scheme\s*\(\s*\)|\w+_SCHEME\b|service_name\b|Operator::(?:new|from_uri|via_iter)\b)",
                r"\b(?P<skip>return\s+Ok\s*\(\s*\(\s*\)\s*\)|return\s*;)",
                r"\b(?P<env>OPENDAL_\w+)",
            ],
            Python => &[
                r"(?P<delimiter>[(){}\[\],:=])",
                r"(?m)^(?P<indent>[ \t]*)(?:async\s+)?def\s+(?P<function>\w+)\s*\(",
                r"\b(?P<service>scheme|service_name|\w+_SCHEME)\b",
                r"\b(?P<skip>return)\b",
                r"\b(?P<poll>sleep)\s*\(",
                r"\b(?P<env>getenv)\s*\(",
            ],
            Java => &[
                r"\bvoid\s+(?P<function>\w+)\s*\(",
                r"\b(?P<service>scheme|getScheme|\w+_SCHEME|serviceName|new\s+Operator)\b",
                r"\b(?P<env>getenv|OPENDAL_\w+)\b",
                r"\b(?P<poll>sleep)\b",
                r"\b(?P<skip>return)\s*;",
            ],
            Go => &[
                r"\bfunc\s+(?:\([^)]*\)\s*)?(?P<function>\w+)\s*\(",
                r"\b(?P<env>setupValue|serviceOptions|skipKey|parsedOverrides|Getenv|LookupEnv|Environ|OPENDAL_\w*)\b",
                r"\b(?P<service>\w*(?:Scheme|ServiceName)\w*|scheme|service|serviceName|operatorFactory|NewOperator)\b",
                r"\b(?P<predicate>(?:is|uses|requires|skipIf|skipUnless|supports)(?i:s3|b2|gcs|fs|memory|service|backend)\w*)\s*\(",
                r"\b(?P<poll>Sleep|After|NewTicker|Tick|Eventually\w*|Poll\w*)\s*\(",
                r"\b(?P<skip>return)\b",
            ],
            C => &[
                r"(?m)^[ \t]*(?:static\s+)?(?:inline\s+)?\w+\s+\**(?P<function>\w+)\s*\([^;{}]*\)\s*\{",
                r"\b(?P<predicate>\w*(?:scheme|service_name)\w*|opendal_operator_new(?:_with_layers)?|(?:is|uses)_(?:SERVICES|service|backend))\s*\(",
                r"(?P<service>(?:->|\.)service\b|\b(?:scheme|service_name|\w+_SCHEME)\b)",
                r"\b(?P<env>getenv|setup_value|OPENDAL_TEST(?:_\w+)?|OPENDAL_\w+_BEHAVIOR)\b",
                r"\b(?P<poll>sleep(?:_for|_until)?|usleep|nanosleep|poll|wait_for)\s*\(",
                r"\b(?P<skip>return)\s*;",
            ],
            Cpp => &[
                r"\b(?:OPENDAL_)?TEST(?:_F|_P)?\s*\(\s*(?P<suite>\w+)\s*,\s*(?P<function>\w+)",
                r"\b(?P<skip>(?:co_)?return\s*;)",
                r"\b(?P<env>OPENDAL_\w+|TestConfig|getenv)\b",
                r"\b(?P<predicate>(?i:(?:is|uses|(?:should_?)?skip)_?(?:service|SERVICES)\w*))\s*\(",
                r"\b(?P<service>(?i:\w*(?:scheme|service_?name)\w*|(?:get_?)?service\b))",
                r"\b(?P<poll>\w*(?:[Ss]leep|(?:Poll|poll)|[Vv]isibility|[Ww]ait[Ff]or|wait_for|wait_until)\w*)\s*\(",
            ],
            Ruby => &[
                r#"\btest\s+['"](?P<title>[^'"]+)['"]"#,
                r"\bdef\s+(?:self\.)?(?P<function>\w+[?!]?)",
                r"\b(?P<predicate>(?:\w+_)?(?:azblob|azdls|azfile|cos|fs|gcs|ghac|http|memory|obs|oss|s3|webdav|webhdfs)\?)",
                r"\b(?P<service>OpenDal::Operator\.new|\w+_SCHEME|SERVICE|SERVICE_NAME|(?:\w+_)?(?:scheme|service|backend)(?:_\w+)?)\b\??",
                r"\b(?P<env>ENV|OPENDAL_\w+)\b",
                r"\b(?P<skip>return|next|break)\b",
                r"\b(?P<poll>sleep|retry|(?:poll|wait_for|wait_until|eventually)(?:_\w+)?)\b\??",
            ],
            Dotnet => &[
                r"(?P<brace>[{}])",
                r"(?i)\b(?:public|private|protected|internal)\s+(?:static\s+)?(?:async\s+)?[\w.<>?\[\]]+\s+(?P<function>\w+)\s*\(",
                r"\b(?P<env>OPENDAL_\w+|BehaviorSetup\s*\.\s*Value|GetEnvironmentVariables?)\b",
                r"\b(?P<service>Scheme|ServiceName|Info\s*\.\s*Name|(?:Is|Uses|For|Get|Has)(?:Service|Scheme|Memory|Fs|Gcs|S3|Azure|Backend|Provider)\w*|new\s+Operator)\b",
                r"\b(?P<poll>Sleep|Delay|SpinUntil|(?:Task|Thread)\s*\.\s*Yield|(?:Poll|WaitFor|RetryUntil)\w*)\b",
                r"\b(?P<skip>return\s*(?:;|(?:Value)?Task\s*\.\s*CompletedTask\s*;))",
            ],
            Node => &[
                r"(?P<brace>[{}])",
                r"\b(?P<node>test|it|describe)\b",
                r"\b(?P<service>scheme|service_name|serviceName|\w+_SCHEME|new\s+Operator)\b",
                r"\b(?P<env>OPENDAL_\w+|(?:loadTestSchemeFromEnv|loadConfigFromEnv|setupValue|checkRandomRootEnabled)\s*\()",
                r"\b(?P<skip>return)\b",
                r"\b(?P<loop>while)\s*\(\s*(?:true|!?\s*await)\b|\b(?P<busy>for)\s*\(\s*;",
                r"\b(?P<poll>sleep|setTimeout|setInterval|poll|waitFor)\s*\(",
            ],
        };
        let pattern = patterns.join("|").replace("SERVICES", services);
        Ok(Regex::new(&format!(
            r"(?P<string>{syntax})|(?P<comment>{comments})|{pattern}"
        ))?)
    }
}

#[derive(Debug)]
pub(super) struct Site {
    rule: Rule,
    key: String,
    violation: Violation,
}

fn python_lookup(before: &str, value: &str) -> bool {
    static PY_LOOKUP: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"\b(?:getattr|getfixturevalue|getenv)\s*\((?:[^()]|\([^()]*\))*$").unwrap()
    });
    matches!(value, "service_name" | "scheme") && PY_LOOKUP.is_match(before)
}

fn rust_format_captures(
    before: &str,
    value: &str,
    offset: usize,
    mut report: impl FnMut(Rule, &str, usize),
) {
    // Rust format strings capture identifiers. Skip doubled opening braces.
    static FORMAT: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(
            r"\b(?:(?:format(?:_args)?|e?print(?:ln)?|panic|unreachable|todo|unimplemented)!\s*[(\[{]",
            r"|(?:write(?:ln)?|(?:debug_)?assert)!\s*[(\[{][^,;]+,",
            r"|(?:debug_)?assert_(?:eq|ne)!\s*[(\[{][^,;]+,[^,;]+,)\s*(?:r#*)?$",
        )).unwrap()
    });
    static CAPTURE: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"\{\{|\{(\w+_SCHEME)\s*[:}]").unwrap());
    if FORMAT.is_match(before) {
        for name in CAPTURE.captures_iter(value).filter_map(|c| c.get(1)) {
            report(Rule::Service, name.as_str(), offset + 1 + name.start());
        }
    }
}

fn scan_interpolations(
    language: Language,
    tokens: &Regex,
    before: &str,
    raw: &str,
    offset: usize,
    mut report: impl FnMut(Rule, &str, usize),
) {
    static F_PREFIX: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)\b(?:fr?|rf)$").unwrap());
    static FIELD: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\{\{|\{").unwrap());
    static TEMPLATE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?s:\\.)|\$\{").unwrap());
    static RAW_FIELD: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\{+").unwrap());
    if !raw.contains('{') {
        return;
    }
    let value = &raw[1..raw.len() - 1];
    let mut raw_braces = 0;
    let open = match language {
        Rust => return rust_format_captures(before, value, offset, report),
        Dotnet if before.ends_with("$@") || before.ends_with("@$") => &*FIELD,
        Dotnet if raw.starts_with("\"\"\"") && before.ends_with('$') => {
            // Each leading dollar adds one brace to the interpolation delimiter.
            raw_braces = before.bytes().rev().take_while(|&b| b == b'$').count();
            &*RAW_FIELD
        }
        Dotnet if before.ends_with('$') => &*FIELD,
        Python if F_PREFIX.is_match(before) => &*FIELD,
        Node if raw.starts_with('`') => &*TEMPLATE,
        _ => return,
    };
    let mut cursor = 0;
    while let Some(marker) = open.find_at(value, cursor) {
        cursor = marker.end();
        if raw_braces > 0 {
            if marker.len() < raw_braces {
                continue;
            }
        } else if !matches!(marker.as_str(), "{" | "${") {
            continue;
        }
        // Reuse the suite tokens so strings and comments inside a
        // replacement field cannot introduce selectors or close it.
        let start = cursor;
        let mut depth = 1;
        for part in tokens.captures_iter(&value[start..]) {
            let span = part.get(0).unwrap();
            cursor = start + span.end();
            let position = offset + 1 + start + span.start();
            if span.as_str() == "{" {
                depth += 1;
            } else if span.as_str() == "}" {
                depth -= 1;
                if depth == 0 {
                    break;
                }
            } else if language == Python
                && let Some(literal) = part.name("string")
            {
                let text = &literal.as_str()[1..literal.len() - 1];
                if python_lookup(&value[start..start + span.start()], text) {
                    report(Rule::Service, text, position);
                }
            } else if let Some(site) = part.name("service") {
                report(Rule::Service, site.as_str(), position);
            } else if let Some(site) = part.name("env")
                && !site.as_str().starts_with("OPENDAL_")
            {
                report(
                    Rule::Env,
                    site.as_str().trim_end_matches('(').trim_end(),
                    position,
                );
            } else if let Some(site) = part.name("poll") {
                report(Rule::Poll, site.as_str(), position);
            }
        }
    }
}

fn sites(
    language: Language,
    tokens: &Regex,
    services: &BTreeSet<String>,
    path: &str,
    source: &str,
) -> Vec<Site> {
    static KEY: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\bOPENDAL_\w*").unwrap());
    static TITLE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
        r#"^\s*(?:\.\s*(?:runIf|skipIf)\s*\((?:[^;{}`]|`(?:\\.|[^`\\])*`)*?\)\s*)?\(\s*("(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|`(?:\\.|[^`\\])*`)"#
    ).unwrap()
    });
    let mut found = Vec::new();
    let mut function = if language == Java {
        "<class>"
    } else {
        "<module>"
    }
    .to_string();
    let starts: Vec<_> = source
        .match_indices('\n')
        .map(|(offset, _)| offset + 1)
        .collect();
    let lines: Vec<_> = source.lines().collect();
    let mut title = None;
    let mut scopes = Vec::new();
    let mut parameter_depth = 0;
    let mut parameter_name = false;
    for token in tokens.captures_iter(source) {
        let matched = token.get(0).unwrap();
        let offset = matched.start();
        if token.name("comment").is_some() || token.name("brace").is_some() {
            continue;
        }
        if let Some(name) = token.name("function") {
            function = if let Some(suite) = token.name("suite") {
                format!("{}.{}", suite.as_str(), name.as_str())
            } else {
                name.as_str().to_string()
            };
            if let Some(indent) = token.name("indent") {
                parameter_depth = 1;
                parameter_name = true;
                scopes.retain(|(depth, _, _)| *depth < indent.len());
                scopes.push((indent.len(), name.end(), function.clone()));
            }
            continue;
        }
        // Fixture names are declarations. Inspect annotations and defaults as
        // code, including nested calls whose arguments also contain commas.
        if parameter_depth > 0 {
            match matched.as_str() {
                // The getenv and sleep tokens include their opening parenthesis.
                text if text.ends_with(['(', '[', '{']) => parameter_depth += 1,
                ")" | "]" | "}" => parameter_depth -= 1,
                "," if parameter_depth == 1 => parameter_name = true,
                ":" | "=" if parameter_depth == 1 => parameter_name = false,
                _ if parameter_name && token.name("service").is_some() => continue,
                _ => {}
            }
        }
        if token.name("delimiter").is_some() {
            continue;
        }
        if let Some(name) = token.name("title") {
            function = format!(
                "test_{}",
                name.as_str()
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join("_")
            );
            continue;
        }
        if token.name("node").is_some() {
            // Read the title without consuming the guard. The guard itself can
            // contain service selection and must be attributed to this case.
            if let Some(name) = TITLE
                .captures(&source[matched.end()..])
                .and_then(|c| c.get(1))
            {
                // Dynamic titles can contain environment reads.
                title = (!name.as_str().contains("${")).then_some(matched.end() + name.start());
                function = name.as_str()[1..name.len() - 1].to_string();
            }
            continue;
        }
        let before = &source[..offset];
        let after = &source[matched.end()..];
        if language == Python && parameter_depth == 0 {
            let line = lines[starts.partition_point(|&p| p <= offset)];
            let indent = line.len() - line.trim_start().len();
            let start = before.rfind('\n').map_or(0, |i| i + 1);
            while scopes
                .last()
                .is_some_and(|(depth, declaration, _)| *depth >= indent && *declaration < start)
            {
                scopes.pop();
            }
            function = scopes
                .last()
                .map_or_else(|| "<module>".to_string(), |(_, _, name)| name.clone());
        }
        let mut report = |rule, kind: &str, position| {
            let kind = match language {
                Rust if kind.starts_with("return") && kind.contains("Ok") => {
                    "return Ok(())".to_string()
                }
                Rust | Cpp | Dotnet => kind.split_whitespace().collect(),
                _ => kind.to_string(),
            };
            let line = starts.partition_point(|&p| p <= position) + 1;
            let mut violation = Violation::source(
                path,
                line,
                lines[line - 1],
                format!("non-portable `{kind}`"),
            );
            violation.location.push_str(&format!(" (in `{function}`)"));
            found.push(Site {
                rule,
                key: format!("{path}:{function} {kind}"),
                violation,
            });
        };
        if let Some(literal) = token.name("string") {
            if title == Some(offset) {
                continue;
            }
            let raw = literal.as_str().trim_start_matches(['@', '$']);
            let offset = literal.end() - raw.len();
            let before = &source[..offset];
            let value = &raw[1..raw.len() - 1];
            for key in KEY.find_iter(value) {
                report(Rule::Env, key.as_str(), offset + 1 + key.start());
            }
            scan_interpolations(language, tokens, before, raw, offset, &mut report);
            match language {
                Go if services.contains(&value.to_ascii_lowercase()) => {
                    report(Rule::Service, value, offset)
                }
                Cpp if services.contains(value) => report(Rule::Service, value, offset),
                Dotnet
                    if matches!(
                        value.to_ascii_lowercase().as_str(),
                        "memory" | "fs" | "gcs" | "s3" | "azblob" | "oss" | "cos" | "b2" | "tos"
                    ) =>
                {
                    report(Rule::Service, raw, offset)
                }
                Python if python_lookup(before, value) => report(Rule::Service, value, offset),
                _ => {}
            }
            continue;
        }
        let (rule, kind) = if let Some(site) =
            token.name("service").or_else(|| token.name("predicate"))
        {
            if language == Python
                && after.trim_start().starts_with('=')
                && !after.trim_start().starts_with("==")
            {
                continue;
            }
            // A literal selector already identifies the Go construction site.
            if language == Go
                && site.as_str() == "NewOperator"
                && let Some(arg) = after.trim_start().strip_prefix('(')
                && let Some(value) = arg.trim_start().strip_prefix(['"', '`'])
                && services.contains(
                    &value
                        .split(['"', '`'])
                        .next()
                        .unwrap_or_default()
                        .to_ascii_lowercase(),
                )
            {
                continue;
            }
            if language == Rust
                && site.as_str() == "Operator::new"
                && before.ends_with("blocking::")
            {
                continue;
            }
            (Rule::Service, site.as_str())
        } else if let Some(site) = token.name("env") {
            if language == Cpp && site.as_str().starts_with("OPENDAL_SKIP_IF_UNSUPPORTED_") {
                continue;
            }
            (Rule::Env, site.as_str().trim_end_matches('(').trim_end())
        } else if let Some(site) = token.name("skip") {
            let tail = after.lines().next().unwrap_or_default().trim();
            let bare = tail.is_empty() || tail.starts_with([';', '}']) || tail.starts_with("//");
            match language {
                Node if !bare
                    && !matches!(
                        tail.split(|c: char| !c.is_alphanumeric() && c != '_')
                            .next(),
                        Some("undefined" | "null" | "false")
                    ) =>
                {
                    continue;
                }
                Go if !bare => continue,
                Python if !function.starts_with("test_") => continue,
                _ => {}
            }
            (Rule::Skip, site.as_str())
        } else {
            let site = token
                .name("poll")
                .or_else(|| token.name("loop"))
                .or_else(|| token.name("busy"))
                .unwrap();
            if language == Go && site.as_str() == "After" && !before.ends_with("time.") {
                continue;
            }
            (Rule::Poll, site.as_str())
        };
        let kind = if language == Ruby {
            matched.as_str()
        } else {
            kind
        };
        report(rule, kind, offset);
    }
    found
}

pub(super) fn scan(root: &Path) -> Result<Vec<Site>> {
    let mut services = BTreeSet::from(["memory".to_string()]);
    for entry in fs::read_dir(root.join("rust/services"))? {
        let entry = entry?;
        if entry.path().join("Cargo.toml").is_file() {
            services.insert(entry.file_name().to_string_lossy().into_owned());
        }
    }
    let mut setups = BTreeSet::new();
    for entry in fs::read_dir(root.join(".github/services"))? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            setups.insert(entry.file_name().to_string_lossy().into_owned());
        }
    }
    let mut results = Vec::new();
    for &(language, dir) in SUITES {
        let names = if language == C { &setups } else { &services };
        let selector = names
            .iter()
            .map(|s| regex::escape(s))
            .collect::<Vec<_>>()
            .join("|");
        let tokens = language.tokens(&selector)?;
        let suite = root.join(dir);
        for entry in ignore::WalkBuilder::new(&suite)
            .standard_filters(false)
            .sort_by_file_path(Path::cmp)
            .build()
        {
            let entry = entry?;
            let relative = entry
                .path()
                .strip_prefix(&suite)?
                .to_string_lossy()
                .replace('\\', "/");
            if !language.includes(&relative) {
                continue;
            }
            let path = format!("{dir}/{relative}");
            let source = fs::read_to_string(entry.path()).context(path.clone())?;
            results.extend(sites(language, &tokens, &services, &path, &source));
        }
    }
    Ok(results)
}

pub(super) fn check(root: &Path, name: &str, rule: Rule, sites: &[Site]) -> Result<Vec<Violation>> {
    let path = format!("dev/src/lint/allowlists/{name}.txt");
    let text = fs::read_to_string(root.join(&path)).context(path.clone())?;
    Ok(compare(&path, &text, rule, sites))
}

fn compare(path: &str, text: &str, rule: Rule, sites: &[Site]) -> Vec<Violation> {
    let mut allowed: BTreeMap<_, VecDeque<_>> = BTreeMap::new();
    for (i, line) in text.lines().enumerate() {
        if !line.is_empty() && !line.starts_with('#') {
            allowed.entry(line).or_default().push_back(i + 1);
        }
    }
    let mut errors = Vec::new();
    for site in sites.iter().filter(|s| s.rule == rule) {
        if allowed
            .get_mut(site.key.as_str())
            .and_then(VecDeque::pop_front)
            .is_none()
        {
            errors.push(site.violation.clone());
        }
    }
    for (key, lines) in allowed {
        for line in lines {
            errors.push(Violation::source(
                path,
                line,
                key,
                "remove stale allowlist entry",
            ));
        }
    }
    errors
}

#[cfg(test)]
mod tests {
    use super::*;
    use Rule::*;

    fn assert_sites(language: Language, source: &str, expected: &[(usize, &str, &str, Rule)]) {
        let services = ["b2", "gcs", "ftp", "cos", "fs", "s3", "memory"];
        let tokens = language.tokens(&services.join("|")).unwrap();
        let names = services.map(String::from).into_iter().collect();
        let found = sites(language, &tokens, &names, "file", source);
        let actual: Vec<_> = found
            .into_iter()
            .map(|site| {
                (
                    site.key,
                    site.violation.location,
                    site.violation.snippet,
                    site.rule,
                )
            })
            .collect();
        let expected: Vec<_> = expected
            .iter()
            .map(|&(line, case, kind, rule)| {
                (
                    format!("file:{case} {kind}"),
                    format!("file:{line} (in `{case}`)"),
                    format!(
                        "{line:>4} | {}",
                        source.lines().nth(line - 1).unwrap().trim()
                    ),
                    rule,
                )
            })
            .collect();
        pretty_assertions::assert_eq!(actual, expected);
    }

    #[test]
    fn nodejs_guards() {
        let source = r##"
        // scheme, return and OPENDAL_TEST_SKIP are examples
        test.runIf(capability.write)('write', async () => {
          if (service_name || op.scheme() || process.env['OPENDAL_S3_PROVIDER']) return
          if (process.env.OPENDAL_TEST_MINIO_WITHOUT_CRC64NVME) { return; }
          await expect.poll(() => op.stat('https://example.com')).toBeDefined()
          while (pending) await setTimeout(100)
          new Operator('memory')
        })
        test('portable', () => { return checkLayer(op) })"##;
        assert_sites(
            Node,
            source,
            &[
                (4, "write", "service_name", Service),
                (4, "write", "scheme", Service),
                (4, "write", "OPENDAL_S3_PROVIDER", Env),
                (4, "write", "return", Skip),
                (5, "write", "OPENDAL_TEST_MINIO_WITHOUT_CRC64NVME", Env),
                (5, "write", "return", Skip),
                (6, "write", "poll", Poll),
                (7, "write", "setTimeout", Poll),
                (8, "write", "new Operator", Service),
            ],
        );
    }

    #[test]
    fn nodejs_condition_and_body_are_counted_once() {
        let source = r##"
        test.skipIf(process.env.OPENDAL_TEST === 'memory')('get capability', () => {})
        test.runIf(
          capability.write && op.scheme() !== 'fs' && process.env['OPENDAL_S3_PROVIDER']
        )('write', () => { if (process.env.OPENDAL_TEST_SWITCH) return })
        describe.skipIf(service_name === 'gcs')('metadata', () => {})
        it.runIf(process.env.OPENDAL_TEST_FLAG)('stat', () => {})
        test.skipIf(!capability.read)('read a URL with a scheme', () => {})
        test.runIf(op.capability().list)('list', () => {})"##;
        assert_sites(
            Node,
            source,
            &[
                (2, "get capability", "OPENDAL_TEST", Env),
                (4, "write", "scheme", Service),
                (4, "write", "OPENDAL_S3_PROVIDER", Env),
                (5, "write", "OPENDAL_TEST_SWITCH", Env),
                (5, "write", "return", Skip),
                (6, "metadata", "service_name", Service),
                (7, "stat", "OPENDAL_TEST_FLAG", Env),
            ],
        );
    }

    #[test]
    fn nodejs_setup_selectors_and_template_titles() {
        let source = r##"
        import { loadTestSchemeFromEnv, loadConfigFromEnv } from '../utils.mjs'
        test.skipIf(loadTestSchemeFromEnv() === 'memory')('read', () => {})
        test.runIf(process.env.OPENDAL_MEMORY_ROOT)(`URL with scheme`, () => {
          if (loadConfigFromEnv('fs').root || process.env['OPENDAL_FS_ROOT']) return
        })
        test('root', () => setupValue(key) || checkRandomRootEnabled())
        test.runIf(capability.read)(`URL with scheme`, () => read(path))
        test(`read ${process.env.OPENDAL_TEST}`, () => {})"##;
        assert_sites(
            Node,
            source,
            &[
                (3, "read", "loadTestSchemeFromEnv", Env),
                (4, "URL with scheme", "OPENDAL_MEMORY_ROOT", Env),
                (5, "URL with scheme", "loadConfigFromEnv", Env),
                (5, "URL with scheme", "OPENDAL_FS_ROOT", Env),
                (5, "URL with scheme", "return", Skip),
                (7, "root", "setupValue", Env),
                (7, "root", "checkRandomRootEnabled", Env),
                (9, "read ${process.env.OPENDAL_TEST}", "OPENDAL_TEST", Env),
            ],
        );
    }

    #[test]
    fn c_guards() {
        let source = r##"
static bool backend(const opendal_test_context* ctx) {
    return strcmp(ctx->config->scheme, "fs") == 0;
}
void test_case(opendal_test_context* ctx)
{
    if (is_b2(ctx) || opendal_operator_info_get_scheme(info)) return;
    if (getenv("OPENDAL_TEST_SWITCH")) std::this_thread::sleep_for(delay);
    if (setup_value("OPENDAL_S3_PROVIDER")) usleep(10);
}
void test_portable(opendal_test_context* ctx) {
    // sleep(1); return;
    OPENDAL_ASSERT(opendal_capability_has(&cap, OPENDAL_CAP_LIST), "list");
    OPENDAL_ASSERT(is_file(meta), "file");
}"##;
        assert_sites(
            C,
            source,
            &[
                (3, "backend", "scheme", Service),
                (7, "test_case", "is_b2", Service),
                (7, "test_case", "opendal_operator_info_get_scheme", Service),
                (7, "test_case", "return", Skip),
                (8, "test_case", "getenv", Env),
                (8, "test_case", "OPENDAL_TEST_SWITCH", Env),
                (8, "test_case", "sleep_for", Poll),
                (9, "test_case", "setup_value", Env),
                (9, "test_case", "OPENDAL_S3_PROVIDER", Env),
                (9, "test_case", "usleep", Poll),
            ],
        );
    }

    #[test]
    fn dotnet_guards() {
        let source = r##"
public async Task Shared()
{
    if (IsService("gcs") || Op.Info.Scheme == "fs" || IsMemory()) return;
    if (Environment.GetEnvironmentVariable("OPENDAL_S3_PROVIDER") != null)
        await Task.Delay(100);
    Thread.Sleep(10);
    while (!Op.Exists(path)) await Task.Yield();
    WaitForVisibility();
    var value = Op.Info.Name;
    BehaviorSetup.Value(key);
}
private Task Helper() { return Task.CompletedTask; }
public void Portable()
{
    // IsService("memory") and OPENDAL_TEST are forbidden.
    Require(c => c.Read && c.Write);
    Assert.SkipUnless(Op.Info.Hints.DirStat, "requires directory stat");
    Assert.Equal(ErrorCode.NotFound, error.Code);
}"##;
        assert_sites(
            Dotnet,
            source,
            &[
                (4, "Shared", "IsService", Service),
                (4, "Shared", "\"gcs\"", Service),
                (4, "Shared", "Scheme", Service),
                (4, "Shared", "\"fs\"", Service),
                (4, "Shared", "IsMemory", Service),
                (4, "Shared", "return;", Skip),
                (5, "Shared", "GetEnvironmentVariable", Env),
                (5, "Shared", "OPENDAL_S3_PROVIDER", Env),
                (6, "Shared", "Delay", Poll),
                (7, "Shared", "Sleep", Poll),
                (8, "Shared", "Task.Yield", Poll),
                (9, "Shared", "WaitForVisibility", Poll),
                (10, "Shared", "Info.Name", Service),
                (11, "Shared", "BehaviorSetup.Value", Env),
                (13, "Helper", "returnTask.CompletedTask;", Skip),
            ],
        );
    }

    #[test]
    fn dotnet_interpolated_guards() {
        let source = r####"public void TestWrite()
{
    Assert.SkipWhen($"{Op.Info.Scheme}:{Op.Info.Name}" == "s3:ci", "unsupported");
    var text = "{Op.Info.Scheme}" + $"{{Op.Info.Name}}";
    // $"{Op.Info.Scheme}"
    var key = $@"""{Op.Info . Name}""" + @$"{Op.Info.Scheme}";
    var raw = $$"""
        {Op.Info.Scheme} {{Op.Info.Name}}
        {{Op.Info.Scheme /* Info.Name */}}
        """;
    var single = $"""{BehaviorSetup.Value(key)}""";
    var inert = """{Op.Info.Scheme}""" + @"{Op.Info.Name}";
    var literal = $"""{string.Join("Scheme", items)}""";
    var nested = $"{string.Join("Scheme", items)}:{Op.Info.Name}";
}"####;
        assert_sites(
            Dotnet,
            source,
            &[
                (3, "TestWrite", "Scheme", Service),
                (3, "TestWrite", "Info.Name", Service),
                (6, "TestWrite", "Info.Name", Service),
                (6, "TestWrite", "Scheme", Service),
                (8, "TestWrite", "Info.Name", Service),
                (9, "TestWrite", "Scheme", Service),
                (11, "TestWrite", "BehaviorSetup.Value", Env),
                (14, "TestWrite", "Info.Name", Service),
            ],
        );
    }

    #[test]
    fn rust_format_captures() {
        assert_sites(
            Rust,
            r##"fn test_write() {
    let mut key = format!("SKIP_{S3_SCHEME:?}");
    let other = format!(r#"{FS_SCHEME}"#);
    let text = "{S3_SCHEME}";
    let escaped = format!("{{S3_SCHEME}}");
    write!(&mut key, "{B2_SCHEME}");
    // format!("{S3_SCHEME}")
}"##,
            &[
                (2, "test_write", "S3_SCHEME", Service),
                (3, "test_write", "FS_SCHEME", Service),
                (6, "test_write", "B2_SCHEME", Service),
            ],
        );
    }

    #[test]
    fn interpolated_skip_guards() {
        assert_sites(
            Python,
            r#"def test_write(service_name):
    # f"{service_name}"
    assert "{service_name}" and f"{{service_name}} {choose('scheme')}"
    if os.environ.get(f"SKIP_{service_name.upper()}"): pytest.skip("disabled")"#,
            &[(4, "test_write", "service_name", Service)],
        );
        assert_sites(
            Node,
            r#"test("previous", () => {})
// `${loadTestSchemeFromEnv()}`
const text = "${loadTestSchemeFromEnv()}" + `\${loadTestSchemeFromEnv()} ${'scheme'}`
test.skipIf(process.env[`SKIP_${loadTestSchemeFromEnv()}`])("write", () => {})"#,
            &[(4, "write", "loadTestSchemeFromEnv", Env)],
        );
    }

    #[test]
    fn python_lookups_in_fields_and_parameter_defaults() {
        let source = r#"def test_write(request):
    if os.environ.get(f"SKIP_{request.getfixturevalue('service_name').upper()}"): pytest.skip("disabled")
    assert f"{{request.getfixturevalue('service_name')}}" and f"{'scheme'}"
    assert f"{getattr(operator, 'scheme')}"

def test_default(operator, disabled=os.getenv("OPENDAL_TEST_DISABLE_WRITE")):
    if disabled: pytest.skip("disabled")

async def test_other(
    service_name: str, scheme,  # service_name and scheme are fixtures
    other=choose(request.getfixturevalue("scheme")),
    enabled=choose(False, service_name.upper()),
    delay=time.sleep(1),
    message="getenv('scheme')",
):
    assert "service_name""#;
        assert_sites(
            Python,
            source,
            &[
                (2, "test_write", "service_name", Service),
                (4, "test_write", "scheme", Service),
                (6, "test_default", "getenv", Env),
                (6, "test_default", "OPENDAL_TEST_DISABLE_WRITE", Env),
                (11, "test_other", "scheme", Service),
                (12, "test_other", "service_name", Service),
                (13, "test_other", "sleep", Poll),
            ],
        );
    }

    #[test]
    fn python_guards() {
        let source = r##"
# OPENDAL_TEST_COMMENT
async def test_case(service_name, operator):
    if service_name == "fs" or operator.info().scheme() == "memory":
        return
    if os.getenv("OPENDAL_TEST_SWITCH") or os.environ["OPENDAL_S3_PROVIDER"]:
        await asyncio.sleep(1)

def test_portable(operator):
    if not operator.capability().write:
        pytest.skip("requires write")
    assert operator.read("scheme") == b"data""##;
        assert_sites(
            Python,
            source,
            &[
                (4, "test_case", "service_name", Service),
                (4, "test_case", "scheme", Service),
                (5, "test_case", "return", Skip),
                (6, "test_case", "getenv", Env),
                (6, "test_case", "OPENDAL_TEST_SWITCH", Env),
                (6, "test_case", "OPENDAL_S3_PROVIDER", Env),
                (7, "test_case", "sleep", Poll),
            ],
        );
    }

    #[test]
    fn java_guards() {
        let source = r##"
        // scheme() and OPENDAL_TEST in a comment
        void testList() {
            String path = "https://example.org/";
            if (op().info.scheme.equals(System.getenv("OPENDAL_S3_PROVIDER"))) return;
            /* Thread.sleep(1); */
            assumeTrue(op().info.capability.list);
        }
        void testStat() { Thread.sleep(1000); }"##;
        assert_sites(
            Java,
            source,
            &[
                (5, "testList", "scheme", Service),
                (5, "testList", "getenv", Env),
                (5, "testList", "OPENDAL_S3_PROVIDER", Env),
                (5, "testList", "return", Skip),
                (9, "testStat", "sleep", Poll),
            ],
        );
    }

    #[test]
    fn go_guards() {
        let source = r##"
func testPortable(t *testing.T) {
    // op.Info().GetScheme() == "s3"
    if !cap.Write() { t.Skip("requires Write") }
    assert.Equal("scheme", value)
}
func testCase() {
    if op.Info().GetScheme () == "gcs" || isS3(op) { return }
    switch scheme { case "b2": time.Sleep(delay) }
    if setupValue(`OPENDAL_TEST_SWITCH`) != "" { require.Eventually(t, condition) }
    os.LookupEnv("OPENDAL_S3_PROVIDER")
    waitForServiceName(op)
    skipIfGcs(t)
    time.NewTicker(delay)
    return // skipped
}"##;
        assert_sites(
            Go,
            source,
            &[
                (8, "testCase", "GetScheme", Service),
                (8, "testCase", "gcs", Service),
                (8, "testCase", "isS3", Service),
                (8, "testCase", "return", Skip),
                (9, "testCase", "scheme", Service),
                (9, "testCase", "b2", Service),
                (9, "testCase", "Sleep", Poll),
                (10, "testCase", "setupValue", Env),
                (10, "testCase", "OPENDAL_TEST_SWITCH", Env),
                (10, "testCase", "Eventually", Poll),
                (11, "testCase", "LookupEnv", Env),
                (11, "testCase", "OPENDAL_S3_PROVIDER", Env),
                (12, "testCase", "waitForServiceName", Service),
                (13, "testCase", "skipIfGcs", Service),
                (14, "testCase", "NewTicker", Poll),
                (15, "testCase", "return", Skip),
            ],
        );
    }

    #[test]
    fn cpp_guards() {
        let source = r##"
        OPENDAL_TEST_F(ListBehaviorTest, Bad) {
            if (TestConfig::instance().service_name() == "cos" ||
                op.Info().Scheme() == FS_SCHEME || is_service("ftp") || IsCos()) return
                ;
            if (std::getenv("OPENDAL_TEST_SWITCH")) WaitForCosVisibility(dir);
            std::this_thread::sleep_for(250ms);
        }
        OPENDAL_TEST_F(ListBehaviorTest, Good) {
            // return; WaitForCosVisibility(dir);
            OPENDAL_SKIP_IF_UNSUPPORTED_LIST();
            if (!capability_.stat) GTEST_SKIP();
            EXPECT_EQ(op_.Read(path), "scheme");
        }"##;
        assert_sites(
            Cpp,
            source,
            &[
                (3, "ListBehaviorTest.Bad", "TestConfig", Env),
                (3, "ListBehaviorTest.Bad", "service_name", Service),
                (3, "ListBehaviorTest.Bad", "cos", Service),
                (4, "ListBehaviorTest.Bad", "Scheme", Service),
                (4, "ListBehaviorTest.Bad", "FS_SCHEME", Service),
                (4, "ListBehaviorTest.Bad", "is_service", Service),
                (4, "ListBehaviorTest.Bad", "ftp", Service),
                (4, "ListBehaviorTest.Bad", "IsCos", Service),
                (4, "ListBehaviorTest.Bad", "return;", Skip),
                (6, "ListBehaviorTest.Bad", "getenv", Env),
                (6, "ListBehaviorTest.Bad", "OPENDAL_TEST_SWITCH", Env),
                (6, "ListBehaviorTest.Bad", "WaitForCosVisibility", Poll),
                (7, "ListBehaviorTest.Bad", "sleep_for", Poll),
            ],
        );
    }

    #[test]
    fn ruby_guards() {
        let source = r##"
# OPENDAL_TEST_COMMENT
test "read data" do
  return if @op.info.scheme == "fs" || SERVICE == "memory"
  next if service_is?("s3") || s3? || ENV.fetch("OPENDAL_S3_PROVIDER")
  sleep(1) until visible?
  wait_for_listing if uses_s3?
end

def service_is?(name)
  current_service == name
end

test "portable" do
  skip("Not supported") unless @op.capability.read
  assert_equal "scheme", @op.read("service")
end"##;
        assert_sites(
            Ruby,
            source,
            &[
                (4, "test_read_data", "return", Skip),
                (4, "test_read_data", "scheme", Service),
                (4, "test_read_data", "SERVICE", Service),
                (5, "test_read_data", "next", Skip),
                (5, "test_read_data", "service_is?", Service),
                (5, "test_read_data", "s3?", Service),
                (5, "test_read_data", "ENV", Env),
                (5, "test_read_data", "OPENDAL_S3_PROVIDER", Env),
                (6, "test_read_data", "sleep", Poll),
                (7, "test_read_data", "wait_for_listing", Poll),
                (7, "test_read_data", "uses_s3?", Service),
                (11, "service_is?", "current_service", Service),
            ],
        );
    }

    #[test]
    fn ruby_environment_reads() {
        let source = r##"
test "ENV controls" do
  skip "slow on CI" if ENV["CI"]
  skip if ENV.fetch("SKIP_FLAKY", "false") == "true"
end

test "portable" do
  # ENV.fetch("CI")
  skip("Not supported") unless @op.capability.read
  assert_equal 'ENV["CI"]', @op.read("ENV")
end"##;
        assert_sites(
            Ruby,
            source,
            &[
                (3, "test_ENV_controls", "ENV", Env),
                (4, "test_ENV_controls", "ENV", Env),
            ],
        );
    }

    #[test]
    fn multiline_guards() {
        let source = r##"
        fn case() {
            if op.info().scheme () == services::FS_SCHEME
                && std::env::var("OPENDAL_TEST_FS").is_ok() {
                return
                    Ok(());
            }
            Ok(())
        }"##;
        assert_sites(
            Rust,
            source,
            &[
                (3, "case", "scheme()", Service),
                (3, "case", "FS_SCHEME", Service),
                (4, "case", "OPENDAL_TEST_FS", Env),
                (5, "case", "return Ok(())", Skip),
            ],
        );
    }

    #[test]
    fn nested_python_scope_and_dynamic_lookup() {
        let source = r#"def test_case(op):
    def helper():
        return
    if getattr(op.info(), "scheme"):
        return
def test_inline(): return
"#;
        assert_sites(
            Python,
            source,
            &[
                (4, "test_case", "scheme", Service),
                (5, "test_case", "return", Skip),
                (6, "test_inline", "return", Skip),
            ],
        );
    }

    #[test]
    fn busy_loops_and_returns() {
        assert_sites(
            Node,
            "test('case', () => { while (true) poll(); while (await op()) {} for (;;) return false; })",
            &[
                (1, "case", "while", Poll),
                (1, "case", "poll", Poll),
                (1, "case", "while", Poll),
                (1, "case", "for", Poll),
                (1, "case", "return", Skip),
            ],
        );
        assert_sites(
            Cpp,
            "TEST(Suite, Case) { co_return; }",
            &[(1, "Suite.Case", "co_return;", Skip)],
        );
        assert_sites(
            Go,
            "func check() { time.After(d); start.After(end); opendal.NewOperator(name, nil) }",
            &[
                (1, "check", "After", Poll),
                (1, "check", "NewOperator", Service),
            ],
        );
    }

    #[test]
    fn reads_utf8_suites_and_skips_harness_files() -> Result<()> {
        let tmp = crate::lint::TempDir::new()?;
        let root = &tmp.0;
        for (_, dir) in SUITES {
            fs::create_dir_all(root.join(dir))?;
        }
        fs::create_dir_all(root.join("rust/services"))?;
        fs::create_dir_all(root.join(".github/services"))?;
        fs::write(
            root.join("bindings/python/tests/conftest.py"),
            "os.getenv('OPENDAL_TEST')",
        )?;
        fs::write(
            root.join("rust/opendal/tests/behavior/cases.rs"),
            "// А\nfn portable() {}",
        )?;
        fs::write(
            root.join("bindings/nodejs/tests/suites/utf8.ts"),
            "test('А', () => {\n return;\n})",
        )?;
        let found = scan(root)?;
        assert_eq!(found.len(), 1);
        assert_eq!(
            found[0].key,
            "bindings/nodejs/tests/suites/utf8.ts:А return"
        );
        Ok(())
    }

    #[test]
    fn allowlist_counts_sites_per_function() -> Result<()> {
        let tokens = Rust.tokens("").unwrap();
        let scan = |source: &str| sites(Rust, &tokens, &BTreeSet::new(), "cases.rs", source);
        let allowed = "# old\ncases.rs:existing scheme()\n";
        let errors = |source: &str| compare("allowed.txt", allowed, Service, &scan(source));
        assert!(errors("// А\nfn existing() { op.scheme(); } // scheme()").is_empty());
        let extra = errors("fn existing() { op.scheme(); op.scheme(); }");
        assert_eq!(extra.len(), 1);
        let moved = errors("fn other() { op.scheme(); }");
        assert_eq!(moved.len(), 2);
        assert!(moved[0].location.contains("other"));
        assert!(moved[1].headline.contains("stale"));
        assert_eq!(moved[1].location, "allowed.txt:2");
        let duplicate = compare(
            "allowed.txt",
            &allowed.repeat(2),
            Service,
            &scan("fn existing(){ op.scheme(); }"),
        );
        assert_eq!(duplicate[0].location, "allowed.txt:4");
        Ok(())
    }
}
