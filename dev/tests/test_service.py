# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import subprocess

import pytest

from odev.lint import service


def crate(root, source, dependencies="", name="example"):
    (root / "src").mkdir(parents=True)
    (root / "Cargo.toml").write_text(f'[package]\nname = "{name}"\nversion = "0.1.0"\n{dependencies}')
    (root / "src/lib.rs").write_text(source)
    return root


def run(root, *args):
    return subprocess.run(
        ["odev", "lint", "service", *args], cwd=root, capture_output=True, text=True, check=False
    )


def test_external_service_cli(tmp_path):
    crate(
        tmp_path,
        'fn run() {\n    log::warn!("slow");\n    error!("failed");\n    metrics::counter!("bad");\n}',
    )
    result = run(tmp_path, "--only", "service_no_operational_log")
    assert result.returncode == 1
    assert result.stderr.count("error[service_no_operational_log]:") == 2
    assert "  --> src/lib.rs:2" in result.stderr
    assert '2 | log::warn!("slow");' in result.stderr
    assert result.stderr.count("   = note:") == result.stderr.count("   = help:") == 1
    assert "service_no_metrics" not in result.stderr
    assert run(tmp_path, "--only", "deps_exclude_url").returncode == 2
    assert run(tmp_path, "missing").returncode != 0


def test_workspace_members_and_renamed_dependencies(tmp_path):
    (tmp_path / "Cargo.toml").write_text('[workspace.dependencies]\ncache = "1"')
    root = tmp_path / "services"
    crate(root / "a", "", "[dependencies]\ncache.workspace = true")
    crate(
        root / "b",
        'fn run() { logger::info!("event"); }',
        '[dependencies]\nlogger = { package = "log", version = "1" }',
    )
    crate(root / "excluded", "use tracing;")
    (root / "Cargo.toml").write_text("""
[workspace]
members = ["*"]
exclude = ["excluded"]
[workspace.dependencies]
cache = { package = "quick_cache", version = "1" }
""")
    for args in [(root,), (root / "a", root / "b")]:
        result = run(tmp_path, *args)
        assert result.returncode == 1
        assert result.stderr.count("error[") == 2
        assert "error[service_no_cache]" in result.stderr
        assert "a/Cargo.toml:5" in result.stderr
        assert "error[service_no_operational_log]" in result.stderr


def test_external_allowed_code(tmp_path):
    crate(
        tmp_path,
        """
// log::warn!("ignored");
use tokio::time::{self as clock, Duration};
use std::thread as time;
const DOC: &str = r#"tracing::info!() endpoint.split_once("://")"#;
#[cfg(test)] mod tests { use metrics; }
#[tracing::instrument]
#[test]
fn test() { warn!("ignored"); }
#[tokio::test] async fn test2() { tokio::time::sleep(delay).await; }
fn driver() {
    log::debug!("ok");
    tokio::time::timeout(delay, task);
    tokio::select! { _ = tokio::time::timeout(delay, task) => log::debug!("tokio::time::sleep(d)") }
    std::thread::sleep(delay);
    time::sleep(delay);
    Semaphore::new(4);
    url.starts_with("http://");
}""",
        '[dev-dependencies]\nbackon = "1"\ntracing = "1"',
    )
    (tmp_path / "src/helper.rs").write_text("#![cfg(test)]\nuse governor;")
    result = run(tmp_path, tmp_path)
    assert result.returncode == 0, result.stderr
    assert result.stdout == "ok: 8 lints passed\n"


def test_production_dependencies(tmp_path):
    crate(
        tmp_path,
        "",
        """
[dependencies]
retry = { package = "backon", version = "1" }
lru = "1"
[build-dependencies]
metrics = "1"
[target.'cfg(unix)'.dependencies.governor]
version = "1"
[target.'cfg(windows)'.build-dependencies]
tracing = "1"
[target.'cfg(unix)'.dev-dependencies]
quick_cache = "1"
""",
    )
    hits = {v.location.rsplit(":", 1)[1]: rule.name for rule, v in service.check([tmp_path])}
    assert hits == {
        "6": "service_no_retry",
        "7": "service_no_cache",
        "9": "service_no_metrics",
        "10": "service_no_rate_limit",
        "13": "service_no_tracing",
    }


@pytest.mark.parametrize(
    ("source", "rule"),
    [
        ("use tokio::{sync::Semaphore, time::sleep};", "retry"),
        ("async fn f() { tokio::select! { _ = tokio::time::sleep(d) => {} } }", "retry"),
        ("use tokio::time::{self, Duration}; async fn f() { time::sleep(Duration::ZERO).await; }", "retry"),
        ("#[cfg(not(test))] fn run() { tokio::time::timeout_at(deadline, task); }", "retry"),
        ("const MAX_UPLOAD_RETRIES: u32 = 4;", "retry"),
        ("use backon::Retryable;", "retry"),
        ("fn run() { RateLimiter::direct(quota); }", "rate_limit"),
        ("use governor::Quota;", "rate_limit"),
        ("use quick_cache::sync::Cache;", "cache"),
        ("fn run() { lru::LruCache::new(size); }", "cache"),
        ("use log::{warn as report, debug};", "operational_log"),
        ("#[tracing::instrument] fn run() {}", "tracing"),
        ('fn run() { metrics::counter!("requests"); }', "metrics"),
        ("use sqlx::Transaction;", "sql_transaction"),
        ("use sqlx::Acquire;", "sql_transaction"),
        ("use sqlx::Connection;", "sql_transaction"),
    ],
)
def test_service_policy(tmp_path, source, rule):
    crate(tmp_path, source)
    assert [lint.name for lint, _ in service.check([tmp_path])] == [f"service_no_{rule}"]


def test_sql_transaction_orchestration(tmp_path):
    crate(
        tmp_path,
        """
use db::Transaction;
/// Docs mentioning START TRANSACTION and FOR UPDATE stay ignored.
#[doc = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED"]
async fn bad(pool: &Pool) {
    let _tx = pool.begin().await;
    let _tx2 = pool.begin_with("BEGIN ISOLATION LEVEL READ COMMITTED").await;
    let _q1 = format!("SELECT key FROM {tbl} WHERE key = ? FOR UPDATE");
    let _q2 = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED; START TRANSACTION";
    let _q3 = "BEGIN\\nIMMEDIATE";
}
async fn ok() {
    let _q1 = "SELECT value FROM tbl WHERE key = $1 LIMIT 1";
    let _q2 = "INSERT INTO tbl (k, v) VALUES (?, ?) ON DUPLICATE KEY UPDATE v = VALUES(v)";
    let _q3 = "BEFORE UPDATE trigger description";
    let _q4 = "not ready for updates";
}
#[cfg(test)]
mod tests {
    async fn test_only(pool: &Pool) {
        let _tx = pool.begin().await;
        let _q = "SELECT 1 FOR UPDATE";
    }
}
""",
        '[dependencies]\ndb = { package = "sqlx", version = "0.9" }',
    )
    hits = sorted((rule.name, v.snippet.split(" | ", 1)[1]) for rule, v in service.check([tmp_path]))
    assert hits == [
        (
            "service_no_sql_transaction",
            'let _q1 = format!("SELECT key FROM {tbl} WHERE key = ? FOR UPDATE");',
        ),
        (
            "service_no_sql_transaction",
            'let _q2 = "SET TRANSACTION ISOLATION LEVEL READ COMMITTED; START TRANSACTION";',
        ),
        ("service_no_sql_transaction", 'let _q3 = "BEGIN\\nIMMEDIATE";'),
        ("service_no_sql_transaction", "let _tx = pool.begin().await;"),
        (
            "service_no_sql_transaction",
            'let _tx2 = pool.begin_with("BEGIN ISOLATION LEVEL READ COMMITTED").await;',
        ),
        ("service_no_sql_transaction", "use db::Transaction;"),
    ]


def test_non_sql_service_ignores_plain_begin_and_english_text(tmp_path):
    crate(
        tmp_path,
        """
fn run(parser: &mut Parser) {
    parser.begin();
    let _msg = "waiting for update on resource";
}
""",
        '[dependencies]\nhttp = "1"',
    )
    assert not list(service.check([tmp_path]))


@pytest.mark.parametrize(
    ("declaration", "expected"),
    [
        ("#[cfg(test)] mod tests;", []),
        ("mod tests;", [service.RETRY]),
        ("#[cfg(test)] mod tests; #[cfg(not(test))] mod tests;", [service.RETRY]),
    ],
)
def test_external_module_policy(tmp_path, declaration, expected):
    crate(tmp_path, declaration)
    (tmp_path / "src/tests.rs").write_text("async fn wait() { tokio::time::sleep(d).await; }")
    assert [rule for rule, _ in service.check([tmp_path])] == expected


def test_http_response_helper(tmp_path):
    crate(
        tmp_path,
        """
use http::response::Parts;
use http::Uri;
struct StorageConfig { endpoint: String }
fn account(endpoint: &str) -> Option<Uri> { endpoint.parse::<Uri>().ok() }
""",
    )
    [(rule, violation)] = service.check([tmp_path])
    assert rule == service.HTTP_ENDPOINT
    assert "without calling parse_http_endpoint" in violation.headline


def test_http_endpoint(tmp_path):
    crate(
        tmp_path,
        """
struct CloudConfig { endpoint: String }
impl fmt::Debug for CloudConfig {
    fn fmt(&self) { f.field("endpoint", &self.endpoint); }
}
fn build(ctx: &OperationContext, endpoint: &str, href: &str) {
    let _ = ctx.http_client();
    let _ = href.replace("//", "/");
    endpoint.replace("//", "//bucket.");
    endpoint.trim().split_once("://");
    endpoint.strip_prefix("HTTPS://");
    endpoint.starts_with("http");
}
#[cfg(test)] fn helper() { parse_http_endpoint(endpoint, None); }
""",
    )
    result = run(tmp_path)
    assert result.stderr.count("error[service_http_endpoint_via_core]") == 6
    assert "without calling parse_http_endpoint" in result.stderr
    assert "must use RedactedEndpoint" in result.stderr
    (tmp_path / "src/lib.rs").write_text("""
struct CloudConfig { endpoint: String }
impl fmt::Debug for CloudConfig {
    fn fmt(&self) { f.field("endpoint", &self.endpoint.as_deref().map(RedactedEndpoint)); }
}
""")
    (tmp_path / "src/backend.rs").write_text(
        "fn build() { opendal_core::raw::parse_http_endpoint(endpoint, None)?; }"
    )
    assert not list(service.check([tmp_path]))


def test_non_http_endpoint_still_needs_redaction(tmp_path):
    crate(
        tmp_path,
        """
struct CustomProtocolConfig { endpoint: String }
fn build(endpoint: &str) { endpoint.split_once("://"); }
impl Debug for CustomProtocolConfig {
    fn fmt(&self) { f.field("cluster_endpoints", &self.endpoints); }
}
""",
        name="opendal-service-custom-kv",
    )
    [(_, violation)] = service.check([tmp_path])
    assert "RedactedEndpoint" in violation.headline
