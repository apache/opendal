# AGENTS.md (`dev/` — `odev`)

Guidance for AI coding agents working on `dev/` (`odev`), OpenDAL's internal development, code generation, release, and repository lint tool. Follow the root [AGENTS.md](../AGENTS.md) alongside the rules below.

## Release tooling

The Python commands `update-version`, `release`, and `release-packages` share
`dev/release.toml`. Keep the inventory reader usable by standard-library-only
release jobs. Read the old Rust inventory only for historical revisions without
the TOML file. Use `tomlkit` to preserve manifest formatting during updates.
Exercise archive changes with `dev/scripts/verify_source_reproducibility.py`.

## Repository Lint Principles (`just lint` / `odev lint`)

OpenDAL centralizes its custom repository lints in the Python `odev` package under `dev/` (`dev/pyproject.toml`, `dev/src/odev/`), invoked via `just lint` (`uv run --locked --project dev odev lint`).

Downstream Rust service repositories (for example, `opendal-contrib/opendal-service-*`) run the portable service lint subset directly from git without publishing to PyPI or crates.io:

```bash
uvx --from "git+https://github.com/apache/opendal.git@<sha>#subdirectory=dev" odev lint service .
```

### 1. Agent-First Diagnostics (Clippy Style)

Lints are written primarily for coding agents and maintainers to diagnose and fix violations in a single pass without secondary lookups.

- **Explain inline on failure:** Never require a separate `--explain` command to understand an error. Emit Clippy-style diagnostics containing:
  - `error[<lint_name>]: <concrete headline>`
  - `  --> <repo-relative-path>:<line>` (or target description)
  - Relevant source line snippet or reverse dependency chain (`cargo tree -i`)
  - `   = note: <why this invariant exists>`
  - `   = help: <actionable fix instructions>`
- **Keep passing runs quiet:** Print a single summary line (for example, `ok: N lints passed`) by default so passing runs do not burn context tokens. Support `--verbose` for per-lint status lines and `--list` to list registered lints.

### 2. Avoid Bloat — Never Build a Mini Compiler

`odev` must stay small, fast, and easy for any maintainer or agent to read. Do not let lint helpers grow into a custom Rust frontend.

- **Layer every check at the right level:**
  - **Dependency and feature invariants** belong in `Cargo.toml` (`tomllib`) and `cargo tree`.
  - **Shallow, single-file structural invariants** belong in `tree-sitter-rust` (ignoring comments, string literals, and `#[cfg(test)]` / `#[test]` items).
  - **Deep semantic invariants** (type inference, trait resolution, cross-file module or `use` alias resolution, `#[cfg]` evaluation, macro expansion, constant folding) belong in `clippy` or `rustc`, never hand-rolled in `odev`.
- **Keep rules small:** An ordinary lint rule should fit comfortably in ~50–150 lines. If a new rule requires >200 lines of parser infrastructure, stop and re-layer it (narrow the invariant, check manifests/`cargo tree`, or move it to Clippy) instead of building a semantic analyzer in Python.
- **No single-service private generators in `dev/`:** Service-specific protocol or build tooling belongs in that service (or should be eliminated), not in shared `dev/`.
- **Keep runtime dependencies minimal:** Stick to Python 3.11+ standard library (`tomllib`, `json`, `pathlib`, `re`, `subprocess`) plus `tree-sitter` and `tree-sitter-rust` for Rust syntax parsing, `tomlkit` for version updates, and `jinja2` for binding templates. Do not add heavy frameworks or transitive dependency stacks to `dev/pyproject.toml`.

### 3. Code Is the Documentation

- Do not maintain separate Markdown catalogs that duplicate lint names, rationales, or fix instructions.
- Every lint declares its `name`, `summary`, `why`, and `how_to_fix` directly in Python in `dev/src/odev/lint/`. That metadata is the single source of truth for failure diagnostics and `just lint --list`.

### 4. Principle-Based, Orthogonal, Fine-Grained Rules

- Name lints in `snake_case` after the **architectural principle** they enforce—not after file types, language silos, or temporary implementation details.
- Each lint owns one independent, orthogonal invariant:
  - If one principle spans both `Cargo.toml` manifests and Rust source (for example, `service_no_retry`), enforce both in that single lint rather than splitting by file type.
  - If one principle applies across Rust and multiple language bindings (for example, `behavior_no_service_branch`), scan all suites under that single lint rather than creating per-language copies.
  - For dependency-graph checks (`deps_*`), name and explain the architectural invariant (for example, `deps_non_signing_no_reqsign`, `deps_provider_free_tls_no_crypto`, `deps_native_signing_single_crypto`, `deps_exclude_url`) and surface the reverse dependency chain on failure.
- Mark lints that apply to standalone Rust service crates as portable so `odev lint service [PATH]` runs them cleanly outside `apache/opendal`.

### 5. Scope, Defaults, and Read-Only Execution

- **All lints run by default:** Every registered lint executes on plain `just lint`. Callers can filter by passing one or more lint names (`just lint <name>...`), or run portable service lints on an explicit path with `odev lint service [PATH]`.
- **Always check current state, read-only:** Lints inspect the current working tree without mutating repository files. Generated-code lints compare generated output against tracked files in memory or temporary directories rather than modifying the checkout.
- **Fail loudly on missing prerequisites:** If a lint requires an external binary (such as `cargo` or `rustfmt`), emit a clear diagnostic telling the caller what is missing instead of silently skipping.
- **What stays outside `odev lint`:**
  - Generic external tools with their own configurations (`clippy`, `rustfmt`, `taplo`, `typos`, `hawkeye`, `zizmor`, `cargo-deny`, `cargo-semver-checks`, per-binding linters).
  - PR-diff / release-flow policy checks requiring a git base commit (`dev/scripts/release_impact.py`).
  - Heavy sandbox builds requiring Docker or full compilation (`.github/scripts/check_docsrs.py`).

### 6. Legacy Allowlists

- Keep legacy exceptions under `dev/lint/allowlists/<lint_name>.txt`, organized by lint rule rather than by language, using full repository-relative paths (`<path>:<function> <kind>`).
- Never add new allowlist entries to silence a lint. Report stale allowlist entries as violations pointing directly to the allowlist file so obsolete entries are deleted as code migrates.

### 7. Testing and Maintenance

- Every lint module must have focused `pytest` unit tests covering positive matches, negative/allowed cases, and edge cases (including standalone external service crates for portable `service_*` lints).
- After modifying `dev/`, run:
  - `uv run --locked --directory dev pytest`
  - `uv run --locked --directory dev ruff check`
  - `uv run --locked --directory dev ruff format --check`
  - `just lint`
  - `uvx --from ./dev odev lint service rust/services/s3`
