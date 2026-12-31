# AGENTS.md (`dev/` — `odev`)

Guidance for AI coding agents working on `dev/` (`odev`), OpenDAL's internal development, code generation, release, and repository lint tool. Follow the root [AGENTS.md](../AGENTS.md) alongside the rules below.

## Repository Lint Principles (`just lint` / `odev lint`)

OpenDAL centralizes its custom repository lints in `dev/src/lint/`, invoked via `just lint` (backed by `cargo run --quiet --locked --manifest-path=dev/Cargo.toml -- lint`).

### 1. Agent-First Diagnostics (Clippy Style)

Lints are written primarily for coding agents and maintainers to diagnose and fix violations in a single pass without secondary lookups.

- **Explain inline on failure:** Never require a separate `--explain` command to understand an error. Emit Clippy-style diagnostics containing:
  - `error[<lint_name>]: <concrete headline>`
  - `  --> <repo-relative-path>:<line>` (or target description)
  - Relevant source line snippet or reverse dependency chain (`cargo tree -i`)
  - `   = note: <why this invariant exists>`
  - `   = help: <actionable fix instructions>`
- **Keep passing runs quiet:** Print a single summary line (for example, `ok: N lints passed`) by default so passing runs do not burn context tokens. Support `--verbose` for per-lint status lines and `--list` to list registered lints.

### 2. Code Is the Documentation

- Do not maintain separate Markdown catalogs that duplicate lint names, rationales, or fix instructions.
- Every lint declares its `name`, `summary`, `why`, and `how_to_fix` directly in Rust in `dev/src/lint/`. That metadata is the single source of truth for failure diagnostics and `just lint --list`.

### 3. Principle-Based, Orthogonal, Fine-Grained Rules

- Name lints in `snake_case` after the **architectural principle** they enforce—not after file types, language silos, or temporary implementation details.
- Each lint owns one independent, orthogonal invariant:
  - If one principle spans both `Cargo.toml` manifests and Rust source (for example, `service_no_retry`), enforce both in that single lint rather than splitting by file type.
  - If one principle applies across Rust and multiple language bindings (for example, `behavior_no_service_branch`), scan all suites under that single lint rather than creating per-language copies.
  - For dependency-graph checks (`deps_*`), name and explain the architectural invariant (for example, `deps_non_signing_no_reqsign`, `deps_provider_free_tls_no_crypto`, `deps_native_signing_single_crypto`) and surface the reverse dependency chain on failure.

### 4. Scope, Defaults, and Read-Only Execution

- **All lints run by default:** Every registered lint executes on plain `just lint`. Callers can still filter by passing one or more lint names (`just lint <name>...`).
- **Always check current state, read-only:** Lints inspect the current working tree without mutating repository files. Generated-code lints compare generated output against tracked files in memory or temporary directories rather than modifying the checkout.
- **Fail loudly on missing prerequisites:** If a lint requires an external binary (such as `rustfmt` for `generated_bindings_up_to_date`), emit a clear diagnostic telling the caller to install it instead of silently skipping.
- **What stays outside `odev lint`:**
  - Generic external tools with their own configurations (`clippy`, `rustfmt`, `taplo`, `typos`, `hawkeye`, `zizmor`, `cargo-deny`, `cargo-semver-checks`, per-binding linters).
  - PR-diff / release-flow policy checks requiring a git base commit (`dev/scripts/release_impact.py`).
  - Heavy sandbox builds requiring Docker or full compilation (`.github/scripts/check_docsrs.py`).

### 5. Legacy Allowlists

- Keep legacy exceptions under `dev/src/lint/allowlists/<lint_name>.txt`, organized by lint rule rather than by language, using full repository-relative paths (`<path>:<function> <kind>`).
- Never add new allowlist entries to silence a lint. Report stale allowlist entries as violations pointing directly to the allowlist file so obsolete entries are deleted as code migrates.

### 6. Testing and Maintenance

- Every lint module must have focused unit tests covering positive matches, negative/allowed cases, and edge cases.
- Run `cargo test --locked --manifest-path dev/Cargo.toml` and `cargo clippy --locked --manifest-path dev/Cargo.toml --all-targets --all-features -- -D warnings` after modifying `dev/`.
