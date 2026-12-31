# Apache OpenDAL™ Dev

Run `just --list` at the repository root to see the available commands.
The root justfile runs the Rust tools in `dev/src/` and the [maintenance scripts](scripts/README.md).

| Command | Purpose |
| --- | --- |
| `just generate python` | Regenerate Python bindings. See `just --list` for other targets. |
| `just lint` | Check repository policies without changing files. Requires `rustfmt` and `protoc`. Use `just lint --list` to find individual checks. |
| `just fmt` | Format Rust packages under `rust/` and `bindings/`. |
| `just fmt --check` | Check the same packages without writing changes. |
| `just dependencies check` | Check package licenses with cargo-deny. |
| `just dependencies generate` | Regenerate package dependency lists. |
| `just update-version` | Update package versions before preparing a release. |
| `just release` | Build and sign source archives locally. |
| `just verify /path/to/downloads` | Verify downloaded source archives and their sidecars. Defaults to the invocation directory. |
