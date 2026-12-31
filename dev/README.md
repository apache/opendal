# Apache OpenDAL™ Dev

Run `just --list` at the repository root to see the available commands.
The root justfile runs the Python `odev` commands in `dev/src/odev/` and the [maintenance scripts](scripts/README.md).

| Command | Purpose |
| --- | --- |
| `just generate python` | Regenerate Python bindings. See `just --list` for other targets. |
| `just lint` | Check repository policies without changing files. Requires `uv`, `cargo`, and `rustfmt`. Use `just lint --list` to find individual checks. |
| `just fmt` | Format Rust packages under `rust/` and `bindings/`. |
| `just fmt --check` | Check the same packages without writing changes. |
| `just dependencies check` | Check package licenses with cargo-deny. |
| `just dependencies generate` | Regenerate package dependency lists. |
| `just update-version` | Update package versions before preparing a release. |
| `just release` | Build and sign source archives locally. |
| `just verify /path/to/downloads` | Verify downloaded source archives and their sidecars. Defaults to the invocation directory. |

Release commands require Git and uv. Edit `dev/release.toml` to configure package
paths, versions, and source dependencies. From the repository root, run
`uv run --locked --project dev odev release-packages` to inspect the JSON inventory.
Use `just update-version --help` for baseline and version options. Run
`just release --unsigned` to build archives and SHA-512 checksums in `dist/`
without GPG.

To check a standalone Rust service crate or workspace, run
`uvx --from ./dev odev lint service <path>` from this checkout. From a downstream
repository, pin the OpenDAL revision and run the portable rules directly.

```sh
uvx --from "git+https://github.com/apache/opendal.git@<sha>#subdirectory=dev" odev lint service .
```
