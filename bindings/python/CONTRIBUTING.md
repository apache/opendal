# Contributing

First off, thank you for considering contributing to Apache OpenDAL! Your help is
greatly appreciated. This guide will provide you with all the information you need to
get started.

---

## Prerequisites

Before you begin, please ensure you have the following tools installed:

- **Git**: For version control. Setup instructions [here](https://git-scm.com/book/en/v2/Getting-Started-Installing-Git).
- **uv**: To manage the python dependencies and environment. See Installation instructions [here](https://docs.astral.sh/uv/getting-started/installation/).
- **cargo**: To manage the rust dependencies and environment. See Installation instructions [here](https://doc.rust-lang.org/cargo/getting-started/installation.html).
- **taplo**: Simple checker and formatter for TOML files. See Installation instructions [here](https://taplo.tamasfe.dev/cli/installation/cargo.html).
- **hawkeye**: Simple license header checker and formatter. Requires Hawkeye v7; CI uses `7.2.0`. See Installation instructions [here](https://github.com/fast/hawkeye#installation).
- **Just**: A command runner used to simplify our development workflow. See Installation instructions [here](https://just.systems/man/en/packages.html).

---

## Getting Started: Setup

All development commands are managed through a `justfile`. Setting up your environment
is as simple as running one command.

1. **Clone the repository:**

   ```shell
   git clone git@github.com:apache/opendal.git
   cd opendal/bindings/python
   ```

2. **Set up the virtual environment and install dependencies:**
   ```shell
   just setup
   ```
   This command will create a Python virtual environment in the `.venv` directory and
   install all necessary development and runtime dependencies using `uv`.

---

## Development Workflow

The `justfile` provides recipes for common development tasks. You can see all available
commands by running `just --list`.

### Building the Project

You can build a development or release version of the library.

- **Install for development:** This builds the package and installs it in the current
  virtual environment, allowing you to immediately use it for testing.

  ```shell
  just install-dev
  ```

- **Build a distributable wheel:** If you need to create a wheel file for distribution.
  ```shell
  # Build a development wheel
  just build-dev

  # Build an optimized release wheel
  just build-release
  ```
  The built wheel will be located in the `dist/` directory.

### Running Tests

We use `pytest` for testing. The `test` recipe runs all tests within the virtual
environment.

```shell
# Run all tests
just test

# Pass arguments directly to pytest
# For example, run tests for the 'fs' operator matching 'test_write'
OPENDAL_TEST=fs OPENDAL_FS_ROOT=/tmp just test -vk test_write
```

Shared tests use `operator` or `async_operator` and gate storage contracts with
`pytest.mark.need_capability` or `pytest.mark.need_hint`. Never branch on a
service name, scheme, provider, or setup switch. Report unsupported cases with
an explicit pytest skip. Do not return silently or poll for convergence.
Binding-only tests construct their own operators and run without `OPENDAL_TEST`.
Keep checks that require a specific live service in `tests/live/`. CI collects
both with `pytest -v tests`. Run `just lint-behavior` at the repository root and
remove obsolete entries from `.github/scripts/test_behavior/python-allowlist.txt`.

For unavoidable [setup skips](../../rust/opendal/tests/behavior/README.md#setup-specific-skips),
use the documented `if [ "${TEST_HARNESS:-rust}" = python ]; then` block in
shared CI setups. Locally, set `OPENDAL_TEST_SKIP` directly to comma-separated
exact function names from `pytest --collect-only -q tests`. Each name covers
all parameters of one configured-service test. Unknown names, ambiguous names,
duplicate entries and globs fail collection before pytest applies filters.
Use `-k` to filter the full collection. To retry only the named cases, run
`pytest tests --ignored` with the same environment. Capability gates still apply.

### Code Quality: Formatting & Linting

We use `ruff` for Python linting/formatting and `cargo fmt`/`clippy` for Rust. `just`
makes it easy to ensure your code meets our quality standards.

- **Format all code and apply Ruff's automatic fixes:**

  ```shell
  just fmt
  ```

- **Check for linting errors:**

  ```shell
  just lint
  ```

> **Important\!** Before committing your changes, please run the pre-commit checks to
> ensure everything is formatted and linted correctly.
>
> ```shell
> just pre-commit
> ```

### Building Documentation

The documentation is built with [Sphinx](https://www.sphinx-doc.org/) and the
[PyData Sphinx Theme](https://pydata-sphinx-theme.readthedocs.io/). Markdown pages are
parsed with MyST. The example notebooks under `docs/examples/` are converted to
Markdown with `nbconvert` before the site is built; the generated `.md` files are not
tracked by Git. Sphinx imports the Python package to build the API reference, so the
documentation setup also compiles a minimal extension with the memory service.

After installing the local binding with `just install-dev`, run
`just test-notebooks` to execute every cookbook notebook. The notebooks use local
storage and memory and run without storage credentials.

```shell
# Build the docs into docs/_build/html/
just docs-build

# Serve the docs locally with live reload
just docs-serve
```

Building the project also builds the docs:

```shell
just build-dev
```

The documentation workflow uploads `docs/_build/html/` as the Python documentation
artifact. The website job places that artifact under `website/static/docs/python/`
before building and publishing the main Docusaurus site. The Python API reference is
therefore served at `https://opendal.apache.org/docs/python/`; it does not use a
separate documentation hosting service.

### Cleaning the Workspace

If you need to start fresh, the `clean` command will remove all build artifacts, caches,
and the virtual environment.

```shell
just clean
```

This command removes the `.venv`, build artifacts, and Python cache files.

---

Thank you again for your contribution\!
