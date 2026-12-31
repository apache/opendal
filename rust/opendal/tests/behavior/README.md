# Behavior Test for OpenDAL

Behavior tests are used to make sure every service works correctly.

To support different testing backends simultaneously, we use `environment value` to carry the backend config.

## Writing Behavior Tests

- **Portable contracts only:** Every case tests a contract from `rust/core/src/docs/specs/` and notes the spec clause in its doc comment (e.g., `Spec: conditional-operations#behavior-when-the-file-does-not-exist`).
- **Gate by `Capability` / `Hints` only:** Never check `op.info().scheme()`, `services::*_SCHEME`, or custom env flags to change test logic or skip services.
- **No silent skips:** Register capability gates declaratively so unsupported cases report as `ignored`, never `return Ok(())` inside a test body.
- **No conditional assertions without a spec basis:** If a spec allows multiple outcomes, assert the invariant every allowed outcome must preserve (for example, existing children survive).
- **Service-specific tests stay in the service crate:** Wire-protocol checks, vendor error codes, and backend-only regressions belong in `rust/services/<service>/tests/`.

Run `just lint` from the repository root. Remove corresponding entries from
`.github/scripts/test_behavior/rust-allowlist.txt` when migrating existing cases.

Use `covers(...)` on a representative async registration for each direct capability
that the case exercises successfully. Setup, requirements and rejection checks alone
do not qualify. The annotation has no effect on execution. Run
`cargo test --manifest-path dev/Cargo.toml direct_capability_coverage -- --nocapture`
to list gaps. Remove the corresponding gap in `dev/src/generate/behavior.rs` when
adding coverage. This checks declarations, not which cases run on a given service.

Register an async case with its test function, optional targets, requirements and spec reference.
For example, `case!(test_read_with_if_match, covers(read_with_if_match), writable && cap.read_with_if_match(), "conditional-operations")`
keeps the filter name `behavior::test_read_with_if_match`. Use the effective
capabilities and hints for the operations the case needs. Keep assertions that
depend on the response inside the case. Legacy cases without a matching
specification can omit the reference.

Use `--list` to see all registered cases and `--ignored --list` to see the
ignored subset. A case with unmet requirements stays ignored during
`--ignored` and `--include-ignored` runs. The browser suite logs these cases
as ignored and runs the supported cases inside `memory_behavior`.

Each case receives its own `&mut Fixture`. Allocate paths with `new_file_path` or
`new_dir_path`. For custom names, call `fixture.track` before the first mutation
and use a unique top-level name. The fixture owns the path and its parent
directories. Never register the service root or shared input files.

The runner awaits cleanup on success, error, and unwinding panic. With delete
support it removes children before parents. Use `fixture.defer` for version
inventories that need explicit deletion. Keep deletes under test and their
assertions in the case. Cleanup failures fail the case.

### Setup-specific skips

The shared suite assumes strong consistency. Eventually consistent backends declare affected cases in setup-level `OPENDAL_TEST_SKIP` and test their own convergence in `rust/services/<svc>/tests/live.rs`.

Use `OPENDAL_TEST_CAPABILITY_OVERRIDES` when a setup lacks a capability.
For an unavoidable exception to an otherwise supported contract, set
`OPENDAL_TEST_SKIP` in `.github/services/<svc>/<setup>/action.yml`. Shared
setups serve multiple test harnesses, which can use the same name for different
cases. In a Bash step, use a separate block for each affected harness. Explain
why and link the upstream or OpenDAL GitHub issue immediately above the
assignment. Remove the skip when the issue is fixed.

```bash
if [ "${TEST_HARNESS:-rust}" = rust ]; then
  # COS listings can lag behind deletes https://github.com/apache/opendal/issues/7502
  echo "OPENDAL_TEST_SKIP=test_delete_recursive_preserves_sibling_prefixes" >> "$GITHUB_ENV"
fi
```

The Rust core job uses the default `rust`. Other CI callers set `TEST_HARNESS`
on the step that invokes the setup, using the binding or integration name
(e.g. `python`, `nodejs`, `object_store`) or `fuzz`. For a Python exception,
replace `= rust` with `= python` and use the Python case names. Local runs set
`OPENDAL_TEST_SKIP` directly for the harness under test.

Use comma-separated exact case names, optionally prefixed with `behavior::`.
List registered names with `cargo test --test behavior --features tests,services-fs -- --list`
from `rust/` with the setup environment and corresponding service feature.
Unknown names, duplicates, and globs fail the run. The harness summarizes selected
setup skips and reports them as `ignored`. Use `--ignored` to retry them locally.
CI runs the service crate's `live` test target, when present, in the same setup.
For S3, run `OPENDAL_TEST=s3 OPENDAL_TEST_SETUP=aws_s3 cargo test -p opendal-testkit --test s3_live`
with the matching setup name. The testkit supplies the HTTP transport so the S3
crate can be tested without pulling in Reqwest.

### Local Rust exceptions

Set the service variables from `.env.example` and run the matching command
from `rust/`. Keep the exception local to that invocation.

```sh
# Koofr rejects emoji in filenames https://github.com/apache/opendal/issues/4051
OPENDAL_TEST=koofr OPENDAL_TEST_SKIP=test_copy_file_with_non_ascii_name \
  cargo test --test behavior --features tests,services-koofr

# The special-character write case failed during Vercel Blob integration.
OPENDAL_TEST=vercel-blob OPENDAL_TEST_SKIP=test_write_with_special_chars \
  cargo test --test behavior --features tests,services-vercel-blob
```

See the [Baidu Netdisk setup](../../../../.github/services/baidu_netdisk/README.md)
for its application root and filename tests.

## Setup

### Install Docker

Currently, opendal uses Docker to set up environment for behaviour tests. If you are a MacOS user, The docker does not work properly by default(Docker Desktop) in the MacOS environment. It is strongly recommended to use **OrbStack** instead of Docker Desktop. You can install orbstack using Homebrew.

```shell
brew install orbstack
```

### Prepare Env

To run the behavior tests, please copy the `.env.example`, which is at project root, to `.env` and change the values on need.

Take `fs` for example, we need to change to enable behavior test on `fs` on `/tmp`.

```dotenv
OPENDAL_FS_ROOT=/path/to/dir/
```

into

```doten
OPENDAL_FS_ROOT=/tmp/
```

Notice: If the env variables are not set, all behavior tests will be skipped by default.

### Override Capability

The registry evaluates requirements against the operator's effective capabilities. Test setups can override capability with `OPENDAL_TEST_CAPABILITY_OVERRIDES`:

```shell
OPENDAL_TEST_CAPABILITY_OVERRIDES=stat_with_version=false,read_with_version=false,delete_max_size=700
```

Use `capability=false` or `capability=true` to set boolean capabilities, and `capability=value` to set numeric capability values.

## Run

Use `OPENDAL_TEST` to control which service to test, and enable that service's `services-*` feature together with `tests` (only `memory` is always available):

```shell
OPENDAL_TEST=fs cargo test behavior --features tests,services-fs
```

To run certain types of tests(such as `write`), we use `behavior::test_write`.

```shell
OPENDAL_TEST=fs cargo test behavior::test_write --features tests,services-fs
```

You can also run specific test(such as `test_stat_dir`) for specific backend.

```shell
OPENDAL_TEST=fs cargo test behavior::test_stat_dir --features tests,services-fs
```

### Reading the selection summary

Run `OPENDAL_TEST=memory cargo test -p opendal --test behavior --features tests`
from `rust/` to see the native runner's selection on stderr before execution.
Each case counts once by spec document (without the `#` fragment) and once by
registering operation. For example, async and blocking compose share the
`compose` row. Cases without a spec reference appear under `(legacy)`.

- `filtered` counts cases excluded by the command line, including `--skip` and `--ignored`.
- `unmet` counts remaining cases whose requirements are missing, even if the setup also skips them.
- `setup` counts supported cases ignored by `OPENDAL_TEST_SKIP`.
- `runnable` counts cases selected to run, including supported setup skips retried with `--ignored` or `--include-ignored`.

Read the runner's result for passes and failures. The summary only appears
in normal pretty output, outside nextest and `--list`.

## Run in Chrome

The Memory browser suite uses the shared read, stat, create-dir, write, and
delete cases on `wasm32-unknown-unknown`. The cases use the operator's capabilities
to decide which assertions apply. Install wasm-pack and Chrome, put a matching
ChromeDriver on your `PATH`, then run from the repository root.

```sh
rustup target add wasm32-unknown-unknown
cd rust/edge/memory_behavior_on_wasm
wasm-pack test --headless --chrome -- --locked --test browser
```

## Debug

To debug a behavior test, you can:

- Add env `RUST_LOG=debug` to enable logging
- Add env `RUST_BACKTRACE=full` to enable the full backtrace
- Add `--show-output` to show the whole output even when test succeeded.

Take `memory` service as an example, the full command will be:

```shell
RUST_LOG=debug RUST_BACKTRACE=full OPENDAL_TEST=memory cargo test behavior --features tests -- --show-output
```

You use `export` to avoid set env every time:

```shell
export RUST_LOG=debug 
export RUST_BACKTRACE=full 
OPENDAL_TEST=memory cargo test behavior --features tests -- --show-output
```

For more details, please visit [cargo test](https://doc.rust-lang.org/cargo/commands/cargo-test.html) or run the command `cargo test --help`.
