# Apache OpenDAL™ C Binding (WIP)

[![](https://img.shields.io/badge/status-unreleased-red)](https://opendal.apache.org/bindings/c/)

A C binding for OpenDAL, providing blocking access to S3, GCS, Azure Blob, the
local filesystem, and 50+ more storage backends through a single C API.

Build the binding from source with CMake and select the services you need.

**User guide**: https://opendal.apache.org/docs/bindings/c

See the [upgrade guide](upgrade.md) for migration instructions.

## Building

Requirements: C11/C++14 compiler, CMake 3.24 or later, Rust toolchain.

On Linux, the full build also needs the UUID development library (`uuid-dev`
on Debian and Ubuntu) for the tests.

From `bindings/c/`, build the library in a fresh build directory.

```shell
cmake -S . -B build
cmake --build build --target cargo_build
```

In this checkout, Cargo enables `services-s3` (covering S3, Cloudflare R2, OCI,
and Supabase) alongside built-in `memory`. CMake also enables the local
filesystem (`fs`).

An explicit or cached `FEATURES` list replaces the CMake defaults. Use
comma-separated [Cargo features](https://github.com/apache/opendal/blob/main/rust/opendal/Cargo.toml).
To add GCS while keeping the defaults,
pass `-DFEATURES=default,opendal/services-fs,opendal/services-gcs`. To keep
only `memory` and `fs`, pass `-DFEATURES=opendal/services-fs`. For a memory-only
Cargo build, run `cargo build --no-default-features`.

Configuration-driven layers require a registered factory and the corresponding
`opendal/layers-*` Cargo feature. The default build supports `concurrent_limit`,
`logging`, `retry`, and `timeout` as names in the `layers` option.

The header is at `include/opendal.h`. The default build writes the shared
library to `target/debug/` relative to `bindings/c`.

## Quickstart with S3

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For S3-compatible storage such as MinIO, use your provider's keys and set
`provider` and `endpoint` (or `provider` and `region` for regional providers).
For example, add
`opendal_operator_options_set(opts, "provider", "minio");` and
`opendal_operator_options_set(opts, "endpoint", "https://minio.example.com");`
before `opendal_operator_from_uri`. See
[Compatible providers](https://opendal.apache.org/services/s3#compatible-providers).

Save the example as `quickstart.c` in `bindings/c/`. On Linux, compile and run it with

```shell
cc -std=c11 -I include quickstart.c -Ltarget/debug -lopendal_c -o build/quickstart
LD_LIBRARY_PATH="$PWD/target/debug${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}" ./build/quickstart
```

```c
#include <stdio.h>
#include "opendal.h"

int main(void)
{
    opendal_operator_options *opts = opendal_operator_options_new();
    opendal_operator_options_set(opts, "region", "us-east-1");

    opendal_operator *op = NULL;
    opendal_error *err = opendal_operator_from_uri("s3://my-bucket", opts, &op);
    opendal_operator_options_free(opts);
    if (err != NULL) goto fail;

    const char *path = "opendal-quickstart/hello.txt";
    uint8_t msg[] = "Hello, OpenDAL!";
    opendal_bytes data = { .data = msg, .len = sizeof(msg) - 1 };
    err = opendal_operator_write(op, path, &data);
    if (err != NULL) goto fail;

    opendal_bytes result;
    err = opendal_operator_read(op, path, &result);
    if (err != NULL) goto fail;
    printf("%.*s\n", (int)result.len, result.data);
    opendal_bytes_free(&result);
    opendal_operator_free(op);
    return 0;

fail:
    fprintf(stderr, "%.*s\n", (int)err->message.len, err->message.data);
    opendal_error_free(err);
    if (op != NULL) opendal_operator_free(op);
    return 1;
}
```

Pass only trusted URIs and options. Options override matching query keys,
but other query settings still apply. For tests without credentials, use
`opendal_operator_from_uri("memory:///", NULL, &op)`.

See `examples/` for more, including error handling patterns.

Full documentation is at https://opendal.apache.org/docs/bindings/c.

## Build options for Go

Select `services-go-linux`, `services-go-macos`, or `services-go-windows` to build the service set for the target. For example,
run `cargo build --locked --release --features services-go-linux` from this
directory to build the Linux library. See the [dependency inventory](DEPENDENCIES.rust.tsv)
for dependency versions and licenses.

## ABI handshake

Before resolving operation symbols, check that `opendal_c_abi_version()`
returns 3 and that `opendal_c_capability_size()` is at least
`sizeof(opendal_capability)`. Pass `sizeof(opendal_capability)` when requesting
a snapshot. ABI 3 removes two read gap setters from ABI 2. Rebuild callers
with the matching header and library after [migrating](upgrade.md#c-abi-3).

`opendal_c_version()` returns a borrowed NUL-terminated string with the
compiled OpenDAL core version.

## Operator configuration

Both C constructors accept service options and scoped options set with
`opendal_operator_options_set`. Use `context.http.*` for the reqwest HTTP
context, `layers` for a comma-separated list of registered layers in
inner-to-outer order, and `layer.<name>.*` for options of a listed layer.
Pass configuration from trusted sources.

`opendal_operator_new` appends the C binding's default retry and logging layers
after any configured layers. Setting `layers=retry` therefore places a
configured retry layer inside the default retry layer.

`opendal_operator_new_with_layers` omits those C defaults and appends any
layers in the supplied C handle in insertion order. Pass `NULL` as the
handle to use the configured layers without appending any C layers. Both
constructors retain OpenDAL's core layers.

## Operation options

Allocate list, stat, delete, read, reader, write, and copy option handles with
`opendal_<operation>_options_new()`. Set options through the corresponding
setters and release each handle with `opendal_<operation>_options_free()`.
Pass `NULL` to use the operation's defaults. The same rules apply to
cancellable operations, presigning, and per-path delete options.

String setters copy valid NUL-terminated UTF-8 input before returning.
`NULL` clears a string option and `""` sets an explicit empty value. The write
user metadata setter also copies the pair array and its strings. You can
release those inputs as soon as the setter returns.

Reuse an options handle across calls. Keep it valid and unchanged until
each call using it returns. A reader, writer, lister, or copier created
using the options continues to work after you release the options handle.

## Output parameters

Fallible operations return `opendal_error *`: `NULL` means success. Result values
are written through output parameters; free a returned error with
`opendal_error_free()`.

Each output pointer must be non-NULL, correctly aligned, and point to writable
storage for its declared type. The storage may be uninitialized. Calls initialize
outputs on success and ordinary failure and do not retain their addresses.
Failure outputs are NULL pointers, zero scalars, or empty `opendal_bytes`.
Release any previously owned output before reusing its storage: the call
replaces the value without freeing it. Free returned handles and byte buffers
with their corresponding OpenDAL release routines.

## Contributing

See [`CONTRIBUTING.md`](../../CONTRIBUTING.md) at the repository root. To run
tests you need Valgrind and GTest. The C test suite requires the `fs` service,
which CMake enables by default.

```shell
cmake --build build --target tests && ./build/tests
```

Format C sources with `make format` (requires `clang-format`). Do not manually
format `include/opendal.h`.

## License and Trademarks

Licensed under the Apache License, Version 2.0: http://www.apache.org/licenses/LICENSE-2.0

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or trademarks of the Apache Software Foundation.

## Native logging

Call `opendal_logging_init` once to install a program-lifetime, thread-safe C
callback for OpenDAL's Rust log facade. The logging layer added by
`opendal_operator_new` emits operation events through that callback. To enable
operation logging with `opendal_operator_new_with_layers`, set `layers=logging`
in the options. The callback may also receive other Rust log records from the
same library. Successful registration enables all Rust log levels for this
facade.

The callback receives DEBUG=0 (including TRACE), INFO=1, WARN=2, or ERROR=3,
a source file, a line number, and a message. File and message are borrowed,
NUL-terminated strings valid only during the callback. Copy values that must
outlive the invocation. Embedded NUL bytes are escaped as `\0`. The callback
must not unwind or recursively log through this facade.

The initializer returns NULL on success. Free a returned error with
`opendal_error_free`; a null callback or an already installed logger returns
`OPENDAL_CONFIG_INVALID`. Failed registration keeps the existing logger and
its level. The library cannot replace or unregister it.

When adapting to glog, map levels explicitly: DEBUG to `VLOG(1)`, INFO to
`LOG(INFO)`, WARN to `LOG(WARNING)`, and ERROR to `LOG(ERROR)`. The callback's
integer values are not glog severity constants.
