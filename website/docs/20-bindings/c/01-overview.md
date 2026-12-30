---
sidebar_label: C
slug: /bindings/c
description: Build an OpenDAL operator in C, write and read data, check errors, and free resources.
---

# Apache OpenDAL™ for C

Read and write objects in C with a blocking API and explicit memory ownership.

## Build the library

Install a C11/C++14 compiler, CMake 3.24 or later, and Rust.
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

Link against `libopendal_c` in `bindings/c/target/debug/` and include
`bindings/c/include/opendal.h`.

Configuration-driven layers require a registered factory and the corresponding
`opendal/layers-*` Cargo feature. The default build supports `concurrent_limit`,
`logging`, `retry`, and `timeout` as names in the `layers` option.

## Write and read an S3 object

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For MinIO, use your server's keys and signing region and add its S3 API
endpoint. For example, add `opendal_operator_options_set(opts, "endpoint", "https://minio.example.com");`
before `opendal_operator_from_uri`.

Bindings built with the upcoming Rust 0.61 also support the `provider` option.
See [Compatible providers](/services/s3/#compatible-providers).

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
but other query settings still apply.

The constructor copies the options, so you can free them immediately.
Fallible operations return an `opendal_error *` (`NULL` on success).
See [Error handling](#error-handling) below.

<details>
<summary>Test without credentials using the built-in <code>memory</code> service</summary>

```c file=bindings/c/examples/getting-started.c region=quickstart
```

</details>

## Use the local filesystem

For a local directory, replace the S3 options and constructor with the
following.

```c
opendal_operator_options *opts = opendal_operator_options_new();
opendal_operator_options_set(opts, "root", "/tmp/opendal");
opendal_operator *op = NULL;
opendal_error *err = opendal_operator_new("fs", opts, &op);
opendal_operator_options_free(opts);
```

## Configure an operator

Both constructors accept `context.http.*` options for the reqwest HTTP
context and a comma-separated `layers` list in inner-to-outer order.
Use `layer.<name>.*` to set options for a listed layer. Pass configuration
from trusted sources.

`opendal_operator_new` appends its default retry and logging layers after the
configured layers, so `layers=retry` adds a second retry layer inside the
default one. To use a single configured retry layer, call
`opendal_operator_new_with_layers` with a `NULL` C layer handle:

```c
#include <assert.h>

opendal_operator_options *opts = opendal_operator_options_new();
opendal_operator_options_set(opts, "layers", "retry");
opendal_operator_options_set(opts, "layer.retry.max_times", "1");

opendal_operator *op = NULL;
opendal_error *err = opendal_operator_new_with_layers("memory", opts, NULL, &op);
opendal_operator_options_free(opts);
assert(err == NULL && op != NULL);
/* ... use the operator ... */
opendal_operator_free(op);
```

A non-`NULL` C layer handle appends its layers in insertion order after the
configured layers. Both constructors retain OpenDAL's core layers.

## Error handling

C has no exceptions. Every function that can fail returns an `opendal_error *`
and initializes any output parameter on both success and failure:

- `NULL` → success.
- non-NULL → failure; inspect `.code` (an `opendal_code` enum) and `.message`
  (an `opendal_bytes` containing the error text, **not** NUL-terminated).
  Call `opendal_error_free` when done.

```c
opendal_bytes data;
opendal_error *err = opendal_operator_read(op, "/no-such-file", &data);
if (err != NULL) {
    /* .message is NOT NUL-terminated; use the length. */
    fprintf(stderr, "error %d: %.*s\n",
            err->code,
            (int)err->message.len,
            err->message.data);
    opendal_error_free(err);
    /* data is zero-initialized on failure */
}
```

Common error codes (from `opendal_code`):

| Code | Meaning |
|------|---------|
| `OPENDAL_NOT_FOUND` | Path does not exist |
| `OPENDAL_PERMISSION_DENIED` | Insufficient permissions |
| `OPENDAL_ALREADY_EXISTS` | Path already exists |
| `OPENDAL_UNSUPPORTED` | Operation not supported by this service |
| `OPENDAL_CONFIG_INVALID` | Operator configuration is invalid |

## Memory ownership rules

Every heap-allocated value returned by OpenDAL must be freed by the caller:

| Type | Free with |
|------|-----------|
| `opendal_operator *` | `opendal_operator_free` |
| `opendal_bytes` (field, not pointer) | `opendal_bytes_free` (pass by address) |
| `opendal_error *` | `opendal_error_free` |
| `opendal_metadata *` | `opendal_metadata_free` |
| `opendal_lister *` | `opendal_lister_free` |
| `opendal_entry *` | `opendal_entry_free` |
| `opendal_reader *` | `opendal_reader_free` |
| `opendal_writer *` | `opendal_writer_free` |
| `char *` returned by metadata / entry / info accessors | `opendal_string_free` |
| `opendal_operator_options *` | `opendal_operator_options_free` |

Do not use `free()` directly on any of these; they are allocated inside the Rust
runtime and must be released through the provided functions.

## Reference

- [C header](https://github.com/apache/opendal/blob/main/bindings/c/include/opendal.h)
- [Source and examples](https://github.com/apache/opendal/tree/main/bindings/c)
