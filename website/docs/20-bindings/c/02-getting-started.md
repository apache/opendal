---
title: Getting started
sidebar_label: Getting started
description: Build an OpenDAL operator in C, write and read data, check errors, and free resources.
---

# Getting started

## Build the library

The C binding is available as source. The default CMake build includes the
built-in `memory` service and enables the `fs` service.

From `bindings/c/`:

```shell
mkdir -p build && cd build
cmake ..
cmake --build .
```

This produces `libopendal_c` under `bindings/c/target/debug/`. Link against it
and include `bindings/c/include/opendal.h`.

`FEATURES` is a comma-separated list of Cargo features. Use the
`opendal/` prefix for service features listed in the [facade Cargo.toml](https://github.com/apache/opendal/blob/main/rust/opendal/Cargo.toml).
Setting `FEATURES` replaces the default list, so include `opendal/services-fs`
to retain the `fs` service.

To add S3 and GCS, reconfigure and rebuild from the same build directory:

```shell
cmake .. -DFEATURES="opendal/services-fs,opendal/services-s3,opendal/services-gcs"
cmake --build .
```

Configuration-driven layers require a registered factory and the corresponding
`opendal/layers-*` Cargo feature. The default build supports `concurrent_limit`,
`logging`, `retry`, and `timeout` as names in the `layers` option.

## Your first program

This program builds a memory-backed operator, writes data, reads it back,
inspects the metadata, and frees every heap-allocated value. It requires no
credentials and no filesystem access.

```c file=bindings/c/examples/getting-started.c region=quickstart
```

Every fallible operation returns an `opendal_error *` (`NULL` on success) and
writes any output value through a caller-provided output pointer. See
[Error handling](#error-handling) below.

## Point it at a real backend

The only change is the scheme and the options you pass to `opendal_operator_new`.
Operations stay identical across all services.

```c
/* Filesystem operator rooted at /tmp/mydata */
opendal_operator_options *opts = opendal_operator_options_new();
opendal_operator_options_set(opts, "root", "/tmp/mydata");

opendal_operator *op = NULL;
opendal_error *err = opendal_operator_new("fs", opts, &op);
opendal_operator_options_free(opts);   /* options are copied; free immediately */

assert(err == NULL && op != NULL);
/* ... same write/read/stat/delete calls ... */
opendal_operator_free(op);
```

For S3 or any other service, set the configuration keys documented on
[/services](/services) as key-value pairs via `opendal_operator_options_set`.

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
