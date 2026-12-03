# Upgrade Guide

## Unreleased

### Breaking Changes

#### Construct operators from a scheme or URI

Remove imports and module dependencies from `github.com/apache/opendal-go-services`.
Pass the service name directly to `NewOperator`, or pass a full URI to
`NewOperatorFromURI`. Both constructors accept operator options and layers.
`NewOperator` converts underscores in the scheme to hyphens.
`NewOperatorFromURI` preserves the entire URI, including underscores.

```go
op, err := opendal.NewOperator("memory", nil)
uriOp, err := opendal.NewOperatorFromURI("memory:///my_root/", nil)
```

When building from this checkout, build the matching native library and set
`OPENDAL_C_LIB_PATH` to its path or install it for the system dynamic loader.
Once v0.2.0 and the first platform companion modules ship, default builds on
supported targets embed the library. A custom library can take priority through
`OPENDAL_C_LIB_PATH`. Add the `opendal_external_lib` build tag to omit the bundle.
The first operator initializes the library for the process. Restart the process
to change the library or retry a failed load.
See the [source build instructions](CONTRIBUTING.md#run-the-guide).

#### `opendal_capability` layout

The Go binding mirrors the native `opendal_capability` struct and reads it
through `opendal_operator_info_get_capability`. In this release the struct
appends new fields after the released ones and grows in size, and the function
writes it into caller-provided storage instead of returning it by value.
Existing `Capability` methods keep their names and signatures. See the
[C upgrade guide](../c/upgrade.md#opendal_capability-abi-change) for the
layout change.

If you supply a native library, build it from the OpenDAL sources matching
your Go binding. The binding checks the ABI version, capability layout size,
and required symbols before using native handles.

#### Native operation options

The C list, stat, delete, read, reader, write, and copy options are now opaque
handles that own their strings and write metadata. Go callers continue to use
the existing functional options. Rebuild custom `libopendal_c` from the sources
matching the Go binding before setting `OPENDAL_C_LIB_PATH`. Older development
libraries can also report ABI 1 and may borrow setter inputs until the operation
returns.

#### `context.Context` parameter on I/O operations

All `Operator` I/O methods and non-stdlib handle methods now accept `context.Context` as their first parameter to support cooperative cancellation and deadlines via `opendal_cancel_token`:

- `Operator`: `Read`, `Reader`, `Write`, `Writer`, `CreateDir`, `Delete`, `Stat`, `IsExist`, `List`, `Copy`, `Rename`, `Check`, `Copier`, `Deleter`, `WithDeleter`, `Remove`, `PresignRead`, `PresignWrite`, `PresignDelete`, `PresignStat`
- `Writer`: `Close(ctx)`
- `Lister`: `Next(ctx)`
- `Copier`: `Next(ctx)`, `Abort(ctx)`
- `Deleter`: `Delete(ctx, path, opts...)`, `Flush(ctx)`, `Close(ctx)`

Standard Go `io` interface methods keep their existing signatures (`Reader.Read`, `Reader.Seek`, `Reader.WriteTo`, `Reader.Close`, `Writer.Write`, `Writer.ReadFrom`, `Lister.Close`, `Copier.Close`). Use the new `Reader.ReadContext`, `Reader.SeekContext`, and `Writer.WriteContext` methods when you need per-call cancellation on streaming reads, seeks, or writes.

Cancellation returns an `*opendal.Error` with `CodeCancelled` whose `Unwrap()` returns `context.Canceled` or `context.DeadlineExceeded`, matching both `errors.Is(err, context.Canceled)` / `errors.Is(err, context.DeadlineExceeded)` and `errors.As(err, &opErr)`.

**Migration:**

Pass a `context.Context` (such as your request context or `context.Background()`) as the first argument to each updated method:

```go
// Before
_, err := op.Write("hello.txt", []byte("Hello, OpenDAL!"))
data, err := op.Read("hello.txt")
for lister.Next() { ... }
_, err = w.Close()

// After
_, err := op.Write(ctx, "hello.txt", []byte("Hello, OpenDAL!"))
data, err := op.Read(ctx, "hello.txt")
for lister.Next(ctx) { ... }
_, err = w.Close(ctx)
```

Custom native builds must provide the `opendal_cancel_token_*` and
`*_with_cancel` symbols. The Go binding requires
`opendal_writer_abort_with_cancel` at load time. Rebuild the native library
from the matching OpenDAL sources before using it with this binding.

#### Empty string options

String options such as `WriteWithIfMatch`, `ReadWithVersion`, and
`WriteWithContentType` now pass `""` as an explicit value. For example,
`WriteWithIfMatch("")` requests a conditional write. A service without
conditional writes returns `CodeUnsupported`.

Omit the option to leave it unset. When building an option list dynamically,
add the option only when the caller supplied a value.
