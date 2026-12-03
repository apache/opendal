# Unreleased

## Output parameters replace result structs

Functions that returned an `opendal_result_*` struct now return an
`opendal_error *` and write the result to caller-provided storage. A `NULL`
return value indicates success. Free any non-`NULL` error with
`opendal_error_free`.

```diff
-opendal_result_read result = opendal_operator_read(op, path);
-if (result.error != NULL) {
-    opendal_error_free(result.error);
+opendal_bytes data;
+opendal_error *error = opendal_operator_read(op, path, &data);
+if (error != NULL) {
+    opendal_error_free(error);
 } else {
-    opendal_bytes_free(&result.data);
+    opendal_bytes_free(&data);
 }
```

For a handle result, pass the address of a pointer of the corresponding type.
For example, `opendal_operator_stat` takes an `opendal_metadata **` output.
See [Output parameters](README.md#output-parameters) for output storage and
ownership rules. Update FFI declarations and rebuild callers with `opendal.h`
and `libopendal_c` from the same OpenDAL version.

## `opendal_capability` ABI change

`opendal_capability` now exposes every core capability. The 57 fields
released in C binding 0.47.8 (OpenDAL v0.59.5) keep their names, types, and
order, so their offsets are unchanged, and the new fields follow them. On
Linux x86-64, the struct grew from 104 to 152 bytes.

`opendal_operator_info_get_capability` now writes the capability into
caller-provided storage instead of returning it by value, like the other
functions described in [Output parameters](README.md#output-parameters):

```c
// Before
opendal_capability cap = opendal_operator_info_get_capability(info);

// After
opendal_capability cap;
opendal_operator_info_get_capability(info, &cap);
```

New fields are only appended to `opendal_capability`, so source that
initializes it by position keeps its meaning when rebuilt. Prefer designated
initializers, which do not depend on field order:

```c
opendal_capability cap = { .stat = true, .read = true };
```

These changes break binary compatibility. Rebuild C and Zig consumers using
`opendal.h` and `libopendal_c` from the same OpenDAL source version. Mixing
binaries built against an older header with the new library is unsupported.

Later releases keep this field order but can still break binary
compatibility. Appending a field can increase `sizeof(opendal_capability)`, and
`opendal_operator_info_get_capability` writes the whole struct into
caller-provided storage, so a caller built with an older header may allocate
too little space. C and Zig consumers must keep `opendal.h` and `libopendal_c`
on the same version in every upgrade.

## Opaque operation options

The list, stat, delete, read, reader, write, and copy option types are now
opaque. Replace stack allocation, struct literals, and field assignments
with calls to `*_new`, `*_set_*`, and `*_free` functions. Pass `NULL`
when an operation should use its defaults. Allocate a fresh handle to reset
an optional scalar that has no clear setter.

```diff
-opendal_read_options opts = {0};
-opts.offset = 10;
-opts.has_length = true;
-opts.length = 20;
-opendal_error *error = opendal_operator_read_with(op, path, &opts, &data);
+opendal_read_options *opts = opendal_read_options_new();
+opendal_read_options_set_range(opts, 10, 20);
+opendal_error *error = opendal_operator_read_with(op, path, opts, &data);
+opendal_read_options_free(opts);
```

String and write metadata setters copy their inputs before returning.
Changing an input buffer later leaves the option value unchanged. Call the
setter again to replace it. Pass `NULL` to a string setter to clear that
option or `""` to set it to an empty string.

Update native callers and any FFI declarations that expose the old structs,
including callers through Zig's C imports. Rebuild with a matching header and
native library. Earlier development libraries may also report ABI version 1.

# Upgrade to v0.45

Change to use `Cmake` to build the C binding.

# Upgrade to v0.42

The naming convention for C binding has been altered.

## Struct Naming

Renaming certain struct names for consistency.

- `opendal_operator_ptr` => `opendal_operator`
- `opendal_blocking_lister` => `opendal_lister`
- `opendal_list_entry` => `opendal_entry`

## API Naming

We've eliminated the `blocking_` prefix from our API because C binding doesn't currently support async. In the future, we plan to introduce APIs such as `opendal_operator_async_write`.

- `opendal_operator_blocking_write` => `opendal_operator_write`
- `opendal_operator_blocking_read` => `opendal_operator_read`
