# Unreleased

## `opendal_capability` replaced by capability functions

The `opendal_capability` struct and `opendal_operator_info_get_capability` are
removed. Read each capability from `opendal_operator_info` with its own
function, named after the core capability:

```c
// Before (OpenDAL v0.59.5)
opendal_capability cap = opendal_operator_info_get_capability(info);
if (cap.write && cap.delete_) {
    /* ... */
}

// After
if (opendal_operator_info_capability_write(info)
    && opendal_operator_info_capability_delete(info)) {
    /* ... */
}
```

Every field of `opendal_capability` in C binding 0.47.8 (OpenDAL v0.59.5) has
a function with the same name, except that `delete_` becomes
`opendal_operator_info_capability_delete`. Flags return `bool`. Limits return
`uintptr_t`, which is 0 when the operator does not define a limit, as the
struct fields were. The capabilities that core added since then, such as
`opendal_operator_info_capability_list_with_glob`, have functions too.

This release breaks the binary ABI. Rebuild C and Zig consumers using
`opendal.h` and `libopendal_c` from the same OpenDAL source version. A
capability added in a later release adds a function and leaves the existing
functions unchanged, so a program built against an older header keeps reading
the capabilities it knows from a newer library.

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
