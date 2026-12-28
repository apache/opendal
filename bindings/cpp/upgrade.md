# Unreleased

## Default services

The default build now includes `opendal/services-s3` (covering S3, Cloudflare
R2, OCI, and Supabase; the separate `services-r2`, `services-oci`, and
`services-supabase` features have been removed). To keep a memory-only build,
use `-DOPENDAL_DEFAULT_FEATURES=OFF` with CMake or pass `--no-default-features`
to Cargo. `OPENDAL_FEATURES` still adds services to either build, for example
`-DOPENDAL_FEATURES=opendal/services-fs`.

For S3-compatible services that previously used standalone schemes (such as
`minio` or `wasabi`), use the `s3` scheme with the `provider` option. See the
[provider migration table](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#consolidate-s3-providers-in-061).

## Delete multiple paths

`Operator::RemoveAll(paths)` deleted the listed paths without recursion. Replace
it with a single deleter and call `Close()` to flush pending deletions.

```cpp
auto deleter = op.GetDeleter();
for (const auto &path : paths) {
  deleter.Remove(path);
}
deleter.Close();
```

Keep using `op.Remove(path)` for one object. To delete a directory and its
contents, pass `opendal::DeleteOptions` with `recursive = true` to
`op.Remove("logs/", options)`.

Recursive deletion of `"logs"` now removes the exact entry and the `"logs/"` tree.
Use `"logs/"` to keep a coexisting file `"logs"`. Both forms preserve `"logs-old/"`.
Clearing `"/"` requires list access and preserves the configured root.

For literal prefix cleanup, collect matching paths from a recursive listing.
Delete files first, then directories deepest first, waiting for each level to
finish. Skip the root and pass paths without version IDs to avoid permanently
deleting specific versions.

## Remove the unused read gap

Remove `gap` from `ReadOptions` and `ReaderOptions`, including positional
initializers and structured bindings. It had no effect on single-range reads.
Rebuild all C++ objects with the new headers because both layouts changed.

## Capabilities and storage hints

`Operator::Info()` returns the supported operations and their constraints as
`opendal::Capability`. Read `op.GetHints().shared` in place of
`op.Info().shared`. `opendal::Hints` also reports `file_and_dir_coexist`
and `dir_stat`.

Read and assign capability members by name. Removing best-effort flags and
moving `shared` changes the positions of some members in brace initializers.
Size limits use `std::uint64_t`, with zero for an unset limit. Rebuild all C++
objects against the headers and library from the same OpenDAL source version.

Submit presentation headers, response overrides, and page-size hints directly
through their operation options. Services can ignore these options, and their
capability flags have been removed. A write with `user_metadata`, including
an empty map, requires `write_with_user_metadata`.

## Native IPFS, IPMFS, TiKV, and monoiofs service removal

If you enabled these services in a custom C++ build, remove
`opendal/services-ipfs`, `opendal/services-ipmfs`, `opendal/services-tikv`,
and `opendal/services-monoiofs` from `OPENDAL_FEATURES`. For ordinary local
file I/O, enable `opendal/services-fs`. Reconfigure CMake and rebuild. The
default C++ build is unchanged.

See the migration guides for [IPFS and IPMFS](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-ipfs-and-ipmfs-service-removal),
[TiKV](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-tikv-service-removal),
and [monoiofs](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-monoiofs-service-removal).

## Replacing metadata during copy

Set `CopyOptions::replace_metadata` to clear copied metadata, including on
a same-path copy. Check `Capability::copy_with_replace_metadata` first.
The new boolean is the last member of `CopyOptions`. Add a seventh name to
structured bindings that decompose this type, or use named member access.

## `opendal::Metadata` gains `content_language` and `user_metadata`

`opendal::Metadata` is now generated from core and gains `content_language`
(`ContentLanguage()`) and `user_metadata` (`UserMetadata()`, a
`std::optional<std::unordered_map<std::string, std::string>>`). Core's
`checksum` is not exposed yet.

The 12 members that existed before (`type` through `is_deleted`) keep their
names, types, default values, and declaration order, so a C++17 positional
initializer such as `opendal::Metadata meta{opendal::EntryMode::FILE, 42};`
keeps its meaning. New members are appended after `is_deleted` and default to
`std::nullopt`, so a positional initializer of all 12 existing members still
compiles cleanly with `-Wextra -Werror`.

A structured binding decomposes `opendal::Metadata` into all of its members, so
a binding with 12 names, such as `const auto& [m1, m2, ..., m12] = metadata;`,
no longer compiles in C++17 or C++20.

The object layout changed. `sizeof(opendal::Metadata)` grew from 320 to 424
bytes on Linux x86-64 with GCC 13, and from 264 to 344 bytes on macOS arm64
with Apple clang. The offsets of the existing members did not change.

**Migration:**

Rebuild every C++ object that includes OpenDAL headers against the headers and
library from the same OpenDAL source version. Replace a structured binding of
`opendal::Metadata` with reads of the members you need by name or through
their accessors, or add two names for `content_language` and `user_metadata`.
