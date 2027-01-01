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

## Conditional deletes

`opendal::DeleteOptions` now includes `if_match`, `if_none_match`,
`if_version_match`, `if_version_not_match`, and `if_not_changed` after
`recursive`, in that order. Both `Operator::Remove` and
`Deleter::Remove` accept these conditions. Set `if_not_changed` to the metadata
returned by `Stat` for the same path.

Two-member C++17 positional initializers keep their meaning and leave all five
conditions unset. Add the five names to two-name structured bindings in the
order above, or use named member access. Rebuild all C++ objects against
matching headers and libraries because the `DeleteOptions` layout now includes
`std::optional<Metadata>` for `if_not_changed`.

## Remove the unused read gap

Remove `gap` from `ReadOptions` and `ReaderOptions`, including positional
initializers and structured bindings. It had no effect on single-range reads.
Rebuild all C++ objects with the new headers because both layouts changed.

## ReadOptions layout

`opendal::ReadOptions` appends `limit`, `if_version_match`, and
`if_version_not_match` after `override_content_disposition`, in that order.
All three default to `std::nullopt`. Twelve-member C++17 positional
initializers keep their meaning and remain warning-free under
`-Wmissing-field-initializers`.

Add three names to structured bindings in the order above or use named member
access. Rebuild all C++ objects with matching headers and libraries because
the layout changed.

## ReaderOptions layout

`opendal::ReaderOptions` appends `if_version_match` and `if_version_not_match`
after `prefetch`, in that order. Both default to `std::nullopt`. Existing
nine-member C++17 positional initializers keep their meaning. Add both names
to structured bindings or use named member access. Rebuild all C++ objects
with matching headers and libraries because the layout changed.

For example, a caller reading ranges of a large file can require the version
recorded in its manifest to avoid mixing bytes from different versions.

```cpp
opendal::ReaderOptions options;
options.if_version_match = manifest_version;
auto reader = op.GetReader("data.bin", options);
```

`GetReader` applies the condition to the initial stat and each subsequent read.
Setting `content_length_hint` skips the stat. To read only when the current
version differs from a saved version, use `if_version_not_match` instead.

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

## Filtering listings with a glob pattern

Set `ListOptions::glob` to filter entries returned by `Operator::List` and
`Operator::GetLister`. Check `Capability::list_with_glob` first. For example,
`*.txt` matches names in the listed directory and `**/*.txt` also matches
names in subdirectories.

`glob` is the sixth member of `ListOptions`, after `deleted`. Five-member
C++17 positional initializers keep their meaning and leave `glob` set to
`std::nullopt`. Add a sixth name to five-name structured bindings or access
members by name. The layout changed, so rebuild all C++ objects with matching
OpenDAL headers and libraries.

## Replacing metadata during copy

`opendal::CopyOptions` now includes `user_metadata`, `content_type`,
`content_language`, `content_disposition`, `content_encoding`, and
`cache_control` after the seventh member, `replace_metadata`, in that order.
All six default to `std::nullopt`, so existing six- and seven-member C++17
positional initializers remain warning-free under `-Wmissing-field-initializers`.
See [Destination conditions on copy](#destination-conditions-on-copy) for the
complete member order and structured binding migration.
The layout changed, so rebuild all C++ objects with matching OpenDAL headers
and libraries.

Check `op.Info().copy_with_replace_metadata` and set `replace_metadata = true`
before passing any of these fields to `op.Copy(from, to, options)`. Supplying
one with replacement disabled fails with `ConfigInvalid`. A `user_metadata` map,
including an empty map, also requires `op.Info().copy_with_user_metadata`.

Replacement resets omitted fields to service defaults or leaves them unset.
Leave all six unset to clear copied metadata, including on a same-path copy.
The five presentation headers are best effort. Use `op.Stat(to)` to verify
the stored values.

## Destination conditions on copy

Use `CopyOptions::if_not_changed` to publish a staged file only if the
destination still matches a previous `Stat` result. Save the snapshot
before preparing the replacement.

```cpp
opendal::CopyOptions options;
options.if_not_changed = op.Stat("published");
op.Write("staging", replacement);
op.Copy("staging", "published", options);
```

OpenDAL uses the destination version when available and supported, otherwise
a strong ETag. A stale snapshot fails with `ConditionNotMatch`. To specify
a condition directly, use `if_none_match` for an ETag or `if_version_match`
or `if_version_not_match` for a version. Check the corresponding
`copy_with_if_*` capability before use. The existing `source_version`
continues to select the source object.

`CopyOptions` appends `if_none_match`, `if_version_match`,
`if_version_not_match` and `if_not_changed` after `cache_control` in that
order. They default to `std::nullopt`, so existing positional
initializers retain their meaning. Update structured bindings to name all
17 members or use named member access. Rebuild all C++ objects with matching
headers and libraries because the `CopyOptions` layout changed.

## Write checksum verification

Set `opendal::WriteOptions::checksum` for `Operator::Write` or
`Operator::GetWriter`. When `op.Info().write_with_checksum` is true,
`opendal::WriteChecksum::Any()` requests native verification on a non-append
write. The service may verify individual parts or blocks.

For full-file verification before commit, use
`opendal::WriteChecksum::Algorithm("crc32c")` or supply raw digest bytes with
`opendal::WriteChecksum::Expected(algorithm, digest)`. You can also pass an
`opendal::Checksum` from metadata to `Expected`. Services can reject a specific
algorithm or verification mode with `Unsupported`.

`checksum` is the twelfth member, immediately after `chunk`. It defaults to
`std::nullopt`.

## Write Content-Language

Set `opendal::WriteOptions::content_language` for blocking `Operator::Write`
or `Operator::GetWriter`. Pass a language tag or a comma-separated list such
as `"fr-CA, en"`. Services can ignore this best-effort header or supply a
default. Use `op.Stat(path).ContentLanguage()` to read the stored value.

`content_language` is the thirteenth member, immediately after `checksum`.
It defaults to `std::nullopt`. Eleven- and twelve-member C++17 positional
initializers keep their meaning and remain warning-free under
`-Wmissing-field-initializers`. For structured bindings, add `content_language`
after `checksum`. If the binding ends at `chunk`, append `checksum` and then
`content_language`. You can also access members by name. The
`opendal::WriteOptions` layout changed, so rebuild all C++ objects with
matching headers and libraries.

## Full-file checksums on `opendal::Metadata`

`Metadata::Checksum()` returns a const reference to the new `checksum` member.
When the service reports a full-file checksum, `checksum->algorithm` gives
the algorithm name and `checksum->digest` holds the raw bytes. Otherwise the
member is `std::nullopt`. `ContentMd5()` continues to expose the separate
Content-MD5 string.

```cpp
const auto metadata = op.Stat("file");
if (const auto& checksum = metadata.Checksum()) {
  // Compare checksum->algorithm and checksum->digest with the manifest.
}
```

`checksum` follows `user_metadata`. Existing C++17 positional initializers
keep their meaning. Add a final name to 14-name structured bindings or use
named accessors. Rebuild all C++ objects with matching headers and libraries.
The layout change also affects `DeleteOptions`, `ComposeOptions`,
`ComposeSourceOptions` and `ComposeSource`, which contain `Metadata` by value.

## `opendal::Metadata` gains `content_language` and `user_metadata`

`opendal::Metadata` is now generated from core and gains `content_language`
(`ContentLanguage()`) and `user_metadata` (`UserMetadata()`, a
`std::optional<std::unordered_map<std::string, std::string>>`).

The 12 members that existed before (`type` through `is_deleted`) keep their
names, types, default values, and declaration order, so a C++17 positional
initializer such as `opendal::Metadata meta{opendal::EntryMode::FILE, 42};`
keeps its meaning. New members are appended after `is_deleted` and default to
`std::nullopt`, so a positional initializer of all 12 existing members still
compiles cleanly with `-Wextra -Werror`.

If you previously used 12-name structured bindings, add names for
`content_language`, `user_metadata` and `checksum`, in that order.
