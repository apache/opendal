# Metadata

`Metadata` is an owned, immutable description of a storage entry. It does not
borrow from a response, lister, reader, or operation, so callers may retain it
for any lifetime. Clones may share immutable storage internally. Consuming one
clone through `Metadata::into_builder` and building a modified value does not
change any other clone.

## Construction and access

Callers construct metadata with `MetadataBuilder::file(content_length)`,
`MetadataBuilder::dir()`, or `MetadataBuilder::unknown()`, then finish it with
`MetadataBuilder::build`. Existing metadata can be consumed with
`Metadata::into_builder`; `set_file(content_length)`, `set_dir()`, and
`set_unknown()` change its mode before rebuilding it.

User metadata is exposed through a borrowed `UserMetadata` view. The view
supports lookup, length checks, and iteration without requiring a `HashMap`
allocation. An absent user-metadata map and an explicitly supplied empty map
remain distinguishable.

Rust metadata and finalized operation arguments use compact blocks limited to
`u16::MAX` encoded bytes, including indexes. OpenDAL returns `ConfigInvalid` when
public operation options exceed this bound during conversion.
`MetadataBuilder::build` and infallible raw option constructors and setters panic
if their encoded values exceed the bound. Services and callers should enforce
their own smaller protocol limits before reaching this representation boundary.

## User metadata on write and compose

Supplying a user-metadata map, including an explicitly empty map, requires
`write_with_user_metadata` on write or `compose_with_user_metadata` on compose.
OpenDAL returns `Unsupported` before dispatch if the corresponding effective
capability is absent.

## Presentation headers

Write, compose, and copy with metadata replacement accept HTTP presentation
headers as best-effort metadata. A successful operation produces a file with
the intended bytes. The service can apply the requested header, use its own
default, or leave the field unset. Stat reports the resulting metadata.

To verify a service's default, compare a differing header with the result of
an equivalent operation that omits the option. For example, RSilo 0.4.0
returned `Cache-Control: no-cache` for both writes in such a comparison.
Require an exact round trip when the service promises to persist the field,
as the Memory fixture does for write presentation headers.

Stat and read accept response-header substitutions as best-effort options.
A service can reject a presigned request when adding an override would
invalidate its protocol signature.

## Content language

Content-Language is standard system metadata describing the intended audience's
languages as a language tag or a comma-separated list of tags. A service that
supports setting Content-Language on write stores the value on the object and
returns it on subsequent stat operations. It may also return it on reads when
the response includes it.

## Replacing metadata on copy

Set `CopyOptions::replace_metadata` to `true` to replace the destination's
whole metadata set. The copy applies the supplied user metadata and supported
presentation values. It resets omitted fields to service defaults or leaves
those fields unset. Leave all metadata options unset to clear the copied
metadata. To change one field, also pass any representable fields you want to
carry forward. Copy accepts user metadata, Content-Type, Content-Language,
Content-Disposition, Content-Encoding, and Cache-Control.

Replacement requires `copy_with_replace_metadata`. A supplied `user_metadata`
map, including an empty map, also requires `copy_with_user_metadata`. OpenDAL
returns `Unsupported` before dispatch when the effective capability for a
requested option is absent. Content-Type, Content-Language, Content-Disposition,
Content-Encoding, and Cache-Control have no field-level persistence guarantee.
Use `stat` on the destination after a successful copy to verify any presentation
headers your application needs.

The default `replace_metadata = false` uses the service's ordinary copy
behavior. For example, a single S3 `CopyObject` ordinarily copies the source
metadata, while a multipart copy can use the service defaults. Supplying any
metadata option with replacement disabled returns `ConfigInvalid` before the
same-path check. A same-path copy returns `IsSameFile` when the call sets
neither a source version nor metadata replacement. A same-path copy with
replacement keeps the file's bytes. If the copy also selects a source version,
the destination receives that version's bytes.

A service that advertises a copy metadata capability honors it on every copy
path it uses, including single-request, multipart, and same-path copies.

## Content length

Every file `Metadata` contains the complete object length by construction.
`MetadataBuilder::file(0)` represents an empty file. Directory and unknown
metadata report zero.

Raw services and intermediate layers use `Unknown` while either the entry mode
or its full length is unavailable. They promote that value to `FILE` only at a
boundary that owns an authoritative length:

- stat and read-response parsers construct `FILE` only after obtaining the
  complete object length from the service response.
- list completion promotes an `Unknown` entry to `FILE` only when `stat`
  returns a file with its complete length.
- write completion uses the number of bytes written for replacements. Append
  adapters use the final object offset instead of the number of appended bytes.
- copy completion uses an authoritative service result or successful copy
  progress when the copy protocol provides one. Otherwise, it trusts a
  caller-asserted source length without reading source metadata, or reads source
  metadata before copying when no assertion is present. It does not issue a
  target `stat` and fails when none of these sources can provide an authoritative
  length.

Delete markers that do not carry an object length use a content length of zero.

## Listing metadata completion

For each non-deleted `Unknown` entry it receives, listing metadata completion
calls `stat` on the listed path with the listed version, if present. It passes
through entries with a known mode and delete markers unchanged. If every entry
needs completion, every entry can incur additional I/O. This cost also applies
to glob listings. Glob simulation does not issue `stat` requests to decide
which paths match.

- For a file, completion uses the length from `stat`. For a directory, it sets
  the mode to `DIR` and appends `/` if missing.
- If `stat` returns `Unknown` or fails with `NotFound`, completion keeps the
  entry as listed. A dangling symbolic link can therefore remain `Unknown`.
  Its zero content length does not indicate an empty file.
- Completion propagates other errors. It keeps the entry pending if a
  temporary error occurs or an in-flight completion is cancelled, so a retry
  on the same internal lister processes that entry again. A non-temporary
  error other than `NotFound` clears the pending entry.

## Operation boundary

Public operation options are mutable logical construction values. Before
OpenDAL freezes them into raw `Op*` arguments, it resolves logical conditions
such as `if_not_changed` against the composed service capability. Raw arguments
contain only the primitive conditions that a service must execute and do not
retain the source `Metadata`.

## Historical decisions

- [RFC 8194: Compact metadata and operation arguments](https://github.com/apache/opendal/pull/8194)
- [Tracking issue 8195](https://github.com/apache/opendal/issues/8195)
- [RFC 8431: Copy with metadata](https://github.com/apache/opendal/pull/8431)
