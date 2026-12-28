# Upgrade Guide

## Unreleased

### Breaking Changes

#### Consolidate S3 providers

Use the `s3` scheme with `"provider"` in place of removed S3-compatible schemes
such as `minio` or `wasabi`. `r2`, `oci`, and `supabase` retain their own
schemes and are enabled automatically with `services-s3`. See the
[provider migration table](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#consolidate-s3-providers-in-061)
for the complete mapping.

#### Removal of unused low-level OCaml types

The binding removes `Opendal_core.Seek_from.seek_from` and
`Opendal_core.Operator.presigned_request`. No OCaml operation accepts or
returns either type. Code that only calls existing operations needs no changes.

Remove references to these types from your signatures and annotations. If you
use `Start`, `End`, or `Current` to represent offsets in your own code, define
those variants locally with an `int64` payload each.

#### Recursive deletion

Replace `Operator.remove_all op path` with `Operator.delete ~recursive:true op path`.
`Operator.delete op path` still deletes only the specified path. Low-level callers of
`Opendal_core.Operator.blocking_delete` must pass a final boolean argument.
Use `true` to replace `blocking_remove_all` and `false` for a single path.

Recursive deletion of `"a"` now removes the exact entry and the `"a/"` tree.
Use `"a/"` to keep a coexisting file `"a"`. Both forms preserve `"ab/"`.
Clearing `"/"` requires list access and preserves the configured root.

For literal prefix cleanup, use `Operator.list` to collect matching paths,
descending into each child directory and skipping its self-entry.
Delete files first, then directories deepest first, waiting for each level to
finish. Skip the root and pass paths without version IDs to avoid permanently
deleting specific versions.

#### Native IPMFS service removal

The OCaml binding drops the `ipmfs` scheme for Kubo's mutable file system.
See the [IPFS and IPMFS migration guide](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md#native-ipfs-and-ipmfs-service-removal).

#### Capabilities and storage hints

Use `Operator.Hints.shared (Operator.OperatorInfo.hints (Operator.info op))`
in place of `Operator.Capability.shared` on the capability snapshot. The
`Hints` module also exposes `file_and_dir_coexist` and `dir_stat`.

Size limits remain `int64 option`. A present limit is an unsigned 64-bit
value. Use operations such as `Int64.unsigned_compare` when processing it.
Services may ignore best-effort options such as presentation headers and
page-size hints. Their capability predicates have been removed.

#### `Operator.Metadata` gains accessors and the `entry_mode` type

`Operator.Metadata` is now generated from core. It keeps every existing
accessor with the same name and type, and adds:

- `type entry_mode = File | Dir | Unknown` and `mode : metadata -> entry_mode`.
- `is_current : metadata -> bool option` and `is_deleted : metadata -> bool`.
- `cache_control`, `content_encoding`, `content_language`, and `version`, all
  `metadata -> string option`.
- `user_metadata : metadata -> (string * string) list option`.

Code that only calls `Operator.Metadata.*` keeps compiling. The new items break
code that must provide the whole signature or that opens the module:

- A module ascribed to `module type of Opendal.Operator.Metadata`, such as a
  mock or a functor argument, no longer matches, because it lacks the new
  accessors and `entry_mode`.
- A wrapper ascribed to `module type of Opendal.Operator` that defines its own
  `Metadata` module from scratch no longer matches, for the same reason.
- After `open Opendal.Operator.Metadata`, the new names (`mode`, `version`,
  `is_current`, `is_deleted`, `cache_control`, `content_encoding`,
  `content_language`, `user_metadata`) and constructors (`File`, `Dir`,
  `Unknown`) shadow earlier definitions with the same names.

**Migration:**

Include the generated module and override only the accessors you replace:

```ocaml
module Mock_metadata : module type of Opendal.Operator.Metadata = struct
  include Opendal.Operator.Metadata

  let is_file _ = true
end
```

Instead of opening `Opendal.Operator.Metadata`, qualify the accessors, for
example `Opendal.Operator.Metadata.is_file meta`, or rename your own
definitions that clash with the new names.
