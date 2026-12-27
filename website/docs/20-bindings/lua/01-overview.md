---
title: Lua
sidebar_label: Overview
slug: /bindings/lua
description: The OpenDAL Lua binding — experimental status, what it supports, how to build it, and where to go next.
---

# Apache OpenDAL™ Lua Binding

A Lua binding for OpenDAL: access the local filesystem, in-memory storage, S3,
and [other services](/services) through one API, backed by the Rust core.

New to the model behind the API? Read [Concepts](../../03-concepts.mdx) first —
the shared storage semantics and path and operation concepts every binding
expresses through its own native API.

:::warning Experimental / WIP
This binding is experimental. APIs may change without notice.
:::

## Status

There is no official Apache release yet. The binding
version is independent of the Rust core version.

## Capabilities

- **Blocking API** — all operations are synchronous from Lua's perspective.
- **String-based I/O** — `write` takes a Lua string; `read` returns a Lua string.
- **Core operations** — `read`, `write`, `delete`, `stat`, `rename`,
  `create_dir`, `is_exist`.
- **Metadata** — `content_length`, `is_file`, `is_dir` from `stat` results.
- **Services** include `fs`, `memory`, S3, and GCS. See the service features in
  [Cargo.toml](https://github.com/apache/opendal/blob/main/bindings/lua/Cargo.toml).

Not yet available: async API, listing, streaming, presigned URLs, layers.

## Build and install

[LuaRocks lists opendal 0.1.0-1](https://luarocks.org/modules/opendal/opendal),
but its rockspec points to `apache/incubator-opendal` and expects `../../target`.
It does not describe the current checkout or an official Apache release.

Use Rust and Lua 5.2. On Linux, build from the repository root and load
the module locally without changing the system installation.

```shell
cd bindings/lua
cargo build --package opendal-lua
cp target/debug/libopendal_lua.so opendal.so
lua5.2 -e 'require("opendal")'
```

## Useful Links

- **User guide**: [opendal.apache.org/docs/bindings/lua](https://opendal.apache.org/docs/bindings/lua)
- **Services & configuration**: [/services](/services)
- **Source & examples**: [`bindings/lua/`](https://github.com/apache/opendal/tree/main/bindings/lua)

## Next steps

1. [Getting started](./02-getting-started.md) — create an operator, write, read,
   and inspect metadata.
