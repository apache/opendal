---
title: Getting started
sidebar_label: Getting started
description: Build the OpenDAL Lua binding, then write, read, and inspect files with a real example.
---

# Getting started

## Prerequisites

Follow the [build steps](./01-overview.md#build-and-install) for Lua 5.2.
Run the examples from `bindings/lua/` so Lua can find `opendal.so`.

## Write and read an S3 object

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For S3-compatible storage such as MinIO, use your provider's keys and set
`provider` and `endpoint` (or `provider` and `region` for regional providers).
For example, add `provider = "minio"` and
`endpoint = "https://minio.example.com"` to the options table. See
[Compatible providers](/services/s3/#compatible-providers).

The URI path sets the operator's root, so `hello.txt` is relative to
`opendal-quickstart/`. Pass only trusted URIs and options to
`opendal.operator.from_uri(uri[, options])`. The optional table overrides
matching query keys case-insensitively. Other query options, including
layers, still apply. Keep credentials out of the URI.

Save this as `quickstart.lua` in `bindings/lua/` and run `lua5.2 quickstart.lua`.

```lua
local opendal = require("opendal")
local op = opendal.operator.from_uri("s3://my-bucket/opendal-quickstart/", {
    region = "us-east-1",
})

local path = "hello.txt"
op:write(path, "Hello, OpenDAL!")
print(op:read(path))
print(op:stat(path):content_length())
```

<details>
<summary>Test without credentials using the built-in <code>memory</code> service</summary>

```lua file=bindings/lua/example/getting-started.lua region=quickstart
```

</details>

## Error handling

All methods raise a Lua error on failure (like `error()`). They do **not**
return an `(result, error)` tuple. Use `pcall` or `xpcall` to catch errors:

```lua
local ok, result = pcall(function() return op:read("missing.txt") end)
if not ok then
    print("error:", result)   -- result holds the error message
end
```

On success, each method returns its value directly:
- `read` → `string`
- `write`, `delete`, `create_dir`, `rename` → nothing (void)
- `stat` → metadata table
- `is_exist` → `bool`
- `content_length` → `number`
- `is_file`, `is_dir` → `bool`

## Use a different service

To store files on disk, change the constructor to
`opendal.operator.new("fs", { root = "/tmp/opendal" })`.
See [Services](/services) for other schemes and configuration keys.

## Available operations

Errors are raised (not returned). Wrap calls in `pcall` when you need to handle failures.

| Method | Signature | Returns on success |
|--------|-----------|---------|
| `op:read(path)` | `(string)` | `string` |
| `op:write(path, bytes)` | `(string, string)` | _(nothing)_ |
| `op:delete(path)` | `(string)` | _(nothing)_ |
| `op:stat(path)` | `(string)` | `metadata` |
| `op:is_exist(path)` | `(string)` | `bool` |
| `op:rename(src, dst)` | `(string, string)` | _(nothing)_ |
| `op:create_dir(path)` | `(string)` | _(nothing)_ |

`metadata` returned by `stat` exposes three methods:

| Method | Returns on success |
|--------|---------|
| `meta:content_length()` | `number` |
| `meta:is_file()` | `bool` |
| `meta:is_dir()` | `bool` |

Paths are relative to the operator's `root`. A trailing `/` denotes a
directory (required for `create_dir`).
