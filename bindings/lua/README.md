# Apache OpenDAL™ Lua Binding (WIP)

[![status: unreleased](https://img.shields.io/badge/status-unreleased-red)](https://opendal.apache.org/docs/bindings/lua)

A Lua binding for [Apache OpenDAL](https://opendal.apache.org/): access the
local filesystem, in-memory storage, S3, and other services through one API.

We release the OpenDAL Lua binding independently of the
[`opendal` crate](https://crates.io/crates/opendal) (Rust core). For updates
and compatibility, use the Lua binding version instead of the `opendal` crate
version.

## Useful Links

- **User guide**: https://opendal.apache.org/docs/bindings/lua
- **Services & configuration**: https://opendal.apache.org/services/
- **Source**: https://github.com/apache/opendal/tree/main/bindings/lua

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

## Quickstart with S3

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For S3-compatible storage such as MinIO, use your provider's keys and set
`provider` and `endpoint` (or `provider` and `region` for regional providers).
For example, add `provider = "minio"` and
`endpoint = "https://minio.example.com"` to the options table. See
[Compatible providers](https://opendal.apache.org/services/s3#compatible-providers).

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

Use `pcall` to catch errors from the constructor or storage operations.
For tests without credentials, use `opendal.operator.new("memory", {})`.
To try the local filesystem, run `lua5.2 example/fs.lua` from `bindings/lua/`.

For more examples and full API documentation, see the
[User guide](https://opendal.apache.org/docs/bindings/lua).

## Contributing

Contributions are welcome. Run tests with
[busted](https://lunarmodules.github.io/busted/):

```bash
busted -o gtest test/opendal_test.lua
```

## License and Trademarks

Licensed under the Apache License, Version 2.0: http://www.apache.org/licenses/LICENSE-2.0

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or
trademarks of the Apache Software Foundation.
