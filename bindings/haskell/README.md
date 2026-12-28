# Apache OpenDAL™ Haskell Binding (WIP)

[![](https://img.shields.io/badge/status-unreleased-red)](https://opendal.apache.org/docs/bindings/haskell)

We release the OpenDAL Haskell binding independently of the
[`opendal` crate](https://crates.io/crates/opendal) (Rust core). For updates
and compatibility, use the Haskell binding version instead of the `opendal`
crate version.

Access S3, GCS, Azure Blob, the local filesystem, and other services from
Haskell through a single, consistent API backed by the OpenDAL Rust core.

## Useful Links

- **User guide**: https://opendal.apache.org/docs/bindings/haskell
- **Services & configuration**: https://opendal.apache.org/services
- **Source**: [`bindings/haskell/`](https://github.com/apache/opendal/tree/main/bindings/haskell)

## Build

Requires a working Rust toolchain (`cargo`) in addition to GHC and `cabal`.
The custom build step compiles the Rust FFI library automatically.
The tagged CI source tarball pins the matching Rust core on crates.io.
Building from that tarball requires the pinned Rust core version to be available.

```bash
cabal build
```

## Quickstart with S3

From `bindings/haskell/`, run the bundled example with a trusted S3 URI.
Replace `my-bucket` and `us-east-1` with your test bucket and region. Choose
an unused prefix. **The example overwrites and then deletes
`opendal-quickstart/hello.txt`.**

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

```shell
cabal run exe:getting-started -- 's3://my-bucket/opendal-quickstart/?region=us-east-1'
```

For MinIO, use your server's keys and signing region and append
`&endpoint=https://minio.example.com` inside the quotes.
Bindings built with the upcoming Rust 0.61 also support the `provider` option.
See [Compatible providers](https://opendal.apache.org/services/s3#compatible-providers).

Run `cabal run exe:getting-started` without arguments to try it offline
with the memory service.

With `OverloadedStrings`, pass a URI literal to `newOperatorFromUri`. It uses
the same `OperatorConfig` record as `newOperator`, including `ocLogAction`.

```haskell
{-# LANGUAGE OverloadedStrings #-}

import qualified Data.HashMap.Strict as HashMap
import OpenDAL

main :: IO ()
main = do
  let config = "s3://my-bucket/opendal-quickstart/" {ocConfig = HashMap.singleton "region" "us-east-1"}
  op <- newOperatorFromUri config >>= either (fail . show) pure
  result <- runOp op $ do
    writeOp "hello.txt" "Hello, OpenDAL!"
    bytes <- readOp "hello.txt"
    deleteOp "hello.txt"
    pure bytes
  either (fail . show) print result
```

Use only trusted URIs and options. `ocConfig` overrides matching query keys
ignoring ASCII case, even for empty values. Other query options still apply,
including context and layer settings. Keep credentials out of the URI.

See the [user guide](https://opendal.apache.org/docs/bindings/haskell) for a
full walkthrough, including real backends, error handling, streaming writes, and
directory listing.

## Contributing

Run the test suite:

```bash
cabal test
```

Generate Haddock documentation:

```bash
cabal haddock
# cabal haddock --open   (cabal >= 3.8)
```

See [`CONTRIBUTING.md`](CONTRIBUTING.md) for how to build, test, and submit
changes.

## License and Trademarks

Licensed under the Apache License, Version 2.0: http://www.apache.org/licenses/LICENSE-2.0

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or trademarks of the Apache Software Foundation.
