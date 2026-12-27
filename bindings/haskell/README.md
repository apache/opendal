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

In a fresh checkout, put the S3 example below in `bindings/haskell/examples/GettingStarted.hs`
in place of the bundled example. From `bindings/haskell/`, run

```shell
cabal run getting-started
```

Replace `my-bucket` and `us-east-1` with the name and region of a test bucket
where you can write and read objects. This example overwrites
`opendal-quickstart/hello.txt` if it already exists.

OpenDAL reads `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` from the
environment. For temporary AWS credentials, also set `AWS_SESSION_TOKEN`.

For S3-compatible storage such as MinIO, use your provider's keys, region,
and S3 API URL. For example, add
`("endpoint", "https://minio.example.com")` to the list passed to `HashMap.fromList`.

```haskell
{-# LANGUAGE OverloadedStrings #-}

import qualified Data.HashMap.Strict as HashMap
import OpenDAL

main :: IO ()
main = do
  let config = "s3" { ocConfig = HashMap.fromList
        [ ("bucket", "my-bucket"), ("region", "us-east-1") ] }
      path = "opendal-quickstart/hello.txt"
  op <- newOperator config >>= either (fail . show) pure
  result <- runOp op $ do
    writeOp path "Hello, OpenDAL!"
    readOp path
  either (fail . show) print result
```

For tests without credentials, use `newOperator "memory"`.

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
