---
sidebar_label: Haskell
slug: /bindings/haskell
description: Build your first OpenDAL program in Haskell — create an operator, read and write, and handle errors.
---

# Apache OpenDAL™ for Haskell

Work with storage in Haskell using `OperatorT` or plain `IO` functions that return `Either`.

<a id="build"></a>

## Build and install

Install GHC, `cabal`, and Rust. Build from source with `cabal`, which compiles
the native library automatically.

```shell
git clone https://github.com/apache/opendal.git
cd opendal/bindings/haskell
cabal build
```

## Write and read an S3 object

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
See [Compatible providers](/services/s3/#compatible-providers).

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

`runOp` executes the `OperatorT` block against the operator and returns
`IO (Either OpenDALError a)`. Inside the block, operations use `MonadOperation`
methods and errors abort the block early.

<details>
<summary>View the complete getting-started executable</summary>

```haskell file=bindings/haskell/examples/GettingStarted.hs region=quickstart
```

</details>

## Using the raw IO API

The following examples use `memory` so you can try the operations offline.
To use S3, pass the configuration above to `newOperatorFromUri`.

Each operation is also available as a standalone `IO` function returning
`Either OpenDALError a`. Use these when you do not want the monad transformer:

```haskell
import OpenDAL

main :: IO ()
main = do
  Right op <- newOperator "memory"

  writeOpRaw op "key1" "value1" >>= \case
    Left err -> putStrLn $ "write failed: " ++ show err
    Right () -> return ()

  readOpRaw op "key1" >>= \case
    Left err    -> putStrLn $ "read failed: " ++ show err
    Right bytes -> print bytes    -- "value1"

  isExistOpRaw op "key1" >>= \case
    Left err        -> putStrLn $ "isExist failed: " ++ show err
    Right doesExist -> print doesExist    -- True
```

## Handling errors

All errors carry an `ErrorCode` and a human-readable message:

```haskell
import OpenDAL

main :: IO ()
main = do
  Right op <- newOperator "memory"
  result <- runOp op $ readOp "does-not-exist"
  case result of
    Left (OpenDALError code msg) -> do
      putStrLn $ "Code: " ++ show code    -- NotFound
      putStrLn $ "Message: " ++ msg
    Right _ -> putStrLn "unexpected success"
```

See the `ErrorCode` type for the complete set of error codes. Common ones include
`NotFound`, `PermissionDenied`, `AlreadyExists`, `Unsupported`, `ConfigInvalid`,
`RateLimited`, `IsADirectory`, `NotADirectory`, `IsSameFile`, `FFIError`, and
`Unexpected`.

## Streaming writes

For writing in chunks, use the `Writer` API instead of `writeOpRaw`:

```haskell
import OpenDAL

main :: IO ()
main = do
  Right op <- newOperator "memory"
  Right writer <- writerOpRaw op "output.bin" defaultWriterOption
  writerWrite writer "chunk one "   -- returns Either OpenDALError ()
  writerWrite writer "chunk two"
  writerClose writer >>= \case      -- returns Either OpenDALError Metadata
    Left err   -> putStrLn $ "close failed: " ++ show err
    Right meta -> print (mContentLength meta)   -- 19
```

Use `appendWriterOption` instead of `defaultWriterOption` to append to an
existing file (service-dependent; `Unsupported` is returned if the backend does
not support it).

## Listing entries

`listOpRaw` returns a `Lister`; pull entries one at a time with `nextLister`
until it returns `Right Nothing`:

```haskell
import OpenDAL

collectAll :: Lister -> IO [String]
collectAll lister = go []
  where
    go acc = nextLister lister >>= \case
      Right (Just path) -> go (path : acc)
      Right Nothing     -> return (reverse acc)
      Left err          -> fail $ "lister error: " ++ show err

main :: IO ()
main = do
  Right op <- newOperator "memory"
  writeOpRaw op "dir/a.txt" "a" >>= print
  writeOpRaw op "dir/b.txt" "b" >>= print
  Right lister <- listOpRaw op "dir/"   -- path must end with /
  paths <- collectAll lister
  mapM_ putStrLn paths
```

`scanOpRaw` works the same way but lists recursively (flat traversal of a
prefix).

## Enable logging

Pass a `co-log` action in `ocLogAction` to see per-request log messages:

```haskell
import Colog (simpleMessageAction)
import OpenDAL

main :: IO ()
main = do
  Right op <- newOperator "memory" { ocLogAction = Just simpleMessageAction }
  writeOpRaw op "k" "v" >>= print
```

## Tests and API documentation

From `bindings/haskell/`, run

```shell
# Run the test suite
cabal test

# Generate Haddock documentation
cabal haddock
```

## Reference

- [Common tasks](./04-tasks.md)
- [Source and examples](https://github.com/apache/opendal/tree/main/bindings/haskell)
