---
title: Getting started
sidebar_label: Getting started
description: Build your first OpenDAL program in Haskell — create an operator, read and write, and handle errors.
---

# Getting started

## Build and install

The binding is not yet published to Hackage. Clone the repository and work from
`bindings/haskell/`:

```shell
git clone https://github.com/apache/opendal.git
cd opendal/bindings/haskell
cabal build
```

A working Rust toolchain (`cargo`) is required alongside GHC and `cabal`; the
custom build step compiles the Rust FFI library automatically.

## Write and read an S3 object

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

`OverloadedStrings` lets you specify the service as a string literal.
`ocConfig` holds the [service options](/services).

`runOp` executes the `OperatorT` block against the operator and returns
`IO (Either OpenDALError a)`. Inside the block, operations use `MonadOperation`
methods and errors abort the block early.

<details>
<summary>Test without credentials using the built-in <code>memory</code> service</summary>

```haskell file=bindings/haskell/examples/GettingStarted.hs region=quickstart
```

</details>

## Using the raw IO API

The following examples use `memory` so you can try the operations offline.
To use S3, pass the configuration above to `newOperator`.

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
