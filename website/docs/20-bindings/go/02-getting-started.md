---
title: Getting started
sidebar_label: Getting started
description: Run your first OpenDAL program in Go, then point it at a real storage backend.
---

# Getting started

## Your first program

This program writes a file, reads it back, checks its size, and deletes it.
Each call that opens `memory://` creates a fresh store. Reuse the operator
within a test to exercise your storage code without credentials or mocks.

To run it from this checkout, build the C library and use the in-tree example
module. [Run the guide from source](https://github.com/apache/opendal/blob/main/bindings/go/CONTRIBUTING.md#run-the-guide)

On a [bundled platform](./01-overview.md#platforms), save the example below as
`main.go` in your Go module.

In Bash on Linux or macOS, run these commands.

```bash
go get github.com/apache/opendal/bindings/go@v0.2.0
CGO_ENABLED=0 go run .
```

In PowerShell on Windows, set the environment variable before running Go.

```powershell
go get github.com/apache/opendal/bindings/go@v0.2.0
$env:CGO_ENABLED = '0'
go run .
```

```go file=bindings/go/examples/guide/getting_started.go region=quickstart
```

`Write` takes `[]byte` and `Read` returns `[]byte`. Check the error returned by
each operation.

## Point it at a real backend

Replace `memory://` with a trusted S3 URI and configure credentials separately.
The path in the URI puts `hello.txt` under `reports/` in the bucket.

In `run`, change the constructor and keep the error check and cleanup.

```go
op, err := opendal.NewOperatorFromURI("s3://my-bucket/reports?region=us-west-2", nil)
if err != nil {
	return err
}
defer op.Close()
```

The operator needs a library with S3 enabled. Use the bundled library or
build one with the `opendal/services-s3` Cargo feature and set
`OPENDAL_C_LIB_PATH`. See the [configuration and credentials guide](./03-connecting.md).
