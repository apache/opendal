---
title: Getting started
sidebar_label: Getting started
description: Run your first OpenDAL program in Go, then point it at a real storage backend.
---

# Getting started

## Your first program

This program builds an operator, writes a file, reads it back, inspects its
metadata, and deletes it. The memory service needs no credentials.

To run it from this checkout, build the C library and use the in-tree example
module. [Run the guide from source](https://github.com/apache/opendal/blob/main/bindings/go/CONTRIBUTING.md#run-the-guide)

Once v0.2.0 and its companions are available, save the example below as
`main.go` in your Go module on a [bundled platform](./01-overview.md#platforms).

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

To use S3, pass its scheme and your configuration to `NewOperator`. The same
operator methods work with either service.

```go
op, err := opendal.NewOperator("s3", opendal.OperatorOptions{
	"bucket": "my-bucket",
	"region": "us-west-2",
})
if err != nil {
	log.Fatal(err)
}
defer op.Close()

ctx := context.Background()
if _, err := op.Write(ctx, "hello.txt", []byte("Hello from S3!")); err != nil {
	log.Fatal(err)
}
```

The operator needs a library with S3 enabled. Use the bundled library after
publication or build one with the `opendal/services-s3` Cargo feature and set
`OPENDAL_C_LIB_PATH`. See the [configuration and credentials guide](./03-connecting.md).
