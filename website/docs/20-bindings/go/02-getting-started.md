---
title: Getting started
sidebar_label: Getting started
description: Write and read objects in Amazon S3, Cloudflare R2, or Google Cloud Storage with Go.
---

# Getting started

## Amazon S3

Replace `my-bucket` and `us-west-2` with your bucket and its AWS Region.
Use an IAM role on EC2 or set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`
in your environment. For temporary credentials, also set `AWS_SESSION_TOKEN`.

The program writes a uniquely named object under `reports/`, reads it back,
prints its size, and deletes it. Grant `s3:PutObject`, `s3:GetObject`, and
`s3:DeleteObject` on that prefix.

Save this program as `main.go` in your Go module.

```go
package main

import (
	"context"
	"crypto/rand"
	"fmt"
	"log"

	opendal "github.com/apache/opendal/bindings/go"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	op, err := opendal.NewOperatorFromURI("s3://my-bucket/reports?region=us-west-2", nil)
	if err != nil {
		return err
	}
	defer op.Close()

	ctx := context.Background()
	path := rand.Text() + ".txt"

	if _, err := op.Write(ctx, path, []byte("Hello, OpenDAL!")); err != nil {
		return err
	}

	data, err := op.Read(ctx, path)
	if err != nil {
		return err
	}
	fmt.Printf("read %d bytes: %s\n", len(data), data)

	meta, err := op.Stat(ctx, path)
	if err != nil {
		return err
	}
	fmt.Printf("size = %d bytes\n", meta.ContentLength())

	return op.Delete(ctx, path)
}
```

Run it on a [supported platform](./01-overview.md#platforms).

```bash
go get github.com/apache/opendal/bindings/go@v0.2.0
CGO_ENABLED=0 go run main.go
```

In PowerShell, set `$env:CGO_ENABLED = '0'` and run `go run main.go` after
`go get`.

`Write` accepts a byte slice and `Read` returns one. The URI sets the operator's
root to `reports/`, so the program passes just the file name to both methods.

## Cloudflare R2 and S3-compatible storage

For Cloudflare R2, use the [`r2`](/services/r2/) scheme with your Cloudflare
account ID. Replace `ACCOUNT_ID` and `my-bucket`, then set `R2_ACCESS_KEY_ID`
and `R2_SECRET_ACCESS_KEY` to your R2 S3 credentials. Add `"os"` to the imports
and replace the `op, err :=` line in `run`.

```go
op, err := opendal.NewOperator("r2", opendal.OperatorOptions{
	"bucket":            "my-bucket",
	"root":              "/reports/",
	"account_id":        "ACCOUNT_ID",
	"access_key_id":     os.Getenv("R2_ACCESS_KEY_ID"),
	"secret_access_key": os.Getenv("R2_SECRET_ACCESS_KEY"),
})
```

For MinIO, use `s3` with your server's access keys, `endpoint` (for example,
`https://minio.example.com`) and signing `region` (often `us-east-1`). Keep the
bucket name out of the endpoint.

Bindings built with the upcoming Rust 0.61 also support the `provider` option.
See [Compatible providers](/services/s3/#compatible-providers).

## Google Cloud Storage

Use Google Application Default Credentials. For example, set
`GOOGLE_APPLICATION_CREDENTIALS` to the path of a credentials JSON file.
Use a bucket where you can create, read, and delete objects.
Replace the S3 constructor in the original program and keep the error check.

```go
op, err := opendal.NewOperator("gcs", opendal.OperatorOptions{
	"bucket": "my-bucket",
	"root":   "/reports/",
})
```

See [Connecting to your storage](./03-connecting.md) for configuration options
and connection checks.

## Local development and tests

To keep files on disk, replace the constructor with an `fs` operator rooted
at a writable directory.

```go
op, err := opendal.NewOperator("fs", opendal.OperatorOptions{"root": "/tmp/opendal"})
```

For a test without credentials, use `opendal.NewOperatorFromURI("memory://", nil)`.
Each operator has its own store. Reuse it for the whole test.

<details>
<summary>Complete in-memory example</summary>

```go file=bindings/go/examples/guide/getting_started.go region=quickstart
```

</details>
