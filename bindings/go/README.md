# Apache OpenDAL™ Go Binding

[![](https://img.shields.io/badge/status-released-blue)](https://pkg.go.dev/github.com/apache/opendal/bindings/go)
[![Go Reference](https://pkg.go.dev/badge/github.com/apache/opendal/bindings/go.svg)](https://pkg.go.dev/github.com/apache/opendal/bindings/go)

opendal-go is a **Native** Go binding for Apache OpenDAL. It is built on top of `opendal-c` without CGO enabled, using [purego](https://github.com/ebitengine/purego) directly (no `libffi` required).

The Go binding uses its own version number. Use that version for Go API
compatibility and a matching C library for the native ABI.

## Useful Links

- [User guide](https://opendal.apache.org/docs/bindings/go)
- [API reference](https://pkg.go.dev/github.com/apache/opendal/bindings/go)
- [Services & configuration](https://opendal.apache.org/services)
- [Upgrade guide](./upgrade.md)

## Installation

Run this command in your Go module with Go 1.26 or newer.

```sh
go get github.com/apache/opendal/bindings/go@v0.2.0
```

The v0.2.0 module depends on five published v0.60.0 companion modules.
On a [supported target](https://opendal.apache.org/docs/bindings/go#platforms),
build with `CGO_ENABLED=0` to embed the native library for your platform.
The first operator loads it automatically.

## Quickstart

Replace `my-bucket` and `us-west-2` with your Amazon S3 bucket and its Region.
Use an IAM role on EC2 or set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`
in your environment. For temporary credentials, also set `AWS_SESSION_TOKEN`.

The program writes a uniquely named object under `reports/`, reads it back,
prints its size, and deletes it. Grant `s3:PutObject`, `s3:GetObject`, and
`s3:DeleteObject` on that prefix.

Save this program as `main.go` and run `CGO_ENABLED=0 go run main.go`.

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

### Cloudflare R2 and S3-compatible storage

For Cloudflare R2, use the `r2` scheme with your Cloudflare account ID. Replace
`ACCOUNT_ID` and `my-bucket`, then set `R2_ACCESS_KEY_ID` and
`R2_SECRET_ACCESS_KEY` to your R2 S3 credentials. Add `"os"` to the imports and
replace the `op, err :=` line in `run`.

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
See [Compatible providers](https://opendal.apache.org/services/s3#compatible-providers).

For offline tests, replace the S3 constructor in the original program with
`opendal.NewOperatorFromURI("memory://", nil)`. Reuse the operator within a test.

## Use your own native library

To [run the guide from source](CONTRIBUTING.md#run-the-guide), build the
matching C library first. This checkout requires C ABI 3. The published
v0.2.0 module and its v0.60.0 companions use ABI 2. Mixing these versions
fails the ABI check before the loader resolves operation symbols.

Set `OPENDAL_C_LIB_PATH` to the matching shared library before constructing the
first operator. That path takes priority over a bundled library. Build with
`-tags opendal_external_lib` to omit the embedded payload and its decompressor.
Without a path or a bundle, the system dynamic loader searches for the library
by name. Build custom libraries from the OpenDAL sources matching this Go
binding. Earlier development builds may report the same ABI version but have
different option ownership rules. Restart the process to change the library
or retry a failed load.

## Context Cancellation

All `Operator` I/O methods and non-stdlib handle methods (`Lister.Next`, `Copier.Next`, `Copier.Abort`, `Writer.Close`, `Deleter.Delete`, `Deleter.Flush`, `Deleter.Close`) take `context.Context` as their first parameter. `Reader` and `Writer` keep their standard `io.ReadSeekCloser`, `io.WriterTo`, `io.Writer`, and `io.ReaderFrom` signatures and provide `ReadContext`, `SeekContext`, and `WriteContext` for per-call cancellation.

When a context is cancelled or its deadline expires, the binding signals OpenDAL's native cancel token and waits for the native call to drop its in-flight future before returning an `*opendal.Error` with `CodeCancelled` that unwraps to `context.Canceled` or `context.DeadlineExceeded`. Callers can inspect cancellations with `errors.Is(err, context.Canceled)`, `errors.Is(err, context.DeadlineExceeded)`, or `errors.As(err, &odErr)`.

For the full guide — connecting to real backends, streaming, listing, presigning, retries, and error handling — see the [user guide](https://opendal.apache.org/docs/bindings/go).

## Contributing

This document is for users of the binding. If you want to build the binding from source, run the tests, or run benchmarks, see [CONTRIBUTING.md](CONTRIBUTING.md). Contributions are welcome; please also read the project-wide [contributing guide](https://github.com/apache/opendal/blob/main/CONTRIBUTING.md).

## License and Trademarks

Licensed under the Apache License, Version 2.0: http://www.apache.org/licenses/LICENSE-2.0

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or trademarks of the Apache Software Foundation.
