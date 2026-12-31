---
sidebar_label: Go
slug: /bindings/go
description: Write and read objects in Amazon S3, Cloudflare R2, or Google Cloud Storage with Go.
---

# Apache OpenDAL™ for Go

Access object storage and local files from Go 1.26 or later without CGO or `libffi`.

## Installation

Add the binding to your Go module.

```shell
go get github.com/apache/opendal/bindings/go@v0.2.0
```

On supported targets, `CGO_ENABLED=0 go build` embeds the matching native
library. The first operator opens it automatically, so the application needs
no separate OpenDAL library installation.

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

Run it on a [supported platform](#platforms).

```bash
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

## Platforms

The Go executable and the native library each have platform requirements.

| Bundled target | Go 1.26 executable | OpenDAL C library |
| --- | --- | --- |
| Linux amd64 and arm64 | glibc dynamic loader, including with `CGO_ENABLED=0` | glibc 2.28 or newer |
| macOS arm64 | macOS 12 or newer | macOS 11 or newer |
| Windows amd64 and arm64 | [Go's Windows system requirements](https://go.dev/wiki/MinimumRequirements#windows) | Windows DLL for the selected architecture |

On Linux, use a system or container image with glibc and its dynamic loader.
Musl-only Alpine and static distroless images lack the required loader.

On macOS, a host with Hardened Runtime and library validation can load a
compatible dylib signed with the same Team ID. Supply it through
`OPENDAL_C_LIB_PATH`, or configure the host to disable library validation.

A normal build selects one platform's companion. Both `go mod tidy` and
`go mod vendor` resolve all five. Vendoring includes about 70 MiB of compressed
native libraries across those platforms, in addition to the Go sources and
license files. [Measured companion libraries](https://github.com/apache/opendal/issues/9508#issuecomment-7343458835)

### Custom native libraries

Go v0.2.0 uses C ABI 2. The current source checkout requires C ABI 3.
When building from source, use the Go binding and C library from the same
checkout. The [source build instructions](https://github.com/apache/opendal/blob/main/bindings/go/CONTRIBUTING.md#run-the-guide) run the guide with that library.

Set `OPENDAL_C_LIB_PATH` to a matching shared library to use it ahead of any
bundle. Build with `-tags opendal_external_lib` to leave the companion payload
and decompressor out of the executable. When neither a bundle nor an override
is present, the system dynamic loader searches for `libopendal_c.so` on Linux,
`libopendal_c.dylib` on macOS, or `opendal_c.dll` on Windows.

Set the override before creating an operator. Restart the process to select a
new library or retry a failed load. For bundled builds, `OPENDAL_CACHE_DIR`
can place the extracted library on a filesystem that allows it to be loaded.

## Next steps

- [Connecting to your storage](./03-connecting.md)
- [Common tasks](./04-tasks.md)
- [Going to production](./05-production.md)

## Reference

- [API reference](https://pkg.go.dev/github.com/apache/opendal/bindings/go)
- [Upgrade guide](https://github.com/apache/opendal/blob/main/bindings/go/upgrade.md)
- [Source and examples](https://github.com/apache/opendal/tree/main/bindings/go)
