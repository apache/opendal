# Apache OpenDAL for Go · v0.2.0

## Connect to Amazon S3

Use the `github.com/apache/opendal/bindings/go` version selected by your
module. Save the example as `main.go` and run `CGO_ENABLED=0 go run main.go`.

Replace `my-bucket` and `us-west-2` with your bucket and its AWS Region.
Use an IAM role on EC2 or set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`
in your environment. For temporary credentials, also set `AWS_SESSION_TOKEN`.

The program writes a uniquely named object under `reports/`, reads it back,
prints its size, and deletes it. Grant `s3:PutObject`, `s3:GetObject`, and
`s3:DeleteObject` on that prefix.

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

Pass only trusted URIs to `NewOperatorFromURI`. Keep credentials out of the URI.
For S3-compatible storage, pass `endpoint` and the provider's signing region
in `opendal.OperatorOptions` and use the provider's credentials.

For tests, use `opendal.NewOperatorFromURI("memory://", nil)` and reuse the
operator for the whole test. Go resolves the native companion for your
platform. If you set `OPENDAL_C_LIB_PATH`, use a native library built for
the C ABI required by this binding.

## Transfer data

- Use `errors.As` to inspect an `*opendal.Error`. Only treat
  `opendal.CodeNotFound` as a missing object. Propagate other errors.
- Use paths relative to the operator root. Check `op.Info().GetCapability()`
  for optional operations.
- Pass the caller's context to I/O. For a range, add
  `opendal.ReadWithRange(0, 1024)` to `op.Read(ctx, path, ...)`. For large
  files open `op.Reader(ctx, path)` and close it after use. Process the bytes
  returned by `ReadContext` even when it also reports an error.
- Copy an `io.Reader` into a writer from `op.Writer(ctx, path)` with `io.Copy`.
  On success check both returns from `w.Close(ctx)`. On copy failure call
  `w.Abort(cleanupCtx)` with a still-active context. An unconditional deferred
  close could commit partial data.
- `op.List(ctx, "daily/")` returns a lister and an error. Close the lister,
  iterate with `Next(ctx)` and `Entry()` and check `Error()` after the loop.
