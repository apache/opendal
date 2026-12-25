# Apache OpenDAL for Go · v0.2.0

Import `github.com/apache/opendal/bindings/go`. The module and its native
artifact dependencies have different version numbers. Let Go resolve the
companion for your platform. If using an external library build, check the
library and binding compatibility before investigating storage errors.

## Test a complete operation

```go
package main

import (
	"context"
	"errors"
	"fmt"
	"log"

	"github.com/apache/opendal/bindings/go"
)

func main() {
	if err := run(context.Background()); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	op, err := opendal.NewOperatorFromURI("memory://", nil)
	if err != nil {
		return err
	}
	defer op.Close()
	if _, err := op.Write(ctx, "hello.txt", []byte("Hello")); err != nil {
		return err
	}
	data, err := op.Read(ctx, "hello.txt")
	if err != nil {
		return err
	}
	meta, err := op.Stat(ctx, "hello.txt")
	if err != nil {
		return err
	}
	if string(data) != "Hello" || meta.ContentLength() != uint64(len(data)) {
		return fmt.Errorf("unexpected object")
	}
	if err := op.Delete(ctx, "hello.txt"); err != nil {
		return err
	}
	_, err = op.Read(ctx, "hello.txt")
	var storageErr *opendal.Error
	if errors.As(err, &storageErr) && storageErr.Code() == opendal.CodeNotFound {
		return nil
	}
	if err == nil {
		return fmt.Errorf("expected a missing object")
	}
	return err
}
```

Each memory operator starts empty. Pass the same operator into the code
under test. Return errors to the caller so deferred cleanup runs before exit.

## Connect and transfer

- Pass a trusted URI and string options to
  `opendal.NewOperatorFromURI("s3://my-bucket/reports", opendal.OperatorOptions{"region": "us-west-2"})`.
  Supply credentials separately. Use paths relative to `reports/` and check
  `op.Info().GetCapability()` for optional operations.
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
