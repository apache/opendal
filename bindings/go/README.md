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

Use Go 1.26 or newer. The examples use the API planned for Go binding v0.2.0.
To run them from a source checkout, build the matching C library and
[run the guide from source](CONTRIBUTING.md#run-the-guide).

Once v0.2.0 and its companions are published, add the binding to your Go module.

```sh
go get github.com/apache/opendal/bindings/go@v0.2.0
```

On a bundled target, a Go build with `CGO_ENABLED=0` embeds the native library
for that platform. The first operator loads it automatically.
See the [Go platform and native library requirements](https://opendal.apache.org/docs/bindings/go#platforms)
and the [first companion release](https://github.com/apache/opendal/issues/9507).

### Use your own native library

Set `OPENDAL_C_LIB_PATH` to the matching shared library before constructing the
first operator. That path takes priority over a bundled library. Build with
`-tags opendal_external_lib` to omit the embedded payload and its decompressor.
Without a path or a bundle, the system dynamic loader searches for the library
by name. Build custom libraries from the OpenDAL sources matching this Go
binding. Earlier development builds may report the same ABI version but have
different option ownership rules. Restart the process to change the library
or retry a failed load.

## Quickstart

```go
package main

import (
	"context"
	"fmt"
	"log"

	opendal "github.com/apache/opendal/bindings/go"
)

func main() {
	op, err := opendal.NewOperator("memory", nil)
	if err != nil {
		log.Fatal(err)
	}
	defer op.Close()

	ctx := context.Background()

	if _, err := op.Write(ctx, "hello.txt", []byte("Hello, OpenDAL!")); err != nil {
		log.Fatal(err)
	}

	data, err := op.Read(ctx, "hello.txt")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("Read content: %s\n", data)
}
```

## Context Cancellation

All `Operator` I/O methods and non-stdlib handle methods (`Lister.Next`, `Copier.Next`, `Copier.Abort`, `Writer.Close`, `Deleter.Delete`, `Deleter.Flush`, `Deleter.Close`) take `context.Context` as their first parameter. `Reader` and `Writer` keep their standard `io.ReadSeekCloser`, `io.WriterTo`, `io.Writer`, and `io.ReaderFrom` signatures and provide `ReadContext`, `SeekContext`, and `WriteContext` for per-call cancellation.

When a context is cancelled or its deadline expires, the binding signals OpenDAL's native cancel token and waits for the native call to drop its in-flight future before returning an `*opendal.Error` with `CodeCancelled` that unwraps to `context.Canceled` or `context.DeadlineExceeded`. Callers can inspect cancellations with `errors.Is(err, context.Canceled)`, `errors.Is(err, context.DeadlineExceeded)`, or `errors.As(err, &odErr)`.

For the full guide — connecting to real backends, streaming, listing, presigning, retries, and error handling — see the [user guide](https://opendal.apache.org/docs/bindings/go).

## Contributing

This document is for users of the binding. If you want to build the binding from source, run the tests, or run benchmarks, see [CONTRIBUTING.md](CONTRIBUTING.md). Contributions are welcome; please also read the project-wide [contributing guide](https://github.com/apache/opendal/blob/main/CONTRIBUTING.md).

## License and Trademarks

Licensed under the Apache License, Version 2.0: http://www.apache.org/licenses/LICENSE-2.0

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or trademarks of the Apache Software Foundation.
