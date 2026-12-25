---
title: Connecting to your storage
sidebar_label: Connecting to your storage
description: Build an OpenDAL operator in Go from a service name or URI and configure its credentials.
---

# Connecting to your storage

Use the same Go binding import for every storage service.

```go
import opendal "github.com/apache/opendal/bindings/go"
```

The Go examples in [Services](/services) cover the schemes in the common
companion library. To use another service, or to run from this checkout, build
a matching library with the required service feature. Set
`OPENDAL_C_LIB_PATH` before creating the first operator.
[Build the library from source](https://github.com/apache/opendal/blob/main/bindings/go/CONTRIBUTING.md#run-the-guide)

## Build an operator from a URI

Pass the URI to `NewOperatorFromURI` with an options map or `nil`.
The constructor preserves underscores in paths and query strings.

```go
op, err := opendal.NewOperatorFromURI("memory://", nil)
if err != nil {
	log.Fatal(err)
}
defer op.Close()
```

Use `s3://my-bucket/reports?region=us-west-2` for S3 and `memory://` for tests.
Each call with `memory://` creates a fresh store. Reuse the operator to share
files within a test.

Only pass trusted URIs and options. Extra options override matching query keys
but leave other keys active. Keep secrets out of URIs that may appear in logs.

## Build an operator from a service name {#build-an-operator}

`NewOperator` takes a service name and an `OperatorOptions` map. Use that
service's configuration keys and string values.

```go
op, err := opendal.NewOperator("s3", opendal.OperatorOptions{
	"bucket":   "my-bucket",
	"region":   "us-west-2",
	"endpoint": "https://s3.amazonaws.com",
})
if err != nil {
	log.Fatal(err)
}
defer op.Close()
```

A local filesystem operator roots every path under one directory.

```go
op, err := opendal.NewOperator("fs", opendal.OperatorOptions{
	"root": "/tmp/opendal",
})
```

Call `defer op.Close()` after successful construction to release native resources.

## Credentials

Some services load credentials from their platform's default sources. You can
also pass credentials in `OperatorOptions`. Read them from the environment or a
secret manager. See the service's page for its credential behavior and keys.

```go
op, err := opendal.NewOperator("s3", opendal.OperatorOptions{
	"bucket":            "my-bucket",
	"region":            "us-west-2",
	"access_key_id":     os.Getenv("AWS_ACCESS_KEY_ID"),
	"secret_access_key": os.Getenv("AWS_SECRET_ACCESS_KEY"),
})
```

## Verify the connection

Use `Check` to verify that the operator can reach the configured backend.

```go
if err := op.Check(ctx); err != nil {
	log.Fatalf("operator is not reachable: %v", err)
}
```

## One operator per service and root

An operator maps to one service and one root path. To work with two buckets or
two roots, build two operators and close each when you are done with it.
