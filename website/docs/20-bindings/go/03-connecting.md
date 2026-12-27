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

## Build an operator from a URI

This operator reads `2025.csv` from `s3://my-bucket/reports/2025.csv`.
As in [Getting started](./02-getting-started.md), return errors from `run`
so that deferred cleanup runs before the program exits.

```go
op, err := opendal.NewOperatorFromURI("s3://my-bucket/reports?region=us-west-2", nil)
if err != nil {
	return err
}
defer op.Close()

data, err := op.Read(context.Background(), "2025.csv")
if err != nil {
	return err
}
fmt.Println(string(data))
```

Pass an `OperatorOptions` map instead of `nil` to override matching query keys.
Other keys stay active. Use trusted URIs and options and keep secrets out of
URIs that may appear in logs.

## Build an operator from a service name {#build-an-operator}

`NewOperator` takes a service name and a map of string options. Here is the
same bucket and prefix using the AWS credential chain.

```go
op, err := opendal.NewOperator("s3", opendal.OperatorOptions{
	"bucket": "my-bucket",
	"region": "us-west-2",
	"root":   "/reports/",
})
if err != nil {
	return err
}
defer op.Close()
```

Use a separate operator for each bucket or root. Reuse it across requests
and close it once all operations have finished.

## Credentials

S3 can use an EC2 instance role or `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY` from the environment. Include `AWS_SESSION_TOKEN`
for temporary credentials. For an S3-compatible service, set `endpoint` and
`region` and supply that service's `access_key_id` and `secret_access_key`.
See the [R2 example](./02-getting-started.md#cloudflare-r2-and-s3-compatible-storage).

For Google Cloud Storage, use Application Default Credentials or pass the
path to a credentials file explicitly.

```go
op, err := opendal.NewOperator("gcs", opendal.OperatorOptions{
	"bucket":          "my-bucket",
	"credential_path": "/path/to/credentials.json",
})
```

## Verify the connection

`Check` takes a `context.Context` and lists the operator root. On Amazon S3,
this requires `s3:ListBucket` on the bucket. If you only need to write,
read, stat, and delete an object, run the [getting started example](./02-getting-started.md)
to verify those operations without granting `s3:ListBucket`.

```go
if err := op.Check(ctx); err != nil {
	return fmt.Errorf("check storage: %w", err)
}
```

## Service availability

The Go examples in [Services](/services) cover the common companion library.
For other services or a source checkout, [build a matching library](https://github.com/apache/opendal/blob/main/bindings/go/CONTRIBUTING.md#run-the-guide)
with the required feature and set `OPENDAL_C_LIB_PATH` before creating the
first operator.

## Local development and tests

Use `opendal.NewOperator("fs", opendal.OperatorOptions{"root": "/tmp/opendal"})`
to store files on disk. For isolated tests, use
`opendal.NewOperatorFromURI("memory://", nil)` and share the operator within
each test.
