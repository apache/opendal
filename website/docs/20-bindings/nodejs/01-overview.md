---
sidebar_label: Node.js
slug: /bindings/nodejs
description: Write and read an S3 object in Node.js, then connect to Cloudflare R2, Google Cloud Storage, or local disk.
---

# Apache OpenDAL™ for Node.js

Read and write objects in Node.js with promises, synchronous methods, or streams.

## Installation

Install OpenDAL from [npm](https://www.npmjs.com/package/opendal).

```shell
npm install opendal
```

The [included services](./03-connecting.md#build-with-additional-services) depend on your platform.

## Amazon S3

Use an existing S3 bucket and replace `my-bucket` and `us-west-2` with its
name and region. OpenDAL automatically loads credentials from
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` (also set `AWS_SESSION_TOKEN`
for temporary credentials) or from an IAM role attached to your EC2 instance.

Choose a prefix where you can write and read objects. The example creates or
overwrites `reports/hello.txt` and prints `Hello from OpenDAL!`.

Save this as `example.mjs` and run `node example.mjs`.

```javascript
import { Operator } from "opendal";

const op = Operator.fromUri("s3://my-bucket/reports?region=us-west-2");
await op.write("hello.txt", "Hello from OpenDAL!");
console.log((await op.read("hello.txt")).toString("utf8"));
```

Pass a string or a `Buffer` to `write`. `read` returns a `Buffer`.

## Cloudflare R2 and other S3-compatible stores

For Cloudflare R2, use the [`r2`](/services/r2/) scheme and replace
`ACCOUNT_ID` and `my-bucket` with your account ID and bucket name. Set
`R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY` to your
[R2 S3 credentials](https://developers.cloudflare.com/r2/api/tokens/).
Replace the operator definition above and keep the same write and read calls.

```javascript
const op = Operator.fromUri("r2://my-bucket/reports", {
  account_id: "ACCOUNT_ID",
  access_key_id: process.env.R2_ACCESS_KEY_ID,
  secret_access_key: process.env.R2_SECRET_ACCESS_KEY,
});
```

For MinIO, use `s3` with your server's access keys, `endpoint` (for example,
`https://minio.example.com`) and signing `region` (often `us-east-1`). Keep the
bucket name out of the endpoint.

Bindings built with the upcoming Rust 0.61 also support the `provider` option.
See [Compatible providers](/services/s3/#compatible-providers).

## Google Cloud Storage

Use [Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials).
For example, set `GOOGLE_APPLICATION_CREDENTIALS` to the path of your
service account JSON file. Replace the operator definition with the following
line and use your GCS bucket name.

```javascript
const op = Operator.fromUri("gcs://my-bucket/reports");
```

## Async and sync {#blocking-vs-async}

Use `await` in request handlers. In a script where blocking the event loop
is acceptable, replace the two I/O calls in `example.mjs` with their
synchronous variants. Presigning is async only.

```javascript
op.writeSync("hello.txt", "Hello from OpenDAL!");
console.log(op.readSync("hello.txt").toString("utf8"));
```

## Local disk and tests

To keep files on disk, replace the S3 operator with one rooted at a
writable directory. Use an absolute path.

```javascript
const op = Operator.fromUri("fs:///tmp/opendal");
```

For a test without credentials, reuse one `memory://` operator.
Each instance has its own store. Run this example as an `.mjs` file.

```javascript file=bindings/nodejs/examples/getting-started.mjs region=quickstart
```

## Next steps

- [Connecting to your storage](./03-connecting.md)
- [Common tasks](./04-tasks.md)
- [Going to production](./05-production.md)

## Reference

- [API reference](https://opendal.apache.org/docs/nodejs/)
- [Upgrade guide](https://github.com/apache/opendal/blob/main/bindings/nodejs/upgrade.md)
- [Source and examples](https://github.com/apache/opendal/tree/main/bindings/nodejs)
