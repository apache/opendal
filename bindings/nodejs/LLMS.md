# Apache OpenDAL for Node.js · 0.50.0

Run `npm install opendal` with optional dependencies enabled. Import from
`opendal` to install the Node stream adapters.

## Connect to Amazon S3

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

If loading fails, check the native package for the target OS, CPU and libc.
Copying a local `node_modules` tree into a different container can select
the wrong binary.

## Connect to Cloudflare R2

Set `R2_ACCESS_KEY_ID` and `R2_SECRET_ACCESS_KEY` to your R2 access keys.
Replace the operator definition in the S3 example with the following,
using your account ID and bucket name. Only use trusted endpoints.
Keep credentials out of the URI.

```javascript
const op = Operator.fromUri("s3://my-bucket/reports", {
  region: "auto",
  endpoint: "https://ACCOUNT_ID.r2.cloudflarestorage.com",
  access_key_id: process.env.R2_ACCESS_KEY_ID,
  secret_access_key: process.env.R2_SECRET_ACCESS_KEY,
});
```

## Transfer data

- Construct the operator synchronously with a URI and a string map.
  Check `op.capability()` before using optional operations.
- Await I/O. Whole reads return a `Buffer`. A range looks like
  `await op.read(path, { offset: 0n, size: 1024n })`. Metadata length can be
  `null`. Convert a known `bigint` to a decimal string before JSON encoding
  to preserve precision.
- For large downloads process each chunk immediately. For uploads use
  `const writer = await op.writer(path)` and
  `await pipeline(source, writer.createWriteStream())` with `pipeline` from
  `node:stream/promises`. Handle rejection even if the stream emitted
  `close`. A failed upload may leave partial data.
- `await op.list('daily/')` collects entries. Use `entry.path()` directly.
  For large listings await `op.lister('daily/')` and consume incrementally.
- Handle rejected promises at the operation that can recover. This source
  tree exports `isOpenDALError` and `ErrorKind`. When both are available,
  check `isOpenDALError(err) && err.kind === ErrorKind.NotFound` for a
  missing key and rethrow unrelated failures. The published 0.50.0 entry
  point lacks these helpers. Use `exists` for an explicit existence query
  there and propagate read failures. An object can change between calls.

For isolated tests, use `memory://` without credentials. Reuse the same
operator within a test because each new connection has its own store.
