# Apache OpenDAL for Node.js · 0.50.0

Install `opendal` with its optional platform dependency. Use the package
entry point so the Node stream adapters are installed. If loading fails,
check the native package for the target OS, CPU and libc. Copying a local
`node_modules` tree into a different container can select the wrong binary.

## Test a complete operation

Run this as an ES module (`node example.mjs`). Each memory operator owns a
private store. Pass the same operator to all parts of the test.

```javascript
import assert from "node:assert/strict";
import { Operator } from "opendal";

const op = Operator.fromUri("memory://");
await op.write("hello.txt", "Hello");
const data = await op.read("hello.txt");
assert.equal(data.toString("utf8"), "Hello");
assert.equal((await op.stat("hello.txt")).contentLength, BigInt(data.length));
const reader = await op.reader("hello.txt");
const chunks = [];
for await (const chunk of reader.createReadStream()) chunks.push(chunk);
assert.deepEqual(Buffer.concat(chunks), data);
await op.delete("hello.txt");
assert.equal(await op.exists("hello.txt"), false);
```

## Connect and transfer

- Construct the operator synchronously with a trusted URI and a string map,
  for example `Operator.fromUri('s3://my-bucket/reports', { region: 'us-west-2' })`.
  Keep credentials separate. Read `2025.csv` to access `reports/2025.csv`.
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
