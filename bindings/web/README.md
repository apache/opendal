# OpenDAL for the Web

`@opendal/web` is a private ESM workspace package for browsers and edge runtimes.
This first slice includes a package registry and a standalone JavaScript Memory
adapter. It needs no Wasm module or network access. It supports file stat,
single writes, streaming reads and idempotent file deletion. It has no HTTP
transport, Rust service packages, layers, directory operations or multipart writes yet.

## Try Memory

From `bindings/web`, run `pnpm install --frozen-lockfile` and
`pnpm --filter @opendal/web build`. Import the workspace package in a bundled
application, or import `./opendal/dist/index.js` from a browser module served
from this directory.

```js
import { memory, OperatorRegistry } from "@opendal/web";

const registry = new OperatorRegistry();
registry.register(memory);

const op = await registry.load("memory://");
try {
  await op.write("hello", new TextEncoder().encode("hello world"), {
    maxSingleWriteBytes: 1024n,
  });
  const { stream } = await op.readStream("hello", {
    range: { kind: "suffix", length: 5n },
  });
  console.log(await new Response(stream).text()); // world
  await op.delete("hello");
} finally {
  await op[Symbol.asyncDispose]();
}
```

Each load gets its own empty store. Memory accepts `memory`, `memory://` or
`memory:///` without options. It collapses repeated separators and `.` components
and treats `..` as a literal key component. File paths cannot end in `/`.
Writes require an explicit byte budget and commit on successful close. Leave
input bytes unchanged until the write settles. Reads snapshot the object at
open time and return independent byte chunks. Lengths and offsets use `bigint`.
A forward range with an explicit size requires exactly that many bytes. An end
beyond the unsigned 64-bit limit fails with `RangeNotSatisfied` before opening
the stream. Consume the stream to completion to detect `Unexpected` on early
EOF. Omit the size to read through EOF. A nonempty suffix requires suffix
support from both the adapter and its reader. A zero-length suffix opens no
stream on the service. When the response includes file metadata, the stream
must deliver the smaller of the suffix length and the full object length.
Without that metadata, a suffix may end early but cannot exceed the request.

Pass `signal` in the operation options to cancel one operation. Aborting after
`readStream` resolves errors its active stream with the signal's reason.
Cancelling the stream also releases its listener. Neither action cancels sibling
streams. Finish operations before disposing the operator.

## Register trusted packages

`register(pkg)` and `registerLoader(schemes, asyncLoader)` reserve all aliases
atomically. Use `{ override: true }` as the final argument to replace mappings
for future loads. Existing operators retain their instances. Packages must
implement the current file-operation subset of `ServiceAdapter` and declare ABI
`0.1`. Lazy loaders return a `ServicePackage` with exactly the declared schemes.
Concurrent loads share one import. Failed imports can be retried.

The registry looks up the ASCII scheme and forwards the original URI and option
pairs to the adapter. Keep only packages and the registry in Worker global scope.
Load and dispose operators inside each request. Loaders must not capture request
resources. HTTP callbacks currently reject with `Unsupported`.

## Test

Run `pnpm --filter @opendal/web test` to compile and test the public entry point.
`opendal/tests/conformance.mjs` also runs directly as an ES module in browsers
and workerd. Call `await conformance(memoryRegistry())` from the test host.
