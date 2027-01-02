# OpenDAL for the Web

`@opendal/web` is a private ESM workspace package for browsers and edge runtimes.
It provides a package registry, a standalone JavaScript Memory adapter and an
optional Rust/Wasm bundle for Memory and browser OPFS. These adapters support
stat, writing a byte array with an explicit budget, streaming reads and file
deletion. The standalone Memory adapter needs no Wasm or network access.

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

## Try browser OPFS

Build from `bindings/web` with the `wasm32-unknown-unknown` Rust target and
`wasm-bindgen-cli` 0.2.130 installed. The CLI must match the Rust dependency.

```sh
pnpm install --frozen-lockfile
pnpm --filter @opendal/web build
pnpm --filter @opendal/wasm-opfs build
```

Serve this directory on localhost or HTTPS with `application/wasm` for Wasm
files. In a browser module, map the package names to their ESM entry points
and keep the generated Wasm file alongside the unmodified wasm-bindgen glue.

```html
<script type="importmap">
{
  "imports": {
    "@opendal/web": "./opendal/dist/index.js",
    "@opendal/wasm-opfs": "./services/opfs/dist/index.js"
  }
}
</script>
<script type="module">
  import { OperatorRegistry } from "@opendal/web";
  import opfs from "@opendal/wasm-opfs";

  const registry = new OperatorRegistry();
  registry.register(opfs);
  const op = await registry.load("opfs://", { root: "example" });
  try {
    await op.write("message", new TextEncoder().encode("hello"), { maxSingleWriteBytes: 5n });
    console.log(await new Response((await op.readStream("message")).stream).text());
  } finally {
    await op[Symbol.asyncDispose]();
  }
</script>
```

OPFS uses the current origin. Operators with the same root share files. Pass
`opfs` or `opfs://` and set `root` as an option. Rust parses configuration,
normalizes paths and applies its default layers. The bridge returns the Rust
error kind, retry status and message with the binding operation name. Rust's
private error context is unavailable. OPFS reads omit optional response
metadata. Use `stat` for file size. Reads pull up to 1 MiB at a time and can
observe concurrent changes across chunks. Consume or cancel each stream.

The write budget still applies to the entire input. Multi-write services
receive sequential slices of at most 8 MiB. The bridge copies bytes across
Wasm memory. A failed later slice makes the write persistent and triggers
abort. Cancelling drops the Rust operation, but cannot revoke a browser
promise already in flight. Treat mutation and commit status as unknown after
cancelling a write or close.

## Wasm traps and browser recovery

Each generated package shares one wasm-bindgen instance across loads.
If a call into Wasm throws a synchronous `WebAssembly.RuntimeError`, the
wrapper reports a permanent `Unexpected` error and stops calling that instance.
Existing operators, stream pulls, writer and deleter closes, and new loads from
that package fail with permanent `Unexpected` errors. Disposal skips Wasm
cleanup. Ordinary service errors and operation cancellation leave the package
usable. A trap during a mutation can leave its outcome unknown.

With `panic = "abort"` and wasm-bindgen 0.2.130, a Rust panic while polling a
future or running a spawned task can escape the original call and leave its
promise pending. The wrapper cannot reliably detect this or recover in place.
In browsers, isolate faults in a dedicated Web Worker. On a crash or
watchdog timeout, terminate the Worker, reject its outstanding requests, and
create a new Worker with a fresh registry and operators. This loses in-memory
state. Check persistent storage before retrying mutations.

## Build a custom browser package

From `bindings/web`, use Node.js 24, the same Rust and wasm-bindgen tools as
for OPFS, and a new or empty output directory.

```sh
pnpm install --frozen-lockfile
pnpm --filter @opendal/web build
./bundle/opendal-web build --services memory,opfs --target browser -o dist/custom
```

Serve the entire output directory as in the OPFS example, keeping the import
map entry for `@opendal/web`. The default export implements `ServicePackage`.
Both services share one fat-LTO Wasm module and the unmodified wasm-bindgen
loader. The package loads the module on first use.

```js
import { OperatorRegistry } from "@opendal/web";
import bundle from "./dist/custom/index.js";

const registry = new OperatorRegistry();
registry.register(bundle);
const op = await registry.load("memory:///example");
try {
  console.log(op.info().root); // /example/
} finally {
  await op[Symbol.asyncDispose]();
}
```

The default target is `browser`. Select `memory`, `opfs` or both once each.
The existing OPFS package uses the same OPFS-only build without optional layers.
Rust Memory supports a configured root and starts empty on each load. It shares
the Wasm bridge's copying and cancellation behavior described above. The Rust
core always includes Memory, but an OPFS-only package rejects Memory loads.
Use separate registries for Rust and standalone JavaScript Memory because
both register the same scheme.

## Build the S3 adapter

Build the private browser package from `bindings/web` after the host setup above.

```sh
pnpm --filter @opendal/wasm-s3 build
```

This runs `opendal-web build --services s3 --target browser` without optional
layers or other services. Serve the output as for OPFS and map
`@opendal/wasm-s3` to `./services/s3/dist/index.js`. The host supplies a
`JsHttpTransport` per adapter. The current `OperatorRegistry.load` supplies a
rejecting HTTP callback, so use the adapter interface directly.

```js
import { Operator } from "@opendal/web";
import s3 from "@opendal/wasm-s3";

async function statObject(uri, options, transport, path) {
  const instance = await s3.instantiate({});
  const adapter = await instance.createAdapter(uri, Object.entries(options), transport);
  const op = new Operator(adapter, instance);
  try {
    return await op.stat(path);
  } finally {
    await op[Symbol.asyncDispose]();
  }
}
```

Rust parses the S3 URI and options and signs requests with reqsign and
RustCrypto. Only pass trusted endpoints and callbacks. The callback receives
signed headers, the request body and an abort signal. It must preserve the
request and response bytes and honor cancellation. No storage request falls
back to global fetch. Use temporary, narrowly scoped credentials and never
embed long-lived keys in browser code. The same write budget applies as for OPFS.

## Select Rust layers

For either target, `--layers` includes the named Rust layer factories in the
same Wasm module. Select `retry`, `timeout` or both once each. Omit the flag to
include neither. Every operator keeps Rust's default layers.

```sh
./bundle/opendal-web build --services memory,opfs --layers retry,timeout -o dist/layered
```

Register `./dist/layered/index.js` in a fresh registry as above. Only the
operator's `layers` option activates
additional layers, in order from inner to outer. Here each attempt gets its
own timeout and Rust retries temporary failures once.

```js
const op = await registry.load("opfs://?layers=timeout,retry", {
  "layer.timeout.timeout": "5s",
  "layer.timeout.io_timeout": "10s",
  "layer.retry.max_times": "1",
});
try {
  console.log(op.info().scheme); // opfs
} finally {
  await op[Symbol.asyncDispose]();
}
```

Rust parses the URI and options. Requesting an omitted layer fails with
`Unsupported`. Well-formed options for inactive layers are ignored. The Web
executor supplies timers for deadlines and retry delays. A timeout cannot
revoke a browser operation already in progress.

## Build Rust Memory for Cloudflare Workers

After the same toolchain and host setup, build into an empty directory.

```sh
./bundle/opendal-web build --services memory --target workers -o dist/workers
```

The Workers target supports only Memory. Configure your bundler to supply the
static `.wasm` import as a compiled `WebAssembly.Module`. The package uses
wasm-bindgen's `initSync` on first load and shares the instance and trap state
within the isolate. A fresh registry cannot recover a trapped instance.

To try the example from `bindings/web`, save this `wrangler.jsonc` there.
This directory has no `@opendal/web` dependency, so the alias points to the
host built by `pnpm --filter @opendal/web build`. Omit `alias` in a separate
application that has `@opendal/web` installed.

```json
{
  "name": "opendal-memory",
  "main": "worker.mjs",
  "compatibility_date": "2026-12-01",
  "alias": { "@opendal/web": "./opendal/dist/index.js" }
}
```

Save the following as `worker.mjs` alongside the configuration. Register the
package globally, load a fresh operator per request and finish or cancel all
I/O before disposing it. Data lives only in that operator.

```js
import { OperatorRegistry } from "@opendal/web";
import bundle from "./dist/workers/index.js";

const registry = new OperatorRegistry();
registry.register(bundle);

export default {
  async fetch() {
    const op = await registry.load("memory://");
    try {
      await op.write("hello", new TextEncoder().encode("hello"), { maxSingleWriteBytes: 5n });
      const { stream } = await op.readStream("hello");
      const text = await new Response(stream).text();
      return new Response(text);
    } finally {
      await op[Symbol.asyncDispose]();
    }
  },
};
```

Run `wrangler deploy --dry-run` from `bindings/web` to check the bundle locally.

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

For OPFS, use a fresh Chromium context with the import map above. From a
module at the directory root run
`await (await import("./services/opfs/tests/browser.mjs")).test()`. The test
uses a random OPFS directory and temporarily intercepts writable stream
calls to exercise failure and cancellation after the first slice.

With the S3 import map above, run
`await (await import("./services/s3/tests/browser.mjs")).test()` in Chromium.
The test intercepts signed requests before network I/O and checks callback
isolation, cancellation and the write budget.

To test custom packages, build the three service selections and the layered
package into fresh directories.

```sh
for services in memory opfs memory,opfs; do
  ./bundle/opendal-web build --services "$services" -o "dist/$services"
done
./bundle/opendal-web build --services memory,opfs --layers retry,timeout -o dist/layered
```

With the same import map, run
`await (await import("./bundle/tests/browser.mjs")).test()` in Chromium.
It loads the generated packages through the registry, checks read and write
behavior against Rust Memory and browser OPFS, and checks that each single-service
module rejects the other service even through the adapter interface. It checks
layer selection and holds one OPFS lookup to exercise timeout and retry while
a sibling lookup completes. It then injects a synchronous trap at the Memory
writer boundary and checks that open
handles and new loads fail. Reload the page before repeating the test.

After building `dist/workers` as above, run `workerd test bundle/tests/workers.capnp`
from `bindings/web`. The local test sends two overlapping requests to one isolate
and checks independent Rust Memory stores, stream cancellation and deletion.

### Browser Worker recovery

Use the browser toolchain above and a fresh `dist/isolated` directory.
Build the Memory package, then generate the test example's Wasm and glue
in that directory only. The example runs the real Memory adapter and a
deliberately panicking Rust future in one Wasm instance. Keep this fixture
out of application bundles.

```sh
./bundle/opendal-web build --services memory -o dist/isolated
cargo build --locked --release --target wasm32-unknown-unknown \
  -p opendal-wasm-service --example worker_panic
wasm-bindgen "${CARGO_TARGET_DIR:-target}/wasm32-unknown-unknown/release/examples/worker_panic.wasm" \
  --target web --out-name opendal --out-dir dist/isolated/pkg
pnpm dlx esbuild@0.25.12 bundle/tests/panic-worker.mjs --bundle --format=esm \
  --alias:@opendal/web=./opendal/dist/index.js --outfile=dist/isolated/pkg/worker.js
```

The Worker needs its own module bundle because it cannot use the page's
import map. Serve `bindings/web` as above. From the directory root in
Chromium, run `await (await import("./bundle/tests/worker-recovery.mjs")).test()`.
The first Worker writes and reads bytes before Rust panics after a successful
stat. The test requires an asynchronous Wasm trap. A timeout fails the test.
It terminates the Worker and verifies that a new Worker can start with an
empty store and complete another write and read.
