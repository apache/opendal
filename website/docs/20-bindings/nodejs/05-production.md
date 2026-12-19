---
title: Going to production
sidebar_label: Going to production
description: Make OpenDAL robust in Node.js — retries, timeouts, throttling, concurrency limits, error handling, and observability.
---

# Going to production

The basics read and write data. Production code also has to survive transient
failures, bound its resource use, observe what happens, and react to errors.
OpenDAL handles the first three with **layers** and gives you **capability
checks** for the rest.

## Layers

A layer wraps an operator to add cross-cutting behavior without touching your
storage code. Construct a layer, configure it, then apply it with
`op.layer(layer.build())`, which returns an operator with the layer applied:

```javascript
import { Operator, RetryLayer } from "opendal";

const retry = new RetryLayer();
retry.maxTimes = 3;
retry.jitter = true;

// layer() returns a NEW operator; capture it. It does not mutate in place.
const op = new Operator("s3", { bucket: "my-bucket", region: "us-east-1" })
  .layer(retry.build());
```

The Node.js binding exposes these layers:

| Layer | What it does |
|-------|--------------|
| `RetryLayer` | Retries temporary failures with exponential backoff (`maxTimes`, `jitter`, `factor`, `minDelay`, `maxDelay`). |
| `TimeoutLayer` | Bounds slow operations (`timeout` for non-IO ops, `ioTimeout` for IO ops; both in ms). |
| `ConcurrentLimitLayer` | Caps concurrent operations (`new ConcurrentLimitLayer(permits)`, plus `httpPermits`). |
| `ThrottleLayer` | Rate-limits bandwidth (`new ThrottleLayer(bandwidth, burst)`). |
| `LoggingLayer` | Emits structured logs through Rust's `log` facade (requires a Rust `log` backend; not installed by the Node.js binding). |

## Combining layers

Apply layers one after another. Each `layer()` call wraps the previous stack,
so the last layer applied is the outermost. Applying `TimeoutLayer` before
`RetryLayer` sets a deadline per attempt so `RetryLayer` can retry timed-out
attempts, and adding `ConcurrentLimitLayer` on the outside bounds total
concurrent operations:

```javascript
import {
  ConcurrentLimitLayer,
  Operator,
  RetryLayer,
  TimeoutLayer,
} from "opendal";

const timeout = new TimeoutLayer();
timeout.timeout = 30000;    // 30s for non-IO ops (ms)
timeout.ioTimeout = 10000;  // 10s for IO ops (ms)

const retry = new RetryLayer();
retry.maxTimes = 3;
retry.jitter = true;

const limit = new ConcurrentLimitLayer(1024);

// Each layer() returns a new operator; chain them. The last applied is the
// outermost, so concurrent limit wraps retry wraps timeout.
const op = new Operator("s3", { bucket: "my-bucket", region: "us-east-1" })
  .layer(timeout.build())
  .layer(retry.build())
  .layer(limit.build());
```

## Trust a private certificate authority

Set `NODE_EXTRA_CA_CERTS` to the path of a PEM file containing one or more
CA certificates. Node.js reads this variable at process startup. OpenDAL
reads it separately, once, when the native `opendal` binding first loads.
Set it before starting Node.js to give both clients the same file.

OpenDAL adds those certificates to the system roots for the default HTTP
client and for operators with options such as `context.http.timeout` or
`context.http.proxy`. An unset or empty value has no effect.

- If the file is missing, unreadable, or contains no certificates, OpenDAL
  warns on stderr and ignores the file.
- If any certificate entry is invalid, OpenDAL warns and rejects the entire
  bundle. Node.js TLS can retain valid certificates before the invalid entry.
- On Linux, OpenDAL warns and ignores the variable whenever `AT_SECURE` is
  nonzero, even when `CAP_NET_BIND_SERVICE` is the only capability. Node.js
  makes an exception for that capability.

To trust additional roots for just one operator, pass a PEM file path in
`context.http.ca_path`.

```javascript
import { Operator } from "opendal";

const op = new Operator("http", {
  endpoint: "https://storage.example.org",
  "context.http.ca_path": "/etc/certs/storage-ca.pem",
});
```

Both settings extend the system trust store and preserve hostname verification.
An explicit path adds to any roots from `NODE_EXTRA_CA_CERTS`. An empty path,
an unreadable file, or an invalid or empty bundle throws an error
with `kind === "ConfigInvalid"` during operator construction.

## Observability

`LoggingLayer` emits structured logs through Rust's `log` facade
(`opendal::services` and `opendal::services::http`). The Node.js binding does
not install a backend for Rust's `log` facade, so setting `RUST_LOG` alone does
not enable `LoggingLayer` output.

## Error handling

OpenDAL reports storage failures as standard JavaScript `Error` objects. Async
calls reject, synchronous calls throw, and reader and writer streams emit
`error`. The error keeps its full `message` and `code` (`GenericFailure`).
Use `kind` to decide how to handle the failure.

```javascript
import { ErrorKind, isOpenDALError, Operator } from "opendal";

const op = new Operator("memory");
try {
  await op.read("maybe-missing.txt");
} catch (err) {
  if (!isOpenDALError(err) || err.kind !== ErrorKind.NotFound) {
    throw err;
  }
  console.log("The file is missing.");
}
```

`isOpenDALError` narrows a caught value to `OpenDALError` in TypeScript.
Argument validation errors such as `InvalidArg` have no OpenDAL metadata.
`ErrorKind` values are strings, so `ErrorKind.NotFound` equals `"NotFound"`.
Deleting a missing path still succeeds.

Check `retryStatus` before retrying.

- `Permanent` means the operation needs an external change to succeed.
- `Temporary` means a retry may succeed. Only retry operations that are safe to repeat.
- `Persistent` means the failure continued after retries. Avoid retrying again immediately.

## Capability checks {#capability-checks}

Not every service supports every operation. Query what a backend can do with
`capability()` before calling optional operations like `copy`, `rename`, or
presign:

```javascript
const cap = op.capability();
if (cap.copy) {
  await op.copy("a.txt", "b.txt");
}
```

`Capability` exposes boolean getters such as `read`, `write`, `copy`, `rename`,
`list`, and `presign`. Calling an unsupported operation throws an error, so
capability checks are an optimization, not a requirement for safety.
</content>
