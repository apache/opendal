---
title: Going to production
sidebar_label: Going to production
description: Make OpenDAL robust in Java — retries, concurrency limits, error handling, and capability checks.
---

# Going to production

The basics read and write data. Production code also has to survive transient
failures, handle errors precisely, and adapt to what a backend supports.

## Layers

A layer wraps an operator to add cross-cutting behavior. `AsyncOperator.layer(...)`
returns a new operator with the layer applied; the original is left unchanged,
so close each operator when you finish using it. For `conf`, use the
[S3 configuration map](./03-connecting.md#from-a-scheme-and-map) with your
bucket and region. Configure AWS credentials and replace `hello.txt` with
an existing object key.

```java
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.RetryLayer;

try (AsyncOperator base = AsyncOperator.of("s3", conf);
     AsyncOperator op = base.layer(RetryLayer.builder().maxTimes(3).build())) {
    op.stat("hello.txt").join();
}
```

The Java binding exposes these layers from `org.apache.opendal.layer`:

| Layer | What it does |
|-------|--------------|
| `RetryLayer` | Retries operations that fail with temporary errors, using exponential backoff. Configure with `jitter`, `factor`, `minDelay`, `maxDelay`, and `maxTimes`. |
| `TimeoutLayer` | Sets deadlines for control operations and individual I/O calls. |
| `ConcurrentLimitLayer` | Limits concurrent storage operations. |
| `ThrottleLayer` | Limits read and write bandwidth. |
| `LoggingLayer` | Logs operations and HTTP requests when a Rust logger is installed. |
| `MimeGuessLayer` | Fills in missing content types from file extensions. |
| `CapabilityOverrideLayer` | Overrides the capabilities and storage hints the operator reports. |
| `CacheLayer` | Caches read chunks in a separate operator. |
| `HedgeLayer` | Starts extra attempts for slow reads and stat calls. |
| `TailCutLayer` | Cancels slow calls based on recent latencies. |
| `ImmutableIndexLayer` | Lists entries from a fixed set of keys. |
| `RouteLayer` | Routes operations by the first matching path pattern. |
| `SanityCheckLayer` | Fails listings that return duplicate entries. |
| `ChaosLayer` | Injects temporary errors for testing. |

```java
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.ConcurrentLimitLayer;
import org.apache.opendal.layer.RetryLayer;

try (AsyncOperator base = AsyncOperator.of("s3", conf);
     AsyncOperator retry = base.layer(RetryLayer.builder().maxTimes(3).build());
     AsyncOperator op = retry.layer(new ConcurrentLimitLayer(16))) {
    op.stat("hello.txt").join();
}
```

To run a layered operator synchronously, call `.blocking()` after applying the
layers.

## Error handling

OpenDAL throws `OpenDALException`, a `RuntimeException` that carries a typed
error code. Branch on `getCode()` instead of inspecting messages:

```java
import org.apache.opendal.OpenDALException;

try {
    byte[] data = op.read("maybe-missing.txt");
} catch (OpenDALException e) {
    if (e.getCode() == OpenDALException.Code.NotFound) {
        // handle absence
    } else {
        throw e;
    }
}
```

Codes include `NotFound`, `PermissionDenied`, `AlreadyExists`,
`ConditionNotMatch`, `RateLimited`, and `Unsupported`. Note that `delete` is
idempotent — deleting a missing path succeeds rather than throwing `NotFound`.

For [incremental listings](./04-tasks.md#list-entries-incrementally), handle
`OpenDALException` around the entire try-with-resources block. Opening the
lister, `hasNext()` and `next()` can each fail. A listing error ends iteration.
After a native panic (`OpenDALPanicException`), close the operator and its
derived resources before creating a new operator.

With `AsyncOperator`, the `OpenDALException` surfaces as the cause of the
`CompletionException` thrown by `join()` / `get()`.

## Capability checks {#capability-checks}

Not every service supports every operation. Query what a backend can do through
`op.info.capability` before calling optional operations like `copy`, `rename`,
or presign:

```java
if (op.info.capability.copy) {
    op.copy("a.txt", "b.txt");
}
```

Calling an unsupported operation throws an `OpenDALException` with code
`Unsupported`, so capability checks are an optimization, not a requirement for
safety.
