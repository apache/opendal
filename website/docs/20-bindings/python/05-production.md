---
title: Going to production
sidebar_label: Going to production
description: Make OpenDAL robust in Python — retries, concurrency limits, error handling, and capability checks.
---

# Going to production

The basics read and write data. Production code also has to survive transient
failures, handle errors precisely, and adapt to what a backend supports.

## Layers

A layer wraps an operator to add cross-cutting behavior. `op.layer(...)` returns
a new operator with the layer applied. For S3, use your bucket and region and
[configure credentials](./03-connecting.md#credentials).

```python
import opendal
from opendal.layers import RetryLayer

op = opendal.Operator("s3", bucket="my-bucket", region="us-east-1")
op = op.layer(RetryLayer(max_times=3))
```

The Python binding exposes these layers:

| Layer | What it does |
|-------|--------------|
| `RetryLayer` | Retries operations that fail with temporary errors, using exponential backoff. |
| `TimeoutLayer` | Sets separate deadlines for control operations and I/O calls. |
| `ConcurrentLimitLayer` | Caps the number of concurrent operations. |
| `CapabilityOverrideLayer` | Overrides the capabilities and storage hints the operator reports. |
| `MimeGuessLayer` | Sets `Content-Type` from the file extension. |

```python
from opendal.layers import ConcurrentLimitLayer, RetryLayer

op = (
    opendal.Operator("s3", bucket="my-bucket", region="us-east-1")
    .layer(RetryLayer(max_times=3))
    .layer(ConcurrentLimitLayer(16))
)
```

## Multiprocessing

Use `multiprocessing.get_context("spawn")` to start workers after OpenDAL
has initialized its Tokio runtime. Each worker starts a fresh interpreter
and can build its own operator.

On Unix, a child that tries to use a runtime inherited through `fork()`
gets a `RuntimeError`, even if it creates a new operator. If you need
`fork`, start the workers before creating a blocking `Operator` or running
an async OpenDAL operation. Initialize OpenDAL in each worker.

### Passing operators with pickle

Python's `pickle` reconstructs an `Operator` or `AsyncOperator` from its
scheme or URI and configuration. It does not copy live connections or
objects stored in the memory service. The configuration can contain
credentials, so protect the serialized bytes and only unpickle trusted data.

Starting in Python binding 0.49.0, `pickle`, `copy.copy` and `copy.deepcopy`
restore layers declared in the URI or `from_config(..., layers=...)` first.
They then replay each `.layer(...)` call in order, including repeats. This
works for `RetryLayer`, `TimeoutLayer`, `ConcurrentLimitLayer`, `MimeGuessLayer`
and `CapabilityOverrideLayer`, including after converting between sync and
async operators. Unpickling fails if a layer cannot be reconstructed.

A shallow copy shares the original dynamic `ConcurrentLimitLayer`. Pickle or
deep-copy operators together to preserve a shared limit within the batch.
Each batch gets a fresh pool without outstanding permits. Spawned workers
count operations independently.

Pickles from 0.48.x omit dynamic layers. Upgrade workers first and reapply
layers only for old jobs. See the [migration guide](https://github.com/apache/opendal/blob/main/bindings/python/upgrade.md#pickling-and-copying-layered-operators-in-0490).

## Error handling

OpenDAL raises typed exceptions from `opendal.exceptions`. Catch the specific
class instead of inspecting messages:

```python
import opendal
from opendal.exceptions import NotFound

try:
    data = op.read("maybe-missing.txt")
except NotFound:
    data = None
```

Available exceptions include `NotFound`, `PermissionDenied`, `AlreadyExists`,
`ConditionNotMatch`, `RateLimited`, and `Unsupported`, all subclasses of
`opendal.exceptions.Error`. Note that `delete` is idempotent — deleting a missing
path succeeds rather than raising `NotFound`.

## Capability checks {#capability-checks}

Not every service supports every operation. Query what a backend can do with
`capability()` before calling optional operations like `copy`, `rename`, or
presign:

```python
cap = op.capability()
if cap.copy:
    op.copy("a.txt", "b.txt")
```

Calling an unsupported operation raises `opendal.exceptions.Unsupported`, so
capability checks are an optimization, not a requirement for safety.
