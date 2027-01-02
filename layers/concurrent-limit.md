# concurrent-limit (`ConcurrentLimitLayer`)

Category: Resilience & Traffic · Cargo feature: `layers-concurrent-limit` · [HTML](https://opendal.apache.org/layers/concurrent-limit/)

Limits concurrent storage operations.

Each operation kind with a dedicated limit (`read`, `write`, or `list`) uses only its dedicated semaphore. Operations without a dedicated limit share the default semaphore. With dedicated limits, total concurrency across operations can exceed the default limit.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::ConcurrentLimitLayer;

let op = op.layer(ConcurrentLimitLayer::new(16));
```

### Java

```java
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.*;

try (AsyncOperator base = AsyncOperator.of("memory", java.util.Collections.emptyMap());
     AsyncOperator op = base.layer(new ConcurrentLimitLayer(16))) {
    // Use op here.
}
```

### Python

```python
import opendal

op = opendal.Operator("memory")
op = op.layer(opendal.layers.ConcurrentLimitLayer(16))
```

### Node.js

```javascript
import { Operator, layers } from "opendal";

const layer = new layers.ConcurrentLimitLayer(16);
const op = new Operator("memory").layer(layer.build());
```

### Ruby

```ruby
require "opendal"

op = OpenDal::Operator.new("memory", {})
op = op.middleware(OpenDal::Middleware::ConcurrentLimit.new(16))
```

### C

```c
#include "opendal.h"

opendal_operator_options *opts = opendal_operator_options_new();
opendal_operator_options_set(opts, "layers", "concurrent_limit");
opendal_operator_options_set(opts, "layer.concurrent_limit.permits", "16");

opendal_operator *op = NULL;
opendal_error *err = opendal_operator_new_with_layers("memory", opts, NULL, &op);
opendal_operator_options_free(opts);
if (err) {
    opendal_error_free(err);
    return 1;
}
// Use op here.
opendal_operator_free(op);
```

### .NET

```csharp
using OpenDAL;
using OpenDAL.Layer;

using var baseOp = new Operator("memory");
using var op = baseOp.WithLayer(new ConcurrentLimitLayer(16));
```

## Rust configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `permits` | integer | Yes | Example: `16`, Key: `layer.concurrent_limit.permits` | Create a layer with the specified number of default operation permits. Operations without a dedicated semaphore share these permits. |
| `read_permits` | integer | No | Key: `layer.concurrent_limit.read_permits` | Set a dedicated concurrency limit for reads. |
| `write_permits` | integer | No | Key: `layer.concurrent_limit.write_permits` | Set a dedicated concurrency limit for writes. |
| `list_permits` | integer | No | Key: `layer.concurrent_limit.list_permits` | Set a dedicated concurrency limit for lists. |
| `http_permits` | integer | No | Key: `layer.concurrent_limit.http_permits` | Set a concurrent limit for HTTP requests. This convenience helper constructs a new semaphore with the specified number of permits and calls `ConcurrentLimitLayer::with_http_semaphore`. Use `ConcurrentLimitLayer::with_http_semaphore` directly when reusing a shared semaphore. |
| `semaphore` | custom | No | — | Create a layer with a custom default operation semaphore. Operations without a dedicated semaphore share this semaphore. |
| `read_semaphore` | custom | No | — | Set the dedicated semaphore for reads. |
| `write_semaphore` | custom | No | — | Set the dedicated semaphore for writes. |
| `list_semaphore` | custom | No | — | Set the dedicated semaphore for lists. |
| `http_semaphore` | custom | No | — | Provide a custom HTTP concurrency semaphore instance. |
