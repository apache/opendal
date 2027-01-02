# retry (`RetryLayer`)

Category: Resilience & Traffic · Cargo feature: `layers-retry` · [HTML](https://opendal.apache.org/layers/retry/)

Retries temporarily failed operations.

This layer retries an operation when `Error::is_temporary` returns `true`. Permanent and persistent errors keep their status. A temporary error becomes persistent when the retry limit or budget prevents another attempt.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::RetryLayer;

let op = op.layer(RetryLayer::new().with_max_times(3));
```

### Java

```java
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.*;

try (AsyncOperator base = AsyncOperator.of("memory", java.util.Collections.emptyMap());
     AsyncOperator op = base.layer(RetryLayer.builder().maxTimes(3).build())) {
    // Use op here.
}
```

### Python

```python
import opendal

op = opendal.Operator("memory")
op = op.layer(opendal.layers.RetryLayer(max_times=3))
```

### Node.js

```javascript
import { Operator, layers } from "opendal";

const layer = new layers.RetryLayer();
layer.maxTimes = 3;
const op = new Operator("memory").layer(layer.build());
```

### Ruby

```ruby
require "opendal"

op = OpenDal::Operator.new("memory", {})
op = op.middleware(OpenDal::Middleware::Retry.new)
```

### Go

```go
import (
	"log"

	opendal "github.com/apache/opendal/bindings/go"
)

op, err := opendal.NewOperator(
	"memory", opendal.OperatorOptions{},
	opendal.WithRetry(opendal.RetryMaxTimes(3)),
)
if err != nil {
	log.Fatal(err)
}
defer op.Close()
```

`RetryMaxTimes` — Set the maximum number of retries per wrapped I/O method call, excluding the first attempt. The value must be positive.

### C

```c
#include "opendal.h"

opendal_operator_options *opts = opendal_operator_options_new();
opendal_operator_options_set(opts, "layers", "retry");
opendal_operator_options_set(opts, "layer.retry.max_times", "3");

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

### C++

```cpp
#include <memory>
#include <vector>
#include "opendal.hpp"

std::vector<std::unique_ptr<opendal::OperatorOption>> options;
options.push_back(opendal::WithRetry());
opendal::Operator op("memory", {}, std::move(options));
```

`max_times` — Set the maximum number of retries per wrapped I/O method call, excluding the first attempt. The value must be positive.

### .NET

```csharp
using OpenDAL;
using OpenDAL.Layer;

using var baseOp = new Operator("memory");
using var op = baseOp.WithLayer(new RetryLayer { MaxTimes = 3 });
```

## Rust configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `jitter` | bool | No | Default: `false`, Key: `layer.retry.jitter` | Set jitter of current backoff. If jitter is enabled, each retry adds a random delay between zero and its current base delay. A zero base delay gets no jitter. Jitter applies after the `max_delay` cap, so a wait can exceed `max_delay`. |
| `factor` | float | No | Default: `2.0`, Key: `layer.retry.factor` | Set factor of current backoff. |
| `min_delay` | duration | No | Default: `1s`, Key: `layer.retry.min_delay` | Set min_delay of current backoff. The first retry uses `min_delay` as its base delay, even if `min_delay` is above `max_delay`. Each later retry multiplies the previous base delay by `factor`, up to the cap in `RetryLayer::with_max_delay`. With a finite `factor`, a zero `min_delay` keeps every base delay at zero, so every retry requests a zero delay, even with jitter. |
| `max_delay` | duration | No | Default: `60s`, Key: `layer.retry.max_delay` | Set max_delay of current backoff. From the second retry on, `max_delay` caps the base delay before jitter. The cap does not apply to the first retry, which uses `min_delay`. - If `min_delay` is above `max_delay`, the first retry waits `min_delay` and later retries wait `max_delay`, plus any jitter. - With a zero `max_delay`, every retry after the first requests a zero delay, even with jitter. |
| `max_times` | integer | No | Default: `3`, Key: `layer.retry.max_times` | Set the maximum number of retries per wrapped I/O method call, excluding the first attempt. Zero disables retries by this layer. When a multipart writer collects errors from several parts in one `close()` call, they share this limit. Successfully retrying one part does not reset the count. |
| `notify` | custom | No | — | Set the retry interceptor as new notify. |
| `budget` | custom | No | — | Set an optional budget that can limit retries across operations. By default, retries are limited by the backoff settings alone. The first attempt is always free. The layer consults the budget only after a temporary failure when the backoff allows another attempt. If the budget denies the retry, the layer returns the failure as a persistent error. A stream whose recovery fails or is cancelled must be reopened by the caller before reading further. Clones of this layer and the operators and handles built from it share the same budget. |
