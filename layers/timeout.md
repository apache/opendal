# timeout (`TimeoutLayer`)

Category: Resilience & Traffic · Cargo feature: `layers-timeout` · [HTML](https://opendal.apache.org/layers/timeout/)

Adds deadlines to operations so slow or stalled work cannot hang indefinitely.

For example, a dead connection could stall a database query. `TimeoutLayer` interrupts the operation and returns an error that users can retry or report.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use std::time::Duration;
use opendal::layers::TimeoutLayer;

let op = op.layer(
    TimeoutLayer::new()
        .with_timeout(Duration::from_secs(10))
        .with_io_timeout(Duration::from_secs(30)),
);
```

### Java

```java
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.*;

try (AsyncOperator base = AsyncOperator.of("memory", java.util.Collections.emptyMap());
     AsyncOperator op = base.layer(new TimeoutLayer()
         .withTimeout(java.time.Duration.ofSeconds(10))
         .withIoTimeout(java.time.Duration.ofSeconds(30)))) {
    // Use op here.
}
```

### Python

```python
import opendal

op = opendal.Operator("memory")
op = op.layer(opendal.layers.TimeoutLayer(timeout=10, io_timeout=30))
```

### Node.js

```javascript
import { Operator, layers } from "opendal";

const layer = new layers.TimeoutLayer();
layer.timeout = 10_000;
layer.ioTimeout = 30_000;
const op = new Operator("memory").layer(layer.build());
```

### Ruby

```ruby
require "opendal"

op = OpenDal::Operator.new("memory", {})
op = op.middleware(OpenDal::Middleware::Timeout.new(10, 30))
```

`io_timeout` is required.

`timeout` is required.

### Go

```go
import (
	"log"
	"time"

	opendal "github.com/apache/opendal/bindings/go"
)

op, err := opendal.NewOperator(
	"memory", opendal.OperatorOptions{},
	opendal.WithTimeout(10*time.Second, 30*time.Second),
)
if err != nil {
	log.Fatal(err)
}
defer op.Close()
```

`ioTimeout` is required.

`timeout` is required.

### C

```c
#include "opendal.h"

opendal_operator_options *opts = opendal_operator_options_new();
opendal_operator_options_set(opts, "layers", "timeout");
opendal_operator_options_set(opts, "layer.timeout.timeout", "10s");
opendal_operator_options_set(opts, "layer.timeout.io_timeout", "30s");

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
#include <chrono>
#include <memory>
#include <vector>
#include "opendal.hpp"

std::vector<std::unique_ptr<opendal::OperatorOption>> options;
options.push_back(opendal::WithTimeout(std::chrono::seconds(10), std::chrono::seconds(30)));
opendal::Operator op("memory", {}, std::move(options));
```

`io_timeout` is required.

`timeout` is required.

### .NET

```csharp
using System;
using OpenDAL;
using OpenDAL.Layer;

using var baseOp = new Operator("memory");
using var op = baseOp.WithLayer(new TimeoutLayer {
    Timeout = TimeSpan.FromSeconds(10),
    IoTimeout = TimeSpan.FromSeconds(30),
});
```

## Rust configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `timeout` | duration | No | Default: `60s`, Example: `10s`, Key: `layer.timeout.timeout` | Set the default timeout for control operations such as `stat` and `rename`. |
| `io_timeout` | duration | No | Default: `10s`, Example: `30s`, Key: `layer.timeout.io_timeout` | Set the default timeout for each asynchronous I/O body method. |
| `operation_timeout` | custom | No | — | Set the timeout for the specified operation. Control operations use this value in place of `with_timeout`. Operations with I/O bodies such as read, write, list, delete, copy, and compose use it in place of `with_io_timeout` for each async body method. For example, a write override applies separately to each `write`, `close`, or `abort` call. Synchronous calls such as retrieving operator info and constructing I/O bodies have no deadline. Each call replaces any previous override for the same operation. |
