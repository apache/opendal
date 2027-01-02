# logging (`LoggingLayer`)

Category: Observability · Cargo feature: `layers-logging` · [HTML](https://opendal.apache.org/layers/logging/)

Records OpenDAL operations and outbound HTTP requests with log.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::LoggingLayer;

let op = op.layer(LoggingLayer::default());
```

### Java

```java
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.*;

try (AsyncOperator base = AsyncOperator.of("memory", java.util.Collections.emptyMap());
     AsyncOperator op = base.layer(new LoggingLayer())) {
    // Use op here.
}
```

### Node.js

```javascript
import { Operator, layers } from "opendal";

const layer = new layers.LoggingLayer({ output: true });
const op = new Operator("memory").layer(layer.build());
```

The Node.js example requires a binding built from OpenDAL's main branch. The npm package `opendal@0.50.0` supports neither `output` nor `onLog`.

| Option | Type | Required | Default | Description |
| --- | --- | --- | --- | --- |
| `output` | boolean \| 'stderr' \| `file://${string}` | No | — | Write formatted events to stderr (`true` or `'stderr'`) or append to a `file://` URL. |
| `level` | 'debug' \| 'warn' \| 'error' | No | Default: `'debug'` | Minimum severity to emit: `debug`, `warn`, or `error`. |
| `onLog` | (event: LogEvent) => void | No | — | Callback invoked on the Node.js event loop for each structured, redacted operation event. |

### C

```c
#include "opendal.h"

opendal_operator_options *opts = opendal_operator_options_new();
opendal_operator_options_set(opts, "layers", "logging");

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

## Rust configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `logger` | custom | Yes | — | Create the layer with specific logging interceptor. |
