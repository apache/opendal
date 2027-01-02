# throttle (`ThrottleLayer`)

Category: Resilience & Traffic · Cargo feature: `layers-throttle` · [HTML](https://opendal.apache.org/layers/throttle/)

Limits bandwidth for storage services.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::ThrottleLayer;

let op = op.layer(ThrottleLayer::new(1_048_576, 8_388_608));
```

### Java

```java
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.*;

try (AsyncOperator base = AsyncOperator.of("memory", java.util.Collections.emptyMap());
     AsyncOperator op = base.layer(new ThrottleLayer(1_048_576, 8_388_608))) {
    // Use op here.
}
```

### Node.js

```javascript
import { Operator, layers } from "opendal";

const layer = new layers.ThrottleLayer(1_048_576, 8_388_608);
const op = new Operator("memory").layer(layer.build());
```

### Ruby

```ruby
require "opendal"

op = OpenDal::Operator.new("memory", {})
op = op.middleware(OpenDal::Middleware::Throttle.new(1_048_576, 8_388_608))
```

### .NET

```csharp
using OpenDAL;
using OpenDAL.Layer;

using var baseOp = new Operator("memory");
using var op = baseOp.WithLayer(new ThrottleLayer(1_048_576, 8_388_608));
```

## Rust configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `bandwidth` | integer | Yes | Example: `1048576`, Key: `layer.throttle.bandwidth` | Maximum sustained throughput in bytes per second. Must be a positive 32-bit integer. |
| `burst` | integer | Yes | Example: `8388608`, Key: `layer.throttle.burst` | Maximum bytes for a single quota acquisition. Must be a positive 32-bit integer. |
