# route (`RouteLayer`)

Category: Caching & Routing · Cargo feature: `layers-route` · [HTML](https://opendal.apache.org/layers/route/)

Routes operations to different operators by matching paths against glob patterns.

Routes are evaluated in insertion order, and the first matching route wins. An unmatched path uses the operator wrapped by this layer. Copy and rename operations select a route from the source path, so this layer does not move data between two routed services. A batched delete routes each path independently.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::RouteLayer;

let archive = opendal::Operator::new(opendal::services::Memory::default())?;
let routes = RouteLayer::builder().route("archive/**", archive).build()?;
let op = op.layer(routes);
```

### Java

```java
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.RouteLayer;
import java.util.Collections;

try (AsyncOperator base = AsyncOperator.of("memory", Collections.emptyMap());
     AsyncOperator archive = AsyncOperator.of("memory", Collections.emptyMap());
     RouteLayer routes = RouteLayer.builder().route("archive/**", archive).build();
     AsyncOperator op = base.layer(routes)) {
    // Paths under archive/ use the second operator.
}
```

## Rust configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `route` | custom | No | — | Add a route for paths that match `pattern`. If multiple patterns match, the route added first wins. The target operator contributes both its service and its operation context. |
