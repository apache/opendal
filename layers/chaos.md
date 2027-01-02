# chaos (`ChaosLayer`)

Category: Data & Compatibility · Cargo feature: `layers-chaos` · [HTML](https://opendal.apache.org/layers/chaos/)

Injects errors into services to test robustness.

For now, ChaosLayer only injects read operations. More operations may be added in the future.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::ChaosLayer;

let op = op.layer(ChaosLayer::new(0.1));
```

### Java

```java
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.*;

try (AsyncOperator base = AsyncOperator.of("memory", java.util.Collections.emptyMap());
     AsyncOperator op = base.layer(new ChaosLayer(0.1))) {
    // Use op here.
}
```

## Rust configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `error_ratio` | float | Yes | Example: `0.1`, Key: `layer.chaos.error_ratio` | Create a new `ChaosLayer` with specified error ratio. |
