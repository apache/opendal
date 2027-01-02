# tail-cut (`TailCutLayer`)

Category: Resilience & Traffic · Cargo feature: `layers-tail-cut` · [HTML](https://opendal.apache.org/layers/tail-cut/)

Monitors request latency and cancels requests that run significantly slower than the historical baseline (for example, slower than P95).

Active deadlines use the operation context's executor timer. The layer returns `ErrorKind::ConfigInvalid` on `wasm32-unknown-unknown` when `Execute::sleep` returns `None`. Other targets fall back to Tokio timers.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::TailCutLayer;

let op = op.layer(TailCutLayer::new());
```

### Java

```java
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.*;

try (AsyncOperator base = AsyncOperator.of("memory", java.util.Collections.emptyMap());
     AsyncOperator op = base.layer(new TailCutLayer())) {
    // Use op here.
}
```

## Rust configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `percentile` | integer | No | Default: `95`, Key: `layer.tail_cut.percentile` | Set the percentile threshold (e.g., 95 for P95, 99 for P99). Requests slower than this percentile × safety_factor will be cancelled. |
| `safety_factor` | float | No | Default: `1.3`, Key: `layer.tail_cut.safety_factor` | Set the safety factor multiplier. The actual deadline is calculated as: P{percentile} × safety_factor. A higher value reduces false positives but may miss some long tails. |
| `window` | duration | No | Default: `60s`, Key: `layer.tail_cut.window` | Set the sliding window duration for statistics collection. Longer windows provide more stable statistics but react slower to changes. Shorter windows adapt faster but may be more noisy. |
| `min_samples` | integer | No | Default: `200`, Key: `layer.tail_cut.min_samples` | Set the minimum number of samples required before enabling adaptive cancellation. During cold start (when sample count < min_samples), the layer will not cancel any requests to avoid false positives. |
| `min_deadline` | duration | No | Default: `500ms`, Key: `layer.tail_cut.min_deadline` | Set the minimum deadline (floor). Even if calculated deadline is shorter, it will be clamped to this value. This prevents overly aggressive cancellation on very fast backends. |
| `max_deadline` | duration | No | Default: `30s`, Key: `layer.tail_cut.max_deadline` | Set the maximum deadline (ceiling). Even if calculated deadline is longer, it will be clamped to this value. This acts as a safety fallback timeout. |
