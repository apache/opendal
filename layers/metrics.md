# metrics (`MetricsLayer`)

Category: Observability · Cargo feature: `layers-metrics` · [HTML](https://opendal.apache.org/layers/metrics/)

Records every operation with metrics.

Please make sure the exporter has been pulled in regular time. Otherwise, the histogram data collected by `requests_duration_seconds` could result in OOM.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::MetricsLayer;

let op = op.layer(MetricsLayer::new());
```
