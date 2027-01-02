# prometheus (`PrometheusLayer`)

Category: Observability · Cargo feature: `layers-prometheus` · [HTML](https://opendal.apache.org/layers/prometheus/)

Records OpenDAL operation and HTTP fetch metrics with prometheus.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::PrometheusLayer;

let metrics = PrometheusLayer::builder().register_default()?;
let op = op.layer(metrics);
```

## Rust configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `bytes_buckets` | list<float> | No | — | Set buckets for bytes related histogram like `operation_bytes`. |
| `bytes_rate_buckets` | list<float> | No | — | Set buckets for bytes rate related histogram like `operation_bytes_rate`. |
| `entries_buckets` | list<float> | No | — | Set buckets for entries related histogram like `operation_entries`. |
| `entries_rate_buckets` | list<float> | No | — | Set buckets for entries rate related histogram like `operation_entries_rate`. |
| `duration_seconds_buckets` | list<float> | No | — | Set buckets for duration seconds related histogram like `operation_duration_seconds`. |
| `ttfb_buckets` | list<float> | No | — | Set buckets for ttfb related histogram like `operation_ttfb_seconds`. |
