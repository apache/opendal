# prometheus-client (`PrometheusClientLayer`)

Category: Observability · Cargo feature: `layers-prometheus-client` · [HTML](https://opendal.apache.org/layers/prometheus-client/)

Records OpenDAL operation and HTTP fetch metrics with prometheus-client.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::PrometheusClientLayer;

let mut registry = prometheus_client::registry::Registry::default();
let metrics = PrometheusClientLayer::builder().register(&mut registry);
let op = op.layer(metrics);
```

## Rust configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `disable_label_root` | bool | No | — | The 'root' label might have risks of being high cardinality, users can choose to disable it when they found it's not useful for their metrics. |
| `bytes_buckets` | list<float> | No | — | Set buckets for bytes related histogram like `operation_bytes`. |
| `bytes_rate_buckets` | list<float> | No | — | Set buckets for bytes rate related histogram like `operation_bytes_rate`. |
| `entries_buckets` | list<float> | No | — | Set buckets for entries related histogram like `operation_entries`. |
| `entries_rate_buckets` | list<float> | No | — | Set buckets for entries rate related histogram like `operation_entries_rate`. |
| `duration_seconds_buckets` | list<float> | No | — | Set buckets for duration seconds related histogram like `operation_duration_seconds`. |
| `ttfb_buckets` | list<float> | No | — | Set buckets for ttfb related histogram like `operation_ttfb_seconds`. |
