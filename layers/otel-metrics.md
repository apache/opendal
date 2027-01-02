# otel-metrics (`OtelMetricsLayer`)

Category: Observability · Cargo feature: `layers-otel-metrics` · [HTML](https://opendal.apache.org/layers/otel-metrics/)

Records OpenDAL operation and HTTP fetch metrics with opentelemetry::metrics.

This layer records operation metrics from OpenDAL API calls and HTTP metrics from requests made through OpenDAL's HTTP fetcher.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::OtelMetricsLayer;

let meter = opentelemetry::global::meter("opendal");
let op = op.layer(OtelMetricsLayer::builder().register(&meter));
```

## Rust configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `bytes_boundaries` | list<float> | No | — | Set boundaries for bytes histograms, including operation bytes and HTTP body sizes. |
| `bytes_rate_boundaries` | list<float> | No | — | Set boundaries for bytes rate histograms, including operation and HTTP body rates. |
| `entries_boundaries` | list<float> | No | — | Set boundaries for entries related histogram like `operation_entries`. |
| `entries_rate_boundaries` | list<float> | No | — | Set boundaries for entries rate related histogram like `operation_entries_rate`. |
| `duration_seconds_boundaries` | list<float> | No | — | Set boundaries for duration histograms, including operation and HTTP request/response durations. |
| `ttfb_boundaries` | list<float> | No | — | Set boundaries for ttfb related histogram like `operation_ttfb_seconds`. |
