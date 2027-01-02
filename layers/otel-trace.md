# otel-trace (`OtelTraceLayer`)

Category: Observability · Cargo feature: `layers-otel-trace` · [HTML](https://opendal.apache.org/layers/otel-trace/)

Traces OpenDAL operations with OpenTelemetry.

The layer obtains the `opendal` tracer from OpenTelemetry's global tracer provider. Applications must install that provider before issuing operations.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::OtelTraceLayer;

let op = op.layer(OtelTraceLayer::new());
```
