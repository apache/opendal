# tracing (`TracingLayer`)

Category: Observability · Cargo feature: `layers-tracing` · [HTML](https://opendal.apache.org/layers/tracing/)

Traces every operation with tracing.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::TracingLayer;

let op = op.layer(TracingLayer::new());
```
