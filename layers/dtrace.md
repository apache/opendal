# dtrace (`DtraceLayer`)

Category: Observability · Cargo feature: `layers-dtrace` · [HTML](https://opendal.apache.org/layers/dtrace/)

Supports User Statically-Defined Tracing (USDT) on Linux.

Enable this experimental layer with `features = ["layers-dtrace"]` in `Cargo.toml`.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::DtraceLayer;

let op = op.layer(DtraceLayer::new());
```
