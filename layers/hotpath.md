# hotpath (`HotpathLayer`)

Category: Observability · Cargo feature: `layers-hotpath` · [HTML](https://opendal.apache.org/layers/hotpath/)

Profiles every operation with hotpath.

When `hotpath` profiling is enabled, initialize a guard via `hotpath::HotpathGuardBuilder` or `#[hotpath::main]` before running operations. Otherwise, hotpath will panic on the first measurement.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::HotpathLayer;

let op = op.layer(HotpathLayer::new());
```
