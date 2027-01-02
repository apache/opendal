# await-tree (`AwaitTreeLayer`)

Category: Observability · Cargo feature: `layers-await-tree` · [HTML](https://opendal.apache.org/layers/await-tree/)

Instruments service operations, HTTP requests and response bodies, and background tasks for actor-based applications.

When a registry is available at task submission, the layer gives the background task its own anonymous tree in that registry.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::AwaitTreeLayer;

let op = op.layer(AwaitTreeLayer::new());
```
