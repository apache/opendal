# fastrace (`FastraceLayer`)

Category: Observability · Cargo feature: `layers-fastrace` · [HTML](https://opendal.apache.org/layers/fastrace/)

Traces OpenDAL operations with fastrace.

It creates spans for service calls and deferred operation bodies such as readers, writers, listers, deleters, copiers, and composers. It also traces outbound HTTP requests through response body consumption and propagates trace context to tasks spawned through the operation's executor.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::FastraceLayer;

let op = op.layer(FastraceLayer::new());
```
