# opendal-layer-async-backtrace — Async backtrace layer

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Records logical async-backtrace stack frames for OpenDAL operations, HTTP requests, and executor tasks.

- Kind: Extension
- Language: Rust
- Package: crates.io `opendal-layer-async-backtrace` 0.60.0
- Installation and quickstart verified with: 0.60.0
- OpenDAL requirement for 0.60.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-layer-async-backtrace
- Links: [HTML](https://opendal.apache.org/ecosystem/opendal-layer-async-backtrace/), [README](https://github.com/opendal-contrib/opendal-layer-async-backtrace/blob/main/README.md), [Package](https://crates.io/crates/opendal-layer-async-backtrace), [API docs](https://docs.rs/opendal-layer-async-backtrace), [Issues](https://github.com/opendal-contrib/opendal-layer-async-backtrace/issues)
- Upstream files: [src/lib.rs](https://github.com/opendal-contrib/opendal-layer-async-backtrace/blob/main/src/lib.rs)

Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.

## Installation

Depend on `opendal-layer-async-backtrace` alongside `opendal-core`:

**Cargo.toml**

```toml
[dependencies]
opendal-core = "0.60"
opendal-layer-async-backtrace = "=0.60.0"
```

## Quickstart

Compose `AsyncBacktraceLayer` onto any `Operator`:

```rust
use opendal_core::Operator;
use opendal_layer_async_backtrace::AsyncBacktraceLayer;

fn add_layer(operator: Operator, layer: AsyncBacktraceLayer) -> Operator {
    operator.layer(layer)
}
```
