# mini-moka — Mini Moka cache

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Install this service separately. The `opendal` crate does not include it as a `services-*` feature.

Lightweight in-memory cache storage backed by mini-moka.

- Category: Key-Value
- Language: Rust
- Package: crates.io `opendal-service-mini-moka` 0.60.0
- Installation and quickstart verified with: 0.60.0
- OpenDAL requirement for 0.60.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-service-mini-moka
- Links: [HTML](https://opendal.apache.org/services/mini-moka/), [README](https://github.com/opendal-contrib/opendal-service-mini-moka/blob/main/README.md), [Package](https://crates.io/crates/opendal-service-mini-moka), [API docs](https://docs.rs/opendal-service-mini-moka), [Issues](https://github.com/opendal-contrib/opendal-service-mini-moka/issues)
- Upstream files: [src/backend.rs](https://github.com/opendal-contrib/opendal-service-mini-moka/blob/main/src/backend.rs), [src/config.rs](https://github.com/opendal-contrib/opendal-service-mini-moka/blob/main/src/config.rs)

Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.

## Installation

Depend on `opendal-service-mini-moka` directly alongside `opendal-core`:

**Cargo.toml**

```toml
[dependencies]
opendal-core = "0.60"
opendal-service-mini-moka = "=0.60.0"
```

## Quickstart

Build an operator from `MiniMoka` or call `register_mini_moka_service(OperatorRegistry::get())` for URI construction:

```rust
use opendal_core::{Operator, Result};
use opendal_service_mini_moka::MiniMoka;

fn build_operator() -> Result<Operator> {
    let builder = MiniMoka::default().max_capacity(1000);
    Operator::new(builder)
}
```
