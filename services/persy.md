# persy — Persy

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Install this service separately. The `opendal` crate does not include it as a `services-*` feature.

Embedded single-file transactional storage backed by Persy.

- Category: Key-Value
- Language: Rust
- Package: crates.io `opendal-service-persy` 0.60.0
- Installation and quickstart verified with: 0.60.0
- OpenDAL requirement for 0.60.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-service-persy
- Links: [HTML](https://opendal.apache.org/services/persy/), [README](https://github.com/opendal-contrib/opendal-service-persy/blob/main/README.md), [Package](https://crates.io/crates/opendal-service-persy), [API docs](https://docs.rs/opendal-service-persy), [Issues](https://github.com/opendal-contrib/opendal-service-persy/issues)
- Upstream files: [src/backend.rs](https://github.com/opendal-contrib/opendal-service-persy/blob/main/src/backend.rs), [src/config.rs](https://github.com/opendal-contrib/opendal-service-persy/blob/main/src/config.rs)

Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.

## Installation

Depend on `opendal-service-persy` directly alongside `opendal-core`:

**Cargo.toml**

```toml
[dependencies]
opendal-core = "0.60"
opendal-service-persy = "=0.60.0"
```

## Quickstart

Build an operator from `Persy` or call `register_persy_service(OperatorRegistry::get())` for URI construction:

```rust
use opendal_core::{Operator, Result};
use opendal_service_persy::Persy;

fn build_operator() -> Result<Operator> {
    let builder = Persy::default()
        .datafile("/tmp/opendal/persy.db")
        .segment("data")
        .index("index");
    Operator::new(builder)
}
```
