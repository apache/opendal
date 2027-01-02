# mongodb — MongoDB

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Install this service separately. The `opendal` crate does not include it as a `services-*` feature.

Key-value storage backed by MongoDB collections.

- Category: Databases
- Language: Rust
- Package: crates.io `opendal-service-mongodb` 0.60.0
- Installation and quickstart verified with: 0.60.0
- OpenDAL requirement for 0.60.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-service-mongodb
- Links: [HTML](https://opendal.apache.org/services/mongodb/), [README](https://github.com/opendal-contrib/opendal-service-mongodb/blob/main/mongodb/README.md), [Package](https://crates.io/crates/opendal-service-mongodb), [API docs](https://docs.rs/opendal-service-mongodb), [Issues](https://github.com/opendal-contrib/opendal-service-mongodb/issues)
- Upstream files: [mongodb/src/backend.rs](https://github.com/opendal-contrib/opendal-service-mongodb/blob/main/mongodb/src/backend.rs), [mongodb/src/config.rs](https://github.com/opendal-contrib/opendal-service-mongodb/blob/main/mongodb/src/config.rs)

Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.

## Installation

Depend on `opendal-service-mongodb` directly alongside `opendal-core`:

**Cargo.toml**

```toml
[dependencies]
opendal-core = "0.60"
opendal-service-mongodb = "=0.60.0"
```

## Quickstart

Build an operator from `Mongodb` or call `register_mongodb_service(OperatorRegistry::get())` for URI construction:

```rust
use opendal_core::{Operator, Result};
use opendal_service_mongodb::Mongodb;

fn build_operator() -> Result<Operator> {
    let builder = Mongodb::default()
        .connection_string("mongodb://127.0.0.1:27017")
        .database("opendal")
        .collection("opendal");
    Operator::new(builder)
}
```
