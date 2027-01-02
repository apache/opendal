# surrealdb — SurrealDB

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Install this service separately. The `opendal` crate does not include it as a `services-*` feature.

Key-value storage backed by SurrealDB.

- Category: Databases
- Language: Rust
- Package: crates.io `opendal-service-surrealdb` 0.60.0
- Installation and quickstart verified with: 0.60.0
- OpenDAL requirement for 0.60.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-service-surrealdb
- Links: [HTML](https://opendal.apache.org/services/surrealdb/), [README](https://github.com/opendal-contrib/opendal-service-surrealdb/blob/main/README.md), [Package](https://crates.io/crates/opendal-service-surrealdb), [API docs](https://docs.rs/opendal-service-surrealdb), [Issues](https://github.com/opendal-contrib/opendal-service-surrealdb/issues)
- Upstream files: [src/backend.rs](https://github.com/opendal-contrib/opendal-service-surrealdb/blob/main/src/backend.rs), [src/config.rs](https://github.com/opendal-contrib/opendal-service-surrealdb/blob/main/src/config.rs)

Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.

## Installation

Depend on `opendal-service-surrealdb` directly alongside `opendal-core`:

**Cargo.toml**

```toml
[dependencies]
opendal-core = "0.60"
opendal-service-surrealdb = "=0.60.0"
```

## Quickstart

Build an operator from `Surrealdb` or call `register_surrealdb_service(OperatorRegistry::get())` for URI construction:

```rust
use opendal_core::{Operator, Result};
use opendal_service_surrealdb::Surrealdb;

fn build_operator() -> Result<Operator> {
    let builder = Surrealdb::default()
        .connection_string("http://127.0.0.1:8000")
        .namespace("opendal")
        .database("opendal");
    Operator::new(builder)
}
```
