# sqlite — SQLite

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Install this service separately. The `opendal` crate does not include it as a `services-*` feature.

Embedded SQL key-value storage backed by SQLite.

- Category: Databases
- Language: Rust
- Package: crates.io `opendal-service-sqlite` 0.60.0
- Installation and quickstart verified with: 0.60.0
- OpenDAL requirement for 0.60.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-service-sqlite
- Links: [HTML](https://opendal.apache.org/services/sqlite/), [README](https://github.com/opendal-contrib/opendal-service-sqlite/blob/main/README.md), [Package](https://crates.io/crates/opendal-service-sqlite), [API docs](https://docs.rs/opendal-service-sqlite), [Issues](https://github.com/opendal-contrib/opendal-service-sqlite/issues)
- Upstream files: [src/backend.rs](https://github.com/opendal-contrib/opendal-service-sqlite/blob/main/src/backend.rs), [src/config.rs](https://github.com/opendal-contrib/opendal-service-sqlite/blob/main/src/config.rs)

Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.

## Installation

Depend on `opendal-service-sqlite` directly alongside `opendal-core`:

**Cargo.toml**

```toml
[dependencies]
opendal-core = "0.60"
opendal-service-sqlite = "=0.60.0"
```

## Quickstart

Build an operator from `Sqlite` or call `register_sqlite_service(OperatorRegistry::get())` for URI construction:

```rust
use opendal_core::{Operator, Result};
use opendal_service_sqlite::Sqlite;

fn build_operator() -> Result<Operator> {
    let builder = Sqlite::default()
        .connection_string("sqlite::memory:")
        .table("opendal");
    Operator::new(builder)
}
```
