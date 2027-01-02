# foundationdb — FoundationDB

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Install this service separately. The `opendal` crate does not include it as a `services-*` feature.

Distributed transactional key-value storage backed by FoundationDB.

- Category: Key-Value
- Language: Rust
- Package: crates.io `opendal-service-foundationdb` 0.60.0
- Installation and quickstart verified with: 0.60.0
- OpenDAL requirement for 0.60.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-service-foundationdb
- Links: [HTML](https://opendal.apache.org/services/foundationdb/), [README](https://github.com/opendal-contrib/opendal-service-foundationdb/blob/main/README.md), [Package](https://crates.io/crates/opendal-service-foundationdb), [API docs](https://docs.rs/opendal-service-foundationdb), [Issues](https://github.com/opendal-contrib/opendal-service-foundationdb/issues)
- Upstream files: [src/backend.rs](https://github.com/opendal-contrib/opendal-service-foundationdb/blob/main/src/backend.rs), [src/config.rs](https://github.com/opendal-contrib/opendal-service-foundationdb/blob/main/src/config.rs)

Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.

## Installation

Depend on `opendal-service-foundationdb` directly alongside `opendal-core`:

**Cargo.toml**

```toml
[dependencies]
opendal-core = "0.60"
opendal-service-foundationdb = "=0.60.0"
```

## Quickstart

Build an operator from `Foundationdb` or call `register_foundationdb_service(OperatorRegistry::get())` for URI construction:

```rust
use opendal_core::{Operator, Result};
use opendal_service_foundationdb::Foundationdb;

fn build_operator() -> Result<Operator> {
    let builder = Foundationdb::default()
        .config_path("/etc/foundationdb/fdb.cluster")
        .root("/opendal/");
    Operator::new(builder)
}
```
