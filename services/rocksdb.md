# rocksdb — RocksDB

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Install this service separately. The `opendal` crate does not include it as a `services-*` feature.

Embedded key-value storage backed by RocksDB.

- Category: Key-Value
- Language: Rust
- Package: crates.io `opendal-service-rocksdb` 0.60.0
- Installation and quickstart verified with: 0.60.0
- OpenDAL requirement for 0.60.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-service-rocksdb
- Links: [HTML](https://opendal.apache.org/services/rocksdb/), [README](https://github.com/opendal-contrib/opendal-service-rocksdb/blob/main/README.md), [Package](https://crates.io/crates/opendal-service-rocksdb), [API docs](https://docs.rs/opendal-service-rocksdb), [Issues](https://github.com/opendal-contrib/opendal-service-rocksdb/issues)
- Upstream files: [src/backend.rs](https://github.com/opendal-contrib/opendal-service-rocksdb/blob/main/src/backend.rs), [src/config.rs](https://github.com/opendal-contrib/opendal-service-rocksdb/blob/main/src/config.rs)

Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.

## Installation

Depend on `opendal-service-rocksdb` directly alongside `opendal-core`:

**Cargo.toml**

```toml
[dependencies]
opendal-core = "0.60"
opendal-service-rocksdb = "=0.60.0"
```

## Quickstart

Build an operator from `Rocksdb` or call `register_rocksdb_service(OperatorRegistry::get())` for URI construction:

```rust
use opendal_core::{Operator, Result};
use opendal_service_rocksdb::Rocksdb;

fn build_operator() -> Result<Operator> {
    let builder = Rocksdb::default().datadir("/tmp/opendal/rocksdb");
    Operator::new(builder)
}
```
