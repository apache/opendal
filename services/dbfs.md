# dbfs — Databricks File System

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Install this service separately. The `opendal` crate does not include it as a `services-*` feature.

File storage backed by the Databricks File System (DBFS) REST API.

- Category: File Storage
- Language: Rust
- Package: crates.io `opendal-service-dbfs` 0.60.0
- Installation and quickstart verified with: 0.60.0
- OpenDAL requirement for 0.60.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-service-dbfs
- Links: [HTML](https://opendal.apache.org/services/dbfs/), [README](https://github.com/opendal-contrib/opendal-service-dbfs/blob/main/README.md), [Package](https://crates.io/crates/opendal-service-dbfs), [API docs](https://docs.rs/opendal-service-dbfs), [Issues](https://github.com/opendal-contrib/opendal-service-dbfs/issues)
- Upstream files: [src/backend.rs](https://github.com/opendal-contrib/opendal-service-dbfs/blob/main/src/backend.rs), [src/config.rs](https://github.com/opendal-contrib/opendal-service-dbfs/blob/main/src/config.rs)

Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.

## Installation

Depend on `opendal-service-dbfs` directly alongside `opendal-core`:

**Cargo.toml**

```toml
[dependencies]
opendal-core = "0.60"
opendal-service-dbfs = "=0.60.0"
```

## Quickstart

Build an operator from `Dbfs` or call `register_dbfs_service(OperatorRegistry::get())` for URI construction:

```rust
use opendal_core::{Operator, Result};
use opendal_service_dbfs::Dbfs;

fn build_operator() -> Result<Operator> {
    let builder = Dbfs::default()
        .endpoint("https://example.cloud.databricks.com")
        .token("token");
    Operator::new(builder)
}
```
