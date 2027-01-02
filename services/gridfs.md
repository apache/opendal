# gridfs — MongoDB GridFS

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Install this service separately. The `opendal` crate does not include it as a `services-*` feature.

Large object storage backed by MongoDB GridFS.

- Category: Databases
- Language: Rust
- Package: crates.io `opendal-service-gridfs` 0.60.0
- Installation and quickstart verified with: 0.60.0
- OpenDAL requirement for 0.60.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-service-mongodb
- Links: [HTML](https://opendal.apache.org/services/gridfs/), [README](https://github.com/opendal-contrib/opendal-service-mongodb/blob/main/gridfs/README.md), [Package](https://crates.io/crates/opendal-service-gridfs), [API docs](https://docs.rs/opendal-service-gridfs), [Issues](https://github.com/opendal-contrib/opendal-service-mongodb/issues)
- Upstream files: [gridfs/src/backend.rs](https://github.com/opendal-contrib/opendal-service-mongodb/blob/main/gridfs/src/backend.rs), [gridfs/src/config.rs](https://github.com/opendal-contrib/opendal-service-mongodb/blob/main/gridfs/src/config.rs)

Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.

## Installation

Depend on `opendal-service-gridfs` directly alongside `opendal-core`:

**Cargo.toml**

```toml
[dependencies]
opendal-core = "0.60"
opendal-service-gridfs = "=0.60.0"
```

## Quickstart

Build an operator from `Gridfs` or call `register_gridfs_service(OperatorRegistry::get())` for URI construction:

```rust
use opendal_core::{Operator, Result};
use opendal_service_gridfs::Gridfs;

fn build_operator() -> Result<Operator> {
    let builder = Gridfs::default()
        .connection_string("mongodb://127.0.0.1:27017")
        .database("opendal");
    Operator::new(builder)
}
```
