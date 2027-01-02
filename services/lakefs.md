# lakefs — lakeFS

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Install this service separately. The `opendal` crate does not include it as a `services-*` feature.

Data version control storage backed by the lakeFS REST API.

- Category: File Storage
- Language: Rust
- Package: crates.io `opendal-service-lakefs` 0.60.0
- Installation and quickstart verified with: 0.60.0
- OpenDAL requirement for 0.60.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-service-lakefs
- Links: [HTML](https://opendal.apache.org/services/lakefs/), [README](https://github.com/opendal-contrib/opendal-service-lakefs/blob/main/README.md), [Package](https://crates.io/crates/opendal-service-lakefs), [API docs](https://docs.rs/opendal-service-lakefs), [Issues](https://github.com/opendal-contrib/opendal-service-lakefs/issues)
- Upstream files: [src/backend.rs](https://github.com/opendal-contrib/opendal-service-lakefs/blob/main/src/backend.rs), [src/config.rs](https://github.com/opendal-contrib/opendal-service-lakefs/blob/main/src/config.rs)

Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.

## Installation

Depend on `opendal-service-lakefs` directly alongside `opendal-core`:

**Cargo.toml**

```toml
[dependencies]
opendal-core = "0.60"
opendal-service-lakefs = "=0.60.0"
```

## Quickstart

Build an operator from `Lakefs` or call `register_lakefs_service(OperatorRegistry::get())` for URI construction:

```rust
use opendal_core::{Operator, Result};
use opendal_service_lakefs::Lakefs;

fn build_operator() -> Result<Operator> {
    let builder = Lakefs::default()
        .endpoint("http://127.0.0.1:8000")
        .username("user")
        .password("secret")
        .repository("repo")
        .branch("main");
    Operator::new(builder)
}
```
