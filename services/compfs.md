# compfs — Local files with compio

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Install this service separately. The `opendal` crate does not include it as a `services-*` feature.

Asynchronous local filesystem storage powered by the compio runtime.

- Category: File Storage
- Language: Rust
- Package: crates.io `opendal-service-compfs` 0.60.0
- Installation and quickstart verified with: 0.60.0
- OpenDAL requirement for 0.60.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-compio
- Links: [HTML](https://opendal.apache.org/services/compfs/), [README](https://github.com/opendal-contrib/opendal-compio/blob/main/services/compfs/README.md), [Package](https://crates.io/crates/opendal-service-compfs), [API docs](https://docs.rs/opendal-service-compfs), [Issues](https://github.com/opendal-contrib/opendal-compio/issues)
- Upstream files: [services/compfs/src/backend.rs](https://github.com/opendal-contrib/opendal-compio/blob/main/services/compfs/src/backend.rs), [services/compfs/src/config.rs](https://github.com/opendal-contrib/opendal-compio/blob/main/services/compfs/src/config.rs)

Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.

## Installation

Depend on `opendal-service-compfs` directly alongside `opendal-core`:

**Cargo.toml**

```toml
[dependencies]
opendal-core = "0.60"
opendal-service-compfs = "=0.60.0"
```

## Quickstart

Build an operator from `Compfs` or call `register_compfs_service(OperatorRegistry::get())` for URI construction:

```rust
use opendal_core::{Operator, Result};
use opendal_service_compfs::Compfs;

fn build_operator() -> Result<Operator> {
    let builder = Compfs::default().root("/tmp/opendal");
    Operator::new(builder)
}
```
