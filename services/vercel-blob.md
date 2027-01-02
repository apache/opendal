# vercel-blob — Vercel Blob

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Install this service separately. The `opendal` crate does not include it as a `services-*` feature.

Object storage backed by Vercel Blob.

- Category: Object Storage
- Language: Rust
- Package: crates.io `opendal-service-vercel-blob` 0.60.0
- Installation and quickstart verified with: 0.60.0
- OpenDAL requirement for 0.60.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-vercel
- Links: [HTML](https://opendal.apache.org/services/vercel-blob/), [README](https://github.com/opendal-contrib/opendal-vercel/blob/main/vercel-blob/README.md), [Package](https://crates.io/crates/opendal-service-vercel-blob), [API docs](https://docs.rs/opendal-service-vercel-blob), [Issues](https://github.com/opendal-contrib/opendal-vercel/issues)
- Upstream files: [vercel-blob/src/backend.rs](https://github.com/opendal-contrib/opendal-vercel/blob/main/vercel-blob/src/backend.rs), [vercel-blob/src/config.rs](https://github.com/opendal-contrib/opendal-vercel/blob/main/vercel-blob/src/config.rs)

Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.

## Installation

Depend on `opendal-service-vercel-blob` directly alongside `opendal-core`:

**Cargo.toml**

```toml
[dependencies]
opendal-core = "0.60"
opendal-service-vercel-blob = "=0.60.0"
```

## Quickstart

Build an operator from `VercelBlob` or call `register_vercel_blob_service(OperatorRegistry::get())` for URI construction:

```rust
use opendal_core::{Operator, Result};
use opendal_service_vercel_blob::VercelBlob;

fn build_operator() -> Result<Operator> {
    let builder = VercelBlob::default().token("vercel_blob_rw_token");
    Operator::new(builder)
}
```
