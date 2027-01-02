# vercel-artifacts — Vercel Remote Cache

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Install this service separately. The `opendal` crate does not include it as a `services-*` feature.

Remote build cache storage backed by Vercel Remote Cache (Turborepo Artifacts).

- Category: Cloud SaaS
- Language: Rust
- Package: crates.io `opendal-service-vercel-artifacts` 0.60.0
- Installation and quickstart verified with: 0.60.0
- OpenDAL requirement for 0.60.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-vercel
- Links: [HTML](https://opendal.apache.org/services/vercel-artifacts/), [README](https://github.com/opendal-contrib/opendal-vercel/blob/main/vercel-artifacts/README.md), [Package](https://crates.io/crates/opendal-service-vercel-artifacts), [API docs](https://docs.rs/opendal-service-vercel-artifacts), [Issues](https://github.com/opendal-contrib/opendal-vercel/issues)
- Upstream files: [vercel-artifacts/src/backend.rs](https://github.com/opendal-contrib/opendal-vercel/blob/main/vercel-artifacts/src/backend.rs), [vercel-artifacts/src/config.rs](https://github.com/opendal-contrib/opendal-vercel/blob/main/vercel-artifacts/src/config.rs)

Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.

## Installation

Depend on `opendal-service-vercel-artifacts` directly alongside `opendal-core`:

**Cargo.toml**

```toml
[dependencies]
opendal-core = "0.60"
opendal-service-vercel-artifacts = "=0.60.0"
```

## Quickstart

Build an operator from `VercelArtifacts` or call `register_vercel_artifacts_service(OperatorRegistry::get())` for URI construction:

```rust
use opendal_core::{Operator, Result};
use opendal_service_vercel_artifacts::VercelArtifacts;

fn build_operator() -> Result<Operator> {
    let builder = VercelArtifacts::default().access_token("token");
    Operator::new(builder)
}
```
