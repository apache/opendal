# hf3fs — DeepSeek 3FS

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Install this service separately. The `opendal` crate does not include it as a `services-*` feature.

Access DeepSeek 3FS through the Linux USRBIO shared-memory interface. For filesystem-only access without USRBIO, use the built-in fs service on a mounted 3FS path.

- Category: File Storage
- Language: Rust
- Package: crates.io `opendal-service-hf3fs` 0.60.0
- Installation and quickstart verified with: 0.60.0
- OpenDAL requirement for 0.60.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-service-hf3fs
- Links: [HTML](https://opendal.apache.org/services/hf3fs/), [README](https://github.com/opendal-contrib/opendal-service-hf3fs/blob/main/README.md), [Package](https://crates.io/crates/opendal-service-hf3fs), [API docs](https://docs.rs/opendal-service-hf3fs), [Issues](https://github.com/opendal-contrib/opendal-service-hf3fs/issues)
- Upstream files: [src/backend.rs](https://github.com/opendal-contrib/opendal-service-hf3fs/blob/main/src/backend.rs), [src/config.rs](https://github.com/opendal-contrib/opendal-service-hf3fs/blob/main/src/config.rs)

Maintained independently under opendal-contrib outside the ASF release process. Published 0.60.0 delegated root deletion to fs (clearing children under the configured root); the community main branch rejects deleting the configured root.

## Installation

Depend on `opendal-service-hf3fs` alongside `opendal-core` and `opendal-executor-tokio` (for filesystem-only access on a mounted 3FS directory, use the built-in `fs` service instead):

**Cargo.toml**

```toml
[dependencies]
opendal-core = "0.60"
opendal-executor-tokio = "0.60"
opendal-service-hf3fs = "=0.60.0"
```

## Quickstart

Configure `Hf3fs` with the mounted 3FS root and attach a Tokio executor:

```rust
use opendal_core::{Executor, OperationContext, Operator, Result};
use opendal_executor_tokio::TokioExecutor;
use opendal_service_hf3fs::Hf3fs;

fn build_operator() -> Result<Operator> {
    let builder = Hf3fs::default()
        .root("/mnt/3fs/data")
        .library_path("/opt/3fs/lib/libhf3fs_api_shared.so");
    let context = OperationContext::new()
        .with_executor(Executor::with(TokioExecutor::default()));
    Ok(Operator::new(builder)?.with_context(context))
}
```
