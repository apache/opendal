# cloudflare-kv — Cloudflare Workers KV

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Install this service separately. The `opendal` crate does not include it as a `services-*` feature.

Global low-latency key-value storage backed by Cloudflare Workers KV.

- Category: Key-Value
- Language: Rust
- Package: crates.io `opendal-service-cloudflare-kv` 0.60.0
- Installation and quickstart verified with: 0.60.0
- OpenDAL requirement for 0.60.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-cloudflare
- Links: [HTML](https://opendal.apache.org/services/cloudflare-kv/), [README](https://github.com/opendal-contrib/opendal-cloudflare/blob/main/cloudflare-kv/README.md), [Package](https://crates.io/crates/opendal-service-cloudflare-kv), [API docs](https://docs.rs/opendal-service-cloudflare-kv), [Issues](https://github.com/opendal-contrib/opendal-cloudflare/issues)
- Upstream files: [cloudflare-kv/src/backend.rs](https://github.com/opendal-contrib/opendal-cloudflare/blob/main/cloudflare-kv/src/backend.rs), [cloudflare-kv/src/config.rs](https://github.com/opendal-contrib/opendal-cloudflare/blob/main/cloudflare-kv/src/config.rs)

Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.

## Installation

Depend on `opendal-service-cloudflare-kv` directly alongside `opendal-core`:

**Cargo.toml**

```toml
[dependencies]
opendal-core = "0.60"
opendal-service-cloudflare-kv = "=0.60.0"
```

## Quickstart

Build an operator from `CloudflareKv` or call `register_cloudflare_kv_service(OperatorRegistry::get())` for URI construction:

```rust
use opendal_core::{Operator, Result};
use opendal_service_cloudflare_kv::CloudflareKv;

fn build_operator() -> Result<Operator> {
    let builder = CloudflareKv::default()
        .api_token("token")
        .account_id("account_id")
        .namespace_id("namespace_id");
    Operator::new(builder)
}
```
