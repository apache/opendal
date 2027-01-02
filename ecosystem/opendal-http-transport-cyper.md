# opendal-http-transport-cyper — Cyper HTTP transport

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

HTTP transport for OpenDAL powered by Cyper on the Compio runtime.

- Kind: Extension
- Language: Rust
- Package: crates.io `opendal-http-transport-cyper` 0.60.0
- Installation and quickstart verified with: 0.60.0
- OpenDAL requirement for 0.60.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/opendal-compio
- Links: [HTML](https://opendal.apache.org/ecosystem/opendal-http-transport-cyper/), [README](https://github.com/opendal-contrib/opendal-compio/blob/main/http-transports/cyper/README.md), [Package](https://crates.io/crates/opendal-http-transport-cyper), [API docs](https://docs.rs/opendal-http-transport-cyper), [Issues](https://github.com/opendal-contrib/opendal-compio/issues)
- Upstream files: [http-transports/cyper/src/lib.rs](https://github.com/opendal-contrib/opendal-compio/blob/main/http-transports/cyper/src/lib.rs)

Moved to opendal-contrib in OpenDAL 0.61 and maintained independently outside the ASF release process.

## Installation

Depend on `opendal-http-transport-cyper` alongside `opendal-core`:

**Cargo.toml**

```toml
[dependencies]
opendal-core = "0.60"
opendal-service-http = "0.60"
opendal-http-transport-cyper = "=0.60.0"
```

## Quickstart

Attach `CyperTransport` to an operator's `OperationContext` and run inside Compio:

```rust
use opendal_core::{HttpTransporter, Operator};
use opendal_http_transport_cyper::CyperTransport;
use opendal_service_http::Http;

fn build_operator() -> opendal_core::Result<Operator> {
    let op = Operator::new(Http::default().endpoint("https://example.com"))?;
    let transport = HttpTransporter::new(CyperTransport::new());
    let context = op.base_context().with_http_transport(transport);
    Ok(op.with_context(context))
}
```
