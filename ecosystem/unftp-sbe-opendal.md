# unftp-sbe-opendal — FTP server backend

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

A libunftp storage back-end that serves any OpenDAL service over FTP.

- Kind: Integration
- Language: Rust
- Package: crates.io `unftp-sbe-opendal` 0.5.0
- Installation and quickstart verified with: 0.5.0
- OpenDAL requirement for 0.5.0: opendal ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/unftp-sbe-opendal
- Links: [HTML](https://opendal.apache.org/ecosystem/unftp-sbe-opendal/), [README](https://github.com/opendal-contrib/unftp-sbe-opendal/blob/main/README.md), [Package](https://crates.io/crates/unftp-sbe-opendal), [API docs](https://docs.rs/unftp-sbe-opendal/), [Issues](https://github.com/opendal-contrib/unftp-sbe-opendal/issues)
- Upstream files: [src/lib.rs](https://github.com/opendal-contrib/unftp-sbe-opendal/blob/main/src/lib.rs), [examples/main.rs](https://github.com/opendal-contrib/unftp-sbe-opendal/blob/main/examples/main.rs), [tests/ftp_loopback.rs](https://github.com/opendal-contrib/unftp-sbe-opendal/blob/main/tests/ftp_loopback.rs)

Released from apache/opendal before the crate moved to opendal-contrib. Later releases come from the community repository under the same crate name.

## Installation

Enable the `opendal` service features your server needs.

**Cargo.toml**

```toml
[dependencies]
anyhow = "1"
libunftp = "0.27"
opendal = { version = "0.60", features = ["services-s3"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
unftp-sbe-opendal = "=0.5.0"
```

## Quickstart

Run inside an async function that returns `Result<(), Box<dyn std::error::Error + Send + Sync>>`.

```rust
use opendal::Operator;
use unftp_sbe_opendal::OpendalStorage;

// Create any service desired
let op = Operator::new(opendal::services::Memory::default())?;

// Wrap the operator with `OpendalStorage`
let backend = OpendalStorage::new(op);

// Build the actual unftp server and start it
let server = libunftp::ServerBuilder::new(Box::new(move || backend.clone())).build()?;
server.listen("0.0.0.0:2121").await?;
```
