# dav-server-opendalfs — WebDAV server backend

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

A `dav-server` filesystem that serves any OpenDAL service over WebDAV.

- Kind: Integration
- Language: Rust
- Package: crates.io `dav-server-opendalfs` 0.8.0
- Installation and quickstart verified with: 0.8.0
- OpenDAL requirement for 0.8.0: opendal-core ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/dav-server-opendalfs
- Links: [HTML](https://opendal.apache.org/ecosystem/dav-server-opendalfs/), [README](https://github.com/opendal-contrib/dav-server-opendalfs/blob/main/README.md), [Package](https://crates.io/crates/dav-server-opendalfs), [API docs](https://docs.rs/dav-server-opendalfs/), [Issues](https://github.com/opendal-contrib/dav-server-opendalfs/issues)
- Upstream files: [src/fs.rs](https://github.com/opendal-contrib/dav-server-opendalfs/blob/main/src/fs.rs), [tests/webdav_loopback.rs](https://github.com/opendal-contrib/dav-server-opendalfs/blob/main/tests/webdav_loopback.rs), [upgrade.md](https://github.com/opendal-contrib/dav-server-opendalfs/blob/main/upgrade.md)

Released from apache/opendal before the crate moved to opendal-contrib. Later releases come from the community repository under the same crate name.

## Installation

The crate re-exports `dav_server`. Keep your direct `opendal` dependency on 0.60 so `OpendalFs::new` receives the matching `Operator` type.

**Cargo.toml**

```toml
[dependencies]
dav-server-opendalfs = "=0.8.0"
opendal = "0.60"
```

## Quickstart

Run inside an async function that returns `Result<(), Box<dyn std::error::Error>>`.

```rust
use dav_server_opendalfs::dav_server::davpath::DavPath;
use dav_server_opendalfs::dav_server::fs::DavFileSystem;
use dav_server_opendalfs::OpendalFs;
use opendal::services::Memory;
use opendal::Operator;

let op = Operator::new(Memory::default())?;
let webdavfs = OpendalFs::new(op);

let metadata = webdavfs.metadata(&DavPath::new("/").unwrap()).await.unwrap();
println!("{}", metadata.is_dir());
```
