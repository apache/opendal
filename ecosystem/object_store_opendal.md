# object_store_opendal — object_store adapter

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Use an OpenDAL operator wherever Rust code expects an `object_store::ObjectStore`.

- Kind: Integration
- Language: Rust
- Package: crates.io `object_store_opendal` 0.61.0
- Installation and quickstart verified with: 0.61.0
- OpenDAL requirement for 0.61.0: opendal ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/object_store_opendal
- Links: [HTML](https://opendal.apache.org/ecosystem/object_store_opendal/), [README](https://github.com/opendal-contrib/object_store_opendal/blob/main/README.md), [Package](https://crates.io/crates/object_store_opendal), [API docs](https://docs.rs/object_store_opendal/), [Issues](https://github.com/opendal-contrib/object_store_opendal/issues)
- Upstream files: [src/store.rs](https://github.com/opendal-contrib/object_store_opendal/blob/main/src/store.rs), [examples/basic.rs](https://github.com/opendal-contrib/object_store_opendal/blob/main/examples/basic.rs), [upgrade.md](https://github.com/opendal-contrib/object_store_opendal/blob/main/upgrade.md), [Cargo.toml](https://github.com/opendal-contrib/object_store_opendal/blob/main/Cargo.toml)

Released from apache/opendal before the crate moved to opendal-contrib. Later releases come from the community repository under the same crate name.

## Installation

`object_store_opendal` 0.61 depends on `opendal` 0.60. Use the same `opendal` version in your application so both crates share one `Operator` type.

**Cargo.toml**

```toml
[dependencies]
bytes = "1"
object_store = "0.14.2"
object_store_opendal = "=0.61.0"
opendal = { version = "0.60", features = ["services-s3"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

## Quickstart

Run inside an async function that returns `Result<(), Box<dyn std::error::Error>>`.

```rust
use std::sync::Arc;

use bytes::Bytes;
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt, PutMode};
use object_store_opendal::OpendalStore;
use opendal::services::S3;
use opendal::Operator;

// Credentials are loaded from the standard AWS environment or profile chain.
let operator = Operator::new(S3::default().bucket("my-bucket").region("us-east-1"))?;
let object_store = Arc::new(OpendalStore::new(operator));

let path = Path::from("data/nested/test.txt");
let bytes = Bytes::from_static(b"hello, world! I am nested.");
object_store.put_opts(&path, bytes.clone().into(), PutMode::Create.into()).await?;
let content = object_store.get(&path).await?.bytes().await?;
```
