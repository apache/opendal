# parquet_opendal — Parquet async reader and writer

> Maintained by opendal-contrib outside the Apache Software Foundation. Community releases are not ASF releases, and the Apache OpenDAL PMC does not maintain, endorse, support, or handle security issues for this project.

Async Parquet reader and writer that stream Arrow record batches through OpenDAL.

- Kind: Integration
- Language: Rust
- Package: crates.io `parquet_opendal` 0.11.0
- Installation and quickstart verified with: 0.11.0
- OpenDAL requirement for 0.11.0: opendal ^0.60.0
- Maintainer: opendal-contrib
- Repository: https://github.com/opendal-contrib/parquet_opendal
- Links: [HTML](https://opendal.apache.org/ecosystem/parquet_opendal/), [README](https://github.com/opendal-contrib/parquet_opendal/blob/main/README.md), [Package](https://crates.io/crates/parquet_opendal), [API docs](https://docs.rs/parquet_opendal/), [Issues](https://github.com/opendal-contrib/parquet_opendal/issues)
- Upstream files: [src/async_reader.rs](https://github.com/opendal-contrib/parquet_opendal/blob/main/src/async_reader.rs), [src/async_writer.rs](https://github.com/opendal-contrib/parquet_opendal/blob/main/src/async_writer.rs), [examples/async_reader.rs](https://github.com/opendal-contrib/parquet_opendal/blob/main/examples/async_reader.rs), [examples/async_writer.rs](https://github.com/opendal-contrib/parquet_opendal/blob/main/examples/async_writer.rs)

Released from apache/opendal before the crate moved to opendal-contrib. Later releases come from the community repository under the same crate name.

## Installation

Keep `arrow` and `parquet` on the version `parquet_opendal` depends on.

**Cargo.toml**

```toml
[dependencies]
arrow = "60.2"
futures = "0.3"
opendal = { version = "0.60", features = ["services-s3"] }
parquet = { version = "60.2", default-features = false, features = ["async", "arrow"] }
parquet_opendal = "=0.11.0"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

## Quickstart

Read the first record batch of a Parquet file. Run inside an async function that returns `Result<(), Box<dyn std::error::Error>>`.

```rust
use futures::StreamExt;
use opendal::services::S3;
use opendal::Operator;
use parquet::arrow::ParquetRecordBatchStreamBuilder;
use parquet_opendal::AsyncReader;

let operator = Operator::new(S3::default().bucket("my_bucket").region("my_region"))?;
let path = "/path/to/file.parquet";

let content_len = operator.stat(path).await?.content_length();
let reader = operator.reader_with(path).concurrent(16).await?;
let reader = AsyncReader::new(reader, content_len).with_prefetch_footer_size(512 * 1024);
let mut stream = ParquetRecordBatchStreamBuilder::new(reader).await?.build()?;
let batch = stream.next().await.transpose()?;
```
