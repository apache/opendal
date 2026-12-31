# Apache OpenDAL™ Rust Core: One Layer, All Storage.

[![Build Status]][actions] [![Latest Version]][crates.io] [![Crate Downloads]][crates.io] [![chat]][discord]

[build status]: https://img.shields.io/github/actions/workflow/status/apache/opendal/ci_core.yml?branch=main
[actions]: https://github.com/apache/opendal/actions?query=branch%3Amain
[latest version]: https://img.shields.io/crates/v/opendal.svg
[crates.io]: https://crates.io/crates/opendal
[crate downloads]: https://img.shields.io/crates/d/opendal.svg
[chat]: https://img.shields.io/discord/1081052318650339399
[discord]: https://opendal.apache.org/discord

Apache OpenDAL™ is an Open Data Access Layer that enables seamless interaction with diverse storage services.

<img src="https://opendal.apache.org/img/architectural.png" alt="OpenDAL Architectural" width="61.8%" />

## Useful Links

- **User guide**: [opendal.apache.org/docs/core](https://opendal.apache.org/docs/core) — install, operations, layers, idioms, and extending the core.
- **API reference**: [docs.rs/opendal](https://docs.rs/opendal/) (release) | [dev](https://opendal.apache.org/docs/rust/opendal/)
- **Services & configuration**: [opendal.apache.org/services](https://opendal.apache.org/services)
- **Concepts**: [opendal.apache.org/docs/concepts](https://opendal.apache.org/docs/concepts)
- [Upgrade Guide](https://github.com/apache/opendal/blob/main/rust/core/src/docs/upgrade.md) | [Release Notes](https://github.com/apache/opendal/blob/main/CHANGELOG.md) | [Proposals](https://github.com/apache/opendal/discussions/categories/proposals)
- [Examples](https://github.com/apache/opendal/tree/main/rust/examples)

## Installation

In a Cargo binary project, enable S3 and add Tokio for the async runtime.

```shell
cargo add opendal --features services-s3
cargo add tokio --features full
```

OpenDAL's default features automatically register enabled services.
Add the `services-*` feature for each additional service you need.

## Quickstart

Use an existing S3 bucket and replace `my-bucket` and `us-west-2` with its
name and region. OpenDAL automatically loads credentials from
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` (also set `AWS_SESSION_TOKEN`
for temporary credentials) or from an IAM role attached to your EC2 instance.

Choose a prefix where you can write and read objects. The example creates or
overwrites `reports/hello.txt` and prints `Hello from OpenDAL!`.

Save this as `src/main.rs` and run `cargo run`.

```rust,no_run
use opendal::{Operator, Result};

#[tokio::main]
async fn main() -> Result<()> {
    let op = Operator::from_uri("s3://my-bucket/reports?region=us-west-2")?;
    op.write("hello.txt", "Hello from OpenDAL!").await?;
    let data = op.read("hello.txt").await?;
    println!("{}", String::from_utf8_lossy(&data.to_vec()));
    Ok(())
}
```

For Cloudflare R2, set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` to
your R2 access keys. Unset `AWS_SESSION_TOKEN` if you previously used
temporary AWS credentials in the same shell.
With Rust 0.60, run `cargo add opendal@0.60 --features services-r2` first.
Replace the account ID and bucket name, then call `let op = r2_operator()?;`
in `main`.

```rust
use opendal::{Operator, Result};

fn r2_operator() -> Result<Operator> {
    Operator::from_uri("r2://my-bucket/reports?account_id=ACCOUNT_ID")
}
```

For MinIO, use `s3://` with your server's keys, `endpoint` (for example,
`https://minio.example.com`) and signing `region` (often `us-east-1`).
The upcoming Rust 0.61 adds the `provider` option and includes the `r2`, `oci`
and `supabase` schemes in `services-s3`. See
[Compatible providers](https://opendal.apache.org/services/s3#compatible-providers)
for the full provider list.

For tests, `Operator::from_uri("memory://")?` needs no extra feature or
credentials. Reuse the operator to share data within a test.

See [Getting started](https://opendal.apache.org/docs/core/getting-started)
and [Connecting to your storage](https://opendal.apache.org/docs/core/connecting).

## Services

OpenDAL talks to built-in and community backends through one API. A selection of built-in services by category:

| Type                       | Services                                                        |
|----------------------------|-----------------------------------------------------------------|
| Standard Protocols         | ftp, http, sftp, webdav, remotestorage                          |
| Object Storage             | s3, gcs, azblob, oss, cos, obs, tos, b2, swift, …              |
| File Storage               | fs, hdfs, hdfs-native, azdls, azfile, webhdfs, goosefs, …      |
| Consumer Cloud Storage     | gdrive, onedrive, dropbox, aliyun-drive, koofr, …              |
| Key-Value & Database       | redis, mysql, postgresql, redb, dashmap, …                     |
| Cache                      | memcached, moka, foyer, ghac                                   |

[Services](https://opendal.apache.org/services) provides configuration references
for built-in services and installation instructions, quickstarts, and links for
community services.

## Layers

Wrap an operator with layers to add retry, logging, timeout, metrics, and other
cross-cutting behavior without touching your storage code. Retry, logging,
timeout, and concurrency limit are enabled by default. If you disable default
features, enable `layers-retry` to use `RetryLayer`.

```rust
# #[cfg(feature = "layers-retry")]
# {
use opendal::layers::RetryLayer;
use opendal::{Operator, Result};

fn build_operator() -> Result<Operator> {
    let op = Operator::from_uri("s3://my-bucket/reports?region=us-west-2")?;
    Ok(op.layer(RetryLayer::new()))
}
# }
```

See [Going to production](https://opendal.apache.org/docs/core/production) and the
[`layers` module](https://docs.rs/opendal/latest/opendal/layers/index.html).

## Contributing

Check out the [CONTRIBUTING](https://github.com/apache/opendal/blob/main/CONTRIBUTING.md) guide for building, testing, and
submitting changes to the core.

## Used by

Check out the [users](https://github.com/apache/opendal/blob/main/rust/users.md) list for more details on who is using OpenDAL.

## Branding

The first and most prominent mentions must use the full form: **Apache OpenDAL™** of the name for any individual usage (webpage, handout, slides, etc.) Depending on the context and writing style, you should use the full form of the name sufficiently often to ensure that readers clearly understand the association of both the OpenDAL project and the OpenDAL software product to the ASF as the parent organization.

For more details, see the [Apache Product Name Usage Guide](https://www.apache.org/foundation/marks/guide).

## License and Trademarks

Licensed under the Apache License, Version 2.0: <http://www.apache.org/licenses/LICENSE-2.0>

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or trademarks of the Apache Software Foundation.
