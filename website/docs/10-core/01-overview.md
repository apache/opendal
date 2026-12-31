---
sidebar_label: Rust
slug: /core
description: Write and read an S3 object in Rust, then connect to Cloudflare R2, Google Cloud Storage, or local disk.
---

# Apache OpenDAL™ for Rust

Use the `opendal` crate to read and write objects with async or blocking Rust code.

## Installation

In a Cargo binary project, enable the S3 service and add Tokio.

```shell
cargo add opendal --features services-s3
cargo add tokio --features full
```

The in-memory service is always available. Enable other built-in services
with Cargo features such as `services-fs` or `services-s3`.

## Amazon S3

Use an existing S3 bucket and replace `my-bucket` and `us-west-2` with its
name and region. OpenDAL automatically loads credentials from
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` (also set `AWS_SESSION_TOKEN`
for temporary credentials) or from an IAM role attached to your EC2 instance.

Choose a prefix where you can write and read objects. The example creates or
overwrites `reports/hello.txt` and prints `Hello from OpenDAL!`.

Save this as `src/main.rs` and run `cargo run`.

```rust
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

The URI sets the operator root to `reports/`. Pass paths relative to this root.

## Cloudflare R2 and other S3-compatible stores

On Rust 0.60, run `cargo add opendal@0.60 --features services-r2` to enable
[Cloudflare R2](/services/r2/). Use your
[R2 S3 credentials](https://developers.cloudflare.com/r2/api/tokens/) as
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` in a separate shell without an
AWS session token. Replace the `let op` statement in `main` with the following,
substituting your account ID and bucket name.

```rust
let op = Operator::from_uri("r2://my-bucket/reports?account_id=ACCOUNT_ID")?;
```

For MinIO, use `s3://` with your server's keys, `endpoint` (for example,
`https://minio.example.com`) and signing `region` (often `us-east-1`).
The upcoming Rust 0.61 adds the `provider` option and includes the [`r2`](/services/r2/),
[`oci`](/services/oci/) and [`supabase`](/services/supabase/) schemes in `services-s3`. See
[Compatible providers](/services/s3/#compatible-providers).

## Google Cloud Storage

Enable GCS with `cargo add opendal --features services-gcs` and use
[Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials).
For example, set `GOOGLE_APPLICATION_CREDENTIALS` to the path of your
service account JSON file. Replace the operator definition with the following
line and use your GCS bucket name.

```rust
let op = Operator::from_uri("gcs://my-bucket/reports")?;
```

## Blocking vs async {#blocking-vs-async}

Use `Operator` and `.await` in async code. For synchronous code, enable
`blocking` with `cargo add opendal --features blocking`. Create a
[`blocking::Operator`](https://docs.rs/opendal/latest/opendal/blocking/struct.Operator.html)
while a Tokio runtime is current. Keep that runtime alive and call the
blocking methods outside async tasks.

```rust
use opendal::{blocking, Operator};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Runtime::new()?;
    let _guard = runtime.enter();
    let op = Operator::from_uri("s3://my-bucket/reports?region=us-west-2")?;
    let op = blocking::Operator::new(op)?;
    println!("Read {} bytes", op.read("hello.txt")?.len());
    Ok(())
}
```

## Local disk and tests

Enable `services-fs` with `cargo add opendal --features services-fs`.
To keep files on disk, replace the S3 operator with one rooted at a
writable directory. Use an absolute path.

```rust
let op = Operator::from_uri("fs:///tmp/opendal")?;
```

For a test without credentials or a service feature, reuse one `memory://` operator.
Each instance has its own store.

```rust file=rust/examples/getting-started/src/main.rs region=quickstart
```

## Next steps

- [Connecting to your storage](./03-connecting.md)
- [Common tasks](./04-tasks.md)
- [Going to production](./05-production.md)

## Reference

- [API reference](https://docs.rs/opendal/) · [Development build][dev-docs]
- [Rust guides][Rust core guides]
- [Upgrade guide][Upgrade Guide]
- [Changelog][Changelog]
- [Source][source] · [Examples][examples]
- [Community integrations for Rust](/ecosystem/?language=rust)

[dev-docs]: https://opendal.apache.org/docs/rust/opendal/
[Rust core guides]: https://opendal.apache.org/docs/rust/opendal/docs/
[Upgrade Guide]: https://opendal.apache.org/docs/rust/opendal/docs/upgrade/
[Changelog]: https://opendal.apache.org/docs/rust/opendal/docs/changelog/
[source]: https://github.com/apache/opendal/tree/main/rust
[examples]: https://github.com/apache/opendal/tree/main/rust/examples
