# Apache OpenDAL for Rust · 0.60.0

Run `cargo add opendal --features services-s3` and `cargo add tokio --features full`.
The default features register enabled services before `main`.

## Connect to Amazon S3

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

Construct the operator synchronously. Await each I/O operation and preserve
its error kind when adding context. Handle `ErrorKind::NotFound` only when
absence is expected.

## Connect to Cloudflare R2

Set `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` to the R2 access keys
in a shell without an AWS session token.
Replace the operator definition in the S3 example with the following,
using your account ID and bucket name. Only use trusted endpoints.
Keep credentials out of the URI.

```rust
let op = Operator::from_uri((
    "s3://my-bucket/reports",
    [
        ("region", "auto"),
        ("endpoint", "https://ACCOUNT_ID.r2.cloudflarestorage.com"),
    ],
))?;
```

## Transfer data

- Read `2025.csv` to access `reports/2025.csv`.
  Use `op.info().capability()` to check optional operations on this stack.
- `op.read(path).await?` returns a `Buffer`. Use `to_vec()` when a contiguous
  allocation is needed. For a bounded read use
  `op.read_with(path).range(0..1024).await?`. The end is exclusive.
- For large inputs use `op.reader(path).await?.into_bytes_stream(..).await?`
  with `futures::TryStreamExt`. Process each chunk before fetching the next.
  For uploads use `let mut writer = op.writer(path).await?;`, await each
  `writer.write(chunk)` and finish with `writer.close().await?`. On source
  failure abort the unfinished writer and report cleanup failures too.
- `op.list("daily/").await?` collects entries. Stream large directories with
  `op.lister("daily/").await?` and `try_next().await?`. Use `entry.path()`
  directly. Keep the trailing slash for directory operations.
- For a consumer of the `object_store::ObjectStore` trait, use the separate
  `object_store_opendal` crate and `object_store_opendal::OpendalStore::new(op)`.
  Check that the adapter and application resolve compatible versions of both
  crates. Two different versions of the same trait are distinct Rust types.

For isolated tests, use `memory://` without credentials. Reuse the same
operator within a test because each new connection has its own store.
