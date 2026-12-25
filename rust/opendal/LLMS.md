# Apache OpenDAL for Rust · 0.60.0

Use the `opendal` facade with default features and Tokio (`cargo add tokio
--features full`). The defaults register enabled services before `main`.
Memory is always available. For S3 add the `services-s3` feature. A service
crate in the dependency graph alone does not imply registration.

## Test a complete operation

```rust
use opendal::{ErrorKind, Operator, Result};

#[tokio::main]
async fn main() -> Result<()> {
    let op = Operator::from_uri("memory://")?;
    op.write("hello.txt", "Hello").await?;
    let bytes = op.read("hello.txt").await?;
    assert_eq!(bytes.to_vec(), b"Hello");
    assert_eq!(op.stat("hello.txt").await?.content_length(), 5);
    op.delete("hello.txt").await?;
    match op.read("hello.txt").await {
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
        Ok(_) => panic!("expected a missing object"),
    }
}
```

Each fresh memory operator has its own store. Clone the operator to share it
across tasks. Construction is synchronous. Await each I/O operation and keep
its error kind when adding application context.

## Connect and transfer

- Pass a trusted URI and extra options as one tuple, for example
  `Operator::from_uri(("s3://my-bucket/reports", [("region", "us-west-2")]))?`.
  Keep credentials separate. Read `2025.csv` to access `reports/2025.csv`.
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
