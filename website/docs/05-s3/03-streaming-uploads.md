---
title: Stream a large upload to S3
sidebar_label: Stream an upload
description: Upload a file incrementally, tune multipart writes, and handle source errors, timeouts and failed completion.
---

# Stream a large upload to S3

An export job can write its output to S3 as it generates records. If the
job already produces a local file and you use an AWS SDK, its
[managed transfer API](./01-choosing-a-client.md) may handle the entire
upload for you. For example, Boto3 accepts a file path and a `TransferConfig`
with `multipart_chunksize` and `max_concurrency`. Use an OpenDAL writer when
you want the same storage API
for a file, a pipe or a stream of generated data.

## Set a policy for the destination

This Rust example uses `opendal` 0.60.0 with default features plus
`services-s3` and Tokio 1 with `fs` and `io-util` on an async runtime.
Replace the bucket and region in the [connection URI](../10-core/03-connecting.md).
Supply AWS credentials that can write objects and abort multipart uploads.
Use a fresh key for each export. The example can overwrite an existing key.

```rust
use std::time::Duration;
use opendal::layers::{RetryLayer, TimeoutLayer};
use opendal::Operator;

fn destination() -> opendal::Result<Operator> {
    let op = Operator::from_uri("s3://my-bucket/reports?region=us-west-2")?;
    Ok(op
        .layer(TimeoutLayer::new().with_io_timeout(Duration::from_secs(30)))
        .layer(RetryLayer::new().with_max_times(3)))
}
```

Both layers are opt-in. The outer `RetryLayer` can retry temporary failures
up to three times per wrapped call. The inner `TimeoutLayer` bounds each
I/O attempt, so a timeout can trigger a retry. Backoff, multiple parts and
source reads can make the whole job take much longer than 30 seconds.

## Write incrementally and finish explicitly

Call `upload(&destination()?, tokio::fs::File::open("export.csv").await?).await?`
inside your async function. The same loop accepts any `AsyncRead + Unpin` source.

```rust
use tokio::io::{AsyncRead, AsyncReadExt};

async fn upload(
    op: &Operator,
    mut source: impl AsyncRead + Unpin,
) -> Result<(), Box<dyn std::error::Error>> {
    let mut writer = op
        .writer_with("export.csv")
        .chunk(8 * 1024 * 1024)
        .concurrent(4)
        .await?;

    let result: Result<(), Box<dyn std::error::Error>> = async {
        let mut buf = vec![0; 1024 * 1024];
        loop {
            let n = source.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            writer.write(buf[..n].to_vec()).await?;
        }
        writer.close().await?;
        Ok(())
    }
    .await;

    if result.is_err() {
        if let Err(err) = writer.abort().await {
            eprintln!("Could not clean up the upload: {err}");
        }
    }
    result
}
```

The loop reads up to 1 MiB at a time. The writer groups data into 8 MiB
chunks and allows up to four concurrent part uploads. Increasing either
setting can increase memory use. Four full parts alone hold 32 MiB, plus
buffering and runtime overhead. A small upload can still use a single PUT.
Setting `concurrent` alone does not split one large buffer into parts.
For very large exports, choose a chunk size that keeps the upload within
[S3's 10,000-part limit](https://docs.aws.amazon.com/AmazonS3/latest/userguide/qfacts.html).

## Handle failures

- **Source or write failure.** Stop writing and call `abort()`. Closing after
  a source error could publish a truncated export. Keep the original error
  even if cleanup also fails.
- **End of input.** Wait for `close()` to flush remaining bytes and complete
  the upload. A successful `write()` alone does not confirm completion.
- **Lost completion response.** S3 may already have committed the object.
  `abort()` cannot undo that. Check the destination against the expected
  export before replaying the job.
- **Process exit or cancellation.** Dropping a writer cannot guarantee
  cleanup. Configure an [S3 lifecycle rule](https://docs.aws.amazon.com/AmazonS3/latest/userguide/mpu-abort-incomplete-mpu-lifecycle-config.html)
  to remove abandoned multipart uploads.

To inspect the result without downloading the whole export, see
[Read byte ranges](./02-range-reads.md).
