# Concurrent Writes

OpenDAL writes parts sequentially by default. This keeps memory and request
pressure low, but one in-flight request often cannot fill the available
bandwidth on a high-latency path.

```rust
# use opendal_core::{Buffer, Operator, Result};
# async fn write_sequentially(
#     op: &Operator,
#     first: Buffer,
#     second: Buffer,
# ) -> Result<()> {
let mut writer = op.writer("large-object.bin").await?;
writer.write(first).await?;
writer.write(second).await?;
writer.close().await?;
# Ok(())
# }
```

Set `concurrent` above `1` to let services with multipart or block-based write
support upload independent parts in parallel:

```rust
# use opendal_core::{Buffer, Operator, Result};
# async fn write_concurrently(
#     op: &Operator,
#     first: Buffer,
#     second: Buffer,
# ) -> Result<()> {
let mut writer = op
    .writer_with("large-object.bin")
    .concurrent(8)
    .await?;

writer.write(first).await?;
writer.write(second).await?;
writer.close().await?;
# Ok(())
# }
```

For multipart and block writers, OpenDAL schedules part uploads through its
[`Executor`][crate::Executor] and tracks their results in a task queue. A write
call can return while earlier parts are still in flight when the queue has
capacity. [`Writer::close`][crate::Writer::close] drains the queue and performs
the final commit, so applications must always check the result from `close`.

The storage service determines the native mechanism. S3 uses multipart upload,
while Azure Blob uses block upload. Services without a concurrent write path
continue to execute sequentially even when the option is present. Check
[`Capability::write_can_multi`][crate::Capability::write_can_multi] before
tuning multipart or block writes.

## Upload from a reader

When another operator can read a stable object by range, pass a reader and
an exact byte range to the destination. This native S3 example uploads each
part directly from its source range. A failed part can reopen that range.

```rust
# use opendal_core::{Operator, Result};
# async fn transfer(source: &Operator, destination: &Operator, size: u64) -> Result<()> {
let reader = source.reader("snapshot.bin").await?;
destination.write_with("backup.bin", (reader, 0..size))
    .chunk(64 * 1024 * 1024)
    .concurrent(4)
    .await?;
# Ok(())
# }
```

Swift sends one PUT for a range up to the effective `chunk` size. For larger
ranges, `concurrent` controls how many segments Swift can stream in parallel
before it commits the Static Large Object (SLO) manifest.

WebDAV and remoteStorage use one PUT for reader input and ignore `chunk`
and `concurrent`. OneDrive streams up to 4 MiB in one PUT and larger inputs
as sequential upload-session fragments, also ignoring `chunk` and `concurrent`.

The filesystem service (`fs`) streams each range to its destination offset.
Set `chunk` to split the input into independently retryable ranges and
`concurrent` to write several ranges at once. Without `chunk`, one range
covers the entire input. `TimeoutLayer` bounds each `write_source` and
`close` call, even while data is flowing. For large transfers, choose a
smaller `chunk` or increase the write deadline with `with_operation_timeout`.
Configure `atomic_write_dir` to prevent a source failure from leaving a
partial destination file. Reader input requires `direct_io` to be disabled.

SFTP writes one range at a time and pipelines up to 16 write requests within
each range. The server's payload limit bounds each request. Set `chunk` to
limit how much data a retry replays. Without it, a retry replays the entire
input. `concurrent` does not change the SFTP pipeline depth.

FTP streams the input in order over one data connection and ignores
`concurrent`. A retry continues from the next unsent byte.

HDFS Native streams the input in order to the open HDFS file writer and ignores
`concurrent`. A temporary source error resumes from the next unsent byte; a
failure after opening the destination can leave a partial file.

WebHDFS with `atomic_write_dir` streams each `chunk` to its own temporary file,
up to `concurrent` at once, and then combines them. Without `atomic_write_dir`,
it uses one upload and ignores `chunk` and `concurrent`.

Azure Blob Storage (`azblob`) stages each non-empty `chunk` as an uncommitted
block (up to 4,000 MiB per block and 50,000 blocks per blob), up to `concurrent`
at once, and commits them with `PutBlockList`. Without `chunk`, a non-empty
range is staged as one block. Empty ranges use a single empty `PutBlob`.

Google Cloud Storage (`gcs`) streams unconditional ranges up to the effective
`chunk` size (5 MiB by default) in one JSON media request unless object metadata
or `default_storage_class` requires a resumable session. Sessions stream chunks
of up to 8 MiB sequentially. Larger unconditional ranges use concurrent XML
multipart uploads (up to 10,000 parts). Conditional
writes (`if_not_exists`, `if_version_match`, `if_version_not_match`) stream
sequentially through the JSON media or resumable upload API in 8 MiB chunks and
ignore `chunk` and `concurrent`.

The write side retains stream buffers per active request. Account separately
for source prefetch, read concurrency, and layers that cache whole objects.
Use separate concurrency limit pools so uploads waiting for reads cannot
hold all the permits those reads need.

Keep the source unchanged until completion. For mutable objects, select an
immutable version or use a strong ETag condition on the reader. Replaying
after a lost response can create duplicate versions or fail a destination
condition when an earlier attempt committed. A WebDAV metadata update may
fail after the uploaded data becomes visible.

## Tuning

Concurrent writes have two controls:

- `concurrent` is the maximum number of part uploads OpenDAL attempts to keep
  in flight. The default is `1`, and values below `1` are normalized to `1`.
- `chunk` is the target size of each part. Its default and valid range depend on
  the service.

### `concurrent`

`concurrent` is an upper bound, not a guaranteed level. Setting it to `8` does
not create eight active requests unless the input arrives quickly enough and
the object contains enough parts. Object size, request latency, and service
support can all reduce the observed concurrency.

Start with `2` or `4`, then try `8` while measuring the real workload. Higher
concurrency can improve bandwidth utilization, but it also increases in-flight
requests, buffered data, and pressure on service request limits. Once the
network or service is saturated, increasing it further can reduce throughput by
causing throttling and retries.

### `chunk`

OpenDAL buffers small writes until it can form a part of the configured size.
This avoids issuing one storage request for every small input buffer. The final
part may be smaller.

Larger chunks reduce request count and per-request overhead, but use more memory
per in-flight part and require more data to be retried after a failed upload.
Smaller chunks begin parallel work sooner, but increase request rate and may be
invalid for the service. For example, S3 multipart upload has a 5 MiB minimum
part size; OpenDAL raises smaller configured values to the service minimum.

Inspect [`Capability::write_multi_min_size`][crate::Capability::write_multi_min_size]
and [`Capability::write_multi_max_size`][crate::Capability::write_multi_max_size]
before overriding the service default. Choose a size that also keeps your
largest expected object within the service's part count limit.

With `chunk` unset, a large input buffer can become a single part. Estimate
its transfer time by dividing its size by the upload rate per active part at
your intended concurrency. At 1 MiB/s per part, an 8 MiB chunk takes about
8 seconds to transfer. If you set a request timeout on the HTTP transport,
allow extra time for request latency and slower transfers.

`opendal::layers::TimeoutLayer` (feature `layers-timeout`) bounds each async
writer method separately. A `write` can wait for a free slot, and `close` can
wait for several outstanding parts and the final commit. Concurrent parts
have no independent deadline from the layer. To give these calls more time,
use `with_operation_timeout(opendal::layers::TimeoutOperation::Write, duration)`.

## One-shot and adapter APIs

`write_with` can split one in-memory buffer into concurrent parts:

```rust
# use opendal_core::{Buffer, Operator, Result};
# async fn upload(op: &Operator, data: Buffer) -> Result<()> {
let _metadata = op
    .write_with("large-object.bin", data)
    .chunk(8 * 1024 * 1024)
    .concurrent(4)
    .await?;
# Ok(())
# }
```

With the `futures` feature, a configured writer keeps its chunking and
concurrency settings after conversion with `Writer::into_sink`,
`Writer::into_bytes_sink`, or `Writer::into_futures_async_write`.

```rust
# #[cfg(feature = "futures")]
# mod example_with_futures {
use std::io;

use futures::SinkExt;
use opendal_core::{Buffer, Operator};

async fn upload_with_sink(op: Operator, data: Buffer) -> io::Result<()> {
    let mut sink = op
        .writer_with("large-object.bin")
        .chunk(8 * 1024 * 1024)
        .concurrent(4)
        .await?
        .into_sink();

    sink.send(data).await?;
    sink.close().await?;
    Ok(())
}
# }
```

Measure end-to-end throughput and completion latency together with peak memory,
request count, retries, throttling, and the result from the final close.
