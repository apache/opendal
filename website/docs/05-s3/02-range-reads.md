---
title: Read selected byte ranges from a large S3 object
sidebar_label: Read byte ranges
description: Read a header, combine nearby index reads and stream a large selection without downloading the whole S3 object.
---

# Read selected byte ranges from a large S3 object

Suppose a report stores a four-byte signature at the start, two small index
blocks near each other and a large block of records further on. Read the
signature directly, fetch the index entries together and stream the records.
If you already use an AWS client, [S3 GetObject][get] accepts one inclusive
range per request. For example, `Range: bytes=0-3` reads the signature.

## Read the header

These Rust examples use `opendal` 0.60.0 with default features plus
`services-s3`, `futures` 0.3 and a Tokio runtime. Pass the functions a shared
[operator](../10-core/03-connecting.md) such as
`Operator::from_uri("s3://my-bucket/reports?region=us-west-2")?`.
Use your bucket and region and supply AWS credentials with read access.
The examples assume an immutable `reports/data.bin` of at least 16 MiB.

```rust
use opendal::{Buffer, Operator};

async fn header(op: &Operator) -> opendal::Result<Buffer> {
    op.read_with("data.bin").range(0..4).await
}
```

Rust excludes the end offset. Check the returned length before parsing a
fixed-width field if the object could be shorter than expected. If the key can
change during a scan, use the same ETag with `if_match` on `read_with` and
`reader_with` and [handle a failed condition](../04-specifications/02-conditional-operations.mdx).

## Fetch nearby index blocks together

```rust
async fn index_blocks(op: &Operator) -> opendal::Result<Vec<Buffer>> {
    let reader = op.reader("data.bin").await?;
    reader.fetch(vec![8192..12288, 0..4096]).await
}
```

Rust's async `Reader::fetch` sorts ranges for planning and returns one buffer
per input in the **original order**. Here the first buffer starts at offset
8192. The default `gap` merges ranges separated by at most 1 MiB, so the
reader plans one 12 KiB span for 8 KiB of results. Reading the extra 4 KiB
can save a round trip. A configured read chunk size can split a merged span
into several requests.

For sparse selections, reduce `gap` to limit extra traffic. At zero, only
adjacent or overlapping ranges merge. This example then has two 4 KiB spans.
The threshold applies to each gap, so a long chain of nearby ranges can still
produce a large read.

- With **Rust 0.60.0**, open the reader with `op.reader_with("data.bin").gap(0).await?` and call `fetch` as above.
- The [per-fetch API](https://github.com/apache/opendal/pull/10167) is unavailable in 0.60.0. On builds that include it, use `reader.fetch_with(ranges).gap(0).await?` and leave `gap` off the reader.

`gap` only affects multi-range fetches. It has no effect on a single read or stream.

## Stream a large block

When you can process the block incrementally, consume each chunk as it arrives.
For example, count newline bytes in the second 8 MiB of the object.

```rust
use futures::TryStreamExt;

async fn count_newlines(op: &Operator) -> Result<usize, Box<dyn std::error::Error>> {
    let mib = 1024 * 1024;
    let reader = op.reader("data.bin").await?;
    let mut stream = reader.into_bytes_stream(8 * mib..16 * mib).await?;
    let mut count = 0;
    while let Some(chunk) = stream.try_next().await? {
        count += chunk.iter().filter(|&&byte| byte == b'\n').count();
    }
    Ok(count)
}
```

Chunk boundaries can fall inside records. Keep any unfinished record for the
next chunk if you parse lines. To produce a new object incrementally, see
[Stream an upload](./03-streaming-uploads.md). For SDK options in your
language, see [Choose an S3 client](./01-choosing-a-client.md).

[get]: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html
