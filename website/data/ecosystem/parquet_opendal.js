/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

// Listed at /ecosystem/parquet_opendal/. See README.md in this directory for the format.
module.exports = {
  name: "parquet_opendal",
  title: "Parquet async reader and writer",
  kind: "integration",
  language: "rust",
  maintainer: "opendal-contrib",
  status: "community",
  summary: "Async Parquet reader and writer that stream Arrow record batches through OpenDAL.",
  verifiedVersion: "0.11.0",
  compatibleOpendal: "opendal 0.60",
  package: {
    ecosystem: "crates.io",
    coordinate: "parquet_opendal",
    version: "0.11.0",
    published: true,
    note: "Released from apache/opendal before the crate moved to opendal-contrib. Later releases come from the community repository under the same crate name.",
  },
  links: {
    repo: "https://github.com/opendal-contrib/parquet_opendal",
    readme: "https://github.com/opendal-contrib/parquet_opendal/blob/main/README.md",
    registry: "https://crates.io/crates/parquet_opendal",
    docs: "https://docs.rs/parquet_opendal/",
    issues: "https://github.com/opendal-contrib/parquet_opendal/issues",
    files: [
      {
        label: "src/async_reader.rs",
        url: "https://github.com/opendal-contrib/parquet_opendal/blob/main/src/async_reader.rs",
      },
      {
        label: "src/async_writer.rs",
        url: "https://github.com/opendal-contrib/parquet_opendal/blob/main/src/async_writer.rs",
      },
      {
        label: "examples/async_reader.rs",
        url: "https://github.com/opendal-contrib/parquet_opendal/blob/main/examples/async_reader.rs",
      },
      {
        label: "examples/async_writer.rs",
        url: "https://github.com/opendal-contrib/parquet_opendal/blob/main/examples/async_writer.rs",
      },
    ],
  },
  installation: [
    "Keep `arrow` and `parquet` on the version `parquet_opendal` depends on.",
    {
      language: "toml",
      title: "Cargo.toml",
      code: `[dependencies]
arrow = "60.2"
futures = "0.3"
opendal = { version = "0.60", features = ["services-s3"] }
parquet = { version = "60.2", default-features = false, features = ["async", "arrow"] }
parquet_opendal = "0.11"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }`,
    },
  ],
  quickstart: [
    "Read the first record batch of a Parquet file. Run inside an async function that returns `Result<(), Box<dyn std::error::Error>>`.",
    {
      language: "rust",
      code: `use futures::StreamExt;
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
let batch = stream.next().await.transpose()?;`,
    },
  ],
};
