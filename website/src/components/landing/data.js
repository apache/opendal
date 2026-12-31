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

// Content model for the landing page. All copy and catalog data lives here so
// the section components stay presentational. Code samples are taken from the
// real binding APIs so the page never drifts from the libraries it advertises.

import bindings from "@site/data/bindings";
import { categories, builtins } from "@site/data/service-catalog";

export const REPO_URL = "https://github.com/apache/opendal";
export const DOCS_URL = "/docs/";
export const DISCORD_URL = "https://discord.gg/XQy8yGR2dg";

export const heroStats = [
  { value: String(Object.keys(bindings).length), label: "languages" },
  { value: "5k+", label: "stars" },
  { value: "10M+", label: "downloads" },
  { value: "50+", label: "services" },
];

// One operator model across ecosystems. Each binding follows its own API style.
export const codeSamples = [
  {
    id: "rust",
    label: "Rust",
    language: "rust",
    install: "$ cargo add [opendal](/docs/core) --features services-s3",
    code: `use opendal::services::S3;
use opendal::Operator;

// Use your bucket and region.
// OpenDAL automatically reads AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY
// or uses the EC2 instance's IAM role.
let builder = S3::default().bucket("my-bucket").region("us-west-2");
let op = Operator::new(builder)?;

op.write("hello.txt", "Hello, World!").await?;
let bytes = op.read("hello.txt").await?;`,
  },
  {
    id: "java",
    label: "Java",
    language: "java",
    install: "[org.apache.opendal:opendal](/docs/bindings/java)",
    code: `import org.apache.opendal.AsyncOperator;
import java.util.HashMap;
import java.util.Map;

// Include the native JAR for your platform.
// Use your bucket and region.
// OpenDAL automatically reads AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY
// or uses the EC2 instance's IAM role.
Map<String, String> conf = new HashMap<>();
conf.put("bucket", "my-bucket");
conf.put("region", "us-west-2");
try (AsyncOperator op = AsyncOperator.of("s3", conf)) {
    op.write("hello.txt", "Hello, World!").join();
    byte[] data = op.read("hello.txt").join();
}`,
  },
  {
    id: "python",
    label: "Python",
    language: "python",
    install: "$ pip install [opendal](/docs/bindings/python)",
    code: `import opendal

# Use your bucket and region.
# OpenDAL automatically reads AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY
# or uses the EC2 instance's IAM role.
op = opendal.Operator("s3", bucket="my-bucket", region="us-west-2")

op.write("hello.txt", b"Hello, World!")
data = op.read("hello.txt")`,
  },
  {
    id: "node",
    label: "Node.js",
    language: "javascript",
    install: "$ npm install [opendal](/docs/bindings/nodejs)",
    code: `import { Operator } from "opendal";

// Use your bucket and region. Run as an .mjs file.
// OpenDAL automatically reads AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY
// or uses the EC2 instance's IAM role.
const op = new Operator("s3", { bucket: "my-bucket", region: "us-west-2" });

await op.write("hello.txt", "Hello, World!");
const data = await op.read("hello.txt");`,
  },
  {
    id: "ruby",
    label: "Ruby",
    language: "ruby",
    install: "$ gem install [opendal](/docs/bindings/ruby)",
    code: `require "opendal"

# Use your bucket and region.
# OpenDAL automatically reads AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY
# or uses the EC2 instance's IAM role.
op = OpenDal::Operator.new("s3", {
  "bucket" => "my-bucket", "region" => "us-west-2"
})

op.write("hello.txt", "Hello, World!")
data = op.read("hello.txt")`,
  },
  {
    id: "go",
    label: "Go",
    language: "go",
    install: "$ go get [github.com/apache/opendal/bindings/go](/docs/bindings/go)",
    code: `import (
    "context"
    "log"

    opendal "github.com/apache/opendal/bindings/go"
)

// Build with CGO_ENABLED=0 on a bundled platform.
// Use your bucket and region.
// OpenDAL automatically reads AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY
// or uses the EC2 instance's IAM role.
opts := opendal.OperatorOptions{"bucket": "my-bucket", "region": "us-west-2"}
op, err := opendal.NewOperator("s3", opts)
if err != nil { log.Fatal(err) }
defer op.Close()

ctx := context.Background()
_, err = op.Write(ctx, "hello.txt", []byte("Hello, World!"))
if err != nil { log.Fatal(err) }
data, err := op.Read(ctx, "hello.txt")
if err != nil { log.Fatal(err) }
log.Print(string(data))`,
  },
  {
    id: "c",
    label: "C",
    language: "c",
    install: "[opendal-c](/docs/bindings/c)",
    code: `#include <opendal.h>

// Build with opendal/services-s3. The caller frees any returned error.
// Use your bucket and region.
// OpenDAL automatically reads AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY
// or uses the EC2 instance's IAM role.
opendal_error *example(void) {
    opendal_operator_options *opts = opendal_operator_options_new();
    opendal_operator_options_set(opts, "bucket", "my-bucket");
    opendal_operator_options_set(opts, "region", "us-west-2");
    opendal_operator *op = NULL;
    opendal_error *err = opendal_operator_new("s3", opts, &op);
    opendal_operator_options_free(opts);
    if (err) return err;

    opendal_bytes data = { .data = (uint8_t *)"Hello, World!", .len = 13 };
    err = opendal_operator_write(op, "hello.txt", &data);
    if (!err) {
        opendal_bytes result = { 0 };
        err = opendal_operator_read(op, "hello.txt", &result);
        if (!err) opendal_bytes_free(&result);
    }
    opendal_operator_free(op);
    return err;
}`,
  },
  {
    id: "cpp",
    label: "C++",
    language: "cpp",
    install: "[opendal-cpp](/docs/bindings/cpp)",
    code: `#include <opendal.hpp>

// Build with opendal/services-s3.
// Use your bucket and region.
// OpenDAL automatically reads AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY
// or uses the EC2 instance's IAM role.
opendal::Operator op("s3", {
    {"bucket", "my-bucket"}, {"region", "us-west-2"}
});

std::string content = "Hello, World!";
op.Write("hello.txt", content);

std::string data = op.Read("hello.txt");`,
  },
];

export const valueProps = [
  {
    index: "01",
    title: "Read a slice of a file",
    body: "Read a Parquet footer with a byte-range request. If you need the whole file, stream it and process each chunk as it arrives.",
  },
  {
    index: "02",
    title: "Tune a multipart upload",
    body: "Stream a backup to S3. In Rust, set “chunk” to choose the part size and “concurrent” to limit how many parts upload at once. More parts in flight can use more memory.",
  },
  {
    index: "03",
    title: "Test your application",
    body: "Use memory:// to test your application's storage logic without credentials. Verify permissions, multipart uploads, and other service-specific behavior against your target storage.",
  },
];

// Capability examples for the explorer. Snippets use the Rust core API; the
// section copy points readers to each binding's guide for its own options.
const RS = "https://docs.rs/opendal/latest/opendal";
const opDoc = (method) => `${RS}/struct.Operator.html#method.${method}`;

export const capabilityThemes = [
  {
    title: "Read only what you need",
    blurb: "Fetch a byte range, or a large object in concurrent chunks.",
    doc: opDoc("read_with"),
    code: `// Enable services-s3 and configure AWS credentials.
use opendal::{services::S3, Operator};

let builder = S3::default().bucket("my-bucket").region("us-west-2");
let op = Operator::new(builder)?;

// Use existing objects in your bucket for both reads.
let head = op.read_with("logs/today").range(0..64 * 1024).await?;

// Or read a large object in concurrent chunks.
let object = op
    .read_with("big.parquet")
    .concurrent(8)
    .chunk(8 * 1024 * 1024)
    .await?;`,
  },
  {
    title: "Stream large writes",
    blurb: "Write in parts; multipart and block services upload them concurrently.",
    doc: opDoc("writer_with"),
    code: `// Enable services-s3 and configure AWS credentials.
use opendal::{services::S3, Operator};

let builder = S3::default().bucket("my-bucket").region("us-west-2");
let op = Operator::new(builder)?;

// Keep up to 4 part uploads in flight.
let mut writer = op
    .writer_with("big.bin")
    .concurrent(4)
    .chunk(8 * 1024 * 1024)
    .await?;

// Stream four 8 MiB parts, then commit the object.
for _ in 0..4 {
    writer.write(vec![0; 8 * 1024 * 1024]).await?;
}
writer.close().await?;`,
  },
  {
    title: "Work with files",
    blurb: "Inspect, list, copy, delete, and share files.",
    doc: opDoc("lister_with"),
    code: `// Inspect a file without downloading it.
let meta = op.stat("report.csv").await?;
// List a prefix, recursing lazily through the tree.
let mut entries = op.lister_with("logs/").recursive(true).await?;
while let Some(entry) = entries.try_next().await? {
    println!("{}", entry.path());
}
// Copy within the service, where supported.
op.copy("draft.md", "final.md").await?;
// Recursively delete a subtree.
op.delete_with("tmp/").recursive(true).await?;
// Presign a temporary read request, where supported.
let ttl = Duration::from_secs(3600);
let req = op.presign_read("report.csv", ttl).await?;`,
  },
  {
    title: "Add production policies",
    blurb: "Compose timeouts, retries, and limits; guard writes with conditions.",
    doc: `${RS}/layers/index.html`,
    code: `use opendal::layers::{ConcurrentLimitLayer, RetryLayer, TimeoutLayer};

// Add TimeoutLayer before RetryLayer so each
// attempt gets its own deadline.
let op = op
    .layer(TimeoutLayer::new().with_timeout(Duration::from_secs(10)))
    .layer(RetryLayer::new().with_max_times(5).with_jitter())
    .layer(ConcurrentLimitLayer::new(64));

// Create only if absent, where supported.
op.write_with("once.json", data).if_not_exists(true).await?;
// Read only if unchanged, where supported.
let doc = op.read_with("doc.json").if_match(&etag).await?;`,
  },
];

// Long-form adoption story shown next to the adopter logos.
export const featuredCaseStudy = {
  title: "How ScopeDB accesses object storage with OpenDAL",
  body: "A columnar database on object storage uses one operator for sparse range reads, concurrent multipart writes, cloud authentication, and separate timeout and retry policies for reads and writes.",
  href: "/blog/2026/11/11/scopedb-on-opendal/",
};

// Real adopters from the project's users lists (core + bindings), ordered by
// GitHub star count (highest first). Logos are the projects' GitHub org
// avatars, self-hosted under static/img/users/. Refresh with scripts as the
// ecosystem grows. The logo wall shows a responsive subset by viewport width.
// Public projects with 1,000+ GitHub stars that depend on OpenDAL, sorted by
// stars. Sourced via crates.io reverse deps + GitHub code search; logos are the
// owner avatars, mirrored locally under static/img/users to avoid runtime calls.
export const usedBy = [
  { name: "Dify", icon: "/img/users/dify.png", href: "https://github.com/langgenius/dify" },
  { name: "RAGFlow", icon: "/img/users/ragflow.png", href: "https://github.com/infiniflow/ragflow" },
  { name: "Pathway", icon: "/img/users/pathway.png", href: "https://github.com/pathwaycom/pathway" },
  { name: "Vaultwarden", icon: "/img/users/vaultwarden.png", href: "https://github.com/dani-garcia/vaultwarden" },
  { name: "LlamaIndex", icon: "/img/users/llamaindex.png", href: "https://github.com/run-llama/llama_index" },
  { name: "Hasura", icon: "/img/users/hasura.png", href: "https://github.com/hasura/graphql-engine" },
  { name: "Vector", icon: "/img/users/vector.png", href: "https://github.com/vectordotdev/vector" },
  { name: "QuestDB", icon: "/img/users/questdb.png", href: "https://github.com/questdb/questdb" },
  { name: "WrenAI", icon: "/img/users/wrenai.png", href: "https://github.com/Canner/WrenAI" },
  { name: "Quickwit", icon: "/img/users/quickwit.png", href: "https://github.com/quickwit-oss/quickwit" },
  { name: "SeaTunnel", icon: "/img/users/seatunnel.png", href: "https://github.com/apache/seatunnel" },
  { name: "Databend", icon: "/img/users/databend.png", href: "https://github.com/databendlabs/databend" },
  { name: "RisingWave", icon: "/img/users/risingwave.png", href: "https://github.com/risingwavelabs/risingwave" },
  { name: "Loco", icon: "/img/users/loco.png", href: "https://github.com/loco-rs/loco" },
  { name: "sccache", icon: "/img/users/sccache.png", href: "https://github.com/mozilla/sccache" },
  { name: "Lance", icon: "/img/users/lance.png", href: "https://github.com/lance-format/lance" },
  { name: "GreptimeDB", icon: "/img/users/greptimedb.png", href: "https://github.com/GreptimeTeam/greptimedb" },
  { name: "Daft", icon: "/img/users/daft.png", href: "https://github.com/Eventual-Inc/Daft" },
  { name: "CrateDB", icon: "/img/users/cratedb.png", href: "https://github.com/crate/crate" },
  { name: "Pants", icon: "/img/users/pants.png", href: "https://github.com/pantsbuild/pants" },
  { name: "rustic", icon: "/img/users/rustic.png", href: "https://github.com/rustic-rs/rustic" },
  { name: "SlateDB", icon: "/img/users/slatedb.png", href: "https://github.com/slatedb/slatedb" },
  { name: "Gravitino", icon: "/img/users/gravitino.png", href: "https://github.com/apache/gravitino" },
  { name: "Spice.ai", icon: "/img/users/spiceai.png", href: "https://github.com/spiceai/spiceai" },
  { name: "Kubeflow Trainer", icon: "/img/users/kubeflow-trainer.png", href: "https://github.com/kubeflow/trainer" },
  { name: "OctoBase", icon: "/img/users/octobase.png", href: "https://github.com/toeverything/OctoBase" },
  { name: "Openraft", icon: "/img/users/openraft.png", href: "https://github.com/databendlabs/openraft" },
  { name: "ReportPortal", icon: "/img/users/reportportal.png", href: "https://github.com/reportportal/reportportal" },
  { name: "Walrus", icon: "/img/users/walrus.png", href: "https://github.com/nubskr/walrus" },
  { name: "RobustMQ", icon: "/img/users/robustmq.png", href: "https://github.com/robustmq/robustmq" },
  { name: "lnx", icon: "/img/users/lnx.png", href: "https://github.com/lnx-search/lnx" },
  { name: "Iceberg Rust", icon: "/img/users/iceberg-rust.png", href: "https://github.com/apache/iceberg-rust" },
  { name: "DataFusion Comet", icon: "/img/users/datafusion-comet.png", href: "https://github.com/apache/datafusion-comet" },
  { name: "Paimon Rust", icon: "/img/users/paimon-rust.png", href: "https://github.com/apache/paimon-rust" },
  { name: "zino", icon: "/img/users/zino.png", href: "https://github.com/zino-rs/zino" },
  { name: "kunobi-kache", icon: "/img/users/kunobi-kache.png", href: "https://github.com/kunobi-ninja/kache" },
  { name: "AgentENV", icon: "/img/users/agentenv.png", href: "https://github.com/kvcache-ai/AgentENV" },
];

// Where people add their own project (PR to the users list).
export const USERS_LIST_URL =
  "https://github.com/apache/opendal/blob/main/rust/users.md";

// Curated, icon-backed slice of the 50+ supported services, grouped by family.
const highlights = [
  "s3", "gcs", "azblob", "oss", "cos", "obs", "b2", "tos",
  "fs", "hdfs", "goosefs", "lakefs", "dbfs",
  "http", "ftp", "webdav", "sftp",
  "gdrive", "dropbox", "onedrive", "hf", "github", "koofr",
  "sqlite", "mysql", "postgresql", "mongodb", "surrealdb", "d1",
  "redis", "etcd", "rocksdb", "memcached", "foundationdb",
];

export const serviceGroups = Object.entries(categories).map(([id, category]) => ({
  category,
  services: highlights
    .filter((scheme) => builtins[scheme].category === id)
    .map((name) => ({ name, icon: `/img/services/${builtins[name].icon}` })),
}));

// Community projects featured on the landing page, by slug in
// data/ecosystem/. Feature published projects only; /ecosystem lists the rest.
export const ecosystemHighlights = [
  "opendal-java-nio",
  "opendalfs",
  "object_store_opendal",
  "parquet_opendal",
];
