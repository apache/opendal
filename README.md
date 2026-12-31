# Apache OpenDAL™: *One Layer, All Storage.*

[![GitHub Discussions](https://img.shields.io/github/discussions/apache/opendal)](https://github.com/apache/opendal/discussions)
[![Discord](https://img.shields.io/discord/1081052318650339399?logo=discord&label=discord)](https://opendal.apache.org/discord)

**Apache OpenDAL™** (`/ˈoʊ.pən.dæl/`, pronounced "OH-puhn-dal") is an Open Data Access Layer that keeps application storage code clean, from simple file reads and writes to streaming, byte-range reads, and concurrent uploads.

Use OpenDAL when your application talks to a single S3 bucket or local directory and you want one API for everyday operations, large transfers, and retries. Keep the same operator model when you test in memory, develop on local disk, or connect to [50+ storage services][Services Docs] from Rust, Python, Node.js, Java, Go, and more.

## Why OpenDAL

- **Clean code for a single backend**: read, write, stat, list, copy, and delete through one `Operator`. Paths, metadata, and error kinds follow one model across operations.
- **Built for demanding I/O**: stream large objects, read only the byte ranges you need, and upload parts concurrently on services with multipart or block writes. Add retries, timeouts, observability, and concurrency limits as layers.
- **Portable across environments and backends**: use `memory` in tests, `fs` in local development, and object storage, file systems, databases, or key-value services in production. Capability checks show where services differ.
- **Proven in data-intensive systems**: projects such as Dify, RAGFlow, LlamaIndex, Databend, RisingWave, GreptimeDB, and Lance build on OpenDAL. Read how [ScopeDB accesses object storage with OpenDAL][ScopeDB Case Study].

Bindings share the service model and follow their own language conventions, so available options and layers vary by binding. Each language guide lists what its binding supports.

## Quickstart

Use an existing S3 bucket and replace `my-bucket` and `us-west-2` with its
name and region. OpenDAL automatically loads credentials from
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` (also set `AWS_SESSION_TOKEN`
for temporary credentials) or from an IAM role attached to your EC2 instance.

Choose a prefix where you can write and read objects. The example creates or
overwrites `reports/hello.txt` and prints `Hello from OpenDAL!`.

### Rust

In a Cargo binary project, add OpenDAL and Tokio.

```shell
cargo add opendal --features services-s3
cargo add tokio --features full
```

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

### Python

```shell
pip install opendal
```

Save this as `example.py` and run `python example.py`.

```python
import opendal

op = opendal.Operator.from_uri("s3://my-bucket/reports?region=us-west-2")
op.write("hello.txt", b"Hello from OpenDAL!")
print(op.read("hello.txt").decode("utf-8"))
```

### Node.js

```shell
npm install opendal
```

Save this as `example.mjs` and run `node example.mjs`.

```javascript
import { Operator } from "opendal";

const op = Operator.fromUri("s3://my-bucket/reports?region=us-west-2");
await op.write("hello.txt", "Hello from OpenDAL!");
console.log((await op.read("hello.txt")).toString("utf8"));
```

### Other storage

For Cloudflare R2 or MinIO, keep the `s3://` URI and use the provider's S3
credentials. Set `endpoint` to the service URL without the bucket name.
For R2, use `https://ACCOUNT_ID.r2.cloudflarestorage.com` with region `auto`.
When switching from temporary AWS credentials to R2 access keys, unset
`AWS_SESSION_TOKEN` in your shell.
For MinIO, use your server's API endpoint and region.
See the [Rust](https://opendal.apache.org/docs/core/getting-started/),
[Python](https://opendal.apache.org/docs/bindings/python/getting-started/), and
[Node.js](https://opendal.apache.org/docs/bindings/nodejs/getting-started/) examples
for the exact options and [S3 configuration][S3 Service Docs] for details.

For tests without credentials, use `memory://` and reuse the same operator
to share data within a test.

For larger transfers, see how to stream a file in
[Rust](https://opendal.apache.org/docs/core/tasks/#stream-a-large-file),
[Python](https://opendal.apache.org/docs/bindings/python/tasks/#stream-a-large-file), or
[Node.js](https://opendal.apache.org/docs/bindings/nodejs/tasks/#stream-a-large-file).

## Choose Your Language

Each binding has its own independent version number, which may differ from the Rust core version. Check the binding's own version when you look for updates or compatibility information.

| Language | Package | Guide | API reference |
| --- | --- | --- | --- |
| Rust | [opendal][Rust Core Link] | [Guide][Rust Core Guide] | [docs.rs][Rust Core Release Docs] · [dev][Rust Core Dev Docs] |
| Python | [opendal][Python Binding Link] | [Guide][Python Guide] | [dev][Python Binding Dev Docs] |
| Node.js | [opendal][Node.js Binding Link] | [Guide][Node.js Guide] | [dev][Node.js Binding Dev Docs] |
| Java | [org.apache.opendal:opendal][Java Binding Link] | [Guide][Java Guide] | [Javadoc JAR (0.51.0)][Java Binding Release Docs] · [dev][Java Binding Dev Docs] |
| Go | [bindings/go][Go Binding Link] | [Guide][Go Guide] | [pkg.go.dev][Go Binding Link] |
| Ruby | [opendal][Ruby Binding Link] | [Guide][Ruby Guide] | [dev][Ruby Binding Docs] |
| C | [Source][C Binding] | [Guide][C Guide] | [dev][C Binding Dev Docs] |
| C++ | [Source][Cpp Binding] | [Guide][Cpp Guide] | [dev][Cpp Binding Dev Docs] |

More bindings: [.NET][Dotnet Binding], [D][D Binding], [Dart][Dart Binding], [Haskell][Haskell Binding], [Lua][Lua Binding], [OCaml][OCaml Binding], [PHP][PHP Binding], [Swift][Swift Binding], and [Zig][Zig Binding].

## Services and Layers

OpenDAL connects to built-in and community services through one `Operator`. A selection of built-in services by category:

| Category | Services |
| --- | --- |
| Object storage | s3, gcs, azblob, oss, cos, obs, tos, b2, swift, upyun, … |
| File storage | fs, hdfs, hdfs-native, webhdfs, azdls, azfile, goosefs, opfs, … |
| Cloud SaaS | gdrive, dropbox, onedrive, hf, github, aliyun-drive, koofr, pcloud, … |
| Standard protocols | http, ftp, webdav, sftp, remotestorage |
| Databases | mysql, postgresql |
| Key-value and embedded | redis, memcached, moka, redb, dashmap, foyer |

The [services documentation][Services Docs] provides configuration references for built-in services and installation instructions, quickstarts, and links for community services.

Layers wrap an operator to add cross-cutting behavior: [RetryLayer], [TimeoutLayer], [ConcurrentLimitLayer], [ThrottleLayer], [LoggingLayer], [TracingLayer], [MetricsLayer], [PrometheusLayer], [OtelMetricsLayer], [MimeGuessLayer], [RouteLayer], [FoyerLayer], and [more][Layers Docs]. These links point to the Rust core; each binding guide lists the layers it exposes.

<img src="./website/static/img/architectural.png" alt="OpenDAL Architecture" width="61.8%" />

## Production Stories and Examples

- [ScopeDB on OpenDAL][ScopeDB Case Study]: sparse range reads, concurrent multipart writes, cloud authentication, and separate timeout and retry policies for reads and writes.
- [Who uses OpenDAL](rust/users.md): projects and companies that build on OpenDAL.
- Share your own story: contribute a technical `use-case` post under [`website/blog/`](website/blog/) (see [more use cases](https://opendal.apache.org/blog/tags/use-case/)) or add your project to [`rust/users.md`](rust/users.md).
- Examples: [Rust](rust/examples/), Python ([quickstart](bindings/python/examples/), [notebooks](bindings/python/docs/examples/)), [Node.js](bindings/nodejs/examples/), and [C++](bindings/cpp/examples/).

## Documentation

- Website: <https://opendal.apache.org>
- Vision: <https://opendal.apache.org/vision>
- Design: [DESIGN.md](DESIGN.md)
- Rust release docs: <https://docs.rs/opendal>
- Rust dev docs: <https://opendal.apache.org/docs/rust/opendal/>

## Contribute

OpenDAL is an active open-source project. We are always open to people who want to use it or contribute to it. Here are some ways to go.

- Start with [Contributing Guide](CONTRIBUTING.md).
- Share how you use OpenDAL and what you learned from your workload in [Show and tell](https://github.com/apache/opendal/discussions/new?category=show-and-tell) on GitHub Discussions.
- File [Issues](https://github.com/apache/opendal/issues/new/choose) for reproducible bugs or concrete feature requests.
- Start [Discussions](https://github.com/apache/opendal/discussions/new?category=q-a) for questions or ideas.
- Talk to community directly at [Discord](https://opendal.apache.org/discord).
- Report security vulnerabilities to [private mailing list](mailto:private@opendal.apache.org)

## Branding

The first and most prominent mentions must use the full form: **Apache OpenDAL™** of the name for any individual usage (webpage, handout, slides, etc.) Depending on the context and writing style, you should use the full form of the name sufficiently often to ensure that readers clearly understand the association of both the OpenDAL project and the OpenDAL software product to the ASF as the parent organization.

For more details, see the [Apache Product Name Usage Guide](https://www.apache.org/foundation/marks/guide).

## License and Trademarks

Licensed under the Apache License, Version 2.0: <http://www.apache.org/licenses/LICENSE-2.0>

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or trademarks of the Apache Software Foundation.

<!-- Link references -->

[ScopeDB Case Study]: https://opendal.apache.org/blog/2026/11/11/scopedb-on-opendal/
[Services Docs]: https://opendal.apache.org/services/
[S3 Service Docs]: https://opendal.apache.org/services/s3/

<!-- Binding references -->

[Rust Core Link]: https://crates.io/crates/opendal
[Rust Core Guide]: https://opendal.apache.org/docs/core/
[Rust Core Release Docs]: https://docs.rs/opendal
[Rust Core Dev Docs]: https://opendal.apache.org/docs/rust/opendal/
[Python Binding Link]: https://pypi.org/project/opendal/
[Python Guide]: https://opendal.apache.org/docs/bindings/python/
[Python Binding Dev Docs]: https://opendal.apache.org/docs/python/
[Node.js Binding Link]: https://www.npmjs.com/package/opendal
[Node.js Guide]: https://opendal.apache.org/docs/bindings/nodejs/
[Node.js Binding Dev Docs]: https://opendal.apache.org/docs/nodejs/
[Java Binding Link]: https://central.sonatype.com/artifact/org.apache.opendal/opendal
[Java Guide]: https://opendal.apache.org/docs/bindings/java/
[Java Binding Release Docs]: https://repo.maven.apache.org/maven2/org/apache/opendal/opendal/0.51.0/opendal-0.51.0-javadoc.jar
[Java Binding Dev Docs]: https://opendal.apache.org/docs/java/
[Go Binding Link]: https://pkg.go.dev/github.com/apache/opendal/bindings/go
[Go Guide]: https://opendal.apache.org/docs/bindings/go/
[Ruby Binding Link]: https://rubygems.org/gems/opendal
[Ruby Guide]: https://opendal.apache.org/docs/bindings/ruby/
[Ruby Binding Docs]: https://opendal.apache.org/docs/ruby/
[C Binding]: bindings/c/README.md
[C Guide]: https://opendal.apache.org/docs/bindings/c/
[C Binding Dev Docs]: https://opendal.apache.org/docs/c/
[Cpp Binding]: bindings/cpp/README.md
[Cpp Guide]: https://opendal.apache.org/docs/bindings/cpp/
[Cpp Binding Dev Docs]: https://opendal.apache.org/docs/cpp/
[D Binding]: bindings/d/README.md
[Dart Binding]: bindings/dart/README.md
[Dotnet Binding]: bindings/dotnet/README.md
[Haskell Binding]: bindings/haskell/README.md
[Lua Binding]: bindings/lua/README.md
[OCaml Binding]: bindings/ocaml/README.md
[PHP Binding]: bindings/php/README.md
[Swift Binding]: bindings/swift/README.md
[Zig Binding]: bindings/zig/README.md

<!-- Layer references -->

[Layers Docs]: https://opendal.apache.org/docs/rust/opendal/layers/
[RetryLayer]: https://opendal.apache.org/docs/rust/opendal/layers/struct.RetryLayer.html
[TimeoutLayer]: https://opendal.apache.org/docs/rust/opendal/layers/struct.TimeoutLayer.html
[LoggingLayer]: https://opendal.apache.org/docs/rust/opendal/layers/struct.LoggingLayer.html
[TracingLayer]: https://opendal.apache.org/docs/rust/opendal/layers/struct.TracingLayer.html
[MetricsLayer]: https://opendal.apache.org/docs/rust/opendal/layers/struct.MetricsLayer.html
[PrometheusLayer]: https://opendal.apache.org/docs/rust/opendal/layers/struct.PrometheusLayer.html
[OtelMetricsLayer]: https://opendal.apache.org/docs/rust/opendal/layers/struct.OtelMetricsLayer.html
[ThrottleLayer]: https://opendal.apache.org/docs/rust/opendal/layers/struct.ThrottleLayer.html
[ConcurrentLimitLayer]: https://opendal.apache.org/docs/rust/opendal/layers/struct.ConcurrentLimitLayer.html
[MimeGuessLayer]: https://opendal.apache.org/docs/rust/opendal/layers/struct.MimeGuessLayer.html
[RouteLayer]: https://opendal.apache.org/docs/rust/opendal/layers/struct.RouteLayer.html
[FoyerLayer]: https://opendal.apache.org/docs/rust/opendal/layers/struct.FoyerLayer.html
