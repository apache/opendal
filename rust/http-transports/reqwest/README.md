# opendal-http-transport-reqwest

Reqwest-based HTTP transport for [Apache OpenDAL](https://opendal.apache.org).

This crate provides `ReqwestTransport`, an implementation of OpenDAL's
`HttpTransport` trait backed by [reqwest](https://crates.io/crates/reqwest).

## TLS configuration

OpenDAL does not add another TLS backend selector on top of reqwest. Pick the
Cargo feature set you need, build a `reqwest::Client` with reqwest's
`ClientBuilder`, and pass that client to `ReqwestTransport::new`.

The default feature is `rustls`. Both `ReqwestTransport::default()` and the
`context.http.*` factory use reqwest's automatic TLS backend selection.

If reqwest selects Rustls without a built-in crypto provider, install a
process-wide Rustls provider before the first request or before loading an
operator with `context.http.*` options that build a client. If reqwest panics
because the provider is missing, the configured panic hook runs. With panic
unwinding enabled, OpenDAL returns `ErrorKind::ConfigInvalid` and an existing
default transport can initialize its client after installation. In a
`panic = "abort"` build, install the provider before either path builds a client
to avoid an abort.

On Linux, reqwest's Rustls backend uses the system CA certificates by default.
If client initialization reports that no system CA certificates were loaded,
install your distribution's CA certificate bundle (often `ca-certificates`)
or check `SSL_CERT_FILE` and `SSL_CERT_DIR` if you set them.

### Reqwest TLS resolution

Reqwest has its own TLS resolution rules. For OpenDAL users, the practical
resolution order is:

- Explicit reqwest client configuration wins. Call
  `ClientBuilder::tls_backend_rustls()`,
  `ClientBuilder::tls_backend_native()`, or
  `ClientBuilder::tls_backend_preconfigured()`, but reqwest documents that API
  as semver-unstable because the concrete TLS config type must match reqwest's
  dependency versions.
- When OpenDAL builds the client, reqwest selects the backend using its enabled
  features. Cargo can enable additional reqwest features through other
  dependencies. For a specific backend, configure the client explicitly and
  pass it to `ReqwestTransport::new`.

See reqwest's TLS documentation:

- [reqwest TLS module](https://docs.rs/reqwest/latest/reqwest/tls/index.html)
- [ClientBuilder::tls_backend_rustls](https://docs.rs/reqwest/latest/reqwest/struct.ClientBuilder.html#method.tls_backend_rustls)
- [ClientBuilder::tls_backend_native](https://docs.rs/reqwest/latest/reqwest/struct.ClientBuilder.html#method.tls_backend_native)
- [ClientBuilder::tls_backend_preconfigured](https://docs.rs/reqwest/latest/reqwest/struct.ClientBuilder.html#method.tls_backend_preconfigured)

### Feature matrix

| Feature | Crypto provider | Certificate roots | Use when |
|---------|-----------------|-------------------|----------|
| `rustls` (default) | reqwest default | Platform verifier | Pure-Rust TLS with the system trust store |
| `rustls-no-provider` | You provide | You provide | BYO crypto provider, roots, or FIPS module |
| `native-tls` | OS library | OS trust store | You want platform TLS |

## Cargo features

Most users depend on the `opendal` facade crate:

```toml
[dependencies]
# Default: reqwest transport with rustls.
opendal = { version = "0.58" }
```

To select one transport TLS feature explicitly, disable default features:

```toml
[dependencies]
opendal = { version = "0.58", default-features = false, features = [
    "http-transport-reqwest-rustls",
] }
```

## Configure HTTP per operator

Use `context.http.*` options with [`Operator::from_uri`] or
[`Operator::via_iter`] to set a CA bundle, proxy, timeout, or user agent on
an individual operator. On Wasm, only `user_agent` is supported, and the host
Fetch API controls whether it is sent.

Set `context.http.ca_path` to a PEM file containing one or more CA certificates.
At construction, reqwest reads the file and adds its certificates to this
operator's default roots. Other operators keep their own trust settings.
Certificate chain and hostname verification stay enabled. An empty path, an
unreadable file, or an invalid or empty bundle returns `ConfigInvalid`. A
target without support for additional CA certificates returns `Unsupported`.

The facade's `opendal::install_default()` registers the provider when a
`http-transport-reqwest*` feature is enabled. The default
`auto-register-services` feature uses a startup constructor to call it. Call
`opendal::install_default()` explicitly before loading operators if you
turn off this feature or your linker or target skips the constructor, as
can happen with `staticlib` builds.

With the split crates, call [`register_http_context`] with
[`OperatorRegistry::get`] before loading the operator. The operator's
configured layers wrap its resulting base context.

[`Operator::from_uri`]: https://opendal.apache.org/docs/rust/opendal_core/struct.Operator.html#method.from_uri
[`Operator::via_iter`]: https://opendal.apache.org/docs/rust/opendal_core/struct.Operator.html#method.via_iter
[`register_http_context`]: https://opendal.apache.org/docs/rust/opendal_http_transport_reqwest/fn.register_http_context.html
[`OperatorRegistry::get`]: https://opendal.apache.org/docs/rust/opendal_core/struct.OperatorRegistry.html#method.get

## Use with `opendal-core`

Applications that use the split crates can attach reqwest to an operator
without installing a process-wide default transport:

```shell
cargo add opendal-core opendal-http-transport-reqwest
```

```rust
use opendal_core::Builder;
use opendal_core::HttpTransporter;
use opendal_core::OperationContext;
use opendal_core::Operator;
use opendal_core::Result;
use opendal_http_transport_reqwest::ReqwestTransport;

fn build_operator<B: Builder>(builder: B) -> Result<Operator> {
    let transport = HttpTransporter::new(ReqwestTransport::default());
    let context = OperationContext::new().with_http_transport(transport);

    Ok(Operator::new(builder)?.with_context(context))
}
```

Pass a configured service builder to `build_operator`. The resulting operator
uses this reqwest transport for HTTP-backed services.

## Build different TLS backends

### Rustls

Use reqwest's Rustls backend explicitly when you build the client:

```toml
[dependencies]
opendal = { version = "0.58", default-features = false, features = [
    "http-transport-reqwest-rustls",
] }
opendal-http-transport-reqwest = { version = "0.58", default-features = false }
reqwest = { version = "0.13.4", default-features = false, features = [
    "rustls",
    "stream",
] }
```

```rust,ignore
use std::time::Duration;

use opendal::HttpTransporter;
use opendal_http_transport_reqwest::ReqwestTransport;

fn build_transport() -> Result<HttpTransporter, Box<dyn std::error::Error>> {
    let client = reqwest::Client::builder()
        .tls_backend_rustls()
        .connect_timeout(Duration::from_secs(10))
        .build()?;

    Ok(HttpTransporter::new(ReqwestTransport::new(client)))
}
```

### Native TLS

Use `native-tls` when you want reqwest to delegate TLS to the platform stack:

```toml
[dependencies]
opendal = { version = "0.58", default-features = false, features = [
    "http-transport-reqwest-native-tls",
] }
opendal-http-transport-reqwest = { version = "0.58", default-features = false }
reqwest = { version = "0.13.4", default-features = false, features = [
    "native-tls",
    "stream",
] }
```

```rust,ignore
use opendal::HttpTransporter;
use opendal_http_transport_reqwest::ReqwestTransport;

fn build_transport() -> Result<HttpTransporter, Box<dyn std::error::Error>> {
    let client = reqwest::Client::builder()
        .tls_backend_native()
        .build()?;

    Ok(HttpTransporter::new(ReqwestTransport::new(client)))
}
```

### rustls-no-provider

Use `rustls-no-provider` when the application owns the Rustls provider and
certificate roots. Install a Rustls crypto provider before building the client
configuration. This example uses Mozilla roots from `webpki-roots`.

```toml
[dependencies]
opendal = { version = "0.58", default-features = false, features = [
    "http-transport-reqwest-rustls-no-provider",
] }
opendal-http-transport-reqwest = { version = "0.58", default-features = false }
reqwest = { version = "0.13.4", default-features = false, features = [
    "rustls-no-provider",
    "stream",
] }
rustls = { version = "0.23", default-features = false, features = ["std"] }
webpki-roots = "1"
```

```rust,ignore
use opendal::HttpTransporter;
use opendal_http_transport_reqwest::ReqwestTransport;

fn build_transport() -> Result<HttpTransporter, Box<dyn std::error::Error>> {
    let root_store =
        rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    let tls_config = rustls::ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth();

    let client = reqwest::Client::builder()
        .tls_backend_preconfigured(tls_config)
        .build()?;

    Ok(HttpTransporter::new(ReqwestTransport::new(client)))
}
```

### FIPS TLS

Enable `http-transport-reqwest-rustls-no-provider` with OpenDAL's default
features disabled, and enable `fips` on Rustls 0.23 in your application. If you
depend directly on `opendal-http-transport-reqwest` to construct a
`ReqwestTransport`, disable its default features as well. Cargo features are
additive across the dependency graph.

The [standalone FIPS TLS example](https://github.com/apache/opendal/tree/main/rust/examples/fips-tls)
installs `rustls::crypto::default_fips_provider()`, builds a client configuration
with Mozilla roots, and asserts that `ClientConfig::fips()` returns `true`.
It passes that configuration to reqwest and uses the resulting transport for
an OpenDAL HTTPS read. Run the example from the repository root with network
access to `www.iana.org` and the [AWS-LC FIPS build prerequisites](https://github.com/aws/aws-lc-rs/blob/main/aws-lc-fips-sys/README.md#build-prerequisites).

```shell
cargo run --locked --manifest-path rust/examples/fips-tls/Cargo.toml
```

Rustls's `fips` feature can include `aws-lc-sys` in the dependency graph even
though the provider used here selects `aws-lc-fips-sys`. Verify the cryptographic
module and version, target platform, build configuration, and approved operating
mode for your deployment.

### Request signing with a custom crypto provider

Reqsign selects a separate crypto provider for request signing. To use S3
with the TLS configuration above, keep OpenDAL's default features disabled,
enable `services-s3`, and add `opendal-reqsign` at the same version as `opendal`
and `reqsign-crypto-boring = "1.0"` under `[dependencies]`.
Install the signing provider before constructing the operator
and attach the `OperationContext` containing your configured transport.

```rust,ignore
use opendal::Operator;
use opendal_reqsign::reqsign_core::crypto::install_default;
use opendal::services::S3;
use reqsign_crypto_boring::BoringCryptoProvider;

install_default(BoringCryptoProvider::new()).expect("install the signing provider once");
let op = Operator::new(S3::default().bucket("bucket").region("us-east-1"))?
    .with_context(context);
```

With OpenDAL's default features disabled, enable `reqsign-default-crypto` to
use OpenDAL's default signing provider. When using a custom provider, inspect
your resolved dependency graph if you need to exclude
`reqsign-crypto-aws-lc-rs` and `reqsign-crypto-rustcrypto`.

With the dependencies shown, Rustls uses its FIPS provider for TLS and BoringSSL
signs requests with its FIPS mode disabled. In a live AWS S3 test on Linux
x86-64, a SigV4 PUT and a presigned GET of the same object version both returned
HTTP 200. The GET returned the bytes written by the PUT.

Enabling `reqsign-crypto-boring/fips` with that TLS setup failed to link on
Linux x86-64 with `boring-sys` 5.6.1 and `aws-lc-fips-sys` 0.14.4. Both static
archives defined `BORINGSSL_integrity_test`.

The standalone TLS example completed a live HTTPS read. An offline S3 presign
exercised the BoringSSL signing provider. The live S3, Azure Blob, and GCS
checks used OpenDAL's default RustCrypto signing provider for writes and
presigned reads. [TLS example validation](https://github.com/apache/opendal/pull/8672)
· [Offline S3 presign](https://github.com/apache/opendal/issues/7592#issuecomment-7208676319)
· [Live storage checks](https://github.com/apache/opendal/pull/9271#testing)

### Protocol checksums and customer-provided keys

OpenDAL handles protocol checksums independently of the TLS and Reqsign
providers. `opendal-core` includes a built-in RFC 1321 MD5 implementation for
shared `Content-MD5` helpers even with default features disabled.

- **S3 batch delete.** OpenDAL calculates `Content-MD5` over the XML
  `DeleteObjects` request body.
- **GCS uploads and metadata.** When the service advertises `write_with_checksum`,
  set `WriteOptions::checksum` to `Some(WriteChecksum::Algo(ChecksumAlgo::Crc32c))`
  to send a CRC32C. OpenDAL checks the returned CRC32C against the sent value.
  GCS object metadata exposes a returned CRC32C through `Metadata::checksum()`
  and a returned `md5Hash` through `Metadata::content_md5()`.
- **Optional checksum layer.** Enable `layers-checksum` and attach
  `ChecksumLayer` to request native write checksums and locally verify supported
  digests on single-response whole-object reads. [Checksum layer](https://github.com/apache/opendal/tree/main/rust/layers/checksum)
- **Customer-provided encryption keys.** S3 SSE-C computes the MD5 digest over
  the raw key directly in `server_side_encryption_with_customer_key` using
  `opendal-core`'s built-in MD5. Azure Blob CPK computes the SHA-256 digest in
  `Builder::build` using the active Reqsign `CryptoProvider` when
  `encryption_key_sha256` is not supplied explicitly.

Follow the broader Rust source profile work in [#7592](https://github.com/apache/opendal/issues/7592).

## WASM targets

On `wasm32-unknown-unknown` and `wasm32-none`, reqwest switches to its WASM
client implementation. It uses the browser or host Fetch API instead of hyper.
TLS is provided by the browser or host environment, so the effective choice is
the system TLS stack exposed to that environment.

This means `native-tls`, `rustls`, `rustls-no-provider`, custom root stores,
and custom Rustls crypto providers do not select the TLS implementation for
wasm requests. See [reqwest's WASM documentation](https://docs.rs/reqwest/latest/reqwest/#wasm)
for the target-specific limitations.

## License and Trademarks

Licensed under the Apache License, Version 2.0: <http://www.apache.org/licenses/LICENSE-2.0>

Apache OpenDAL, OpenDAL, and Apache are either registered trademarks or trademarks of the Apache Software Foundation.
