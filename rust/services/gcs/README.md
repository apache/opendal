# Apache OpenDAL™ Google Cloud Storage Service

`opendal-service-gcs` provides access to Google Cloud Storage for applications built
with Apache OpenDAL™.

## Use through `opendal`

Applications should normally enable this service through the `opendal` facade with the
`services-gcs` feature:

```shell
cargo add opendal --features services-gcs
```

The service is available as `opendal::services::Gcs`. Configure the
service builder, then pass it to `opendal::Operator::new`.

## Use with `opendal-core`

For OpenDAL versions using Reqsign 0.21, enable `reqsign-rustcrypto` on
`opendal-core` to sign with a GCS service-account key on native targets.

```shell
cargo add opendal-core --features reqsign-rustcrypto
cargo add opendal-service-gcs
```

To choose your own crypto provider, omit `reqsign-rustcrypto` and call
`opendal_core::reqsign_core::crypto::install_default(provider)` once before
building operators. Service-account key signing on `wasm32-unknown-unknown`
requires a provider that supports RSA PKCS#1 v1.5 signing with SHA-256 on
that target.

Pass a configured service builder to `Operator::new`:

```rust
use opendal_core::{Operator, OperatorRegistry, Result};
use opendal_service_gcs::{register_gcs_service, Gcs};

fn build_operator(builder: Gcs) -> Result<Operator> {
    Operator::new(builder)
}

fn register_for_uri() {
    register_gcs_service(OperatorRegistry::get());
}
```

`register_for_uri` is only needed for scheme-driven construction through
`Operator::from_uri` or `Operator::via_iter`.

Services that send HTTP requests also require an HTTP transport in
`OperationContext`. See the
[`opendal-core` composition example](https://crates.io/crates/opendal-core).

## Write checkpoints

GCS supports write checkpoints for XML multipart uploads. Store the serialized
checkpoint privately with the source and destination. Reopen the same object
with matching options and replay from `token.offset()`. Reopening uses the saved
part receipts without listing remote parts. Chunk size and concurrency can change.

Conditional writes and writes with a checksum use the JSON API. These writers
return `Unsupported` when you request a checkpoint or supply one on open.

## Documentation

- [Service configuration and examples](https://opendal.apache.org/services/gcs)
- [Rust API documentation](https://docs.rs/opendal-service-gcs)
- [Apache OpenDAL documentation](https://opendal.apache.org/docs/)

## License

Licensed under the Apache License, Version 2.0.
