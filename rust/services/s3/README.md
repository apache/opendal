# Apache OpenDAL™ Amazon S3 Service

`opendal-service-s3` provides access to Amazon S3 and S3-compatible object storage for
applications built with Apache OpenDAL™. Provider presets supply documented endpoints,
signing regions, and bucket addressing through the same implementation.

## Use through `opendal`

Applications should enable `services-s3` on the `opendal` facade crate:

```shell
cargo add opendal --features services-s3
```

Configure the matching builder from `opendal::services` and pass it to
`opendal::Operator::new`. On Rust 0.60, set the endpoint and signing region
explicitly for S3-compatible stores. Use `services-r2`, `services-oci`, or
`services-supabase` for the corresponding dedicated builder.

In the upcoming Rust 0.61, select a provider with `S3::default().provider("minio")`
or `s3://bucket/prefix?provider=oss&region=cn-hangzhou`. The `services-s3`
feature also enables the `R2`, `Oci`, and `Supabase` builders and registers
their `r2`, `oci`, and `supabase` URI schemes.

## Use with `opendal-core`

Enable `default-crypto` on `opendal-reqsign` to sign S3 requests with OpenDAL's
default provider (AWS-LC on native targets, RustCrypto on `wasm32`).

```shell
cargo add opendal-core
cargo add opendal-reqsign --features default-crypto
cargo add opendal-service-s3
```

To choose your own crypto provider, omit `default-crypto` and call
`opendal_reqsign::reqsign_core::crypto::install_default(provider)` once before
building operators.

Pass a configured service builder to `Operator::new`:

```rust
use opendal_core::{Operator, OperatorRegistry, Result};
use opendal_service_s3::{register_s3_service, S3};

fn build_operator(builder: S3) -> Result<Operator> {
    Operator::new(builder)
}

fn register_for_uri() {
    register_s3_service(OperatorRegistry::get());
}
```

`register_for_uri` registers only the `s3` scheme. Call the corresponding
`register_<scheme>_service` function for R2, OCI or Supabase.
Registration is only needed for scheme-driven construction through
`Operator::from_uri` or `Operator::via_iter`.

Services that send HTTP requests also require an HTTP transport in
`OperationContext`. See the
[`opendal-core` composition example](https://crates.io/crates/opendal-core).

## Documentation

- [Service configuration and examples](https://opendal.apache.org/services/s3)
- [Cloudflare R2 preset](https://opendal.apache.org/services/r2)
- [Oracle Cloud Infrastructure Object Storage preset](https://opendal.apache.org/services/oci)
- [Supabase Storage preset](https://opendal.apache.org/services/supabase)
- [Rust API documentation](https://docs.rs/opendal-service-s3)
- [Apache OpenDAL documentation](https://opendal.apache.org/docs/)

## License

Licensed under the Apache License, Version 2.0.
