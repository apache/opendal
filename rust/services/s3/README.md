# Apache OpenDAL™ Amazon S3 Service

`opendal-service-s3` provides access to Amazon S3 and S3-compatible object storage for
applications built with Apache OpenDAL™. Provider presets supply documented endpoints,
signing regions, and bucket addressing through the same implementation.

## Use through `opendal`

Applications should enable the service or provider they use through its
matching `opendal` facade feature:

```shell
# AWS S3 and compatible providers
cargo add opendal --features services-s3
# Cloudflare R2
cargo add opendal --features services-r2
```

Configure the matching builder from `opendal::services` and pass it to
`opendal::Operator::new`. Select a provider with `S3::default().provider("minio")` or `s3://bucket/prefix?provider=oss&region=cn-hangzhou`. Only R2, OCI and Supabase have separate preset features.

## Use with `opendal-core`

For OpenDAL versions using Reqsign 0.21, enable `reqsign-rustcrypto` on
`opendal-core` to sign S3 requests with RustCrypto.

```shell
cargo add opendal-core --features reqsign-rustcrypto
cargo add opendal-service-s3
```

To choose your own crypto provider, omit `reqsign-rustcrypto` and call
`opendal_core::reqsign_core::crypto::install_default(provider)` once before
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
