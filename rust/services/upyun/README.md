# Apache OpenDAL™ Upyun Service

`opendal-service-upyun` provides access to Upyun storage for applications built with
Apache OpenDAL™.

## Use through `opendal`

Applications should normally enable this service through the `opendal` facade with the
`services-upyun` feature:

```shell
cargo add opendal --features services-upyun
```

The service is available as `opendal::services::Upyun`. Configure the
service builder, then pass it to `opendal::Operator::new`.

## Use with `opendal-core`

Upyun request signing requires a `CryptoProvider` that supports MD5 and
HMAC-SHA1. OpenDAL's default native AWS-LC provider (`reqsign-crypto-aws-lc-rs`)
does not support MD5 and returns `ErrorKind::ConfigInvalid`
(tracked upstream in [apache/reqsign#1241](https://github.com/apache/reqsign/issues/1241)).

Install an MD5-capable provider (such as `reqsign-crypto-rustcrypto` with the
`md5` feature) via `opendal_reqsign::reqsign_core::crypto::install_default`
before constructing the `Operator`:

```shell
cargo add opendal-core opendal-reqsign opendal-service-upyun
cargo add reqsign-crypto-rustcrypto --features md5
```

Pass a configured service builder to `Operator::new`:

```rust
use opendal_core::{Operator, OperatorRegistry, Result};
use opendal_service_upyun::{register_upyun_service, Upyun};

fn build_operator(builder: Upyun) -> Result<Operator> {
    Operator::new(builder)
}

fn register_for_uri() {
    register_upyun_service(OperatorRegistry::get());
}
```

`register_for_uri` is only needed for scheme-driven construction through
`Operator::from_uri` or `Operator::via_iter`.

Services that send HTTP requests also require an HTTP transport in
`OperationContext`. See the
[`opendal-core` composition example](https://crates.io/crates/opendal-core).

## Documentation

- [Service configuration and examples](https://opendal.apache.org/services/upyun)
- [Rust API documentation](https://docs.rs/opendal-service-upyun)
- [Apache OpenDAL documentation](https://opendal.apache.org/docs/)

## License

Licensed under the Apache License, Version 2.0.
