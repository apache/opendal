# Apache OpenDAL™ remoteStorage Service

`opendal-service-remotestorage` provides access to [remoteStorage](https://remotestorage.io) servers for applications
built with Apache OpenDAL™.

## Use through `opendal`

Applications should normally enable this service through the `opendal` facade with the
`services-remotestorage` feature:

```shell
cargo add opendal --features services-remotestorage
```

The service is available as `opendal::services::RemoteStorage`. Configure the
service builder, then pass it to `opendal::Operator::new`.

## Use with `opendal-core`

Add the split crates directly:

```shell
cargo add opendal-core opendal-service-remotestorage
```

Pass a configured service builder to `Operator::new`:

```rust
use opendal_core::{Operator, OperatorRegistry, Result};
use opendal_service_remotestorage::{register_remotestorage_service, RemoteStorage};

fn build_operator(builder: RemoteStorage) -> Result<Operator> {
    Operator::new(builder)
}

fn register_for_uri() {
    register_remotestorage_service(OperatorRegistry::get());
}
```

`register_for_uri` is only needed for scheme-driven construction through
`Operator::from_uri` or `Operator::via_iter`.

Services that send HTTP requests also require an HTTP transport in
`OperationContext`. See the
[`opendal-core` composition example](https://crates.io/crates/opendal-core).

## Documentation

- [Service configuration and examples](https://opendal.apache.org/services/remotestorage)
- [Rust API documentation](https://docs.rs/opendal-service-remotestorage)
- [Apache OpenDAL documentation](https://opendal.apache.org/docs/)

## License

Licensed under the Apache License, Version 2.0.
