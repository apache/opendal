# Apache OpenDAL™ Azure Blob Storage Service

`opendal-service-azblob` provides access to Azure Blob Storage for applications built
with Apache OpenDAL™.

## Use through `opendal`

Applications should normally enable this service through the `opendal` facade with the
`services-azblob` feature:

```shell
cargo add opendal --features services-azblob
```

The service is available as `opendal::services::Azblob`. Configure the
service builder, then pass it to `opendal::Operator::new`.

## Use with `opendal-core`

Add the split crates directly:

```shell
cargo add opendal-core opendal-service-azblob
```

Pass a configured service builder to `Operator::new`:

```rust
use opendal_core::{Operator, OperatorRegistry, Result};
use opendal_service_azblob::{register_azblob_service, Azblob};

fn build_operator(builder: Azblob) -> Result<Operator> {
    Operator::new(builder)
}

fn register_for_uri() {
    register_azblob_service(OperatorRegistry::get());
}
```

`register_for_uri` is only needed for scheme-driven construction through
`Operator::from_uri` or `Operator::via_iter`.

Services that send HTTP requests also require an HTTP transport in
`OperationContext`. See the
[`opendal-core` composition example](https://crates.io/crates/opendal-core).

## Resuming a listing

Save `Lister::resume_token()` after processing an entry. Reopen the listing
with the same root, prefix, page size, recursive and deleted options. Azure
Blob uses the service's opaque `NextMarker` and replays a partially consumed
page. Treat checkpoints as sensitive. Only reading to EOF clears the
checkpoint. Version listing and `start_after` are unsupported.

## Documentation

- [Service configuration and examples](https://opendal.apache.org/services/azblob)
- [Rust API documentation](https://docs.rs/opendal-service-azblob)
- [Apache OpenDAL documentation](https://opendal.apache.org/docs/)

## License

Licensed under the Apache License, Version 2.0.
