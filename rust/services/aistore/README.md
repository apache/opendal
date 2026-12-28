# Apache OpenDAL™ AIStore Service

`opendal-service-aistore` provides access to [NVIDIA AIStore](https://github.com/NVIDIA/aistore) clusters via the native HTTP REST API v1 for applications built with Apache OpenDAL™.

## Use through `opendal`

Applications should normally enable this service through the `opendal` facade with the `services-aistore` feature:

```shell
cargo add opendal --features services-aistore
```

The service is available as `opendal::services::Aistore`. Configure the service builder, then pass it to `opendal::Operator::new`.

## Use with `opendal-core`

Add the split crates directly:

```shell
cargo add opendal-core opendal-service-aistore
```

Pass a configured service builder to `Operator::new`:

```rust
use opendal_core::{Operator, OperatorRegistry, Result};
use opendal_service_aistore::{Aistore, register_aistore_service};

fn build_operator(builder: Aistore) -> Result<Operator> {
    Operator::new(builder)
}

fn register_for_uri() {
    register_aistore_service(OperatorRegistry::get());
}
```

`register_for_uri` is only needed for scheme-driven construction through `Operator::from_uri` or `Operator::via_iter`.

Services that send HTTP requests also require an HTTP transport in `OperationContext`. See the [`opendal-core` composition example](https://crates.io/crates/opendal-core).

## License

Licensed under the Apache License, Version 2.0.
