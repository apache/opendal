# Apache OpenDAL™ Monoio Filesystem Service

**The `monoiofs` service is deprecated.** For ordinary local file I/O, use the
[`fs` service](https://opendal.apache.org/services/fs). `fs` does not reproduce
the `monoio` runtime's I/O behavior.

The `services-monoiofs` feature and the existing API remain available.
No removal version has been set.

## Use through `opendal`

To keep using `monoiofs` through `opendal`, enable `services-monoiofs`.

```shell
cargo add opendal --features services-monoiofs
```

The service is available as `opendal::services::Monoiofs`. Configure the
service builder, then pass it to `opendal::Operator::new`.

## Use with `opendal-core`

Add the split crates directly:

```shell
cargo add opendal-core opendal-service-monoiofs
```

Pass a configured service builder to `Operator::new`:

```rust
use opendal_core::{Operator, OperatorRegistry, Result};
use opendal_service_monoiofs::{register_monoiofs_service, Monoiofs};

fn build_operator(builder: Monoiofs) -> Result<Operator> {
    Operator::new(builder)
}

fn register_for_uri() {
    register_monoiofs_service(OperatorRegistry::get());
}
```

`register_for_uri` is only needed for scheme-driven construction through
`Operator::from_uri` or `Operator::via_iter`.

Services that send HTTP requests also require an HTTP transport in
`OperationContext`. See the
[`opendal-core` composition example](https://crates.io/crates/opendal-core).

## Documentation

- [Service configuration and examples](https://opendal.apache.org/services/monoiofs)
- [Rust API documentation](https://docs.rs/opendal-service-monoiofs)
- [Apache OpenDAL documentation](https://opendal.apache.org/docs/)

## License

Licensed under the Apache License, Version 2.0.
