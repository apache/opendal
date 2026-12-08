# opendal-http-transport-cyper

Cyper-based HTTP transport for [Apache OpenDAL](https://opendal.apache.org).

`CyperTransport` implements OpenDAL's `HttpTransport` trait with
[Cyper](https://crates.io/crates/cyper), an HTTP client for Compio 0.19. This
crate requires Rust 1.95 or later.

## Use Cyper with an operator

Install `CyperTransport` on the operator's `OperationContext` and start the
operation inside a running Compio runtime. For example, this code reads an
object from an HTTP endpoint:

```rust,no_run
use opendal_core::{HttpTransporter, Operator};
use opendal_http_transport_cyper::CyperTransport;
use opendal_service_http::Http;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let runtime = compio::runtime::Runtime::new()?;
    let op = Operator::new(Http::default().endpoint("https://example.com"))?;
    let transport = HttpTransporter::new(CyperTransport::new());
    let context = op.base_context().with_http_transport(transport);
    let op = op.with_context(context);

    let body = runtime.block_on(op.read("object"))?;
    println!("Read {} bytes", body.len());
    Ok(())
}
```

Keep the originating Compio runtime running while consuming a streamed response.
If an operation schedules additional HTTP requests through an OpenDAL executor,
use an executor that starts those tasks on Compio.

With the `opendal` facade, add `opendal-http-transport-cyper` directly and
enable `services-http` on `opendal`. Use `opendal::{HttpTransporter, Operator,
services::Http}` for the core and service imports above. This operator uses
Cyper even when the facade installs Reqwest as the process-wide default.

## TLS configuration

The default `rustls` feature uses ring and platform certificate verification.
Disable default features and enable `native-tls` to use platform TLS. Rustls
takes precedence when both Cyper TLS features are enabled.

## License and Trademarks

Licensed under the Apache License, Version 2.0.

Apache OpenDAL, OpenDAL, and the OpenDAL logo are either registered trademarks
or trademarks of The Apache Software Foundation.
