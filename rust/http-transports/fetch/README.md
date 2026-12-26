# opendal-http-transport-fetch

Web Fetch API HTTP transport for [Apache OpenDAL](https://opendal.apache.org)
targeting `wasm32-unknown-unknown`.

`FetchTransport` implements OpenDAL's `HttpTransport` trait directly on the
global Web `fetch` API and `ReadableStream` without depending on `reqwest`.

## Use with `opendal-core`

Install `FetchTransport` on an operator's `OperationContext` or as the
process-wide default transport:

```rust
#[cfg(target_arch = "wasm32")]
use opendal_core::{Builder, HttpTransporter, OperationContext, Operator, Result};
#[cfg(target_arch = "wasm32")]
use opendal_http_transport_fetch::FetchTransport;

#[cfg(target_arch = "wasm32")]
fn build_operator<B: Builder>(builder: B) -> Result<Operator> {
    let transport = HttpTransporter::new(FetchTransport::new());
    let context = OperationContext::new().with_http_transport(transport);

    Ok(Operator::new(builder)?.with_context(context))
}
```

## Runtime and browser Fetch constraints

- Requests use the global `fetch` function across browser windows, Web Workers,
  Node.js, Deno, and JS edge runtimes.
- Dropping the in-flight `fetch` future or dropping the returned `HttpBody`
  before EOF triggers `AbortController::abort()`.
- Browsers enforce the Fetch specification: forbidden request headers (such as
  `Host`, `Content-Length`, `Connection`, and `Origin`) and filtered response
  headers (such as `Set-Cookie` and CORS-unexposed headers) cannot be controlled
  or read from JavaScript.

## License and Trademarks

Licensed under the Apache License, Version 2.0.

Apache OpenDAL, OpenDAL, and the OpenDAL logo are either registered trademarks
or trademarks of The Apache Software Foundation.
