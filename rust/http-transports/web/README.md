# opendal-http-transport-web

Web HTTP transport for [Apache OpenDAL](https://opendal.apache.org) targeting
`wasm32-unknown-unknown`.

`WebTransport` implements OpenDAL's `HttpTransport` trait over an injected
JavaScript `FetchHttpTransport` callback and streams responses from Web
`ReadableStream` without depending on `reqwest`.

## Callback Contract

Construct `WebTransport::new(callback)` with a JavaScript function matching:

```ts
(url: string, init: RequestInit) => Promise<Response>
```

For each request, `WebTransport` passes `url` and a `RequestInit` object
containing `{ method, headers, signal }` (plus `body` as a `Blob` when the
request body is non-empty). It leaves redirect, CORS, and encoding policies to
the injected JavaScript transport, while owning per-request
`AbortController`-based cancellation via `signal` across both the in-flight
request promise and the returned `HttpBody` stream.

## Use with `opendal-core`

```rust
#[cfg(target_arch = "wasm32")]
use js_sys::Function;
#[cfg(target_arch = "wasm32")]
use opendal_core::{Builder, HttpTransporter, OperationContext, Operator, Result};
#[cfg(target_arch = "wasm32")]
use opendal_http_transport_web::WebTransport;

#[cfg(target_arch = "wasm32")]
fn build_operator<B: Builder>(builder: B, fetch_transport: Function) -> Result<Operator> {
    let transport = HttpTransporter::new(WebTransport::new(fetch_transport));
    let context = OperationContext::new().with_http_transport(transport);

    Ok(Operator::new(builder)?.with_context(context))
}
```

## License and Trademarks

Licensed under the Apache License, Version 2.0.

Apache OpenDAL, OpenDAL, and the OpenDAL logo are either registered trademarks
or trademarks of The Apache Software Foundation.
