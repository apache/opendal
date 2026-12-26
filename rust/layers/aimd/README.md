# Apache OpenDAL™ AIMD Layer

`AimdLayer` adapts HTTP request rates to storage-service throttling. It combines
an additive-increase/multiplicative-decrease controller with a token bucket for
each of four independent categories: read (including stat), write (including
copy, compose, create_dir, rename, and restore), delete, and list.

## Usage

Enable the facade feature `layers-aimd` and use
`opendal::layers::AimdLayer`. With split crates, add
`opendal-layer-aimd` alongside `opendal-core`:

```rust
use opendal_core::{Operator, Result};
use opendal_layer_aimd::AimdLayer;

fn configure(operator: Operator) -> Result<Operator> {
    let aimd = AimdLayer::builder()
        .max_rate(10.0)
        .initial_rate(2.0)
        .additive_increment(1.0)
        .burst(1)
        .build()?;

    Ok(operator.layer(aimd))
}
```

This example starts each category at 2 requests/s and grows by 1 request/s per
active, unthrottled window up to 10 requests/s. A burst of 1 admits one request
immediately. If you set only the rate bounds, the initial rate defaults to 2000
clamped to those bounds. Burst capacity and additive increment have independent
defaults.

Add AIMD before retry so it observes each attempt's errors. AIMD does not own
retries, modify errors, or replace bandwidth and concurrency limits.
Local quota rejections from `ThrottleLayer` leave the backend rate unchanged
in either layer order. Custom layers can mark local `RateLimited` errors
with `opendal_core::raw::LocalRateLimit` as their source.

Add `ConcurrentLimitLayer::new(N).with_http_concurrent_limit(M)` first, then
`AimdLayer`, then `RetryLayer`. HTTP requests wait for AIMD admission before
acquiring an HTTP concurrency permit, which the response body holds until
dropped. The `http_permits` configuration key sets this HTTP limit. The
default operation limit set by `new(N)` applies at the service boundary, where
an operation can hold its permit during AIMD admission in either layer order.
To exclude the admission wait from HTTP latency metrics, also add the HTTP
metrics layer before AIMD.

One layer represents one shared quota. Clones share the budgets and cooldown
across operators. Build separate layers for separate accounts, credentials, or
operation-specific quotas, and install them in the HTTP transports used by the
corresponding requests. Each category receives its own configured rate and
burst.

## Admission and feedback

The HTTP wrapper takes one token before forwarding each request with an OpenDAL
`Operation` extension. Pages, multipart parts, and batch-delete requests each
consume their own tokens. Response chunks and entries buffered from a page do
not consume extra tokens. Requests without this extension, presigning, and
non-HTTP I/O bypass admission. Requests hidden inside a custom transport, such
as automatic retries or redirects, are outside this boundary.

Marked HTTP 429 and 503 responses and parsed `ErrorKind::RateLimited` errors
mark a budget's feedback window as throttled. At the next window transition,
its rate is multiplied by `decrease_factor` once, bounded by `min_rate`. This
applies even if the budget sees several throttle signals and successful
responses in that window. Otherwise, a window with other marked HTTP responses
adds `additive_increment`, bounded by `max_rate`. Empty windows leave the rate
unchanged. Defaults are 2000 requests/s initially, a range of 1–5000 requests/s,
a one-second window, an increment of 300 requests/s, a multiplier of 0.5, and a
burst of 100 requests per category.

HTTP feedback follows each request's operation marker, even when an inner
layer retries or consumes the error. Service and I/O wrappers can observe
`RateLimited` when an operation propagates it, including body-encoded errors.
That feedback belongs to the enclosing operation's budget. For example, a
copy can send stat requests in the read category and report a parsed throttle
error in the write category.

A marked HTTP 429 or 503 response with a usable `Retry-After` pauses new
admissions across all four categories. The value may be a delay in seconds or
an HTTP date. For an HTTP date, AIMD uses the response's `Date` header when
available and valid, and the local clock otherwise. Each bucket keeps at most
one existing token and stops refilling during the pause. A later deadline can
extend the pause. AIMD returns each response as soon as it arrives and lets
already admitted requests finish.

Each category applies feedback due by the deadline before refilling at its
own rate. Waiters use a FIFO queue within each category, and cancelling a
waiter removes its queue position without spending a token. Buckets start
full, and only a request admitted to the next transport consumes a token.

A request needs a timer only if it reaches the head of its budget's FIFO queue
and still has to wait for a token or for the cooldown to end. The wait runs
inline using the executor from the operator's `OperationContext`. If the
executor supplies no timer for that wait, AIMD returns a non-temporary
`ErrorKind::ConfigInvalid` before consuming a token or dispatching the request.
A queued request that can proceed as soon as it reaches the head needs no timer.
Supply a timer-capable executor with `OperationContext::with_executor` and
`Operator::with_context`. Rate calculations use the platform's monotonic clock
independently of the timer.

Services sign requests before transport admission. Bound operation duration
when a queue could outlive the service's signature validity period. Configure
transport wrappers to forward to their inner transport, preserving this layer.
This mechanism provides local adaptive pacing, not a distributed quota or a
promise of fair sharing between processes.

## License

Licensed under the Apache License, Version 2.0.
