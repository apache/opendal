# hedge (`HedgeLayer`)

Category: Resilience & Traffic · Cargo feature: `layers-hedge` · [HTML](https://opendal.apache.org/layers/hedge/)

Issues duplicate attempts for slow stat and read requests.

By default the layer hedges both operations after five seconds, with at most one additional attempt per request. Use `with_max_hedges` to change the limit or set it to zero to disable hedging and its timers. Use `without_stat_hedge` or `without_read_hedge` to disable hedging for a single operation. If the context executor provides no timer, a pending attempt that needs a hedge delay returns `ErrorKind::ConfigInvalid` on `wasm32-unknown-unknown`. Other targets fall back to Tokio timers.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::HedgeLayer;

let op = op.layer(HedgeLayer::new());
```

### Java

```java
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.*;

try (AsyncOperator base = AsyncOperator.of("memory", java.util.Collections.emptyMap());
     AsyncOperator op = base.layer(HedgeLayer.builder().build())) {
    // Use op here.
}
```

## Rust configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `delay` | duration | No | Default: `5s`, Key: `layer.hedge.delay` | Set the fallback delay between attempts for both operations. |
| `stat_delay` | duration | No | Key: `layer.hedge.stat_delay` | Override the delay between `stat` attempts. |
| `read_delay` | duration | No | Key: `layer.hedge.read_delay` | Override the delay between attempts to open or read a byte range. |
| `max_hedges` | integer | No | Default: `1`, Key: `layer.hedge.max_hedges` | Set the maximum number of additional attempts per request. The default is one additional attempt. Zero disables hedging and its timers. Each additional attempt waits a full delay after the previous launch, even if the runtime was stalled. |
| `hedge_stat` | bool | No | Default: `true`, Example: `false`, Key: `layer.hedge.hedge_stat` | Disable hedging for `stat`. |
| `hedge_read` | bool | No | Default: `true`, Example: `false`, Key: `layer.hedge.hedge_read` | Disable hedging for both stream opens and bounded range reads. |
