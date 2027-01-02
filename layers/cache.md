# cache (`CacheLayer`)

Category: Caching & Routing · Cargo feature: `layers-cache` · [HTML](https://opendal.apache.org/layers/cache/)

Cache aligned source read chunks in another OpenDAL operator.

The default chunk size is 1 MiB, capped by the cache operator's advertised maximum total write size. The default metadata TTL is 60 seconds. Use a cache backend with capacity eviction to reclaim chunks from old object identities.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::CacheLayer;

let cache = opendal::Operator::new(opendal::services::Memory::default())?;
let op = op.layer(CacheLayer::new(cache)?);
```

### Java

```java
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.CacheLayer;
import java.util.Collections;

try (AsyncOperator base = AsyncOperator.of("memory", Collections.emptyMap());
     AsyncOperator cache = AsyncOperator.of("memory", Collections.emptyMap());
     CacheLayer layer = CacheLayer.builder(cache).build();
     AsyncOperator op = base.layer(layer)) {
    // Read through op.
}
```

## Rust configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `cache` | operator | Yes | — | Create a layer backed by `cache`. Returns `ErrorKind::ConfigInvalid` if the cache operator's full capabilities do not include read, write, and delete. |
| `chunk_size` | integer | No | Default: `1048576` | Set the aligned chunk size in bytes. Zero restores the default of 1 MiB. Positive sizes are used without rounding. The cache operator's advertised maximum total write size caps both the default and explicit sizes. |
| `ttl` | duration | No | Default: `60s` | Set the default metadata freshness window. `Duration::ZERO` revalidates before serving a reader. `Duration::MAX` disables periodic revalidation. Reads of an explicitly selected immutable version skip periodic revalidation regardless of TTL. |
| `policy` | custom | No | — | Set a custom per-read admission and TTL policy. The default policy returns `CacheDecision::Cache` for all reads. |
