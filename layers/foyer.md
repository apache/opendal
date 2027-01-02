# foyer (`FoyerLayer`)

Category: Caching & Routing · Cargo feature: `layers-foyer` · [HTML](https://opendal.apache.org/layers/foyer/)

Caches OpenDAL data with foyer.

> **Deprecated:** use `CacheLayer` (`layers-cache`) with `services::Foyer` (`services-foyer`) instead

When object versioning is enabled, `FoyerLayer` treats objects with the same path but different versions as different objects.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::FoyerLayer;

let cache = foyer::HybridCacheBuilder::new()
    .memory(1024)
    .with_shards(4)
    .storage()
    .build()
    .await?;
let op = op.layer(FoyerLayer::new(cache));
```

## Rust configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `cache` | custom | Yes | — | Creates a new `FoyerLayer` with the given foyer hybrid cache. |
| `size_limit` | custom | No | — | Set the object-size range eligible for caching. The layer reads through or writes through objects outside this range without retaining them in Foyer. The default range accepts every representable object size below `usize::MAX`. |
