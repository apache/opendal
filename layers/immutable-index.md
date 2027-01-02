# immutable-index (`ImmutableIndexLayer`)

Category: Caching & Routing · Cargo feature: `layers-immutable-index` · [HTML](https://opendal.apache.org/layers/immutable-index/)

Adds an immutable in-memory index to a storage service.

Especially useful for services without list capability like HTTP.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::ImmutableIndexLayer;

let mut index = ImmutableIndexLayer::new();
index.insert("reports/summary.csv".to_string());
let op = op.layer(index);
```

### Java

```java
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.*;

try (AsyncOperator base = AsyncOperator.of("memory", java.util.Collections.emptyMap());
     AsyncOperator op = base.layer(new ImmutableIndexLayer("reports/summary.csv"))) {
    // Use op here.
}
```

## Rust configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `keys` | string | No | Example: `reports/summary.csv` | Insert a key into index. |
