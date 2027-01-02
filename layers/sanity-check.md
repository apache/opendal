# sanity-check (`SanityCheckLayer`)

Category: Data & Compatibility · Cargo feature: `layers-sanity-check` · [HTML](https://opendal.apache.org/layers/sanity-check/)

Detects duplicate entries during a listing.

A normal listing checks for repeated paths. When the caller requests versions or deleted entries, the layer checks for repeated path and version pairs, treating a missing version ID as a distinct value.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::SanityCheckLayer;

let op = op.layer(SanityCheckLayer);
```

### Java

```java
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.*;

try (AsyncOperator base = AsyncOperator.of("memory", java.util.Collections.emptyMap());
     AsyncOperator op = base.layer(new SanityCheckLayer())) {
    // Use op here.
}
```
