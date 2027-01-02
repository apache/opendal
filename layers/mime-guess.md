# mime-guess (`MimeGuessLayer`)

Category: Data & Compatibility · Cargo feature: `layers-mime-guess` · [HTML](https://opendal.apache.org/layers/mime-guess/)

Sets Content-Type from a path's file extension.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::MimeGuessLayer;

let op = op.layer(MimeGuessLayer::new());
```

### Java

```java
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.*;

try (AsyncOperator base = AsyncOperator.of("memory", java.util.Collections.emptyMap());
     AsyncOperator op = base.layer(new MimeGuessLayer())) {
    // Use op here.
}
```

### Python

```python
import opendal

op = opendal.Operator("memory")
op = op.layer(opendal.layers.MimeGuessLayer())
```

### .NET

```csharp
using OpenDAL;
using OpenDAL.Layer;

using var baseOp = new Operator("memory");
using var op = baseOp.WithLayer(new MimeGuessLayer());
```
