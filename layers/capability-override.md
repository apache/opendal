# capability-override (`CapabilityOverrideLayer`)

Category: Data & Compatibility · Cargo feature: built-in · [HTML](https://opendal.apache.org/layers/capability-override/)

Layer for overriding an operator's effective capability and hints.

Use this layer to describe the capabilities and hints of a specific endpoint or test setup. `OperatorInfo::capability` and `OperatorInfo::hints` report the overridden values.

## Usage

Rust examples assume a configured operator named `op`.

### Rust

```rust
use opendal::layers::CapabilityOverrideLayer;

let op = op.layer(CapabilityOverrideLayer::from_overrides("write_with_if_not_exists=false")?);
```

### Java

```java
import org.apache.opendal.AsyncOperator;
import org.apache.opendal.layer.*;

try (AsyncOperator base = AsyncOperator.of("memory", java.util.Collections.emptyMap());
     AsyncOperator op = base.layer(new CapabilityOverrideLayer("write_with_if_not_exists=false"))) {
    // Use op here.
}
```

### Python

```python
import opendal

op = opendal.Operator("memory")
op = op.layer(opendal.layers.CapabilityOverrideLayer("write_with_if_not_exists=false"))
```

### Node.js

```javascript
import { Operator, layers } from "opendal";

const layer = new layers.CapabilityOverrideLayer("write_with_if_not_exists=false");
const op = new Operator("memory").layer(layer.build());
```

### C

```c
#include "opendal.h"

opendal_operator_options *opts = opendal_operator_options_new();
opendal_operator_options_set(opts, "layers", "capability_override");
opendal_operator_options_set(opts, "layer.capability_override.overrides", "write_with_if_not_exists=false");

opendal_operator *op = NULL;
opendal_error *err = opendal_operator_new_with_layers("memory", opts, NULL, &op);
opendal_operator_options_free(opts);
if (err) {
    opendal_error_free(err);
    return 1;
}
// Use op here.
opendal_operator_free(op);
```

### .NET

```csharp
using OpenDAL;
using OpenDAL.Layer;

using var baseOp = new Operator("memory");
using var op = baseOp.WithLayer(new CapabilityOverrideLayer("write_with_if_not_exists=false"));
```

## Rust configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `overrides` | string | Yes | Example: `write_with_if_not_exists=false`, Key: `layer.capability_override.overrides` | Create a layer from a comma-separated list of `key=value` assignments. Assignments apply from left to right. Boolean capabilities and hints accept `true` or `false`. Limits accept a non-negative integer, `none`, `null`, or `unset`. Zero clears the limit. `presign=false` clears all operation-specific presign capabilities. Returns `ErrorKind::ConfigInvalid` for unknown keys or invalid values, including `presign=true`. To enable presigning, set the relevant operation-specific capability instead. |
| `apply` | custom | Yes | — | Create a new `CapabilityOverrideLayer`. |
| `hints` | custom | No | — | Set the function that updates the reported `Hints`. |
