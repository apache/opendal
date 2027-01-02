# ghac — GitHub Actions Cache

Category: Cloud SaaS · Built-in (Cargo feature `services-ghac`)

[HTML](https://opendal.apache.org/services/ghac/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("ghac", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("ghac", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "ghac",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("ghac", {
});
```

### Ruby

```ruby
require "opendal"

operator = OpenDal::Operator.new("ghac", {
})
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("ghac", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | The root path for ghac. |
| `version` | string | No | — | The version that used by cache. |
| `endpoint` | string | No | — | The endpoint for ghac service. |
| `runtime_token` | string | No | — | The runtime token for ghac service. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write`, `write_can_multi`
- **Hints**: `shared`, `file_and_dir_coexist`
