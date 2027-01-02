# dashmap — DashMap

Category: Key-Value · Built-in (Cargo feature `services-dashmap`)

[HTML](https://opendal.apache.org/services/dashmap/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("dashmap", [
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
Operator operator = Operator.of("dashmap", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "dashmap",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("dashmap", {
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("dashmap", opendal.OperatorOptions{
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | root path of this backend |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`
- **Write**: `write`, `write_can_empty`, `write_with_if_not_exists`
- **List**: `list`, `list_with_recursive`
- **Delete**: `delete`
- **Hints**: `file_and_dir_coexist`, `dir_stat`
- **Other**: `create_dir`
