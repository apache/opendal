# koofr — Koofr

Category: Cloud SaaS · Built-in (Cargo feature `services-koofr`)

[HTML](https://opendal.apache.org/services/koofr/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("koofr", [
    ("endpoint".to_string(), "...".to_string()),
    ("email".to_string(), "...".to_string()),
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
config.put("endpoint", "...");
config.put("email", "...");
Operator operator = Operator.of("koofr", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "koofr",
    endpoint="...",
    email="...",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("koofr", {
  endpoint: "...",
  email: "...",
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("koofr", opendal.OperatorOptions{
	"endpoint": "...",
	"email": "...",
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | root of this backend. All operations will happen under this root. |
| `endpoint` | string | Yes | — | Koofr endpoint. |
| `email` | string | Yes | — | Koofr email. |
| `password` | string | No | — | password of this backend. (Must be the application password) |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`, `read_with_suffix`
- **Write**: `write`, `write_can_empty`
- **List**: `list`
- **Delete**: `delete`
- **Copy**: `copy`
- **Hints**: `shared`, `dir_stat`
- **Other**: `rename`, `create_dir`
