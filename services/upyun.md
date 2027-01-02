# upyun — Upyun

Category: Object Storage · Built-in (Cargo feature `services-upyun`)

[HTML](https://opendal.apache.org/services/upyun/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("upyun", [
    ("bucket".to_string(), "...".to_string()),
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
config.put("bucket", "...");
Operator operator = Operator.of("upyun", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "upyun",
    bucket="...",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("upyun", {
  bucket: "...",
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("upyun", opendal.OperatorOptions{
	"bucket": "...",
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | root of this backend. All operations will happen under this root. |
| `bucket` | string | Yes | — | bucket address of this backend. |
| `operator` | string | No | — | username of this backend. |
| `password` | string | No | — | password of this backend. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`, `read_with_suffix`
- **Write**: `write`, `write_can_multi`, `write_can_empty`, `write_multi_min_size` 1 MiB, `write_multi_max_size` 50 MiB
- **List**: `list`
- **Delete**: `delete`
- **Copy**: `copy`
- **Hints**: `shared`, `dir_stat`
- **Other**: `rename`, `create_dir`
