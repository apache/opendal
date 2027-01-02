# yandex-disk — Yandex Disk

Category: Cloud SaaS · Built-in (Cargo feature `services-yandex-disk`)

[HTML](https://opendal.apache.org/services/yandex-disk/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("yandex-disk", [
    ("access_token".to_string(), "...".to_string()),
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
config.put("access_token", "...");
Operator operator = Operator.of("yandex-disk", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "yandex-disk",
    access_token="...",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("yandex-disk", {
  access_token: "...",
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("yandex-disk", opendal.OperatorOptions{
	"access_token": "...",
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | root of this backend. All operations will happen under this root. |
| `access_token` | string | Yes | — | yandex disk oauth access_token. |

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
