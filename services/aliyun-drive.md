# aliyun-drive — Aliyun Drive

Category: Cloud SaaS · Built-in (Cargo feature `services-aliyun-drive`)

[HTML](https://opendal.apache.org/services/aliyun-drive/) · [Capability matrix](https://opendal.apache.org/services/capabilities/)

## Quickstart

### Rust

```rust
use opendal::Operator;

let operator = Operator::via_iter("aliyun-drive", [
    ("drive_type".to_string(), "...".to_string()),
])?;
```

### Java

```java
import java.util.HashMap;
import java.util.Map;
import org.apache.opendal.Operator;

Map<String, String> config = new HashMap<>();
config.put("drive_type", "...");
Operator operator = Operator.of("aliyun-drive", config);
```

### Python

```python
import opendal

operator = opendal.Operator(
    "aliyun-drive",
    drive_type="...",
)
```

### Node.js

```javascript
import { Operator } from "opendal";

const operator = new Operator("aliyun-drive", {
  drive_type: "...",
});
```

### Go

```go
import opendal "github.com/apache/opendal/bindings/go"

operator, err := opendal.NewOperator("aliyun-drive", opendal.OperatorOptions{
	"drive_type": "...",
})
```

## Configuration reference

### General

| Key | Type | Required | Default / Example | Description |
| --- | --- | --- | --- | --- |
| `root` | string | No | — | The Root of this backend. All operations will happen under this root. Default to `/` if not set. |
| `access_token` | string | No | — | The access_token of this backend. Solution for client-only purpose. #4733 Required if no client_id, client_secret and refresh_token are provided. |
| `client_id` | string | No | — | The client_id of this backend. Required if no access_token is provided. |
| `client_secret` | string | No | — | The client_secret of this backend. Required if no access_token is provided. |
| `refresh_token` | string | No | — | The refresh_token of this backend. Required if no access_token is provided. |
| `drive_type` | string | Yes | — | The drive_type of this backend. All operations will happen under this type of drive. Available values are `default`, `backup` and `resource`. Fallback to default if not set or no other drives can be found. |

## Declared capabilities and storage hints

Configuration and layers can change support. [Full matrix (JSON)](https://opendal.apache.org/llms/capabilities.json)

- **Stat**: `stat`
- **Read**: `read`, `read_with_suffix`
- **Write**: `write`, `write_can_multi`, `write_multi_min_size` 100 KiB, `write_multi_max_size` 5 GiB
- **List**: `list`
- **Delete**: `delete`
- **Copy**: `copy`
- **Hints**: `shared`, `dir_stat`
- **Other**: `rename`, `create_dir`
